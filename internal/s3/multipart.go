// S3 multipart upload: initiate, stream parts into the buffer, and
// complete/abort/list-parts, reconstructing the S3 md5-of-md5s ETag.
package s3

import (
	"crypto/md5"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
)

func (s *server) loadAuthorizedUpload(r *http.Request, bucket, key string) (uploadID string, objID int64, pool, storedKey string, err error) {
	uploadID = r.URL.Query().Get("uploadId")
	objID, owner, pool, storedKey, err := catalog.ObjectByUpload(s.db, bucket, key, uploadID)
	if err != nil {
		return "", 0, "", "", notFoundOr(err, "NoSuchUpload", "upload does not exist")
	}
	if !canSee(s.user(r), owner) {
		return "", 0, "", "", errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	return uploadID, objID, pool, storedKey, nil
}

func (s *server) initiateMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	if err := s.requireBucketAccess(r, bucket); err != nil {
		return err
	}
	u := s.user(r)
	cloudTier := isCloudTierRequest(r.Header)
	if cloudTier {
		active, err := catalog.ActiveUploadByKey(s.db, bucket, key)
		if err != nil {
			return err
		}
		if active {
			return errS3("OperationAborted", "another upload of this key is already in progress — the previous attempt was abandoned; delete the key to clear it, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
		}
	} else {
		if prev, err := catalog.GetAnyObjectIn(s.db, bucket, key); err == nil {
			if prev.UploadID != "" {
				return errS3("OperationAborted", "another upload of this key is already in progress — the previous attempt was abandoned; delete the key to clear it, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
			}
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		} else if !errors.Is(err, catalog.ErrNotFound) {
			return err
		}
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	uploadID := hex.EncodeToString(raw)
	pool, err := catalog.BucketPool(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	storedKey := key
	if cloudTier {
		storedKey = cloudTierUploadKey(uploadID)
	}
	if err := catalog.CreateUpload(s.db, bucket, storedKey, key, uploadID, u.ID, catalog.UsagePrincipal(u), pool,
		userMetadataFromHeader(r.Header)); err != nil {
		if catalog.IsUniqueViolation(err) {
			return errS3("OperationAborted", "another upload of this key is already in progress — the previous attempt was abandoned; delete the key to clear it, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
		}
		return err
	}
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(initiateMultipartResult{
		Xmlns: s3XMLNS, Bucket: bucket, Key: key, UploadID: uploadID})
}

func (s *server) putPart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	part, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || part < 1 || part > 10000 {
		return errS3("InvalidArgument", "partNumber must be 1-10000", http.StatusBadRequest)
	}
	_, objID, pool, _, err := s.loadAuthorizedUpload(r, bucket, key)
	if err != nil {
		return err
	}
	st, err := s.cfg.UploadCache().Put(r.Context(), fmt.Sprintf("part-%d-%05d-", objID, part), requestBody(r))
	if err != nil {
		return stageErr(err)
	}
	if st.Size == 0 {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), st.Locator, "zero-length part")
		return errS3("EntityTooSmall", "part size must be > 0 (S3 minimum is 5MB for non-final parts)", http.StatusBadRequest)
	}
	if s.cfg.PartMaxBytes > 0 && st.Size > s.cfg.PartMaxBytes {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), st.Locator, "oversized part")
		return errS3("EntityTooLarge",
			fmt.Sprintf("part size %d exceeds the configured maximum %d (TAPEBERG_PART_MAX_BYTES)", st.Size, s.cfg.PartMaxBytes),
			http.StatusBadRequest)
	}
	var oldLocator string
	if terr := catalog.WithTx(s.db, func(tx *sql.Tx) error {
		var err error
		oldLocator, err = catalog.InsertPartTx(tx, objID, part, st.Size, st.MD5, st.SHA256, st.Locator)
		if err != nil {
			return err
		}
		return catalog.CreateArchiveRequest(tx, objID, pool, part)
	}); terr != nil {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), st.Locator, "part catalog rollback")
		return terr
	}
	if oldLocator != "" && oldLocator != st.Locator {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), oldLocator, "replaced part")
	}
	noteUsageBytesReceived(w, st.Size)
	w.Header().Set("ETag", `"`+st.MD5+`"`)
	w.WriteHeader(http.StatusOK)
	return nil
}

func multipartETagFromRequest(req completeMultipartXML) string {
	h := md5.New()
	for _, lp := range req.Parts {
		raw, err := hex.DecodeString(strings.Trim(lp.ETag, `"`))
		if err != nil {
			return ""
		}
		h.Write(raw)
	}
	return hex.EncodeToString(h.Sum(nil)) + "-" + strconv.Itoa(len(req.Parts))
}

func writeCompleteResult(w http.ResponseWriter, r *http.Request, bucket, key, etag string) error {
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(completeMultipartResult{
		Xmlns:    s3XMLNS,
		Location: "http://" + r.Host + "/" + bucket + "/" + key,
		Bucket:   bucket, Key: key, ETag: etag,
	})
}

func (s *server) completeMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	uploadID := r.URL.Query().Get("uploadId")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	var req completeMultipartXML
	if err := xml.Unmarshal(body, &req); err != nil {
		return errS3("MalformedXML", "could not parse CompleteMultipartUpload", http.StatusBadRequest)
	}
	if len(req.Parts) == 0 {
		return errS3("MalformedXML", "no parts listed", http.StatusBadRequest)
	}
	objID, owner, _, storedKey, err := catalog.ObjectByUpload(s.db, bucket, key, uploadID)
	if err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			reqETag := multipartETagFromRequest(req)
			if reqETag != "" {
				if existing, eerr := catalog.GetObjectIn(s.db, bucket, key); eerr == nil &&
					existing.Metadata["rgwx-source-key"] != "" &&
					strings.EqualFold(existing.Etag, reqETag) {
					if !canSee(s.user(r), existing.OwnerID) {
						return errS3("AccessDenied", "access denied", http.StatusForbidden)
					}
					return writeCompleteResult(w, r, bucket, key, existing.Etag)
				}
			}
		}
		return notFoundOr(err, "NoSuchUpload", "upload does not exist")
	}
	if !canSee(s.user(r), owner) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	parts, err := catalog.ListParts(s.db, objID)
	if err != nil {
		return err
	}
	byNumber := make(map[int]catalog.PartRow, len(parts))
	for _, p := range parts {
		byNumber[p.Number] = p
	}
	listed := make(map[int]bool, len(req.Parts))
	maxPart := 0
	for _, lp := range req.Parts {
		p, ok := byNumber[lp.PartNumber]
		if !ok {
			return errS3("InvalidPart", fmt.Sprintf("part %d was not uploaded", lp.PartNumber), http.StatusBadRequest)
		}
		if et := strings.Trim(lp.ETag, `"`); et != "" && !strings.EqualFold(et, p.MD5) {
			return errS3("InvalidPart", fmt.Sprintf("part %d ETag mismatch (got %s, have %s)", lp.PartNumber, lp.ETag, p.MD5), http.StatusBadRequest)
		}
		var st string
		qerr := s.db.QueryRow(`SELECT state FROM archive_requests
			WHERE object_id = $1 AND part_number = $2
			ORDER BY id DESC LIMIT 1`, objID, lp.PartNumber).Scan(&st)
		if errors.Is(qerr, sql.ErrNoRows) {
			return errS3("InvalidPart", fmt.Sprintf("part %d has no archive request", lp.PartNumber), http.StatusBadRequest)
		}
		if qerr != nil {
			return qerr
		}
		if st == "failed" {
			return errS3("InvalidPart", fmt.Sprintf("part %d failed to archive: see the request error", lp.PartNumber), http.StatusBadRequest)
		}
		listed[lp.PartNumber] = true
		if lp.PartNumber > maxPart {
			maxPart = lp.PartNumber
		}
	}
	h := md5.New()
	var newSize int64
	for _, lp := range req.Parts {
		p := byNumber[lp.PartNumber]
		if lp.PartNumber != maxPart && s.cfg.PartMinBytes > 0 && p.Size < s.cfg.PartMinBytes {
			return errS3("EntityTooSmall",
				fmt.Sprintf("part %d is %d bytes; non-final parts must be at least %d (TAPEBERG_PART_MIN_BYTES)",
					lp.PartNumber, p.Size, s.cfg.PartMinBytes),
				http.StatusBadRequest)
		}
		newSize += p.Size
		raw, _ := hex.DecodeString(p.MD5)
		h.Write(raw)
	}
	etag := hex.EncodeToString(h.Sum(nil)) + "-" + strconv.Itoa(len(req.Parts))

	existing, existErr := catalog.GetObjectIn(s.db, bucket, key)
	if existErr == nil {
		if storedKey != key && existing.Size == newSize && strings.EqualFold(existing.Etag, etag) {
			paths, derr := catalog.SoftDeleteObject(s.db, objID)
			if derr != nil {
				return derr
			}
			for _, p := range paths {
				if p != "" {
					_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), p, "duplicate multipart upload")
				}
			}
			return writeCompleteResult(w, r, bucket, key, existing.Etag)
		}
		return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
	}
	if !errors.Is(existErr, catalog.ErrNotFound) {
		return existErr
	}
	if storedKey != key {
		if _, aerr := catalog.GetAnyObjectIn(s.db, bucket, key); aerr == nil {
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		} else if !errors.Is(aerr, catalog.ErrNotFound) {
			return aerr
		}
	}
	var oldPaths []string
	for _, p := range parts {
		if !listed[p.Number] {
			oldPaths = append(oldPaths, p.DiskPath)
		}
	}
	if terr := catalog.WithTx(s.db, func(tx *sql.Tx) error {
		for _, p := range parts {
			if !listed[p.Number] {
				if err := catalog.DropPartTx(tx, objID, p.Number); err != nil {
					return err
				}
			}
		}
		return catalog.CompleteUpload(tx, objID, key, etag)
	}); terr != nil {
		return terr
	}
	for _, op := range oldPaths {
		if op != "" {
			_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), op, "unlisted multipart part")
		}
	}
	return writeCompleteResult(w, r, bucket, key, etag)
}

func (s *server) abortMultipart(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	_, objID, _, _, err := s.loadAuthorizedUpload(r, bucket, key)
	if err != nil {
		return err
	}
	paths, err := catalog.SoftDeleteObject(s.db, objID)
	if err != nil {
		return err
	}
	for _, p := range paths {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), p, "AbortMultipartUpload")
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) listUploadParts(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	uploadID, objID, _, _, err := s.loadAuthorizedUpload(r, bucket, key)
	if err != nil {
		return err
	}
	parts, err := catalog.ListParts(s.db, objID)
	if err != nil {
		return err
	}
	out := listPartsResult{Xmlns: s3XMLNS, Bucket: bucket, Key: key, UploadID: uploadID}
	for _, p := range parts {
		out.Parts = append(out.Parts, struct {
			PartNumber   int    `xml:"PartNumber"`
			ETag         string `xml:"ETag"`
			Size         int64  `xml:"Size"`
			LastModified string `xml:"LastModified"`
		}{p.Number, p.MD5, p.Size, time.Now().UTC().Format(time.RFC3339)})
	}
	w.Header().Set("Content-Type", "application/xml")
	return xml.NewEncoder(w).Encode(out)
}
