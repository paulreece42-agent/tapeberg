// S3 object operations: PutObject (new and cloud-tier re-PUT),
// GetObject/HEAD (single and multipart), RestoreObject, DeleteObject.
package s3

import (
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/logx"
)

func (s *server) putObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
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
			return errS3("OperationAborted", "another upload of this key is already in progress (v0 has no overwrite)", http.StatusConflict)
		}
	} else {
		if prev, err := catalog.GetAnyObjectIn(s.db, bucket, key); err == nil {
			if prev.UploadID != "" {
				return errS3("OperationAborted", "key is in a failed upload's limbo state — delete the key to clear the stranded upload, or wait for the TTL sweep (v0 has no overwrite)", http.StatusConflict)
			}
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		} else if !errors.Is(err, catalog.ErrNotFound) {
			return err
		}
	}
	pool, err := catalog.BucketPool(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	meta := userMetadataFromHeader(r.Header)
	if cloudTier {
		existing, err := catalog.GetObjectIn(s.db, bucket, key)
		if err == nil {
			if !canSee(u, existing.OwnerID) {
				return errS3("AccessDenied", "access denied", http.StatusForbidden)
			}
			return s.putCloudTierExisting(w, r, existing)
		}
		if !errors.Is(err, catalog.ErrNotFound) {
			return err
		}
	}
	return s.putNewObject(w, r, bucket, key, pool, u.ID, catalog.UsagePrincipal(u), meta)
}

func (s *server) putNewObject(w http.ResponseWriter, r *http.Request, bucket, key, pool string, owner int64, ownerUID string, meta map[string]string) error {
	st, err := s.cfg.UploadCache().Put(r.Context(), "obj-", requestBody(r))
	if err != nil {
		return stageErr(err)
	}
	obj, err := catalog.RecordStagedObject(s.db, bucket, key, pool, owner, ownerUID, meta, st.Size, st.SHA256, st.MD5, st.Locator)
	if err != nil {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), st.Locator, "PUT catalog rollback")
		if strings.Contains(err.Error(), "already exists") {
			return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
		}
		return err
	}
	noteUsageBytesReceived(w, st.Size)
	w.Header().Set("ETag", `"`+obj.EtagOf()+`"`)
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *server) putCloudTierExisting(w http.ResponseWriter, r *http.Request, existing *catalog.Object) error {
	if r.ContentLength >= 0 && existing.Size != r.ContentLength {
		return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
	}
	st, err := s.cfg.UploadCache().Put(r.Context(), "obj-", requestBody(r))
	if err != nil {
		return stageErr(err)
	}
	if existing.Size == st.Size && strings.EqualFold(existing.SHA256, st.SHA256) {
		_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), st.Locator, "identical cloud-tier re-PUT")
		noteUsageBytesReceived(w, st.Size)
		w.Header().Set("ETag", `"`+existing.EtagOf()+`"`)
		w.WriteHeader(http.StatusOK)
		return nil
	}
	_ = cache.DeleteLogged(r.Context(), s.cfg.UploadCache(), st.Locator, "conflicting cloud-tier re-PUT")
	return errS3("OperationAborted", "key exists (v0 has no overwrite)", http.StatusConflict)
}

func stageErr(err error) error {
	if errors.Is(err, cache.ErrBufferFull) {
		return errS3("InsufficientStorage", err.Error(), http.StatusInsufficientStorage)
	}
	return err
}

func userMetadataFromHeader(h http.Header) map[string]string {
	var md map[string]string
	for k, vals := range h {
		lk := strings.ToLower(k)
		if !strings.HasPrefix(lk, "x-amz-meta-") {
			continue
		}
		name := strings.TrimPrefix(lk, "x-amz-meta-")
		if name == "" {
			continue
		}
		if md == nil {
			md = make(map[string]string)
		}
		md[name] = strings.Join(vals, ",")
	}
	return md
}

func isCloudTierRequest(h http.Header) bool {
	if strings.EqualFold(h.Get("x-rgw-cloud"), "true") {
		return true
	}
	md := userMetadataFromHeader(h)
	return md["rgwx-source-key"] != "" || md["rgwx-source"] == "rgw"
}

func cloudTierUploadKey(uploadID string) string {
	return "\x01tapeberg-upload:" + uploadID
}

func (s *server) serveGlacierOrReject(w http.ResponseWriter, r *http.Request, obj *catalog.Object) error {
	if r.Method == http.MethodHead {
		st, exp, found, err := catalog.ActiveRetrieve(s.db, obj.ID)
		if err != nil {
			return err
		}
		setObjectHeaders(w, obj, st, exp, found)
		w.Header().Set("Content-Length", strconv.FormatInt(obj.Size, 10))
		w.WriteHeader(http.StatusOK)
		return nil
	}
	return errS3("InvalidObjectState",
		"The operation is not valid for the object's storage class ("+obj.StorageClass+") — run restore-object first",
		http.StatusForbidden)
}

func (s *server) getObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	obj, err := catalog.GetObjectIn(s.db, bucket, key)
	if err != nil {
		return notFoundOr(err, "NoSuchKey", "key does not exist")
	}
	if !canSee(s.user(r), obj.OwnerID) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	if mp, err := catalog.IsMultipart(s.db, obj.ID); err != nil {
		return err
	} else if mp {
		return s.getMultipart(w, r, obj, key)
	}
	if obj.DiskPath == "" {
		if obj.StorageClass == "GLACIER" || obj.StorageClass == "DEEP_ARCHIVE" {
			return s.serveGlacierOrReject(w, r, obj)
		}
		return errS3("InternalError", "object has no readable copy", http.StatusInternalServerError)
	}
	st, exp, found, err := catalog.ActiveRetrieve(s.db, obj.ID)
	if err != nil {
		return err
	}
	f, err := s.cfg.CacheForLocator(obj.DiskPath).OpenSeeker(r.Context(), obj.DiskPath)
	if err != nil {
		return err
	}
	defer logx.CloseLogged(f, "cache reader")
	setObjectHeaders(w, obj, st, exp, found)
	http.ServeContent(w, r, key, obj.CreatedAt, f)
	return nil
}

func (s *server) getMultipart(w http.ResponseWriter, r *http.Request, obj *catalog.Object, key string) error {
	parts, err := catalog.ListParts(s.db, obj.ID)
	if err != nil {
		return err
	}
	paths := make([]string, 0, len(parts))
	for _, p := range parts {
		if p.DiskPath == "" {
			paths = nil
			break
		}
		paths = append(paths, p.DiskPath)
	}
	if paths == nil {
		if obj.StorageClass == "GLACIER" || obj.StorageClass == "DEEP_ARCHIVE" {
			return s.serveGlacierOrReject(w, r, obj)
		}
		return errS3("InvalidObjectState",
			"parts are still being archived — wait for the worker pass, or run restore-object",
			http.StatusForbidden)
	}
	st, exp, found, err := catalog.ActiveRetrieve(s.db, obj.ID)
	if err != nil {
		return err
	}
	c, err := cache.NewConcatReadSeekerCacheFor(r.Context(), s.cfg.CacheForLocator, paths)
	if err != nil {
		return err
	}
	defer c.Close()
	setObjectHeaders(w, obj, st, exp, found)
	http.ServeContent(w, r, key, obj.CreatedAt, c)
	return nil
}

func (s *server) deleteObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	obj, err := catalog.GetAnyObjectIn(s.db, bucket, key)
	if err != nil {
		if !errors.Is(err, catalog.ErrNotFound) {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	if !canSee(s.user(r), obj.OwnerID) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	files, err := catalog.SoftDeleteObject(s.db, obj.ID)
	if err != nil {
		return err
	}
	for _, f := range files {
		if f != "" {
			_ = cache.DeleteLogged(r.Context(), s.cfg.CacheForLocator(f), f, "DeleteObject "+key)
		}
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) restoreObject(w http.ResponseWriter, r *http.Request, bucket, key string) error {
	obj, err := catalog.GetObjectIn(s.db, bucket, key)
	if err != nil {
		return notFoundOr(err, "NoSuchKey", "key does not exist")
	}
	if !canSee(s.user(r), obj.OwnerID) {
		return errS3("AccessDenied", "access denied", http.StatusForbidden)
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	var req restoreRequestXML
	if len(body) > 0 {
		if err := xml.Unmarshal(body, &req); err != nil {
			return errS3("MalformedXML", "could not parse RestoreRequest", http.StatusBadRequest)
		}
	}
	days := req.Days
	if days == 0 {
		days = 1
	}
	if days < 1 || days > 30 {
		return errS3("InvalidArgument", "Days must be 1-30", http.StatusBadRequest)
	}
	st, _, found, err := catalog.ActiveRetrieve(s.db, obj.ID)
	if err != nil {
		return err
	}
	if found && st == "restored" {
		w.WriteHeader(http.StatusOK)
		return nil
	}
	if found {
		return errS3("RestoreAlreadyInProgress", "object restore is already in progress", http.StatusConflict)
	}
	pool, err := catalog.BucketPool(s.db, bucket)
	if err != nil {
		return notFoundOr(err, "NoSuchBucket", "bucket does not exist")
	}
	if _, err := catalog.CreateRetrieveRequest(s.db, obj.ID, days, pool); err != nil {
		return err
	}
	noteUsageRestoreAccepted(w)
	w.WriteHeader(http.StatusAccepted)
	return nil
}
