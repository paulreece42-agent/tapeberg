// Object/bucket listing shared by the S3 layer: visibility scoping,
// pagination with resumption tokens, and LIKE escaping.
package catalog

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// ListBucketsFor scopes bucket visibility: admins see all buckets,
// users only their own.
func ListBucketsFor(db *sql.DB, u AuthUser) ([]BucketRow, error) {
	q := `SELECT name, created_at FROM buckets`
	var args []any
	if !u.IsAdmin {
		q += ` WHERE owner_id = $1`
		args = append(args, u.ID)
	}
	q += ` ORDER BY name`
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BucketRow
	for rows.Next() {
		var b BucketRow
		if err := rows.Scan(&b.Name, &b.Created); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// ListAllOrdered returns every live object under prefix, key-ordered
// by BYTE order (COLLATE "C": listing cursors must be order-stable
// whatever the database locale).
func ListAllOrdered(db *sql.DB, bucket, prefix string, u AuthUser) ([]Object, error) {
	q := `
		SELECT o.id, o.key, o.size_bytes, COALESCE(o.sha256,''), COALESCE(o.etag,''), o.storage_class,
		       COALESCE(o.disk_path,''), o.created_at
		FROM objects o JOIN buckets b ON b.id = o.bucket_id
		WHERE b.name = $1
		  AND ($2 = '' OR o.key LIKE $2 || '%' ESCAPE '\')
		  AND o.upload_id IS NULL AND o.deleted_at IS NULL`
	args := []any{bucket, EscapeLike(prefix)}
	if !u.IsAdmin {
		q += ` AND o.owner_id = $3`
		args = append(args, u.ID)
	}
	q += ` ORDER BY o.key COLLATE "C"`
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Object
	for rows.Next() {
		var o Object
		if err := rows.Scan(&o.ID, &o.Key, &o.Size, &o.SHA256, &o.Etag, &o.StorageClass, &o.DiskPath, &o.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// PaginateAndRollup slices an ordered key list into one
// ListBucketResult page (issue #64).
func PaginateAndRollup(objs []Object, prefix, marker, delim string, maxKeys int) (page []ListEntry, truncated bool) {
	skip := func(k string) bool {
		switch {
		case marker == "":
			return false
		case strings.HasPrefix(marker, "g:"):
			// The shown group was already rendered: everything before
			// it AND everything under it (incl. the bare "dir/" key)
			// is gone (issue #64).
			group := marker[2:]
			return k <= group || strings.HasPrefix(k, group)
		case strings.HasPrefix(marker, "k:"):
			return k <= marker[2:]
		default: // client-minted V1 marker: a plain key
			return k <= marker
		}
	}
	var lastGroup string
	for i := range objs {
		k := objs[i].Key
		if skip(k) {
			continue
		}
		isGroup := false
		group := ""
		if delim != "" && strings.HasPrefix(k, prefix) {
			rel := k[len(prefix):]
			if j := strings.Index(rel, delim); j >= 0 {
				group = k[:len(prefix)+j+len(delim)]
				isGroup = true
			}
		}
		if isGroup && group == lastGroup {
			continue
		}
		if len(page) >= maxKeys {
			truncated = true
			break
		}
		if isGroup {
			lastGroup = group
			page = append(page, ListEntry{Common: group})
			continue
		}
		page = append(page, ListEntry{Obj: &objs[i]})
	}
	return page, truncated
}

// EntryMarker renders the resumption token for the last page entry.
func EntryMarker(e ListEntry) string {
	if e.Common != "" {
		return "g:" + e.Common
	}
	return "k:" + e.Obj.Key
}

// EscapeLike escapes LIKE metacharacters for use with ESCAPE '\'.
func EscapeLike(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '\\', '%', '_':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

func getObjectRow(db *sql.DB, bucket, key string, includeUploads bool) (*Object, error) {
	bid, err := BucketIDByName(db, bucket)
	if err != nil {
		return nil, err
	}
	q := `
		SELECT id, size_bytes, sha256, COALESCE(etag,''), storage_class, disk_path, created_at, owner_id,
		       COALESCE(upload_id,''), COALESCE(user_metadata, '{}'::jsonb)
		FROM objects WHERE bucket_id = $1 AND key = $2 AND deleted_at IS NULL`
	if !includeUploads {
		q += ` AND upload_id IS NULL`
	}
	o := &Object{Key: key}
	var sha, path sql.NullString
	var owner sql.NullInt64
	var meta []byte
	err = db.QueryRow(q, bid, key).
		Scan(&o.ID, &o.Size, &sha, &o.Etag, &o.StorageClass, &path, &o.CreatedAt, &owner, &o.UploadID, &meta)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("object %q: %w", key, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	o.SHA256 = sha.String
	o.DiskPath = path.String
	o.OwnerID = owner.Int64
	o.Metadata = DecodeUserMetadata(meta)
	return o, nil
}

// GetAnyObjectIn returns completed objects and live multipart placeholders (issue #63).
func GetAnyObjectIn(db *sql.DB, bucket, key string) (*Object, error) {
	return getObjectRow(db, bucket, key, true)
}

// GetObjectIn returns a completed, non-deleted object.
func GetObjectIn(db *sql.DB, bucket, key string) (*Object, error) {
	return getObjectRow(db, bucket, key, false)
}
