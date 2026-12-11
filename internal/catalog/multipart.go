// Multipart uploads: open/close upload rows, part bookkeeping and
// ETag merge, and reading back where every part landed.
package catalog

import (
	"database/sql"
	"errors"
	"fmt"
)

// DropPartTx removes every trace of one multipart part: its queue
// entries, any tape placement (shard stripe or plain copy), the EC
// verifier rows and the part row itself.
func DropPartTx(q DBI, objectID int64, number int) error {
	for _, stmt := range []string{
		`DELETE FROM archive_requests WHERE object_id = $1 AND part_number = $2 AND state IN ('pending','assigned')`,
		`DELETE FROM tape_files WHERE object_id = $1 AND part_number = $2`,
		`DELETE FROM object_shards WHERE object_id = $1 AND part_number = $2`,
		`DELETE FROM object_parts WHERE object_id = $1 AND part_number = $2`,
	} {
		if _, err := q.Exec(stmt, objectID, number); err != nil {
			return err
		}
	}
	return nil
}

// CreateUpload opens a multipart upload: the object row exists up
// front (key reserved, tenancy resolves against it) and pins the
// bucket's current pool (issue #39).
func CreateUpload(db DBI, bucket, key, uploadKey, uploadID string, owner int64, ownerUID, pool string, meta map[string]string) error {
	bid, err := BucketIDByName(db, bucket)
	if err != nil {
		return err
	}
	if ownerUID == "" {
		ownerUID = "system"
	}
	_, err = db.Exec(`INSERT INTO objects (bucket_id, key, upload_key, size_bytes, storage_class, upload_id, owner_id, owner_uid, pool, user_metadata)
		VALUES ($1, $2, $3, 0, 'STANDARD', $4, NULLIF($5, 0), $8, $6, $7::jsonb)`,
		bid, key, uploadKey, uploadID, owner, pool, EncodeUserMetadata(meta), ownerUID)
	return err
}

// ObjectByUpload resolves an open upload to its object id, owner,
// pinned pool (issue #39), and stored row key.
func ObjectByUpload(db *sql.DB, bucket, key, uploadID string) (int64, int64, string, string, error) {
	bid, err := BucketIDByName(db, bucket)
	if err != nil {
		return 0, 0, "", "", err
	}
	var id int64
	var owner sql.NullInt64
	var pool, storedKey string
	err = db.QueryRow(`SELECT o.id, o.owner_id, COALESCE(o.pool, b.pool), o.key
		FROM objects o JOIN buckets b ON b.id = o.bucket_id
		WHERE o.bucket_id = $1 AND COALESCE(o.upload_key, o.key) = $2 AND o.upload_id = $3`, bid, key, uploadID).
		Scan(&id, &owner, &pool, &storedKey)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, "", "", fmt.Errorf("upload %q %q: %w", uploadID, key, ErrNotFound)
	}
	return id, owner.Int64, pool, storedKey, err
}

// ActiveUploadByKey reports whether a multipart upload is still open
// for the caller's logical key.
func ActiveUploadByKey(db *sql.DB, bucket, key string) (bool, error) {
	bid, err := BucketIDByName(db, bucket)
	if err != nil {
		return false, err
	}
	var id int64
	err = db.QueryRow(`SELECT id FROM objects
		WHERE bucket_id = $1 AND COALESCE(upload_key, key) = $2
		  AND upload_id IS NOT NULL AND deleted_at IS NULL
		LIMIT 1`, bid, key).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// InsertPartTx records an uploaded part atomically, dropping any prior
// version's queue/placement/shard rows (issues #34/#36) and returning
// the replaced part's staged disk path for post-commit deletion.
func InsertPartTx(tx *sql.Tx, objectID int64, number int, size int64, md5, sha, diskPath string) (string, error) {
	var old string
	if err := tx.QueryRow(`SELECT COALESCE(disk_path,'') FROM object_parts
		WHERE object_id = $1 AND part_number = $2`, objectID, number).Scan(&old); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err := DropPartTx(tx, objectID, number); err != nil {
		return "", err
	}
	if _, err := tx.Exec(`INSERT INTO object_parts (object_id, part_number, size_bytes, md5, sha256, disk_path)
		VALUES ($1, $2, $3, $4, $5, $6)`, objectID, number, size, md5, sha, diskPath); err != nil {
		return "", err
	}
	return old, nil
}

func ListParts(db *sql.DB, objectID int64) ([]PartRow, error) {
	rows, err := db.Query(`SELECT part_number, size_bytes, md5, sha256, COALESCE(disk_path,'')
		FROM object_parts WHERE object_id = $1 ORDER BY part_number`, objectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PartRow
	for rows.Next() {
		var p PartRow
		if err := rows.Scan(&p.Number, &p.Size, &p.MD5, &p.SHA256, &p.DiskPath); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func IsMultipart(db *sql.DB, objectID int64) (bool, error) {
	var n int
	err := db.QueryRow(`SELECT count(*) FROM object_parts WHERE object_id = $1`, objectID).Scan(&n)
	return n > 0, err
}

// CompleteUpload seals a multipart upload.
func CompleteUpload(db DBI, objectID int64, key, etag string) error {
	_, err := db.Exec(`UPDATE objects SET upload_id = NULL, key = $3, etag = $2,
		size_bytes = (SELECT COALESCE(sum(size_bytes),0) FROM object_parts WHERE object_id = $1)
		WHERE id = $1`, objectID, etag, key)
	return err
}

func SetPartDiskPath(db *sql.DB, objectID int64, number int, path string) error {
	_, err := db.Exec(`UPDATE object_parts SET disk_path = NULLIF($3, '')
		WHERE object_id = $1 AND part_number = $2`, objectID, number, path)
	return err
}

// AbandonedUploads lists open multipart uploads older than ttlDays
// in this rig's pool only.
func AbandonedUploads(db *sql.DB, ttlDays int, pool string) ([]int64, error) {
	rows, err := db.Query(`
		SELECT o.id FROM objects o
		JOIN buckets b ON b.id = o.bucket_id
		WHERE o.upload_id IS NOT NULL
		  AND o.deleted_at IS NULL
		  AND b.pool = $2
		  AND o.created_at < now() - ($1 || ' days')::interval
		ORDER BY o.id`, ttlDays, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func ObjectKeyByID(db *sql.DB, objectID int64) (string, error) {
	var key string
	err := db.QueryRow(`SELECT key FROM objects WHERE id = $1`, objectID).Scan(&key)
	return key, err
}

func ClearPartDiskPaths(db *sql.DB, objectID int64) ([]string, error) {
	rows, err := db.Query(`SELECT disk_path FROM object_parts
		WHERE object_id = $1 AND disk_path IS NOT NULL`, objectID)
	if err != nil {
		return nil, err
	}
	var paths []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			rows.Close()
			return nil, err
		}
		paths = append(paths, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	_, err = db.Exec(`UPDATE object_parts SET disk_path = NULL WHERE object_id = $1`, objectID)
	return paths, err
}

func ObjectPendingParts(db *sql.DB, objectID int64) (int, error) {
	var n int
	err := db.QueryRow(`SELECT count(*) FROM archive_requests
		WHERE object_id = $1 AND state IN ('pending','assigned')`, objectID).Scan(&n)
	return n, err
}

// MultipartTapeFiles returns every part's current tape placement in
// ascending physical read order (tape by tape, physical file ascending).
func MultipartTapeFiles(db *sql.DB, objectID int64) ([]PartTapeFile, error) {
	rows, err := db.Query(`
		SELECT op.part_number, op.size_bytes, op.md5, op.sha256, COALESCE(op.disk_path,''),
		       t.barcode, tf.physical_file
		FROM object_parts op
		JOIN tape_files tf ON tf.object_id = op.object_id AND tf.part_number = op.part_number
		JOIN tapes t ON t.id = tf.tape_id
		WHERE op.object_id = $1 ORDER BY t.barcode, tf.physical_file`, objectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PartTapeFile
	for rows.Next() {
		var p PartTapeFile
		if err := rows.Scan(&p.Number, &p.Size, &p.MD5, &p.SHA256, &p.DiskPath, &p.Barcode, &p.PhysicalFile); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
