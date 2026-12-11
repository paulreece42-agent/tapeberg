package catalog

import (
	"database/sql"
	"fmt"
	"io"
	"time"
)

// ObjectDurability is the tape-handoff state of one catalog object.
type ObjectDurability struct {
	ObjectID      int64
	Key           string
	Size          int64
	StorageClass  string
	CreatedAt     time.Time
	ExpectedParts int
	PlacedParts   int
	Completed     bool
	Deleted       bool
}

func (d ObjectDurability) RequiredParts() int {
	if d.ExpectedParts == 0 {
		return 1
	}
	return d.ExpectedParts
}

func (d ObjectDurability) Safe() bool {
	if d.Deleted || !d.Completed {
		return false
	}
	if d.ExpectedParts == 0 {
		return d.PlacedParts >= 1
	}
	return d.PlacedParts >= d.ExpectedParts
}

func (d ObjectDurability) State() string {
	if d.Deleted {
		return "deleted"
	}
	if !d.Completed {
		return "uploading"
	}
	if d.Safe() {
		return "safe"
	}
	if d.PlacedParts == 0 && d.StorageClass == "STANDARD" {
		return "pending"
	}
	return "incomplete"
}

const durabilityColumns = `
	o.id, COALESCE(o.upload_key, o.key), o.size_bytes, o.storage_class, o.created_at,
	(SELECT count(*) FROM object_parts op WHERE op.object_id = o.id),
	(SELECT count(DISTINCT tf.part_number) FROM tape_files tf WHERE tf.object_id = o.id),
	(o.upload_id IS NULL),
	(o.deleted_at IS NULL)`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDurability(sc rowScanner) (ObjectDurability, error) {
	var d ObjectDurability
	var live bool
	err := sc.Scan(&d.ObjectID, &d.Key, &d.Size, &d.StorageClass, &d.CreatedAt,
		&d.ExpectedParts, &d.PlacedParts, &d.Completed, &live)
	d.Deleted = !live
	return d, err
}

func ListObjectDurability(db *sql.DB, bucket, prefix string) ([]ObjectDurability, error) {
	bid, err := BucketIDByName(db, bucket)
	if err != nil {
		return nil, err
	}
	q := `SELECT ` + durabilityColumns + `
		FROM objects o
		WHERE o.bucket_id = $1 AND o.deleted_at IS NULL`
	args := []any{bid}
	if prefix != "" {
		q += ` AND COALESCE(o.upload_key, o.key) LIKE $2 ESCAPE '\'`
		args = append(args, EscapeLike(prefix)+"%")
	}
	q += ` ORDER BY COALESCE(o.upload_key, o.key)`
	rows, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ObjectDurability
	for rows.Next() {
		d, err := scanDurability(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

type VerifyEntry struct {
	Key           string    `json:"key"`
	SizeBytes     int64     `json:"size_bytes"`
	StorageClass  string    `json:"storage_class"`
	CreatedAt     time.Time `json:"created_at"`
	PartsRequired int       `json:"parts_required"`
	PartsPlaced   int       `json:"parts_placed"`
	State         string    `json:"state"`
	Safe          bool      `json:"safe"`
}

type VerifyReport struct {
	Bucket     string        `json:"bucket"`
	Prefix     string        `json:"prefix"`
	Objects    int           `json:"objects"`
	Safe       int           `json:"safe"`
	Unsafe     int           `json:"unsafe"`
	Pending    int           `json:"pending"`
	Incomplete int           `json:"incomplete"`
	Uploading  int           `json:"uploading"`
	Durable    bool          `json:"durable"`
	Entries    []VerifyEntry `json:"entries"`
}

func NewVerifyReport(bucket, prefix string, objs []ObjectDurability) VerifyReport {
	r := VerifyReport{
		Bucket:  bucket,
		Prefix:  prefix,
		Objects: len(objs),
		Entries: make([]VerifyEntry, 0, len(objs)),
	}
	for _, d := range objs {
		state := d.State()
		safe := d.Safe()
		if safe {
			r.Safe++
		} else {
			r.Unsafe++
			switch state {
			case "pending":
				r.Pending++
			case "uploading":
				r.Uploading++
			default:
				r.Incomplete++
			}
		}
		r.Entries = append(r.Entries, VerifyEntry{
			Key:           d.Key,
			SizeBytes:     d.Size,
			StorageClass:  d.StorageClass,
			CreatedAt:     d.CreatedAt,
			PartsRequired: d.RequiredParts(),
			PartsPlaced:   d.PlacedParts,
			State:         state,
			Safe:          safe,
		})
	}
	r.Durable = r.Unsafe == 0
	return r
}

func PrintVerifyReport(w io.Writer, r VerifyReport, all bool) {
	fmt.Fprintf(w, "bucket %s", r.Bucket)
	if r.Prefix != "" {
		fmt.Fprintf(w, " prefix %q", r.Prefix)
	}
	fmt.Fprintf(w, ": %d object(s), %d safe, %d unsafe", r.Objects, r.Safe, r.Unsafe)
	if r.Pending > 0 {
		fmt.Fprintf(w, ", %d pending", r.Pending)
	}
	if r.Incomplete > 0 {
		fmt.Fprintf(w, ", %d incomplete", r.Incomplete)
	}
	if r.Uploading > 0 {
		fmt.Fprintf(w, ", %d uploading", r.Uploading)
	}
	fmt.Fprintln(w)
	for _, e := range r.Entries {
		if e.Safe && !all {
			continue
		}
		label := "UNSAFE"
		if e.Safe {
			label = "SAFE"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%d/%d parts on tape\t%s\n",
			label, e.Key, e.StorageClass, e.PartsPlaced, e.PartsRequired, e.State)
	}
}
