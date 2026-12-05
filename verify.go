package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// ObjectDurability is the tape-handoff state of one catalog object.
// "Safe" means the bytes a caller may delete their source for are
// actually on tape: a single-part object needs a placement, and every
// part of a multipart object needs one. A restored object is still
// safe — restore adds a temporary disk copy, it does not remove the
// tape copy.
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

// RequiredParts reports how many independent placements make this
// object durable. A single-part object has no object_parts rows; its
// one archive request is part 1.
func (d ObjectDurability) RequiredParts() int {
	if d.ExpectedParts == 0 {
		return 1
	}
	return d.ExpectedParts
}

// Safe reports whether every part has a tape_files placement. Storage
// class alone is not enough: the worker flips GLACIER only after the
// last part, but a failed or partially-written object can still look
// archived from the class alone.
func (d ObjectDurability) Safe() bool {
	if d.Deleted || !d.Completed {
		return false
	}
	if d.ExpectedParts == 0 {
		return d.PlacedParts >= 1
	}
	return d.PlacedParts >= d.ExpectedParts
}

// State classifies the handoff for operators. "pending" is the normal
// just-PUT state; "incomplete" means some placement exists or the
// catalog says GLACIER but the required parts are not all present.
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

// listObjectDurability returns every live object in the bucket/prefix,
// including in-progress multipart uploads: an upload in flight is not
// durable either, and a gate that ignores it would call an empty bucket
// safe while RGW is still writing it.
func listObjectDurability(db *sql.DB, bucket, prefix string) ([]ObjectDurability, error) {
	bid, err := bucketIDByName(db, bucket)
	if err != nil {
		return nil, err
	}
	q := `SELECT ` + durabilityColumns + `
		FROM objects o
		WHERE o.bucket_id = $1 AND o.deleted_at IS NULL`
	args := []any{bid}
	if prefix != "" {
		q += ` AND COALESCE(o.upload_key, o.key) LIKE $2 ESCAPE '\'`
		args = append(args, escapeLike(prefix)+"%")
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

type verifyEntry struct {
	Key           string    `json:"key"`
	SizeBytes     int64     `json:"size_bytes"`
	StorageClass  string    `json:"storage_class"`
	CreatedAt     time.Time `json:"created_at"`
	PartsRequired int       `json:"parts_required"`
	PartsPlaced   int       `json:"parts_placed"`
	State         string    `json:"state"`
	Safe          bool      `json:"safe"`
}

type verifyReport struct {
	Bucket     string        `json:"bucket"`
	Prefix     string        `json:"prefix"`
	Objects    int           `json:"objects"`
	Safe       int           `json:"safe"`
	Unsafe     int           `json:"unsafe"`
	Pending    int           `json:"pending"`
	Incomplete int           `json:"incomplete"`
	Uploading  int           `json:"uploading"`
	Durable    bool          `json:"durable"`
	Entries    []verifyEntry `json:"entries"`
}

func newVerifyReport(bucket, prefix string, objs []ObjectDurability) verifyReport {
	r := verifyReport{
		Bucket:  bucket,
		Prefix:  prefix,
		Objects: len(objs),
		Entries: make([]verifyEntry, 0, len(objs)),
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
		r.Entries = append(r.Entries, verifyEntry{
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

func printVerifyReport(w io.Writer, r verifyReport, all bool) {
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

func parseVerifyArgs(args []string) (bucket, prefix string, jsonOut, all bool, err error) {
	var pos []string
	for _, a := range args {
		switch a {
		case "--json":
			jsonOut = true
		case "--all":
			all = true
		default:
			if strings.HasPrefix(a, "--") {
				return "", "", false, false, fmt.Errorf("unknown flag %q", a)
			}
			pos = append(pos, a)
		}
	}
	if len(pos) < 1 || len(pos) > 2 {
		return "", "", false, false, fmt.Errorf("usage: tapeberg verify <bucket> [prefix] [--json] [--all]")
	}
	if len(pos) == 2 {
		prefix = pos[1]
	}
	return pos[0], prefix, jsonOut, all, nil
}

// cmdVerify is the RGW lifecycle handoff gate: a transition is safe to
// delete at the source only after every object under the bucket/prefix
// has a complete tape placement. It never blocks the S3 PUT itself;
// operators run it before allowing lifecycle source deletion.
func cmdVerify(cfg Config, args []string) error {
	bucket, prefix, jsonOut, all, err := parseVerifyArgs(args)
	if err != nil {
		return err
	}
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	objs, err := listObjectDurability(db, bucket, prefix)
	if err != nil {
		return err
	}
	r := newVerifyReport(bucket, prefix, objs)
	if jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(r); err != nil {
			return err
		}
	} else {
		printVerifyReport(os.Stdout, r, all)
	}
	if !r.Durable {
		return fmt.Errorf("%d object(s) in bucket %q are not durable on tape", r.Unsafe, bucket)
	}
	return nil
}
