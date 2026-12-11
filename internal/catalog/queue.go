// The archive queue: request lifecycle (pending -> assigned ->
// written/failed), tape selection for new writes, and the state
// transitions the worker drives.
package catalog

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/lib/pq"

	"github.com/paulreece42/tapeberg/internal/logx"
)

func CreateArchiveRequest(db DBI, objectID int64, pool string, part int) error {
	_, err := db.Exec(`INSERT INTO archive_requests (object_id, pool, part_number) VALUES ($1, $2, $3)`, objectID, pool, part)
	return err
}

func PendingArchives(db *sql.DB, pool string) ([]ArchiveReq, error) {
	rows, err := db.Query(`
		SELECT r.id, r.object_id, o.key,
		       COALESCE(op.size_bytes, o.size_bytes),
		       COALESCE(op.disk_path, o.disk_path),
		       r.part_number
		FROM archive_requests r
		JOIN objects o ON o.id = r.object_id
		LEFT JOIN object_parts op
		  ON op.object_id = r.object_id AND op.part_number = r.part_number
		WHERE r.state = 'pending' AND r.pool = $1 AND o.deleted_at IS NULL
		ORDER BY r.requested_at`, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ArchiveReq
	for rows.Next() {
		var r ArchiveReq
		var path sql.NullString
		if err := rows.Scan(&r.ID, &r.ObjectID, &r.Key, &r.Size, &path, &r.PartNumber); err != nil {
			return nil, err
		}
		r.DiskPath = path.String
		out = append(out, r)
	}
	return out, rows.Err()
}

// PickTape chooses, from the configured pool, the most-written active
// tape that nominally still fits the object (excluding any tape IDs in
// exclude). Tapes past fullFloorPct of FREE capacity (default 5%) count
// as "full enough" and are skipped (issue #58); when nothing floor-
// eligible fits, the floor is lifted and the least-written tape gets
// the job so a shrinking pool still drains.
func PickTape(db *sql.DB, pool string, size int64, fullFloorPct int, exclude ...int64) (*Tape, error) {
	// pq.Array(nil) encodes as SQL NULL, which makes `id != ALL(NULL)`
	// evaluate to UNKNOWN for every row; normalize nil and guard in SQL.
	if exclude == nil {
		exclude = []int64{}
	}
	const base = `SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
		FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
		WHERE p.name = $2 AND t.state = 'active' AND NOT t.is_cleaning AND NOT t.reprieved
		  AND ($3::bigint[] IS NULL OR t.id != ALL($3::bigint[]))
		  AND t.written_bytes + $1 <= t.capacity_bytes
		  AND ($4 <= 0 OR t.capacity_bytes - t.written_bytes >= t.capacity_bytes * $4 / 100)
		ORDER BY t.written_bytes %s, t.id ASC LIMIT 1`

	attempts := []struct {
		floor int
		dir   string
	}{{fullFloorPct, "DESC"}}
	if fullFloorPct > 0 {
		attempts = append(attempts, struct {
			floor int
			dir   string
		}{0, "ASC"})
	}

	t := &Tape{}
	for _, a := range attempts {
		err := db.QueryRow(fmt.Sprintf(base, a.dir), size, pool, pq.Array(exclude), a.floor).
			Scan(&t.ID, &t.Barcode, &t.CapacityBytes, &t.WrittenBytes)
		if err == nil {
			return t, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("no active tape in pool %q fits %d bytes: %w", pool, size, ErrNotFound)
}

func SetArchiveAssigned(db *sql.DB, reqID, tapeID int64) error {
	_, err := db.Exec(`UPDATE archive_requests SET state='assigned', tape_id=$2, assigned_at=now(), updated_at=now() WHERE id=$1`, reqID, tapeID)
	return err
}

func SetArchivePending(db *sql.DB, reqID int64) error {
	_, err := db.Exec(`UPDATE archive_requests SET state='pending', tape_id=NULL, assigned_at=NULL, updated_at=now() WHERE id=$1`, reqID)
	return err
}

func MarkArchiveWritten(db *sql.DB, reqID int64, bill bool) error {
	if !bill {
		_, err := db.Exec(`UPDATE archive_requests SET state='written', written_at=now(), updated_at=now()
			WHERE id=$1 AND state <> 'written'`, reqID)
		return err
	}
	return WithTx(db, func(tx *sql.Tx) error {
		return MarkArchiveWrittenTx(tx, reqID, true)
	})
}

func MarkArchiveWrittenTx(tx *sql.Tx, reqID int64, bill bool) error {
	res, err := tx.Exec(`UPDATE archive_requests SET state='written', written_at=now(), updated_at=now()
		WHERE id=$1 AND state <> 'written'`, reqID)
	if err != nil {
		return err
	}
	if !bill {
		return nil
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return RecordArchiveRequestUsage(tx, time.Now(), reqID)
	}
	return nil
}

func FailArchive(db *sql.DB, reqID int64, msg string) error {
	_, err := db.Exec(`UPDATE archive_requests SET state='failed', error=$2, updated_at=now() WHERE id=$1`, reqID, msg)
	if err != nil {
		logx.Logf(slog.LevelError, "worker: archive request %d FAILED: %s (recording failure also FAILED: %v)", reqID, msg, err)
		return err
	}
	logx.Logf(slog.LevelError, "worker: archive request %d FAILED: %s", reqID, msg)
	return nil
}

func MarkTapeFull(db *sql.DB, tapeID int64) error {
	_, err := db.Exec(`UPDATE tapes SET state='full', updated_at=now() WHERE id=$1`, tapeID)
	return err
}

func MarkTapeRetired(db *sql.DB, tapeID int64) error {
	_, err := db.Exec(`UPDATE tapes SET state='retired', updated_at=now() WHERE id=$1`, tapeID)
	return err
}
