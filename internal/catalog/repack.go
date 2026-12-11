// Placement changes after the fact: soft deletes, repack candidate
// selection, and recording moved/added tape files.
package catalog

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// SoftDeleteObject tombstones the object (delete marker), cancels its
// queued archive requests, and clears catalog disk references; the
// caller removes the returned files.
func SoftDeleteObject(db *sql.DB, objectID int64) (removedFiles []string, err error) {
	var path sql.NullString
	err = db.QueryRow(`WITH target AS (
		SELECT id, disk_path FROM objects WHERE id = $1 AND deleted_at IS NULL
	)
	UPDATE objects o SET deleted_at = now(), disk_path = NULL
	FROM target t
	WHERE o.id = t.id AND o.deleted_at IS NULL
	RETURNING t.disk_path`, objectID).Scan(&path)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil // already deleted — idempotent
	}
	if err != nil {
		return nil, err
	}
	if path.String != "" {
		removedFiles = append(removedFiles, path.String)
	}
	if _, err := db.Exec(`UPDATE archive_requests SET state='cancelled', updated_at=now()
		WHERE object_id = $1 AND state IN ('pending','assigned')`, objectID); err != nil {
		return nil, err
	}
	rows, err := db.Query(`SELECT disk_path FROM object_parts
		WHERE object_id = $1 AND disk_path IS NOT NULL`, objectID)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			rows.Close()
			return nil, err
		}
		removedFiles = append(removedFiles, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if _, err := db.Exec(`UPDATE object_parts SET disk_path = NULL
		WHERE object_id = $1 AND disk_path IS NOT NULL`, objectID); err != nil {
		return nil, err
	}
	return removedFiles, nil
}

// RepackCandidates lists tapes in the pool whose dead bytes meet the
// threshold (dead >= pct% of the tape's CAPACITY).
func RepackCandidates(db *sql.DB, pool string, pct int) ([]RepackTape, error) {
	rows, err := db.Query(`
		SELECT t.id, t.barcode, t.written_bytes, t.capacity_bytes,
		       COALESCE(sum(tf.size_bytes) FILTER (
		         WHERE o.deleted_at IS NULL), 0) AS live
		FROM tapes t
		JOIN tape_pools p ON p.id = t.pool_id
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		WHERE p.name = $1 AND t.state IN ('active','full') AND t.written_bytes > 0
		GROUP BY t.id, t.barcode, t.written_bytes, t.capacity_bytes
		HAVING t.written_bytes - COALESCE(sum(tf.size_bytes) FILTER (
		          WHERE o.deleted_at IS NULL), 0)
		       >= ($2::numeric / 100.0) * t.capacity_bytes
		ORDER BY t.id`, pool, pct)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepackTape
	for rows.Next() {
		var t RepackTape
		if err := rows.Scan(&t.ID, &t.Barcode, &t.Written, &t.Capacity, &t.Live); err != nil {
			return nil, err
		}
		t.Dead = t.Written - t.Live
		out = append(out, t)
	}
	return out, rows.Err()
}

// LiveTapeFiles lists the source tape's live files in write order.
func LiveTapeFiles(db *sql.DB, tapeID int64) ([]LiveTapeFile, error) {
	rows, err := db.Query(`
		SELECT tf.id, tf.object_id, tf.part_number, tf.physical_file, tf.size_bytes,
		       COALESCE(os.sha256, op.sha256, o.sha256), COALESCE(tf.shard_number, -1)
		FROM tape_files tf
		JOIN objects o ON o.id = tf.object_id
		LEFT JOIN object_parts op
		  ON op.object_id = tf.object_id AND op.part_number = tf.part_number
		LEFT JOIN object_shards os
		  ON os.object_id = tf.object_id AND os.part_number = tf.part_number
		 AND os.shard_number = tf.shard_number
		WHERE tf.tape_id = $1 AND o.deleted_at IS NULL
		ORDER BY tf.physical_file`, tapeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LiveTapeFile
	for rows.Next() {
		var f LiveTapeFile
		if err := rows.Scan(&f.TapeFileID, &f.ObjectID, &f.PartNumber, &f.PhysicalFile, &f.Size, &f.Sha256, &f.ShardNumber); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func MoveTapeFile(db *sql.DB, oldTapeFileID, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size int64) error {
	return WithTx(db, func(tx *sql.Tx) error {
		return MoveTapeFileTx(tx, oldTapeFileID, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size)
	})
}

func MoveTapeFileTx(tx *sql.Tx, oldTapeFileID, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size int64) error {
	if _, err := tx.Exec(`DELETE FROM tape_files WHERE id = $1`, oldTapeFileID); err != nil {
		return err
	}
	if shardNumber >= 0 {
		return InsertShardTapeFile(tx, tapeID, objectID, partNumber, shardNumber, archiveID, physicalFile, size)
	}
	return InsertTapeFile(tx, tapeID, objectID, partNumber, archiveID, physicalFile, size)
}

func AddTapeWritten(db *sql.DB, tapeID, n int64) error {
	_, err := db.Exec(`UPDATE tapes SET written_bytes = written_bytes + $2, updated_at=now() WHERE id=$1`, tapeID, n)
	return err
}

func NextArchiveID(db *sql.DB, tapeID int64) (int64, error) {
	var id int64
	err := db.QueryRow(`SELECT COALESCE(MAX(archive_id), 0) + 1 FROM tape_files WHERE tape_id = $1`, tapeID).Scan(&id)
	return id, err
}

func InsertTapeFile(db DBI, tapeID, objectID, partNumber, archiveID, physicalFile, size int64) error {
	_, err := db.Exec(`INSERT INTO tape_files (tape_id, object_id, part_number, archive_id, physical_file, size_bytes)
		VALUES ($1, $2, $3, $4, $5, $6)`, tapeID, objectID, partNumber, archiveID, physicalFile, size)
	return err
}

type RepackTapeDetail struct {
	RepackTape
	Pool      string
	State     string
	Reprieved bool
}

type RepackFile struct {
	ID               int64
	SourceTapeID     int64
	TapeFileID       int64
	ObjectID         int64
	ObjectKey        string
	PartNumber       int64
	ShardNumber      int64 // >= 0 for RAIT shard, -1 for whole file/part
	PhysicalFile     int64
	Size             int64
	Sha256           string
	State            string // pending | spilled | moved | verified
	SpillLocator     string
	DestTapeID       int64
	DestArchiveID    int64
	DestPhysicalFile int64
	ObjectDeleted    bool
	UpdatedAt        time.Time
}

type RepackJournalSummary struct {
	Total        int
	Pending      int
	Spilled      int
	Moved        int
	Verified     int
	Deleted      int
	TotalBytes   int64
	SpilledBytes int64
	MovedBytes   int64
	LatestUpdate time.Time
}

func SummarizeRepackFiles(files []RepackFile) RepackJournalSummary {
	var s RepackJournalSummary
	for _, f := range files {
		if f.ObjectDeleted {
			s.Deleted++
			continue
		}
		s.Total++
		s.TotalBytes += f.Size
		if f.UpdatedAt.After(s.LatestUpdate) {
			s.LatestUpdate = f.UpdatedAt
		}
		switch f.State {
		case "pending":
			s.Pending++
		case "spilled":
			s.Spilled++
			s.SpilledBytes += f.Size
		case "moved":
			s.Moved++
			s.SpilledBytes += f.Size
			s.MovedBytes += f.Size
		case "verified":
			s.Verified++
			s.SpilledBytes += f.Size
			s.MovedBytes += f.Size
		}
	}
	return s
}

func TapeForRepack(db *sql.DB, barcode string) (*RepackTapeDetail, error) {
	var t RepackTapeDetail
	err := db.QueryRow(`
		SELECT t.id, t.barcode, p.name, t.state, t.reprieved, t.written_bytes, t.capacity_bytes,
		       COALESCE(sum(tf.size_bytes) FILTER (WHERE o.deleted_at IS NULL), 0) AS live
		FROM tapes t
		JOIN tape_pools p ON p.id = t.pool_id
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		WHERE t.barcode = $1
		GROUP BY t.id, p.name`, barcode).
		Scan(&t.ID, &t.Barcode, &t.Pool, &t.State, &t.Reprieved, &t.Written, &t.Capacity, &t.Live)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("tape %s: %w", barcode, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	t.Dead = t.Written - t.Live
	if t.Dead < 0 {
		t.Dead = 0
	}
	return &t, nil
}

// InFlightRepackTapes lists tapes in pool that already have an active
// repack journal so crashes resume even across threshold changes or
// manual CLI interruptions.
func InFlightRepackTapes(db *sql.DB, pool string) ([]RepackTape, error) {
	rows, err := db.Query(`
		SELECT t.id, t.barcode, t.written_bytes, t.capacity_bytes,
		       COALESCE(sum(tf.size_bytes) FILTER (WHERE o.deleted_at IS NULL), 0) AS live
		FROM tapes t
		JOIN tape_pools p ON p.id = t.pool_id
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		WHERE p.name = $1
		  AND t.state IN ('active', 'full')
		  AND EXISTS (
		    SELECT 1 FROM repack_files rf
		    WHERE rf.source_tape_id = t.id
		  )
		GROUP BY t.id, t.barcode, t.written_bytes, t.capacity_bytes
		ORDER BY t.id`, pool)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepackTape
	for rows.Next() {
		var t RepackTape
		if err := rows.Scan(&t.ID, &t.Barcode, &t.Written, &t.Capacity, &t.Live); err != nil {
			return nil, err
		}
		t.Dead = t.Written - t.Live
		out = append(out, t)
	}
	return out, rows.Err()
}

func ListRepackFiles(db *sql.DB, sourceTapeID int64) ([]RepackFile, error) {
	return listRepackFilesQ(db, sourceTapeID)
}

func listRepackFilesQ(q interface {
	Query(query string, args ...any) (*sql.Rows, error)
}, sourceTapeID int64) ([]RepackFile, error) {
	rows, err := q.Query(`
		SELECT rf.id, rf.source_tape_id, rf.tape_file_id, rf.object_id, o.key, rf.part_number,
		       COALESCE(rf.shard_number, -1), rf.physical_file, rf.size_bytes, rf.sha256,
		       rf.state, COALESCE(rf.spill_locator, ''),
		       COALESCE(rf.dest_tape_id, 0), COALESCE(rf.dest_archive_id, 0), COALESCE(rf.dest_physical_file, 0),
		       (o.deleted_at IS NOT NULL), rf.updated_at
		FROM repack_files rf
		JOIN objects o ON o.id = rf.object_id
		WHERE rf.source_tape_id = $1
		ORDER BY rf.physical_file, rf.id`, sourceTapeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepackFile
	for rows.Next() {
		var f RepackFile
		if err := rows.Scan(&f.ID, &f.SourceTapeID, &f.TapeFileID, &f.ObjectID, &f.ObjectKey, &f.PartNumber,
			&f.ShardNumber, &f.PhysicalFile, &f.Size, &f.Sha256,
			&f.State, &f.SpillLocator,
			&f.DestTapeID, &f.DestArchiveID, &f.DestPhysicalFile,
			&f.ObjectDeleted, &f.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// InitRepackJournal marks sourceTapeID reprieved and records all live
// tape_files rows in repack_files idempotently so crashes resume from
// the exact step left off.
func InitRepackJournal(db *sql.DB, sourceTapeID int64, files []LiveTapeFile) ([]RepackFile, error) {
	var out []RepackFile
	err := WithTx(db, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`UPDATE tapes SET reprieved = true, updated_at = now() WHERE id = $1`, sourceTapeID); err != nil {
			return err
		}
		for _, f := range files {
			var shard sql.NullInt64
			if f.ShardNumber >= 0 {
				shard = sql.NullInt64{Int64: f.ShardNumber, Valid: true}
			}
			if _, err := tx.Exec(`
				INSERT INTO repack_files (source_tape_id, tape_file_id, object_id, part_number, shard_number, physical_file, size_bytes, sha256)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
				ON CONFLICT (source_tape_id, tape_file_id) DO NOTHING`,
				sourceTapeID, f.TapeFileID, f.ObjectID, f.PartNumber, shard, f.PhysicalFile, f.Size, f.Sha256); err != nil {
				return err
			}
		}
		var err error
		out, err = listRepackFilesQ(tx, sourceTapeID)
		return err
	})
	return out, err
}

func MarkRepackSpilled(db *sql.DB, rfID int64, locator string) error {
	_, err := db.Exec(`
		UPDATE repack_files
		SET state = 'spilled', spill_locator = $2, error = NULL, updated_at = now()
		WHERE id = $1`, rfID, locator)
	return err
}

func FinalizeRepackFile(db *sql.DB, rf RepackFile, destTapeID, physical int64) (archiveID int64, deleted bool, err error) {
	err = WithTx(db, func(tx *sql.Tx) error {
		var isDeleted bool
		if err := tx.QueryRow(`SELECT deleted_at IS NOT NULL FROM objects WHERE id = $1`, rf.ObjectID).Scan(&isDeleted); err != nil {
			return err
		}
		if isDeleted {
			deleted = true
			_, err := tx.Exec(`UPDATE repack_files SET state = 'verified', updated_at = now() WHERE id = $1`, rf.ID)
			return err
		}
		if err := tx.QueryRow(`SELECT COALESCE(MAX(archive_id),0)+1 FROM tape_files WHERE tape_id = $1`, destTapeID).Scan(&archiveID); err != nil {
			return err
		}
		if err := MoveTapeFileTx(tx, rf.TapeFileID, destTapeID, rf.ObjectID, rf.PartNumber, rf.ShardNumber, archiveID, physical, rf.Size); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE tapes SET written_bytes = written_bytes + $2, updated_at = now() WHERE id = $1`, destTapeID, rf.Size); err != nil {
			return err
		}
		_, err := tx.Exec(`
			UPDATE repack_files
			SET state = 'moved', dest_tape_id = $2, dest_archive_id = $3, dest_physical_file = $4, error = NULL, updated_at = now()
			WHERE id = $1`, rf.ID, destTapeID, archiveID, physical)
		return err
	})
	return archiveID, deleted, err
}

// VerifyRepackPlacements verifies every live file in sourceTapeID's
// repack journal has a committed replacement placement on a different
// tape with matching size and sha256, advances moved -> verified, and
// returns all spill locators ready for cleanup.
func VerifyRepackPlacements(db *sql.DB, sourceTapeID int64) (verified int, spillLocators []string, err error) {
	err = WithTx(db, func(tx *sql.Tx) error {
		rows, err := tx.Query(`
			SELECT rf.id, rf.object_id, rf.part_number, COALESCE(rf.shard_number, -1),
			       rf.size_bytes, rf.sha256, rf.state, COALESCE(rf.spill_locator, ''),
			       COALESCE(rf.dest_tape_id, 0), (o.deleted_at IS NOT NULL),
			       COALESCE(tf.tape_id, 0), COALESCE(tf.size_bytes, 0),
			       COALESCE(os.sha256, op.sha256, o.sha256, '')
			FROM repack_files rf
			JOIN objects o ON o.id = rf.object_id
			LEFT JOIN object_parts op
			  ON op.object_id = rf.object_id AND op.part_number = rf.part_number
			LEFT JOIN object_shards os
			  ON os.object_id = rf.object_id AND os.part_number = rf.part_number
			 AND os.shard_number = rf.shard_number
			LEFT JOIN tape_files tf
			  ON tf.object_id = rf.object_id
			 AND tf.part_number = rf.part_number
			 AND tf.shard_number IS NOT DISTINCT FROM rf.shard_number
			 AND tf.tape_id <> $1
			WHERE rf.source_tape_id = $1
			ORDER BY rf.physical_file, rf.id`, sourceTapeID)
		if err != nil {
			return err
		}
		type checkRow struct {
			id, objID, part, shard, size, destTape, placedTape, placedSize int64
			sha, state, locator, catalogSHA                                string
			deleted                                                        bool
		}
		var list []checkRow
		for rows.Next() {
			var c checkRow
			if err := rows.Scan(&c.id, &c.objID, &c.part, &c.shard, &c.size, &c.sha,
				&c.state, &c.locator, &c.destTape, &c.deleted,
				&c.placedTape, &c.placedSize, &c.catalogSHA); err != nil {
				rows.Close()
				return err
			}
			list = append(list, c)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, c := range list {
			if c.locator != "" {
				spillLocators = append(spillLocators, c.locator)
			}
			if c.deleted {
				if c.state != "verified" {
					if _, err := tx.Exec(`UPDATE repack_files SET state = 'verified', updated_at = now() WHERE id = $1`, c.id); err != nil {
						return err
					}
				}
				continue
			}
			if c.state != "moved" && c.state != "verified" {
				return fmt.Errorf("repack file %d (object %d part %d) is still %s, not moved", c.id, c.objID, c.part, c.state)
			}
			if c.placedTape == 0 || c.placedTape == sourceTapeID {
				return fmt.Errorf("repack file %d (object %d part %d) has no placement on a new tape", c.id, c.objID, c.part)
			}
			if c.destTape != 0 && c.placedTape != c.destTape {
				return fmt.Errorf("repack file %d placed on tape %d, journal expected %d", c.id, c.placedTape, c.destTape)
			}
			if c.placedSize != c.size {
				return fmt.Errorf("repack file %d size mismatch: new placement has %d bytes, expected %d", c.id, c.placedSize, c.size)
			}
			if c.sha != "" && c.catalogSHA != "" && c.sha != c.catalogSHA {
				return fmt.Errorf("repack file %d sha256 mismatch: catalog has %s, journal expected %s", c.id, c.catalogSHA, c.sha)
			}
			if c.state != "verified" {
				if _, err := tx.Exec(`UPDATE repack_files SET state = 'verified', updated_at = now() WHERE id = $1`, c.id); err != nil {
					return err
				}
			}
			verified++
		}
		return nil
	})
	return verified, spillLocators, err
}

func ClearRepackSpillLocators(db *sql.DB, sourceTapeID int64) error {
	_, err := db.Exec(`UPDATE repack_files SET spill_locator = NULL, updated_at = now() WHERE source_tape_id = $1`, sourceTapeID)
	return err
}

type DryRunTarget struct {
	Barcode string
	Files   int
	Bytes   int64
}

type DryRunPlan struct {
	Targets     []DryRunTarget
	Unplaced    int
	UnplacedErr string
}

// PlanRepackDryRun simulates target tape selection for live files
// without mutating any catalog rows.
func PlanRepackDryRun(db *sql.DB, pool string, sourceTapeID int64, files []LiveTapeFile, fullFloorPct int, exclude ...int64) (DryRunPlan, error) {
	exclSet := map[int64]bool{sourceTapeID: true}
	for _, id := range exclude {
		exclSet[id] = true
	}
	rows, err := db.Query(`
		SELECT t.id, t.barcode, t.capacity_bytes, t.written_bytes
		FROM tapes t JOIN tape_pools p ON p.id = t.pool_id
		WHERE p.name = $1 AND t.state = 'active' AND NOT t.is_cleaning AND NOT t.reprieved
		ORDER BY t.id`, pool)
	if err != nil {
		return DryRunPlan{}, err
	}
	defer rows.Close()
	type simTape struct {
		id       int64
		barcode  string
		capacity int64
		written  int64
	}
	var tapes []simTape
	for rows.Next() {
		var t simTape
		if err := rows.Scan(&t.id, &t.barcode, &t.capacity, &t.written); err != nil {
			return DryRunPlan{}, err
		}
		if !exclSet[t.id] {
			tapes = append(tapes, t)
		}
	}
	if err := rows.Err(); err != nil {
		return DryRunPlan{}, err
	}

	pickSim := func(size int64, shardExclude map[int64]bool) *simTape {
		floors := []struct {
			floor int
			asc   bool
		}{{fullFloorPct, false}}
		if fullFloorPct > 0 {
			floors = append(floors, struct {
				floor int
				asc   bool
			}{0, true})
		}
		for _, f := range floors {
			best := -1
			for i := range tapes {
				t := &tapes[i]
				if shardExclude[t.id] {
					continue
				}
				if t.written+size > t.capacity {
					continue
				}
				if f.floor > 0 && t.capacity-t.written < t.capacity*int64(f.floor)/100 {
					continue
				}
				if best == -1 {
					best = i
					continue
				}
				if f.asc {
					if t.written < tapes[best].written || (t.written == tapes[best].written && t.id < tapes[best].id) {
						best = i
					}
				} else {
					if t.written > tapes[best].written || (t.written == tapes[best].written && t.id < tapes[best].id) {
						best = i
					}
				}
			}
			if best >= 0 {
				return &tapes[best]
			}
		}
		return nil
	}

	byBarcode := map[string]*DryRunTarget{}
	var order []string
	var plan DryRunPlan
	for _, f := range files {
		shardExcl := map[int64]bool{}
		if f.ShardNumber >= 0 {
			srows, err := db.Query(`
				SELECT tape_id FROM tape_files
				WHERE object_id = $1 AND part_number = $2 AND shard_number IS NOT NULL AND tape_id <> $3`,
				f.ObjectID, f.PartNumber, sourceTapeID)
			if err != nil {
				return plan, err
			}
			for srows.Next() {
				var tid int64
				if err := srows.Scan(&tid); err != nil {
					srows.Close()
					return plan, err
				}
				shardExcl[tid] = true
			}
			srows.Close()
		}
		tp := pickSim(f.Size, shardExcl)
		if tp == nil {
			plan.Unplaced++
			if plan.UnplacedErr == "" {
				plan.UnplacedErr = fmt.Sprintf("no active tape in pool %q fits %d bytes (after filling earlier files)", pool, f.Size)
			}
			continue
		}
		tp.written += f.Size
		dt, ok := byBarcode[tp.barcode]
		if !ok {
			dt = &DryRunTarget{Barcode: tp.barcode}
			byBarcode[tp.barcode] = dt
			order = append(order, tp.barcode)
		}
		dt.Files++
		dt.Bytes += f.Size
	}
	for _, bc := range order {
		plan.Targets = append(plan.Targets, *byBarcode[bc])
	}
	return plan, nil
}
