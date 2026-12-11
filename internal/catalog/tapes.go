package catalog

// Tape administration: list, register into a pool, move between pools,
// change state, and reuse a retired cartridge. A tape's pool decides
// which worker (= which library) may load it, so every change here is
// checked against what is on the tape and what is in flight.

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/lib/pq"

	"github.com/paulreece42/tapeberg/internal/logx"
)

type TapeInfo struct {
	Barcode, Pool, State   string
	Cleaning               bool
	CapacityBytes, Written int64
	LiveFiles              int
	LiveBytes              int64
}

func ListTapes(db *sql.DB, pool, state string) ([]TapeInfo, error) {
	rows, err := db.Query(`
		SELECT t.barcode, p.name, t.state, t.is_cleaning, t.capacity_bytes, t.written_bytes,
		       count(tf.id) FILTER (WHERE o.deleted_at IS NULL),
		       COALESCE(sum(tf.size_bytes) FILTER (WHERE o.deleted_at IS NULL), 0)
		FROM tapes t
		JOIN tape_pools p ON p.id = t.pool_id
		LEFT JOIN tape_files tf ON tf.tape_id = t.id
		LEFT JOIN objects o ON o.id = tf.object_id
		WHERE ($1 = '' OR p.name = $1) AND ($2 = '' OR t.state = $2)
		GROUP BY t.id, p.name ORDER BY p.name, t.barcode`, pool, state)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TapeInfo
	for rows.Next() {
		var t TapeInfo
		if err := rows.Scan(&t.Barcode, &t.Pool, &t.State, &t.Cleaning, &t.CapacityBytes, &t.Written,
			&t.LiveFiles, &t.LiveBytes); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func AddTape(db *sql.DB, barcode, pool string, capacity int64) error {
	if ok, err := PoolExists(db, pool); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("pool %q does not exist ('tapeberg pool ls'; create it with 'tapeberg pool add')", pool)
	}
	res, err := db.Exec(`
		INSERT INTO tapes (barcode, pool_id, is_cleaning, capacity_bytes)
		VALUES ($1, (SELECT id FROM tape_pools WHERE name = $2), $3, $4)
		ON CONFLICT (barcode) DO NOTHING`,
		barcode, pool, strings.HasPrefix(strings.ToUpper(barcode), "CLN"), capacity)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var st string
		if err := db.QueryRow(`SELECT state FROM tapes WHERE barcode = $1`, barcode).Scan(&st); err != nil {
			logx.Logf(slog.LevelDebug, "tape add: existing state lookup for %s failed: %v", barcode, err)
		}
		if st == "retired" {
			return fmt.Errorf("tape %s is already registered (retired) — to put it back in service: 'tapeberg tape reuse %s'", barcode, barcode)
		}
		return fmt.Errorf("tape %s already registered", barcode)
	}
	return nil
}

func tapeLiveFiles(tx *sql.Tx, tapeID int64) (int, error) {
	var live int
	err := tx.QueryRow(`SELECT count(*) FROM tape_files tf JOIN objects o ON o.id = tf.object_id
		WHERE tf.tape_id = $1 AND o.deleted_at IS NULL`, tapeID).Scan(&live)
	return live, err
}

func tapeInFlight(tx *sql.Tx, tapeID int64) (string, error) {
	var archives, restores int
	err := tx.QueryRow(`
		SELECT (SELECT count(*) FROM archive_requests WHERE tape_id = $1 AND state = 'assigned'),
		       (SELECT count(*) FROM retrieve_requests r
		         WHERE r.state IN ('waiting_for_media', 'restoring')
		           AND EXISTS (SELECT 1 FROM tape_files tf WHERE tf.tape_id = $1 AND tf.object_id = r.object_id))`,
		tapeID).Scan(&archives, &restores)
	if err != nil {
		return "", err
	}
	var parts []string
	if archives > 0 {
		parts = append(parts, fmt.Sprintf("%d archive(s) being written to it", archives))
	}
	if restores > 0 {
		parts = append(parts, fmt.Sprintf("%d restore(s) reading from it", restores))
	}
	return strings.Join(parts, ", "), nil
}

func MoveTapes(db *sql.DB, barcodes []string, pool string) (liveFiles int, err error) {
	err = WithTx(db, func(tx *sql.Tx) error {
		var poolID int64
		err := tx.QueryRow(`SELECT id FROM tape_pools WHERE name = $1`, pool).Scan(&poolID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("pool %q does not exist ('tapeberg pool ls'; create it with 'tapeberg pool add')", pool)
		}
		if err != nil {
			return err
		}
		var ids []int64
		for _, bc := range barcodes {
			var id, cur int64
			err := tx.QueryRow(`SELECT id, pool_id FROM tapes WHERE barcode = $1 FOR UPDATE`, bc).Scan(&id, &cur)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("tape %s: %w", bc, ErrNotFound)
			}
			if err != nil {
				return err
			}
			if cur == poolID {
				return fmt.Errorf("tape %s is already in pool %s", bc, pool)
			}
			if busy, err := tapeInFlight(tx, id); err != nil {
				return err
			} else if busy != "" {
				return fmt.Errorf("tape %s is in use (%s); retry when the worker is done", bc, busy)
			}
			ids = append(ids, id)
		}
		if _, err := tx.Exec(`UPDATE tapes SET pool_id = $1, updated_at = now() WHERE id = ANY($2)`, poolID, pq.Array(ids)); err != nil {
			return err
		}
		rows, err := tx.Query(`
			SELECT o.key, string_agg(DISTINCT p.name, ',' ORDER BY p.name)
			FROM tape_files tf
			JOIN objects o ON o.id = tf.object_id AND o.deleted_at IS NULL
			JOIN tape_files tf2 ON tf2.object_id = o.id
			JOIN tapes t2 ON t2.id = tf2.tape_id
			JOIN tape_pools p ON p.id = t2.pool_id
			WHERE tf.tape_id = ANY($1)
			GROUP BY o.id, o.key
			HAVING count(DISTINCT t2.pool_id) > 1
			ORDER BY o.key LIMIT 5`, pq.Array(ids))
		if err != nil {
			return err
		}
		var split []string
		for rows.Next() {
			var key, pools string
			if err := rows.Scan(&key, &pools); err != nil {
				rows.Close()
				return err
			}
			split = append(split, fmt.Sprintf("%s (%s)", key, pools))
		}
		rows.Close()
		if len(split) > 0 {
			return fmt.Errorf("moving only these tapes would split objects across pools: %s — move every tape holding them together ('tapeberg tape mv A B C --to %s')",
				strings.Join(split, ", "), pool)
		}
		return tx.QueryRow(`
			SELECT count(*) FROM tape_files tf JOIN objects o ON o.id = tf.object_id
			WHERE tf.tape_id = ANY($1) AND o.deleted_at IS NULL`, pq.Array(ids)).Scan(&liveFiles)
	})
	return liveFiles, err
}

func SetTapeState(db *sql.DB, barcode, state string) error {
	if state != "active" && state != "full" && state != "retired" {
		return fmt.Errorf("state must be active, full or retired")
	}
	return WithTx(db, func(tx *sql.Tx) error {
		var id int64
		var cur string
		err := tx.QueryRow(`SELECT id, state FROM tapes WHERE barcode = $1 FOR UPDATE`, barcode).Scan(&id, &cur)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("tape %s: %w", barcode, ErrNotFound)
		}
		if err != nil {
			return err
		}
		if cur == state {
			return fmt.Errorf("tape %s is already %s", barcode, state)
		}
		if cur == "lost" {
			return fmt.Errorf("tape %s is marked lost; not changing it from the CLI", barcode)
		}
		if cur == "retired" {
			return fmt.Errorf("tape %s is retired; to put it back in service use 'tapeberg tape reuse %s'", barcode, barcode)
		}
		if busy, err := tapeInFlight(tx, id); err != nil {
			return err
		} else if busy != "" {
			return fmt.Errorf("tape %s is in use (%s); retry when the worker is done", barcode, busy)
		}
		if state == "retired" {
			if live, err := tapeLiveFiles(tx, id); err != nil {
				return err
			} else if live > 0 {
				return fmt.Errorf("tape %s still holds %d live file(s); retiring it would strand them (repack retires tapes once their data is moved)", barcode, live)
			}
		}
		_, err = tx.Exec(`UPDATE tapes SET state = $2, updated_at = now() WHERE id = $1`, id, state)
		return err
	})
}

func RemoveTape(db *sql.DB, barcode string, force bool) (dropped, detached int64, err error) {
	err = WithTx(db, func(tx *sql.Tx) error {
		var id int64
		var state string
		var written int64
		err := tx.QueryRow(`SELECT id, state, written_bytes FROM tapes WHERE barcode = $1 FOR UPDATE`, barcode).Scan(&id, &state, &written)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("tape %s: %w", barcode, ErrNotFound)
		}
		if err != nil {
			return err
		}
		if live, err := tapeLiveFiles(tx, id); err != nil {
			return err
		} else if live > 0 {
			return fmt.Errorf("tape %s still holds %d live file(s); removing it would strand them (repack empties tapes once their data is moved)", barcode, live)
		}
		if busy, err := tapeInFlight(tx, id); err != nil {
			return err
		} else if busy != "" {
			return fmt.Errorf("tape %s is in use (%s); retry when the worker is done", barcode, busy)
		}
		var dead int64
		if err := tx.QueryRow(`SELECT count(*) FROM tape_files WHERE tape_id = $1`, id).Scan(&dead); err != nil {
			return err
		}
		if state != "retired" {
			if written > 0 || dead > 0 {
				return fmt.Errorf("tape %s is %s with %d byte(s) on it; retire it first ('tapeberg tape set-state %s retired') — rm is for tapes the catalog must forget entirely",
					barcode, state, written, barcode)
			}
			if !force {
				return fmt.Errorf("tape %s is %s, not retired; retire it first, or pass --force for a never-written tape", barcode, state)
			}
		}
		res, err := tx.Exec(`UPDATE archive_requests SET tape_id = NULL, updated_at = now() WHERE tape_id = $1`, id)
		if err != nil {
			return err
		}
		detached, _ = res.RowsAffected()
		res, err = tx.Exec(`DELETE FROM tape_files WHERE tape_id = $1`, id)
		if err != nil {
			return err
		}
		dropped, _ = res.RowsAffected()
		_, err = tx.Exec(`DELETE FROM tapes WHERE id = $1`, id)
		return err
	})
	return dropped, detached, err
}

func ReuseTape(db *sql.DB, barcode string) (dropped int64, err error) {
	err = WithTx(db, func(tx *sql.Tx) error {
		var id int64
		var state string
		err := tx.QueryRow(`SELECT id, state FROM tapes WHERE barcode = $1 FOR UPDATE`, barcode).Scan(&id, &state)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("tape %s: %w", barcode, ErrNotFound)
		}
		if err != nil {
			return err
		}
		if state != "retired" {
			return fmt.Errorf("tape %s is %s, not retired; only retired tapes are reused", barcode, state)
		}
		if live, err := tapeLiveFiles(tx, id); err != nil {
			return err
		} else if live > 0 {
			return fmt.Errorf("tape %s still holds %d live file(s) — refusing to drop their placement", barcode, live)
		}
		res, err := tx.Exec(`DELETE FROM tape_files WHERE tape_id = $1`, id)
		if err != nil {
			return err
		}
		dropped, err = res.RowsAffected()
		if err != nil {
			logx.Logf(slog.LevelWarn, "tape reuse: row count unavailable: %v", err)
		}
		_, err = tx.Exec(`UPDATE tapes SET state = 'active', written_bytes = 0, updated_at = now() WHERE id = $1`, id)
		return err
	})
	return dropped, err
}
