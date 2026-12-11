// The archive half of the worker pass: drain pending archive requests
// oldest-first, batching consecutive same-tape writes into one tape
// session behind CTA-style flush barriers.
package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

func archiveOne(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.ArchiveReq, target *tape.WriteTarget, batch *archiveBatch) error {
	if target == nil {
		target = &tape.WriteTarget{Sess: &tape.WriteSession{}, Ch: ch, Drive: cfg.Drive}
	}
	sess := target.Sess
	ownBatch := false
	if batch == nil {
		batch = newArchiveBatch(db, cfg, sess)
		ownBatch = true
	}
	if ec, err := catalog.PoolEC(db, cfg.Pool); err != nil {
		return err
	} else if ec != nil {
		if err := batch.Flush(); err != nil {
			return err
		}
		target.Release()
		return ecArchive(db, cfg, ch, req, ec)
	}
	for try := 0; try < 8; try++ {
		tp, err := catalog.PickTape(db, cfg.Pool, req.Size, cfg.TapeFullFloorPct)
		if err != nil {
			if errors.Is(err, catalog.ErrNotFound) {
				return errArchiveWaiting
			}
			return catalog.FailArchive(db, req.ID, err.Error())
		}
		if err := target.MountForWrite(tp.Barcode, archiveLogLabel(req), batch.Flush); err != nil {
			if errors.Is(err, tape.ErrBarrierFailed) {
				batch.Abort()
				target.Release()
				return err
			}
			target.Release()
			if fer := catalog.FailArchive(db, req.ID, err.Error()); fer != nil {
				return fer
			}
			return nil
		}
		if err := catalog.SetArchiveAssigned(db, req.ID, tp.ID); err != nil {
			return err
		}
		logx.Logf(slog.LevelInfo, "worker: archiving %s (%d bytes) on tape %s", archiveLogLabel(req), req.Size, tp.Barcode)
		var physical int64
		var werr error
		src, cerr := cfg.CacheForLocator(req.DiskPath).Get(context.Background(), req.DiskPath)
		if cerr != nil {
			logx.Logf(slog.LevelError, "worker: cache read %s FAILED (%s): %v", req.Key, req.DiskPath, cerr)
			werr = cerr
		} else {
			logx.Logf(slog.LevelDebug, "worker: writing %s to tape %s", archiveLogLabel(req), tp.Barcode)
			physical, werr = sess.Write(src)
			if cerr := src.Close(); cerr != nil {
				logx.Logf(slog.LevelWarn, "worker: cache read close FAILED for %s: %v", req.Key, cerr)
			}
		}
		if werr == tape.ErrTapeFull {
			if ferr := batch.Flush(); ferr != nil {
				batch.Abort()
				target.Release()
				return ferr
			}
			target.Release()
			if err := catalog.MarkTapeFull(db, tp.ID); err != nil {
				return err
			}
			if err := catalog.SetArchivePending(db, req.ID); err != nil {
				return err
			}
			logx.Logf(slog.LevelWarn, "worker: %s hit EOM mid-%s — tape full, retrying elsewhere", tp.Barcode, req.Key)
			continue
		}
		if werr != nil {
			if ferr := batch.Flush(); ferr != nil {
				batch.Abort()
				target.Release()
				return ferr
			}
			target.Release()
			if fer := catalog.FailArchive(db, req.ID, werr.Error()); fer != nil {
				return fer
			}
			return nil
		}
		batch.Add(pendingArchive{req: *req, tape: tp, physical: physical})
		logx.Logf(slog.LevelInfo, "worker: tape %s: wrote %s at physical %d (%d bytes; awaiting flush)",
			tp.Barcode, archiveLogLabel(req), physical, req.Size)
		if ownBatch {
			return batch.Flush()
		}
		return nil
	}
	return catalog.FailArchive(db, req.ID, "ran out of tapes that could fit the object"+partSuffix(req.PartNumber))
}

func finalizeArchive(db *sql.DB, cfg config.Config, p pendingArchive) error {
	req := p.req
	var archiveID int64
	superseded := false
	err := catalog.WithTx(db, func(tx *sql.Tx) error {
		var live int
		if err := tx.QueryRow(`SELECT count(*) FROM archive_requests
			WHERE id=$1 AND state='assigned' AND tape_id=$2`, req.ID, p.tape.ID).Scan(&live); err != nil {
			return err
		}
		var curPath string
		if err := tx.QueryRow(`SELECT COALESCE(disk_path,'') FROM object_parts
			WHERE object_id=$1 AND part_number=$2`, req.ObjectID, req.PartNumber).Scan(&curPath); err != nil && !errors.Is(err, sql.ErrNoRows) {
			logx.Logf(slog.LevelWarn, "worker: archive %s part %d: cache locator lookup FAILED: %v", req.Key, req.PartNumber, err)
		}
		if live == 0 || (curPath != "" && curPath != req.DiskPath) {
			superseded = true
			return catalog.MarkArchiveWrittenTx(tx, req.ID, false)
		}
		if err := tx.QueryRow(`SELECT COALESCE(MAX(archive_id),0)+1 FROM tape_files
			WHERE tape_id=$1`, p.tape.ID).Scan(&archiveID); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO tape_files
			(tape_id, object_id, part_number, archive_id, physical_file, size_bytes)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			p.tape.ID, req.ObjectID, int64(req.PartNumber), archiveID, p.physical, req.Size); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE tapes SET written_bytes = written_bytes + $2, updated_at=now()
			WHERE id=$1`, p.tape.ID, req.Size); err != nil {
			return err
		}
		if err := catalog.MarkArchiveWrittenTx(tx, req.ID, cfg.Billing); err != nil {
			return err
		}
		if curPath == "" || curPath == req.DiskPath {
			if _, err := tx.Exec(`UPDATE object_parts SET disk_path = NULLIF($3,'')
				WHERE object_id=$1 AND part_number=$2`, req.ObjectID, req.PartNumber, ""); err != nil {
				return err
			}
		}
		var pend int
		if err := tx.QueryRow(`SELECT count(*) FROM archive_requests
			WHERE object_id=$1 AND state IN ('pending','assigned')`, req.ObjectID).Scan(&pend); err != nil {
			return err
		}
		if pend == 0 {
			if _, err := tx.Exec(`UPDATE objects SET storage_class='GLACIER', disk_path=NULL
				WHERE id=$1`, req.ObjectID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if superseded {
		logx.Logf(slog.LevelWarn, "worker: %s part %d superseded mid-write (re-uploaded) — its tape copy becomes dead space", req.Key, req.PartNumber)
		_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(req.DiskPath), req.DiskPath, "superseded archive "+req.Key)
		return nil
	}
	_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(req.DiskPath), req.DiskPath, "archived "+req.Key)
	logArchivePlacement(db, req, fmt.Sprintf("%s (archive_id %d)", p.tape.Barcode, archiveID))
	return nil
}

func logArchivePlacement(db *sql.DB, req catalog.ArchiveReq, dest string) {
	if mp, _ := catalog.IsMultipart(db, req.ObjectID); mp {
		logx.Logf(slog.LevelInfo, "worker: %s part %d → %s", req.Key, req.PartNumber, dest)
		return
	}
	logx.Logf(slog.LevelInfo, "worker: %s → %s", req.Key, dest)
}

func archiveLogLabel(req *catalog.ArchiveReq) string {
	if req.PartNumber > 1 {
		return fmt.Sprintf("%s part %d", req.Key, req.PartNumber)
	}
	return req.Key
}

func partSuffix(part int) string {
	if part > 1 {
		return fmt.Sprintf(" (part %d)", part)
	}
	return ""
}
