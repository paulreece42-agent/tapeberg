// The archive half of the worker pass: drain pending archive requests
// oldest-first, batching consecutive same-tape writes into one tape
// session behind CTA-style flush barriers. Both normal uploads and
// repack phase-2 relocations share executeTapeWrite.
package worker

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

type tapeWriteSpec struct {
	req            catalog.ArchiveReq
	label          string
	expectedSHA256 string
	missingFatal   bool
	pickTape       func(exclude []int64) (*catalog.Tape, error)
	assign         func(tapeID int64) error
	requeue        func() error
	fail           func(msg string) error
	finalize       func(tp *catalog.Tape, physical int64) error
	abort          func() error
}

func archiveOne(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.ArchiveReq, target *tape.WriteTarget, batch *archiveBatch) error {
	if target == nil {
		target = &tape.WriteTarget{Sess: &tape.WriteSession{}, Ch: ch, Drive: cfg.Drive}
	}
	if ec, err := catalog.PoolEC(db, cfg.Pool); err != nil {
		return err
	} else if ec != nil {
		if batch != nil {
			if err := batch.Flush(); err != nil {
				return err
			}
		}
		target.Release()
		return ecArchive(db, cfg, ch, req, ec)
	}
	spec := tapeWriteSpec{
		req:   *req,
		label: archiveLogLabel(req),
		pickTape: func(excl []int64) (*catalog.Tape, error) {
			return catalog.PickTape(db, cfg.Pool, req.Size, cfg.TapeFullFloorPct, excl...)
		},
		assign:  func(tapeID int64) error { return catalog.SetArchiveAssigned(db, req.ID, tapeID) },
		requeue: func() error { return catalog.SetArchivePending(db, req.ID) },
		fail: func(msg string) error {
			return catalog.FailArchive(db, req.ID, msg)
		},
	}
	return executeTapeWrite(db, cfg, target, batch, spec)
}

func executeTapeWrite(db *sql.DB, cfg config.Config, target *tape.WriteTarget, batch *archiveBatch, spec tapeWriteSpec, exclude ...int64) error {
	ownBatch := false
	if batch == nil {
		batch = newArchiveBatch(db, cfg, target.Sess)
		ownBatch = true
	}
	cacheBackend := cfg.CacheForLocator(spec.req.DiskPath)
	// S3Cache.Get is lazy (it does not hit the endpoint until Read), so
	// probe Stat before mounting a tape when reading from S3; transient
	// S3/network outages pause the queue rather than failing requests.
	if cacheBackend.Kind() == "s3" {
		info, statErr := cacheBackend.Stat(context.Background(), spec.req.DiskPath)
		if statErr != nil {
			if cache.IsTransient(statErr) {
				return fmt.Errorf("%w: cache %s unreachable: %v", errArchiveWaiting, cacheBackend.Describe(), statErr)
			}
			logx.Logf(slog.LevelError, "worker: cache read %s FAILED (%s): %v", spec.req.Key, spec.req.DiskPath, statErr)
			if spec.fail != nil {
				return spec.fail(statErr.Error())
			}
			return statErr
		}
		if !info.Exists {
			msg := fmt.Sprintf("staged object missing from cache (%s)", spec.req.DiskPath)
			logx.Logf(slog.LevelError, "worker: cache read %s FAILED (%s): %s", spec.req.Key, spec.req.DiskPath, msg)
			if spec.missingFatal {
				return errors.New(msg)
			}
			if spec.fail != nil {
				return spec.fail(msg)
			}
			return errors.New(msg)
		}
	}

	for try := 0; try < 8; try++ {
		tp, err := spec.pickTape(exclude)
		if err != nil {
			if errors.Is(err, catalog.ErrNotFound) {
				return errArchiveWaiting
			}
			if spec.fail != nil {
				return spec.fail(err.Error())
			}
			return err
		}
		if err := target.MountForWrite(tp.Barcode, spec.label, batch.Flush); err != nil {
			if errors.Is(err, tape.ErrBarrierFailed) {
				batch.Abort()
				target.Release()
				return err
			}
			target.Release()
			if errors.Is(err, tape.ErrWriteProtected) {
				return fmt.Errorf("%w: %v", errArchiveWaiting, err)
			}
			if spec.fail != nil {
				if fer := spec.fail(err.Error()); fer != nil {
					return fer
				}
				return nil
			}
			return err
		}
		if spec.assign != nil {
			if err := spec.assign(tp.ID); err != nil {
				return err
			}
		}
		logx.Logf(slog.LevelInfo, "worker: archiving %s (%d bytes) on tape %s", spec.label, spec.req.Size, tp.Barcode)
		var physical int64
		var werr error
		src, cerr := cacheBackend.Get(context.Background(), spec.req.DiskPath)
		if cerr != nil {
			logx.Logf(slog.LevelError, "worker: cache read %s FAILED (%s): %v", spec.req.Key, spec.req.DiskPath, cerr)
			werr = cerr
		} else {
			logx.Logf(slog.LevelDebug, "worker: writing %s to tape %s", spec.label, tp.Barcode)
			h := sha256.New()
			physical, werr = target.Sess.Write(io.TeeReader(src, h))
			if cerr := src.Close(); cerr != nil {
				logx.Logf(slog.LevelWarn, "worker: cache read close FAILED for %s: %v", spec.req.Key, cerr)
			}
			if werr == nil && spec.expectedSHA256 != "" {
				if got := hex.EncodeToString(h.Sum(nil)); got != spec.expectedSHA256 {
					werr = fmt.Errorf("spill bytes hash %s, expected %s — spill copy decayed", got, spec.expectedSHA256)
				}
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
			if spec.requeue != nil {
				if err := spec.requeue(); err != nil {
					return err
				}
			}
			logx.Logf(slog.LevelWarn, "worker: %s hit EOM mid-%s — tape full, retrying elsewhere", tp.Barcode, spec.req.Key)
			continue
		}
		if werr != nil {
			if ferr := batch.Flush(); ferr != nil {
				batch.Abort()
				target.Release()
				return ferr
			}
			target.Release()
			if cache.IsTransient(werr) {
				if spec.requeue != nil {
					if serr := spec.requeue(); serr != nil {
						return serr
					}
				}
				return fmt.Errorf("%w: cache read interrupted: %v", errArchiveWaiting, werr)
			}
			if spec.fail != nil {
				if fer := spec.fail(werr.Error()); fer != nil {
					return fer
				}
				return nil
			}
			return werr
		}
		batch.Add(pendingArchive{
			req:      spec.req,
			tape:     tp,
			physical: physical,
			finalize: spec.finalize,
			abort:    spec.abort,
		})
		logx.Logf(slog.LevelInfo, "worker: tape %s: wrote %s at physical %d (%d bytes; awaiting flush)",
			tp.Barcode, spec.label, physical, spec.req.Size)
		if ownBatch {
			return batch.Flush()
		}
		return nil
	}
	msg := "ran out of tapes that could fit the object" + partSuffix(spec.req.PartNumber)
	if spec.fail != nil {
		return spec.fail(msg)
	}
	return errors.New(msg)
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
