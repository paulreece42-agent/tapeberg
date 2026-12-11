// The restore half of the worker pass: materialize pending retrieves
// from tape into the restore cache — single objects, multipart parts
// in physical tape order, and erasure-coded stripes with parity
// reconstruction.
package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

func failRetrieveWithUnload(db *sql.DB, cfg config.Config, ch tape.Changer, reqID int64, msg, reason string) error {
	fer := catalog.FailRetrieve(db, reqID, msg, cfg.Billing)
	tape.UnloadLogged(ch, reason)
	return fer
}

func finishSingleRestore(db *sql.DB, cfg config.Config, req *catalog.RetrieveReq, locator string) error {
	var old string
	if err := db.QueryRow(`SELECT COALESCE(disk_path,'') FROM objects WHERE id=$1`, req.ObjectID).Scan(&old); err != nil && !errors.Is(err, sql.ErrNoRows) {
		logx.Logf(slog.LevelWarn, "worker: restore %s: previous cache locator lookup FAILED: %v", req.Key, err)
	}
	if err := catalog.ObjectToStandard(db, req.ObjectID, locator); err != nil {
		return err
	}
	if old != "" && old != locator {
		_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(old), old, "replaced restored object")
	}
	return catalog.RestoreComplete(db, req.ID, time.Now().AddDate(0, 0, req.PinDays), req.ObjectSize, cfg.Billing)
}

func partAlreadyCached(cfg config.Config, reqKey string, partNum int, diskPath string) bool {
	if diskPath == "" {
		return false
	}
	info, err := cfg.CacheForLocator(diskPath).Stat(context.Background(), diskPath)
	if err != nil {
		logx.Logf(slog.LevelWarn, "worker: restore %s part %d: cache stat failed: %v — reading from tape", reqKey, partNum, err)
		return false
	}
	if info.Exists {
		logx.Logf(slog.LevelDebug, "worker: restore %s part %d already in cache", reqKey, partNum)
		return true
	}
	return false
}

func publishPartAndRecord(db *sql.DB, cfg config.Config, req *catalog.RetrieveReq, partNum int, oldPath, dst string) error {
	locator, err := publishLocalCacheFile(context.Background(), cfg, fmt.Sprintf("part-%d-%05d-", req.ObjectID, partNum), dst)
	if err != nil {
		return err
	}
	if err := catalog.SetPartDiskPath(db, req.ObjectID, partNum, locator); err != nil {
		return err
	}
	if oldPath != "" && oldPath != locator {
		_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(oldPath), oldPath, "replaced restored part")
	}
	return nil
}

func finishMultipartRestore(db *sql.DB, cfg config.Config, req *catalog.RetrieveReq, restoredBytes int64) error {
	if err := catalog.ObjectToStandardMultipart(db, req.ObjectID); err != nil {
		return err
	}
	return catalog.RestoreComplete(db, req.ID, time.Now().AddDate(0, 0, req.PinDays), restoredBytes, cfg.Billing)
}

func restoreOne(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.RetrieveReq) error {
	if mp, err := catalog.IsMultipart(db, req.ObjectID); err != nil {
		return err
	} else if mp {
		return restoreMultipart(db, cfg, ch, req)
	}
	if ec, err := catalog.ObjectEC(db, req.ObjectID); err != nil {
		return err
	} else if ec != nil {
		return restoreOneEC(db, cfg, ch, req, ec)
	}
	tf, err := catalog.ObjectTapeFile(db, req.ObjectID)
	if err != nil {
		if !errors.Is(err, catalog.ErrNotFound) {
			return err
		}
		return catalog.FailRetrieve(db, req.ID, "no tape placement (upload incomplete?)", cfg.Billing)
	}
	logx.Logf(slog.LevelInfo, "worker: restoring %s from tape %s (physical %d)", req.Key, tf.Barcode, tf.PhysicalFile)
	if err := ch.Load(tf.Barcode); err != nil {
		return catalog.FailRetrieve(db, req.ID, err.Error(), cfg.Billing)
	}
	if err := catalog.SetRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	dst, sha, rerr := restoreTapeToCache(context.Background(), cfg, "restore-", fmt.Sprintf("restore-%d", req.ObjectID), cfg.Drive, tf.Barcode, tf.PhysicalFile)
	if rerr != nil {
		_ = cache.DeleteLogged(context.Background(), cfg.RestoreCache(), dst, "failed restore")
		return failRetrieveWithUnload(db, cfg, ch, req.ID, rerr.Error(), "failed restore")
	}
	if req.SHA256 != "" && sha != req.SHA256 {
		_ = cache.DeleteLogged(context.Background(), cfg.RestoreCache(), dst, "checksum mismatch")
		return failRetrieveWithUnload(db, cfg, ch, req.ID,
			fmt.Sprintf("checksum mismatch: tape %s gave %s, expected %s", tf.Barcode, sha, req.SHA256), "restore checksum mismatch")
	}
	if err := finishSingleRestore(db, cfg, req, dst); err != nil {
		return err
	}
	if err := ch.Unload(); err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: restored %s from %s (pinned %d days)", req.Key, tf.Barcode, req.PinDays)
	return nil
}

func restoreOneEC(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.RetrieveReq, ec *catalog.ECConfig) error {
	if err := os.MkdirAll(cfg.RestoreCache().Workspace(), 0o755); err != nil {
		return err
	}
	var size int64
	if err := db.QueryRow(`SELECT size_bytes FROM objects WHERE id = $1`, req.ObjectID).Scan(&size); err != nil {
		return err
	}
	if err := catalog.SetRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	dst := restorePath(cfg, req.ObjectID)
	logx.Logf(slog.LevelInfo, "worker: restoring %s from RAIT %d+%d stripe", req.Key, ec.K, ec.M)
	if err := ecRestorePart(db, cfg, ch, req.ObjectID, 1, ec, size, req.SHA256, dst); err != nil {
		_ = logx.RemoveScratchLogged(dst, "failed EC restore")
		return catalog.FailRetrieve(db, req.ID, "RAIT restore: "+err.Error(), cfg.Billing)
	}
	locator, err := publishLocalCacheFile(context.Background(), cfg, "restore-", dst)
	if err != nil {
		return catalog.FailRetrieve(db, req.ID, "RAIT restore: "+err.Error(), cfg.Billing)
	}
	if err := finishSingleRestore(db, cfg, req, locator); err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: restored %s from RAIT %d+%d stripe (pinned %d days)", req.Key, ec.K, ec.M, req.PinDays)
	return nil
}

func restoreMultipart(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.RetrieveReq) error {
	if ec, err := catalog.ObjectEC(db, req.ObjectID); err != nil {
		return err
	} else if ec != nil {
		return restoreMultipartEC(db, cfg, ch, req, ec)
	}
	parts, err := catalog.MultipartTapeFiles(db, req.ObjectID)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return catalog.FailRetrieve(db, req.ID, "multipart object has no tape placement (upload incomplete?)", cfg.Billing)
	}
	if err := catalog.SetRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.RestoreCache().Workspace(), 0o755); err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: restoring %s: %d part(s), reading in physical tape order", req.Key, len(parts))
	cur := int64(0)
	lastBar := ""
	var restoredBytes int64
	for i := range parts {
		p := &parts[i]
		if partAlreadyCached(cfg, req.Key, p.Number, p.DiskPath) {
			continue
		}
		if p.Barcode != lastBar {
			if err := ch.Load(p.Barcode); err != nil {
				return catalog.FailRetrieve(db, req.ID, err.Error(), cfg.Billing)
			}
			lastBar = p.Barcode
			cur = 0
		}
		dst := filepath.Join(cfg.RestoreCache().Workspace(), fmt.Sprintf("part-%d-%05d", req.ObjectID, p.Number))
		logx.Logf(slog.LevelInfo, "worker: restoring %s part %d from tape %s (physical %d)", req.Key, p.Number, p.Barcode, p.PhysicalFile)
		sha, newCur, rerr := tape.ReadFileAt(cfg.Drive, p.Barcode, p.PhysicalFile, cur, dst)
		if rerr != nil {
			_ = logx.RemoveScratchLogged(dst, "failed part restore")
			return failRetrieveWithUnload(db, cfg, ch, req.ID, fmt.Sprintf("part %d: %v", p.Number, rerr), "failed part restore")
		}
		cur = newCur
		if sha != p.SHA256 {
			_ = logx.RemoveScratchLogged(dst, "part checksum mismatch")
			return failRetrieveWithUnload(db, cfg, ch, req.ID,
				fmt.Sprintf("part %d checksum mismatch: tape %s gave %s, expected %s", p.Number, p.Barcode, sha, p.SHA256), "part checksum mismatch")
		}
		if err := publishPartAndRecord(db, cfg, req, p.Number, p.DiskPath, dst); err != nil {
			_ = logx.RemoveScratchLogged(dst, "failed part publish")
			return failRetrieveWithUnload(db, cfg, ch, req.ID, fmt.Sprintf("part %d: %v", p.Number, err), "failed part publish")
		}
		restoredBytes += p.Size
	}
	if err := finishMultipartRestore(db, cfg, req, restoredBytes); err != nil {
		return err
	}
	tape.UnloadLogged(ch, "restore complete")
	tapes := make([]string, 0, len(parts))
	for _, p := range parts {
		if len(tapes) == 0 || tapes[len(tapes)-1] != p.Barcode {
			tapes = append(tapes, p.Barcode)
		}
	}
	logx.Logf(slog.LevelInfo, "worker: restored %s (%d parts from %s, pinned %d days)", req.Key, len(parts), strings.Join(tapes, "+"), req.PinDays)
	return nil
}

func restoreMultipartEC(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.RetrieveReq, ec *catalog.ECConfig) error {
	parts, err := catalog.ListParts(db, req.ObjectID)
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return catalog.FailRetrieve(db, req.ID, "multipart object has no parts (upload incomplete?)", cfg.Billing)
	}
	if err := catalog.SetRetrieveState(db, req.ID, "restoring"); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.RestoreCache().Workspace(), 0o755); err != nil {
		return err
	}
	var restoredBytes int64
	for _, p := range parts {
		if partAlreadyCached(cfg, req.Key, p.Number, p.DiskPath) {
			continue
		}
		dst := filepath.Join(cfg.RestoreCache().Workspace(), fmt.Sprintf("part-%d-%05d", req.ObjectID, p.Number))
		logx.Logf(slog.LevelInfo, "worker: restoring %s part %d from RAIT %d+%d", req.Key, p.Number, ec.K, ec.M)
		if err := ecRestorePart(db, cfg, ch, req.ObjectID, int64(p.Number), ec, p.Size, p.SHA256, dst); err != nil {
			_ = logx.RemoveScratchLogged(dst, "failed EC part restore")
			return catalog.FailRetrieve(db, req.ID, fmt.Sprintf("part %d: %v", p.Number, err), cfg.Billing)
		}
		if err := publishPartAndRecord(db, cfg, req, p.Number, p.DiskPath, dst); err != nil {
			_ = logx.RemoveScratchLogged(dst, "failed EC part publish")
			return catalog.FailRetrieve(db, req.ID, fmt.Sprintf("part %d: %v", p.Number, err), cfg.Billing)
		}
		restoredBytes += p.Size
	}
	if err := finishMultipartRestore(db, cfg, req, restoredBytes); err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: restored %s (%d RAIT %d+%d parts, pinned %d days)",
		req.Key, len(parts), ec.K, ec.M, req.PinDays)
	return nil
}
