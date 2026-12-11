// The worker drains the catalog queues against real tape.
//
// Designed to run as a one-shot from cron (see deploy/tapeberg-worker.cron):
// a single flock-guarded `tapeberg worker` pass processes archive requests,
// then retrieve requests, then repack, upload sweep, and pin-expiry sweep.
package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/notify"
	"github.com/paulreece42/tapeberg/internal/tape"
)

// errArchiveWaiting ends an archive pass when the pool has no tape that
// fits: the request stays pending for media to be added (issue #40).
var errArchiveWaiting = errors.New("archives waiting for media")

var errLockBusy = errors.New("worker lock held by another process")

// AcquireWorkerLock takes the exclusive per-workspace lock shared by
// `tapeberg worker` and `tapeberg tape repack` so two processes never
// interleave tape operations or race queue claims.
func AcquireWorkerLock(cfg config.Config) (func(), error) {
	workspace := cfg.Cache().Workspace()
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		return nil, fmt.Errorf("cannot create workspace %s: %w", workspace, err)
	}
	lf, err := os.OpenFile(filepath.Join(workspace, ".worker.lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("cannot open lock file in %s: %w", workspace, err)
	}
	if err := syscall.Flock(int(lf.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lf.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errLockBusy
		}
		return nil, fmt.Errorf("cannot lock %s: %w", workspace, err)
	}
	return func() {
		if err := lf.Close(); err != nil {
			logx.Logf(slog.LevelDebug, "worker: lock file close failed: %v", err)
		}
	}, nil
}

func Run(cfg config.Config) error {
	// Single instance per buffer/rig: concurrent workers interleave mt
	// ops on one drive and race archive claims.
	unlock, err := AcquireWorkerLock(cfg)
	if err != nil {
		if errors.Is(err, errLockBusy) {
			logx.Logf(slog.LevelInfo, "worker: another instance holds the lock; skipping this pass")
			return nil
		}
		logx.Logf(slog.LevelError, "worker: %v", err)
		return err
	}
	defer unlock()
	logx.Logf(slog.LevelDebug, "worker: pass start (pool %s, cache %s)", cfg.Pool, cfg.Cache().Describe())
	db, err := catalog.Open(cfg.DBURL)
	if err != nil {
		logx.Logf(slog.LevelError, "worker: open catalog FAILED: %v", err)
		return err
	}
	defer db.Close()

	// Crash recovery (issue #33): reap stale in-flight jobs.
	reap := func(table, inFlightState string) int64 {
		q := fmt.Sprintf(
			`UPDATE %s SET state='pending', assigned_at=NULL, updated_at=now()
			  WHERE state='%s' AND COALESCE(assigned_at, updated_at) < now() - interval '%d minutes'`,
			table, inFlightState, cfg.StaleJobMinutes)
		res, err := db.Exec(q)
		if err != nil {
			logx.Logf(slog.LevelError, "worker: stale-job reap FAILED (%s): %v — is migration 0012 applied?", table, err)
			return -1
		}
		n, err := res.RowsAffected()
		if err != nil {
			logx.Logf(slog.LevelWarn, "worker: stale-job reap (%s) row count unavailable: %v", table, err)
			return 0
		}
		return n
	}
	arn, rrn := reap("archive_requests", "assigned"), reap("retrieve_requests", "restoring")
	if arn > 0 || rrn > 0 {
		logx.Logf(slog.LevelInfo, "worker: recovered %d stale archive + %d stale restore job(s) from a dead worker", arn, rrn)
		notify.Logged(notify.NewFromEnv(), fmt.Sprintf("📼 tapeberg: reaped %d stale in-flight job(s) — previous worker died? (archive %d, restore %d)", arn+rrn, arn, rrn))
	}
	ch, err := tape.NewChanger(cfg)
	if err != nil {
		logx.Logf(slog.LevelError, "worker: changer setup FAILED: %v", err)
		return err
	}
	for _, pass := range []struct {
		name string
		fn   func() error
	}{
		{"archive", func() error { return drainArchives(db, cfg, ch) }},
		{"restore", func() error { return drainRestores(db, cfg, ch) }},
		{"repack", func() error { return repackPass(db, cfg, ch) }},
		{"upload sweep", func() error { return uploadSweep(db, cfg) }},
		{"expiry sweep", func() error { return expirySweep(db, cfg, cfg.Pool) }},
	} {
		if err := pass.fn(); err != nil {
			logx.Logf(slog.LevelError, "worker: %s pass FAILED: %v", pass.name, err)
			return err
		}
	}
	logx.Logf(slog.LevelDebug, "worker: pass complete (pool %s)", cfg.Pool)
	return nil
}

func uploadSweep(db *sql.DB, cfg config.Config) error {
	if cfg.UploadTTLDays <= 0 {
		return nil
	}
	ids, err := catalog.AbandonedUploads(db, cfg.UploadTTLDays, cfg.Pool)
	if err != nil || len(ids) == 0 {
		return err
	}
	for _, id := range ids {
		key, kerr := catalog.ObjectKeyByID(db, id)
		if kerr != nil {
			logx.Logf(slog.LevelWarn, "worker: abandoned upload %d: key lookup failed: %v", id, kerr)
		}
		paths, err := catalog.SoftDeleteObject(db, id)
		if err != nil {
			return err
		}
		for _, p := range paths {
			_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(p), p, "abandoned multipart upload")
		}
		logx.Logf(slog.LevelWarn, "worker: abandoned multipart upload %q expired after %d day(s) — tombstoned", key, cfg.UploadTTLDays)
	}
	return nil
}

func drainArchives(db *sql.DB, cfg config.Config, ch tape.Changer) error {
	target := &tape.WriteTarget{Sess: &tape.WriteSession{}, Ch: ch, Drive: cfg.Drive}
	defer target.Release()
	batch := newArchiveBatch(db, cfg, target.Sess)
	defer batch.Abort()
	announced := false
	for {
		reqs, err := catalog.PendingArchives(db, cfg.Pool)
		if err != nil {
			return err
		}
		if len(reqs) == 0 {
			if !announced {
				logx.Logf(slog.LevelDebug, "worker: archive queue empty")
			}
			return batch.Flush()
		}
		if !announced {
			logx.Logf(slog.LevelInfo, "worker: archive queue: %d request(s) pending in pool %s", len(reqs), cfg.Pool)
			announced = true
		}
		if err := archiveOne(db, cfg, ch, &reqs[0], target, batch); err != nil {
			if errors.Is(err, errArchiveWaiting) {
				if ferr := batch.Flush(); ferr != nil {
					return ferr
				}
				logx.Logf(slog.LevelWarn, "worker: pool %s: waiting (%v) — %d archive request(s) remain pending", cfg.Pool, err, len(reqs))
				notify.Logged(notify.NewFromEnv(), fmt.Sprintf("📼 tapeberg: pool %s waiting (%v) — %d archive request(s) pending", cfg.Pool, err, len(reqs)))
				return nil
			}
			return err
		}
		if batch.Due(cfg) {
			if err := batch.Flush(); err != nil {
				return err
			}
		}
	}
}

func drainRestores(db *sql.DB, cfg config.Config, ch tape.Changer) error {
	announced := false
	for {
		reqs, err := catalog.PendingRetrieves(db, cfg.Pool)
		if err != nil {
			return err
		}
		if len(reqs) == 0 {
			if !announced {
				logx.Logf(slog.LevelDebug, "worker: restore queue empty")
			}
			return nil
		}
		if !announced {
			logx.Logf(slog.LevelInfo, "worker: restore queue: %d request(s) pending in pool %s", len(reqs), cfg.Pool)
			announced = true
		}
		req := &reqs[0]
		pp, err := catalog.PlacementPool(db, req.ObjectID)
		if err != nil {
			if !errors.Is(err, catalog.ErrSpansPools) {
				return err
			}
			if ferr := catalog.FailRetrieve(db, req.ID, err.Error(), cfg.Billing); ferr != nil {
				return ferr
			}
			continue
		}
		if pp != "" && pp != cfg.Pool {
			if err := catalog.SetRetrievePool(db, req.ID, pp); err != nil {
				return err
			}
			logx.Logf(slog.LevelInfo, "worker: restore of %s re-routed %s -> %s (its tapes are in pool %s)", req.Key, cfg.Pool, pp, pp)
			continue
		}
		if err := restoreOne(db, cfg, ch, req); err != nil {
			return err
		}
	}
}

func publishLocalCacheFile(ctx context.Context, cfg config.Config, hint, path string) (string, error) {
	c := cfg.RestoreCache()
	if c.Kind() == "file" {
		return path, nil
	}
	st, err := cache.PutFile(ctx, c, hint, path)
	if err != nil {
		return "", err
	}
	_ = logx.RemoveScratchLogged(path, "S3 cache upload")
	return st.Locator, nil
}

func restoreTapeToCache(ctx context.Context, cfg config.Config, hint, name, dev, bc string, physical int64) (locator, sha string, err error) {
	c := cfg.RestoreCache()
	if err := os.MkdirAll(c.Workspace(), 0o755); err != nil {
		return "", "", err
	}
	if c.Kind() == "file" {
		dst := filepath.Join(c.Workspace(), name)
		sha, err := tape.ReadFile(dev, bc, physical, dst)
		if err != nil {
			_ = logx.RemoveScratchLogged(dst, "failed restore")
			return "", "", err
		}
		return dst, sha, nil
	}
	tmp, err := os.CreateTemp(c.Workspace(), name+"-*")
	if err != nil {
		return "", "", err
	}
	tmpPath := tmp.Name()
	logx.CloseLogged(tmp, "restore scratch file")
	sha, err = tape.ReadFile(dev, bc, physical, tmpPath)
	if err != nil {
		_ = logx.RemoveScratchLogged(tmpPath, "failed restore")
		return "", "", err
	}
	st, perr := cache.PutFile(ctx, c, hint, tmpPath)
	_ = logx.RemoveScratchLogged(tmpPath, "S3 cache restore upload")
	if perr != nil {
		return "", "", perr
	}
	return st.Locator, st.SHA256, nil
}

func expirySweep(db *sql.DB, cfg config.Config, pool string) error {
	rows, err := catalog.ExpiredRestores(db, pool)
	if err != nil {
		return err
	}
	for _, e := range rows {
		if e.DiskPath != "" {
			if err := cfg.CacheForLocator(e.DiskPath).Delete(context.Background(), e.DiskPath); err != nil {
				return err
			}
		}
		paths, err := catalog.ClearPartDiskPaths(db, e.ObjectID)
		if err != nil {
			return err
		}
		for _, p := range paths {
			if err := cfg.CacheForLocator(p).Delete(context.Background(), p); err != nil {
				return err
			}
		}
		if err := catalog.ObjectToGlacier(db, e.ObjectID); err != nil {
			return err
		}
		if err := catalog.MarkRetrieveExpired(db, e.ReqID); err != nil {
			return err
		}
		if len(paths) > 0 {
			logx.Logf(slog.LevelWarn, "worker: pin expired — %s (%d parts) unpinned back to GLACIER", filepath.Base(paths[0]), len(paths))
		} else {
			logx.Logf(slog.LevelWarn, "worker: pin expired — %s unpinned back to GLACIER", e.DiskPath)
		}
	}
	return nil
}

func restorePath(cfg config.Config, objectID int64) string {
	return filepath.Join(cfg.RestoreCache().Workspace(), fmt.Sprintf("restore-%d", objectID))
}
