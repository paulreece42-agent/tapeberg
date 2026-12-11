// Repack: rewrite tapes whose dead (deleted-object) share meets the
// threshold onto fresher media, staging each source tape through the
// repack buffer, never freeing a suspect tape.
package worker

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

func repackPass(db *sql.DB, cfg config.Config, ch tape.Changer) error {
	if cfg.RepackThreshold <= 0 {
		return nil
	}
	cands, err := catalog.RepackCandidates(db, cfg.Pool, cfg.RepackThreshold)
	if err != nil {
		return err
	}
	rc := cfg.RepackCache()
	candIDs := make([]int64, 0, len(cands))
	for _, c := range cands {
		candIDs = append(candIDs, c.ID)
	}
	for _, src := range cands {
		files, err := catalog.LiveTapeFiles(db, src.ID)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			if err := catalog.MarkTapeRetired(db, src.ID); err != nil {
				return err
			}
			logx.Logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes), no live files; retired",
				src.Barcode, deadPct(src), src.Dead, src.Capacity)
			continue
		}
		logx.Logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes); moving %d live file(s) via %s",
			src.Barcode, deadPct(src), src.Dead, src.Capacity, len(files), rc.Describe())
		if err := repackTape(db, cfg, ch, rc, src, files, candIDs); err != nil {
			logx.Logf(slog.LevelWarn, "worker: repack — %s: %v (tape left as-is; stopping the repack pass, will retry next pass)", src.Barcode, err)
			return nil
		}
	}
	return nil
}

type stagedRepackFile struct {
	file    catalog.LiveTapeFile
	locator string
	sha     string
}

func repackTape(db *sql.DB, cfg config.Config, ch tape.Changer, rc cache.Cache, src catalog.RepackTape, files []catalog.LiveTapeFile, candIDs []int64) error {
	start := time.Now()
	var live int64
	for _, f := range files {
		live += f.Size
	}
	if total, used, ok := rc.Usage(); ok && total > 0 && cfg.BufferMaxPct > 0 {
		ceiling := total * int64(cfg.BufferMaxPct) / 100
		if used+live > ceiling {
			return fmt.Errorf("repack buffer needs %s free to drain %s (has %s free, ceiling %d%% used)",
				catalog.HumanBytes(live), src.Barcode, catalog.HumanBytes(total-used), cfg.BufferMaxPct)
		}
	}
	if err := ch.Load(src.Barcode); err != nil {
		return fmt.Errorf("cannot load: %w", err)
	}
	staged, derr := drainTapeToBuffer(cfg, rc, src, files)
	if derr != nil {
		tape.UnloadLogged(ch, "aborted repack drain")
		deleteStaged(rc, staged, src.Barcode)
		return derr
	}
	if werr := writeStagedToTapes(db, cfg, ch, rc, src, staged, candIDs); werr != nil {
		deleteStaged(rc, staged, src.Barcode)
		tape.UnloadLogged(ch, "aborted repack write-out")
		return werr
	}
	if err := catalog.MarkTapeRetired(db, src.ID); err != nil {
		return err
	}
	if err := ch.Unload(); err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: repack — %s retired: %d file(s), %s rewritten in %s, %s reclaimed (erase + 'tapeberg tape reuse %s' to reuse)",
		src.Barcode, len(staged), catalog.HumanBytes(live), time.Since(start).Round(time.Second), catalog.HumanBytes(src.Dead), src.Barcode)
	return nil
}

func drainTapeToBuffer(cfg config.Config, rc cache.Cache, src catalog.RepackTape, files []catalog.LiveTapeFile) ([]stagedRepackFile, error) {
	staged := make([]stagedRepackFile, 0, len(files))
	cur := int64(0)
	every := progressEvery(len(files))
	for i, f := range files {
		loc, sha, err := stageOneFile(cfg, rc, src, f, &cur)
		if err != nil {
			return staged, err
		}
		staged = append(staged, stagedRepackFile{file: f, locator: loc, sha: sha})
		logx.Logf(slog.LevelDebug, "worker: repack — %s drain %d/%d: staged file %d (%s)",
			src.Barcode, i+1, len(files), f.PhysicalFile, catalog.HumanBytes(f.Size))
		if every > 0 && (i+1)%every == 0 {
			var done int64
			for _, s := range staged {
				done += s.file.Size
			}
			logx.Logf(slog.LevelInfo, "worker: repack — %s drain %d/%d file(s), %s staged",
				src.Barcode, i+1, len(files), catalog.HumanBytes(done))
		}
	}
	logx.Logf(slog.LevelInfo, "worker: repack — %s drain complete: %d file(s) staged", src.Barcode, len(staged))
	return staged, nil
}

func stageOneFile(cfg config.Config, rc cache.Cache, src catalog.RepackTape, f catalog.LiveTapeFile, cur *int64) (string, string, error) {
	ctx := context.Background()
	pr, pw := io.Pipe()
	const (
		tapeFailedFirst   = 1
		bufferFailedFirst = 2
	)
	var firstFailure atomic.Int32
	type putResult struct {
		co  cache.Object
		err error
	}
	res := make(chan putResult, 1)
	go func() {
		co, err := rc.Put(ctx, fmt.Sprintf("repack-%s-%d-", src.Barcode, f.TapeFileID), pr)
		if err != nil {
			firstFailure.CompareAndSwap(0, bufferFailedFirst)
			pw.CloseWithError(fmt.Errorf("buffer write: %w", err))
		}
		res <- putResult{co, err}
	}()
	sha, newCur, rerr := tape.ReadFileTo(cfg.Drive, src.Barcode, f.PhysicalFile, *cur, pw)
	*cur = newCur
	if rerr == nil {
		rerr = pw.Close()
	} else {
		firstFailure.CompareAndSwap(0, tapeFailedFirst)
		pw.CloseWithError(rerr)
	}
	put := <-res
	if rerr == nil {
		rerr = put.err
	} else if firstFailure.Load() == bufferFailedFirst && put.err != nil {
		rerr = put.err
	}
	if rerr != nil {
		if put.co.Locator != "" {
			rc.Delete(ctx, put.co.Locator)
		}
		return "", "", fmt.Errorf("file %d: %w", f.PhysicalFile, rerr)
	}
	if f.Sha256 != "" && sha != f.Sha256 {
		rc.Delete(ctx, put.co.Locator)
		return "", "", fmt.Errorf("file %d checksum mismatch: got %s, expected %s (tape SUSPECT)",
			f.PhysicalFile, sha, f.Sha256)
	}
	if put.co.SHA256 != sha {
		rc.Delete(ctx, put.co.Locator)
		return "", "", fmt.Errorf("file %d: buffer staged bytes hash %s, tape read hash %s",
			f.PhysicalFile, put.co.SHA256, sha)
	}
	return put.co.Locator, sha, nil
}

type repackPlacement struct {
	f        catalog.LiveTapeFile
	tape     *catalog.Tape
	locator  string
	physical int64
}

func newRepackBatch(db *sql.DB, rc cache.Cache, sess *tape.WriteSession) *tape.WriteBatch[repackPlacement] {
	var b *tape.WriteBatch[repackPlacement]
	b = &tape.WriteBatch[repackPlacement]{
		SizeOf: func(p repackPlacement) int64 { return p.f.Size },
		FlushFn: func() error {
			dirty := sess.Dirty()
			if err := sess.Flush(); err != nil {
				return err
			}
			if dirty {
				logx.Logf(slog.LevelInfo, "worker: %s: flushed %d repack file(s) (%d bytes)", sess.Barcode(), len(b.Pending), b.Bytes)
			}
			return nil
		},
		FinalizeFn: func(p repackPlacement) error {
			archiveID, err := catalog.NextArchiveID(db, p.tape.ID)
			if err != nil {
				return err
			}
			if err := catalog.MoveTapeFile(db, p.f.TapeFileID, p.tape.ID, p.f.ObjectID, p.f.PartNumber, p.f.ShardNumber, archiveID, p.physical, p.f.Size); err != nil {
				return err
			}
			if err := catalog.AddTapeWritten(db, p.tape.ID, p.f.Size); err != nil {
				return err
			}
			if err := rc.Delete(context.Background(), p.locator); err != nil {
				logx.Logf(slog.LevelWarn, "worker: repack — buffer delete %s FAILED: %v", p.locator, err)
			}
			return nil
		},
	}
	return b
}

func writeStagedToTapes(db *sql.DB, cfg config.Config, ch tape.Changer, rc cache.Cache, src catalog.RepackTape, staged []stagedRepackFile, candIDs []int64) error {
	target := &tape.WriteTarget{
		Sess:   &tape.WriteSession{},
		Ch:     ch,
		Drive:  cfg.Drive,
		Loaded: src.Barcode, // the drive holds the source after the drain
	}
	defer target.Sess.Close()
	batch := newRepackBatch(db, rc, target.Sess)
	every := progressEvery(len(staged))
	written := int64(0)
	for i, sf := range staged {
		f := sf.file
		tp, physical, err := repackWriteOne(db, cfg, rc, src.ID, src.Barcode, &f, sf, candIDs, target, batch)
		if err != nil {
			if ferr := batch.Flush(); ferr != nil {
				logx.Logf(slog.LevelWarn, "worker: repack — %s: salvage flush FAILED: %v", src.Barcode, ferr)
			}
			target.Sess.Close()
			return err
		}
		batch.Add(repackPlacement{f: f, tape: tp, locator: sf.locator, physical: physical})
		written += f.Size
		logx.Logf(slog.LevelDebug, "worker: repack — %s write-out %d/%d: wrote file %d (%s)",
			src.Barcode, i+1, len(staged), f.PhysicalFile, catalog.HumanBytes(f.Size))
		if every > 0 && (i+1)%every == 0 {
			logx.Logf(slog.LevelInfo, "worker: repack — %s write-out %d/%d file(s), %s written",
				src.Barcode, i+1, len(staged), catalog.HumanBytes(written))
		}
		if batch.Due(cfg) {
			if err := batch.Flush(); err != nil {
				target.Sess.Close()
				return err
			}
		}
	}
	if err := batch.Flush(); err != nil {
		target.Sess.Close()
		return err
	}
	return target.Sess.Close()
}

func repackWriteOne(db *sql.DB, cfg config.Config, rc cache.Cache, srcTape int64, srcBarcode string, f *catalog.LiveTapeFile, sf stagedRepackFile, candIDs []int64, target *tape.WriteTarget, batch *tape.WriteBatch[repackPlacement]) (*catalog.Tape, int64, error) {
	exclude := append([]int64{srcTape}, candIDs...)
	for try := 0; try < 8; try++ {
		var tp *catalog.Tape
		var err error
		if f.ShardNumber >= 0 {
			tp, err = catalog.PickShardTarget(db, cfg.Pool, f.Size, exclude, f.ObjectID, f.PartNumber)
		} else {
			tp, err = catalog.PickTape(db, cfg.Pool, f.Size, cfg.TapeFullFloorPct, exclude...)
		}
		if err != nil {
			return nil, 0, err
		}
		if err := target.MountForWrite(tp.Barcode, "", batch.Flush); err != nil {
			return nil, 0, err
		}
		logx.Logf(slog.LevelInfo, "worker: repack — %s file %d → tape %s", srcBarcode, f.PhysicalFile, tp.Barcode)
		r, err := rc.Get(context.Background(), sf.locator)
		if err != nil {
			return nil, 0, err
		}
		h := sha256.New()
		physical, werr := target.Sess.Write(io.TeeReader(r, h))
		r.Close()
		if werr == tape.ErrTapeFull {
			if ferr := batch.Flush(); ferr != nil {
				return nil, 0, ferr
			}
			target.Sess.Close()
			if err := catalog.MarkTapeFull(db, tp.ID); err != nil {
				return nil, 0, err
			}
			continue
		}
		if werr != nil {
			return nil, 0, werr
		}
		if got := hex.EncodeToString(h.Sum(nil)); got != sf.sha {
			return nil, 0, fmt.Errorf("file %d: staged bytes hash %s but %s got %s — buffer copy decayed",
				f.PhysicalFile, sf.sha, tp.Barcode, got)
		}
		return tp, physical, nil
	}
	return nil, 0, fmt.Errorf("ran out of target tapes")
}

func deleteStaged(rc cache.Cache, staged []stagedRepackFile, barcode string) {
	if len(staged) == 0 {
		return
	}
	var (
		wg       sync.WaitGroup
		failures atomic.Int32
	)
	for _, sf := range staged {
		wg.Add(1)
		go func(loc string) {
			defer wg.Done()
			if err := rc.Delete(context.Background(), loc); err != nil {
				failures.Add(1)
				logx.Logf(slog.LevelWarn, "worker: repack — buffer delete %s FAILED: %v", loc, err)
			}
		}(sf.locator)
	}
	wg.Wait()
	if n := failures.Load(); n > 0 {
		logx.Logf(slog.LevelWarn, "worker: repack — %s: %d staged buffer entries could not be deleted", barcode, n)
	}
}

func deadPct(t catalog.RepackTape) int64 {
	if t.Capacity <= 0 {
		return 0
	}
	return t.Dead * 100 / t.Capacity
}

func progressEvery(n int) int {
	switch {
	case n <= 8:
		return 0
	case n/10 < 8:
		return n / 10
	default:
		return 8
	}
}
