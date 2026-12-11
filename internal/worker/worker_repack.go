// Repack 2.0 (issue #134): crash-resumable tape compaction backed by
// the catalog journal (repack_files) and the normal archive queue.
//
// Phase 1 drains live files in physical tape order into RepackCache
// under deterministic keys (repack/<barcode>/<tape_file_id>), recording
// each file in repack_files + archive_requests. Phase 2 drains those
// requests through the unified WriteTarget/WriteBatch archive pipeline
// while the source tape is reprieved. Phase 3 verifies every replacement
// placement, checks safe-to-destroy, deletes spill objects, retires the
// source tape, and optionally quick-erases + self-reuses it.
package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/notify"
	"github.com/paulreece42/tapeberg/internal/tape"
)

type RepackOptions struct {
	DryRun         bool
	NoDestroy      bool
	Resume         bool
	AllowExisting  bool
	ExcludeTapeIDs []int64
	NotifyHeadsUp  bool
	Out            io.Writer
	ConfirmResume  func(catalog.RepackJournalSummary) error
}

func repackPass(db *sql.DB, cfg config.Config, ch tape.Changer) error {
	inFlight, err := catalog.InFlightRepackTapes(db, cfg.Pool)
	if err != nil {
		return err
	}
	var cands []catalog.RepackTape
	if cfg.RepackThreshold > 0 {
		cands, err = catalog.RepackCandidates(db, cfg.Pool, cfg.RepackThreshold)
		if err != nil {
			return err
		}
	}
	if len(inFlight) == 0 && len(cands) == 0 {
		return nil
	}

	seen := make(map[int64]bool, len(inFlight)+len(cands))
	work := make([]catalog.RepackTape, 0, len(inFlight)+len(cands))
	candIDs := make([]int64, 0, len(inFlight)+len(cands))
	for _, list := range [][]catalog.RepackTape{inFlight, cands} {
		for _, t := range list {
			if !seen[t.ID] {
				seen[t.ID] = true
				work = append(work, t)
				candIDs = append(candIDs, t.ID)
			}
		}
	}

	rc := cfg.RepackCache()
	for _, src := range work {
		journal, err := catalog.ListRepackFiles(db, src.ID)
		if err != nil {
			return err
		}
		files, err := catalog.LiveTapeFiles(db, src.ID)
		if err != nil {
			return err
		}
		if len(journal) == 0 && len(files) == 0 {
			if err := catalog.MarkTapeRetired(db, src.ID); err != nil {
				return err
			}
			if err := catalog.SetTapeReprievedByID(db, src.ID, false); err != nil {
				return err
			}
			logx.Logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes), no live files; retired",
				src.Barcode, deadPct(src), src.Dead, src.Capacity)
			continue
		}
		if len(journal) > 0 {
			sum := catalog.SummarizeRepackFiles(journal)
			logx.Logf(slog.LevelInfo, "worker: repack — resuming %s (pending %d, spilled %d, moved %d, verified %d) via %s",
				src.Barcode, sum.Pending, sum.Spilled, sum.Moved, sum.Verified, rc.Describe())
		} else {
			logx.Logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes); moving %d live file(s) via %s",
				src.Barcode, deadPct(src), src.Dead, src.Capacity, len(files), rc.Describe())
		}
		err = repackTape(db, cfg, ch, src, RepackOptions{
			NoDestroy:      !cfg.RepackAutoReuse,
			Resume:         true,
			AllowExisting:  true,
			ExcludeTapeIDs: candIDs,
			NotifyHeadsUp:  cfg.ChangerMode == "manual",
		})
		if err != nil {
			logx.Logf(slog.LevelWarn, "worker: repack — %s: %v (tape left as-is; stopping the repack pass, will retry next pass)", src.Barcode, err)
			return nil
		}
	}
	return nil
}

// RepackTapeByBarcode runs the 3-phase repack workflow (or --dry-run /
// --resume) for a single tape barcode from the CLI.
func RepackTapeByBarcode(db *sql.DB, cfg config.Config, ch tape.Changer, barcode string, opts RepackOptions) error {
	if !opts.DryRun {
		unlock, err := AcquireWorkerLock(cfg)
		if err != nil {
			if errors.Is(err, errLockBusy) {
				return fmt.Errorf("another worker or repack process holds the drive lock; retry when it finishes")
			}
			return err
		}
		defer unlock()
	}
	src, err := catalog.TapeForRepack(db, barcode)
	if err != nil {
		return err
	}
	if src.Pool != cfg.Pool {
		return fmt.Errorf("tape %s is in pool %q, but this process serves pool %q (TAPEBERG_POOL)",
			src.Barcode, src.Pool, cfg.Pool)
	}
	if src.State == "lost" {
		return fmt.Errorf("tape %s is marked lost; cannot repack", src.Barcode)
	}
	if src.State == "retired" {
		journal, err := catalog.ListRepackFiles(db, src.ID)
		if err != nil {
			return err
		}
		sum := catalog.SummarizeRepackFiles(journal)
		if sum.Pending == 0 && sum.Spilled == 0 {
			if opts.DryRun {
				writeOut(opts.Out, "tape %s is already retired (%d verified file(s)); nothing to drain\n", src.Barcode, sum.Verified)
				return nil
			}
			if opts.NoDestroy {
				writeOut(opts.Out, "tape %s is already retired\n", src.Barcode)
				return nil
			}
			return destroyAndReuseTape(db, cfg, ch, src.Barcode, opts.Out)
		}
	}
	return repackTape(db, cfg, ch, src.RepackTape, opts)
}

func repackTape(db *sql.DB, cfg config.Config, ch tape.Changer, src catalog.RepackTape, opts RepackOptions) error {
	start := time.Now()
	rc := cfg.RepackCache()

	existing, err := catalog.ListRepackFiles(db, src.ID)
	if err != nil {
		return err
	}
	if len(existing) > 0 && !opts.DryRun && !opts.Resume && !opts.AllowExisting && opts.ConfirmResume != nil {
		sum := catalog.SummarizeRepackFiles(existing)
		if err := opts.ConfirmResume(sum); err != nil {
			return err
		}
	}

	var liveFiles []catalog.LiveTapeFile
	if len(existing) == 0 {
		liveFiles, err = catalog.LiveTapeFiles(db, src.ID)
		if err != nil {
			return err
		}
	}

	if len(existing) == 0 && len(liveFiles) == 0 {
		if opts.DryRun {
			writeOut(opts.Out, "tape %s (pool %s): 0 live file(s), %s dead — ready to retire/destroy\n",
				src.Barcode, cfg.Pool, catalog.HumanBytes(src.Dead))
			return nil
		}
		rep, err := catalog.CheckSafeToDestroy(db, src.Barcode)
		if err != nil {
			return err
		}
		if !rep.Safe() {
			return fmt.Errorf("cannot retire %s: %s", src.Barcode, strings.Join(rep.Blockers, "; "))
		}
		if err := catalog.MarkTapeRetired(db, src.ID); err != nil {
			return err
		}
		if err := catalog.SetTapeReprievedByID(db, src.ID, false); err != nil {
			return err
		}
		writeOut(opts.Out, "tape %s had 0 live file(s); retired\n", src.Barcode)
		if !opts.NoDestroy {
			return destroyAndReuseTape(db, cfg, ch, src.Barcode, opts.Out)
		}
		return nil
	}

	if opts.DryRun {
		return printDryRunPlan(db, cfg, rc, src, existing, liveFiles, opts)
	}

	// Before starting a fresh repack (creating journal rows, setting
	// reprieved=true, or loading/draining the source tape), confirm the
	// pool has nominal target space so we don't strand a tape in
	// mid-repack when no target tape fits (e.g. full pool).
	if len(existing) == 0 {
		plan, err := catalog.PlanRepackDryRun(db, cfg.Pool, src.ID, liveFiles, cfg.TapeFullFloorPct, opts.ExcludeTapeIDs...)
		if err != nil {
			return err
		}
		if plan.Unplaced > 0 {
			return fmt.Errorf("%w: %s", errArchiveWaiting, plan.UnplacedErr)
		}
	}

	journal, err := catalog.InitRepackJournal(db, src.ID, liveFiles)
	if err != nil {
		return err
	}

	var pending []catalog.RepackFile
	var pendingBytes, totalLiveBytes int64
	var totalLiveFiles int
	for _, rf := range journal {
		if rf.ObjectDeleted {
			continue
		}
		totalLiveFiles++
		totalLiveBytes += rf.Size
		if rf.State == "pending" {
			pending = append(pending, rf)
			pendingBytes += rf.Size
		}
	}

	if len(pending) > 0 {
		if err := rc.CheckWritable(); err != nil {
			return fmt.Errorf("repack spill store unavailable (%s): %w", rc.Describe(), err)
		}
		if total, used, ok := rc.Usage(); ok && total > 0 && cfg.BufferMaxPct > 0 {
			ceiling := total * int64(cfg.BufferMaxPct) / 100
			if used+pendingBytes > ceiling {
				return fmt.Errorf("repack buffer needs %s free to drain %s (has %s free, ceiling %d%% used)",
					catalog.HumanBytes(pendingBytes), src.Barcode, catalog.HumanBytes(total-used), cfg.BufferMaxPct)
			}
		}
	}

	if opts.NotifyHeadsUp && (len(pending) > 0 || !opts.NoDestroy) {
		msg := fmt.Sprintf("📼 tapeberg: starting repack of %s (%d live file(s), %s) via %s — verify write-protect is OFF on target tapes",
			src.Barcode, totalLiveFiles, catalog.HumanBytes(totalLiveBytes), rc.Describe())
		if !opts.NoDestroy {
			msg += " and " + src.Barcode + " (will quick-erase + self-reuse)"
		}
		notify.Logged(notify.NewFromEnv(), msg)
	}

	// Phase 1: Drain pending files sequentially into RepackCache.
	loadedBarcode := ""
	if len(pending) > 0 {
		writeOut(opts.Out, "phase 1 (drain): loading %s and spilling %d file(s) (%s) to %s\n",
			src.Barcode, len(pending), catalog.HumanBytes(pendingBytes), rc.Describe())
		if err := ch.Load(src.Barcode); err != nil {
			return fmt.Errorf("cannot load: %w", err)
		}
		loadedBarcode = src.Barcode
		if err := drainPendingToSpill(db, cfg, rc, src, pending, opts.Out); err != nil {
			tape.UnloadLogged(ch, "aborted repack drain")
			return err
		}
	} else {
		writeOut(opts.Out, "phase 1 (drain): skipped (all %d file(s) already spilled/moved)\n", totalLiveFiles)
	}
	logx.Logf(slog.LevelInfo, "worker: repack — %s drain complete: %d file(s) staged", src.Barcode, totalLiveFiles)

	// Phase 2: Re-archive spilled files through the shared tape write path.
	writeOut(opts.Out, "phase 2 (re-archive): writing spilled files onto target tape(s)\n")
	target := &tape.WriteTarget{
		Sess:   &tape.WriteSession{},
		Ch:     ch,
		Drive:  cfg.Drive,
		Loaded: loadedBarcode,
	}
	releaseTarget := func() {
		stillHoldingSource := loadedBarcode != "" && target.Loaded == loadedBarcode
		target.Release()
		if stillHoldingSource {
			tape.UnloadLogged(ch, "repack cleanup")
		}
	}
	defer releaseTarget()
	if err := drainSpilledToTapes(db, cfg, src, target, opts.ExcludeTapeIDs...); err != nil {
		return err
	}
	if err := target.Sess.Close(); err != nil {
		return err
	}

	// Phase 3: Verify placements, check safe-to-destroy, delete spill objects, retire, optionally reuse.
	writeOut(opts.Out, "phase 3 (verify + cleanup): verifying placements for %s\n", src.Barcode)
	verified, spillLocators, err := catalog.VerifyRepackPlacements(db, src.ID)
	if err != nil {
		return fmt.Errorf("verify placements: %w", err)
	}
	rep, err := catalog.CheckSafeToDestroy(db, src.Barcode)
	if err != nil {
		return err
	}
	if !rep.Safe() {
		return fmt.Errorf("safe-to-destroy check failed for %s: %s", src.Barcode, strings.Join(rep.Blockers, "; "))
	}
	if err := deleteSpillLocators(cfg, spillLocators); err != nil {
		return err
	}
	if err := catalog.ClearRepackSpillLocators(db, src.ID); err != nil {
		return err
	}
	if err := catalog.MarkTapeRetired(db, src.ID); err != nil {
		return err
	}
	if err := catalog.SetTapeReprievedByID(db, src.ID, false); err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: repack — %s retired: %d file(s), %s rewritten in %s, %s reclaimed (erase + 'tapeberg tape reuse %s' to reuse)",
		src.Barcode, verified, catalog.HumanBytes(totalLiveBytes), time.Since(start).Round(time.Second), catalog.HumanBytes(src.Dead), src.Barcode)
	writeOut(opts.Out, "verified %d file(s) on new tape(s), spill cleaned, %s retired\n", verified, src.Barcode)

	if opts.NoDestroy {
		return nil
	}
	releaseTarget()
	return destroyAndReuseTape(db, cfg, ch, src.Barcode, opts.Out)
}

func destroyAndReuseTape(db *sql.DB, cfg config.Config, ch tape.Changer, barcode string, out io.Writer) error {
	rep, err := catalog.CheckSafeToDestroy(db, barcode)
	if err != nil {
		return err
	}
	if !rep.Safe() {
		return fmt.Errorf("refusing to destroy %s: %s", barcode, strings.Join(rep.Blockers, "; "))
	}
	writeOut(out, "quick-erasing and self-reusing %s\n", barcode)
	if err := ch.Load(barcode); err != nil {
		return fmt.Errorf("load %s for quick-erase: %w", barcode, err)
	}
	if err := tape.QuickErase(cfg.Drive, barcode); err != nil {
		tape.UnloadLogged(ch, "aborted quick-erase")
		return err
	}
	if err := ch.Unload(); err != nil {
		return err
	}
	dropped, err := catalog.ReuseTape(db, barcode)
	if err != nil {
		return err
	}
	logx.Logf(slog.LevelInfo, "worker: repack — %s quick-erased and self-reused (%d dead placement row(s) dropped)", barcode, dropped)
	writeOut(out, "tape %s quick-erased and active again (%d dead placement row(s) dropped)\n", barcode, dropped)
	return nil
}

func drainPendingToSpill(db *sql.DB, cfg config.Config, rc cache.Cache, src catalog.RepackTape, pending []catalog.RepackFile, out io.Writer) error {
	cur := int64(0)
	every := progressEvery(len(pending))
	var doneBytes int64
	for i, rf := range pending {
		f := catalog.LiveTapeFile{
			TapeFileID:   rf.TapeFileID,
			ObjectID:     rf.ObjectID,
			PartNumber:   rf.PartNumber,
			PhysicalFile: rf.PhysicalFile,
			Size:         rf.Size,
			Sha256:       rf.Sha256,
			ShardNumber:  rf.ShardNumber,
		}
		loc, err := spillOneFile(cfg, rc, src, f, &cur)
		if err != nil {
			return err
		}
		if err := catalog.MarkRepackSpilled(db, rf.ID, loc); err != nil {
			return err
		}
		doneBytes += rf.Size
		logx.Logf(slog.LevelDebug, "worker: repack — %s drain %d/%d: staged file %d (%s)",
			src.Barcode, i+1, len(pending), rf.PhysicalFile, catalog.HumanBytes(rf.Size))
		if every > 0 && (i+1)%every == 0 {
			logx.Logf(slog.LevelInfo, "worker: repack — %s drain %d/%d file(s), %s staged",
				src.Barcode, i+1, len(pending), catalog.HumanBytes(doneBytes))
			writeOut(out, "  drain %d/%d (%s)\n", i+1, len(pending), catalog.HumanBytes(doneBytes))
		}
	}
	return nil
}

func spillOneFile(cfg config.Config, rc cache.Cache, src catalog.RepackTape, f catalog.LiveTapeFile, cur *int64) (string, error) {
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
	key := fmt.Sprintf("repack/%s/%d", src.Barcode, f.TapeFileID)
	go func() {
		co, err := rc.PutKey(ctx, key, pr)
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
			_ = cache.DeleteLogged(ctx, rc, put.co.Locator, "aborted repack spill")
		}
		return "", fmt.Errorf("file %d: %w", f.PhysicalFile, rerr)
	}
	if f.Sha256 != "" && sha != f.Sha256 {
		_ = cache.DeleteLogged(ctx, rc, put.co.Locator, "repack tape checksum mismatch")
		return "", fmt.Errorf("file %d checksum mismatch: got %s, expected %s (tape SUSPECT)",
			f.PhysicalFile, sha, f.Sha256)
	}
	if put.co.SHA256 != sha {
		_ = cache.DeleteLogged(ctx, rc, put.co.Locator, "repack spill checksum mismatch")
		return "", fmt.Errorf("file %d: buffer staged bytes hash %s, tape read hash %s",
			f.PhysicalFile, put.co.SHA256, sha)
	}
	return put.co.Locator, nil
}

func drainSpilledToTapes(db *sql.DB, cfg config.Config, src catalog.RepackTape, target *tape.WriteTarget, exclude ...int64) error {
	journal, err := catalog.ListRepackFiles(db, src.ID)
	if err != nil {
		return err
	}
	var spilled []catalog.RepackFile
	for _, rf := range journal {
		if !rf.ObjectDeleted && rf.State == "spilled" {
			spilled = append(spilled, rf)
		}
	}
	if len(spilled) == 0 {
		return nil
	}
	batch := newArchiveBatch(db, cfg, target.Sess)
	defer batch.Abort()
	every := progressEvery(len(spilled))
	var written int64
	for i, rf := range spilled {
		rfCopy := rf
		req := catalog.ArchiveReq{
			ObjectID:   rf.ObjectID,
			Key:        rf.ObjectKey,
			Size:       rf.Size,
			DiskPath:   rf.SpillLocator,
			PartNumber: int(rf.PartNumber),
		}
		spec := tapeWriteSpec{
			req:            req,
			label:          fmt.Sprintf("repack %s (%s)", src.Barcode, archiveLogLabel(&req)),
			expectedSHA256: rf.Sha256,
			missingFatal:   true,
			pickTape: func(excl []int64) (*catalog.Tape, error) {
				fullExcl := append([]int64{src.ID}, excl...)
				if rfCopy.ShardNumber >= 0 {
					return catalog.PickShardTarget(db, cfg.Pool, rfCopy.Size, fullExcl, rfCopy.ObjectID, rfCopy.PartNumber)
				}
				return catalog.PickTape(db, cfg.Pool, rfCopy.Size, cfg.TapeFullFloorPct, fullExcl...)
			},
			finalize: func(tp *catalog.Tape, physical int64) error {
				aid, deleted, err := catalog.FinalizeRepackFile(db, rfCopy, tp.ID, physical)
				if err != nil {
					return err
				}
				if deleted {
					logx.Logf(slog.LevelWarn, "worker: repack %s deleted mid-write — skipping placement transfer", archiveLogLabel(&req))
					return nil
				}
				logx.Logf(slog.LevelInfo, "worker: repack — %s moved to %s (archive_id %d, physical %d)",
					archiveLogLabel(&req), tp.Barcode, aid, physical)
				return nil
			},
			abort: func() error { return nil }, // stays 'spilled' until post-barrier commit
		}
		if err := executeTapeWrite(db, cfg, target, batch, spec, exclude...); err != nil {
			if ferr := batch.Flush(); ferr != nil {
				logx.Logf(slog.LevelWarn, "worker: repack — %s: salvage flush FAILED: %v", src.Barcode, ferr)
			}
			return err
		}
		written += rf.Size
		logx.Logf(slog.LevelDebug, "worker: repack — %s write-out %d/%d: wrote file %d (%s)",
			src.Barcode, i+1, len(spilled), rf.PhysicalFile, catalog.HumanBytes(rf.Size))
		if every > 0 && (i+1)%every == 0 {
			logx.Logf(slog.LevelInfo, "worker: repack — %s write-out %d/%d file(s), %s written",
				src.Barcode, i+1, len(spilled), catalog.HumanBytes(written))
		}
		if batch.Due(cfg) {
			if err := batch.Flush(); err != nil {
				return err
			}
		}
	}
	return batch.Flush()
}

func deleteSpillLocators(cfg config.Config, locators []string) error {
	ctx := context.Background()
	var failed []string
	for _, loc := range locators {
		if loc == "" {
			continue
		}
		if err := cfg.CacheForLocator(loc).Delete(ctx, loc); err != nil {
			logx.Logf(slog.LevelWarn, "worker: repack — spill delete %s FAILED: %v", loc, err)
			failed = append(failed, loc)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("%d spill object(s) could not be deleted (first: %s)", len(failed), failed[0])
	}
	return nil
}

func printDryRunPlan(db *sql.DB, cfg config.Config, rc cache.Cache, src catalog.RepackTape, existing []catalog.RepackFile, liveFiles []catalog.LiveTapeFile, opts RepackOptions) error {
	var planFiles []catalog.LiveTapeFile
	var liveBytes int64
	if len(existing) > 0 {
		sum := catalog.SummarizeRepackFiles(existing)
		writeOut(opts.Out, "repack dry-run for %s (pool %s, spill %s):\n", src.Barcode, cfg.Pool, rc.Describe())
		writeOut(opts.Out, "  in-flight journal: %d live file(s) (%s): %d pending, %d spilled, %d moved, %d verified\n",
			sum.Total, catalog.HumanBytes(sum.TotalBytes), sum.Pending, sum.Spilled, sum.Moved, sum.Verified)
		for _, rf := range existing {
			if rf.ObjectDeleted || rf.State == "moved" || rf.State == "verified" {
				continue
			}
			planFiles = append(planFiles, catalog.LiveTapeFile{
				TapeFileID:   rf.TapeFileID,
				ObjectID:     rf.ObjectID,
				PartNumber:   rf.PartNumber,
				PhysicalFile: rf.PhysicalFile,
				Size:         rf.Size,
				Sha256:       rf.Sha256,
				ShardNumber:  rf.ShardNumber,
			})
			liveBytes += rf.Size
		}
	} else {
		for _, f := range liveFiles {
			liveBytes += f.Size
		}
		planFiles = liveFiles
		writeOut(opts.Out, "repack dry-run for %s (pool %s, spill %s):\n", src.Barcode, cfg.Pool, rc.Describe())
		writeOut(opts.Out, "  %d live file(s) (%s), %s dead\n", len(liveFiles), catalog.HumanBytes(liveBytes), catalog.HumanBytes(src.Dead))
	}
	if len(planFiles) == 0 {
		writeOut(opts.Out, "  remaining files to place: 0 (ready for verify/cleanup)\n")
		return nil
	}
	plan, err := catalog.PlanRepackDryRun(db, cfg.Pool, src.ID, planFiles, cfg.TapeFullFloorPct, opts.ExcludeTapeIDs...)
	if err != nil {
		return err
	}
	writeOut(opts.Out, "  remaining to place: %d file(s) (%s)\n", len(planFiles), catalog.HumanBytes(liveBytes))
	for _, t := range plan.Targets {
		writeOut(opts.Out, "  -> target %s: %d file(s) (%s)\n", t.Barcode, t.Files, catalog.HumanBytes(t.Bytes))
	}
	if plan.Unplaced > 0 {
		writeOut(opts.Out, "  WARNING: %d file(s) cannot fit (%s)\n", plan.Unplaced, plan.UnplacedErr)
	}
	return nil
}

func writeOut(w io.Writer, format string, args ...any) {
	if w != nil {
		fmt.Fprintf(w, format, args...)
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
