// Repack: rewrite tapes whose dead (deleted-object) share meets the
// threshold onto fresher media, staging each source tape through the
// repack buffer, never freeing a suspect tape.

package main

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
)

// repackPass rewrites tapes whose dead (deleted-object) share meets
// TAPEBERG_REPACK_THRESHOLD (default 50%). Each candidate tape is
// staged through the repack buffer (TAPEBERG_REPACK_CACHE /
// REPACK_BUFFER / REPACK_CACHE_S3_*, defaulting to the generic cache —
// issue #126) in three phases:
//
//  1. drain: the source tape is loaded ONCE and every live file is
//     read sequentially in tape-file order (physical layout order, so
//     the head never seeks back), sha-verified against the catalog,
//     and streamed straight into the buffer — tombstoned objects are
//     never read, their bytes are simply reclaimed;
//  2. write-out: the staged files stream from the buffer onto target
//     tapes (existing target selection; one load per target tape) and
//     their placement rows move;
//  3. release: only when every live file is confirmed off the source
//     (catalog committed) is the emptied source retired — erase +
//     'tapeberg tape reuse' then quick-formats the media.
//
// The source tape stays the copy of record until phase 3, so a crash
// in phases 1–2 is safe: the next pass re-drains the source and the
// stale buffer entries are overwritten or deleted. Any read/verify/
// write failure aborts that tape's repack, deletes its staged entries,
// and leaves the source untouched — a suspect tape is never freed.
func repackPass(db *sql.DB, cfg Config, ch Changer) error {
	if cfg.RepackThreshold <= 0 {
		return nil
	}
	cands, err := repackCandidates(db, cfg.Pool, cfg.RepackThreshold)
	if err != nil {
		return err
	}
	cache := cfg.repackCache()
	candIDs := make([]int64, 0, len(cands))
	for _, c := range cands {
		candIDs = append(candIDs, c.ID)
	}
	for _, src := range cands {
		files, err := liveTapeFiles(db, src.ID)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			if err := markTapeRetired(db, src.ID); err != nil {
				return err
			}
			logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes), no live files; retired",
				src.Barcode, deadPct(src), src.Dead, src.Capacity)
			continue
		}
		logf(slog.LevelInfo, "worker: repack — %s is %d%% dead (%d of %d bytes); moving %d live file(s) via %s",
			src.Barcode, deadPct(src), src.Dead, src.Capacity, len(files), cache.Describe())
		if err := repackTape(db, cfg, ch, cache, src, files, candIDs); err != nil {
			// Stop this pass: one tape at a time, fully drained before
			// another is started — the aborted tape is still a
			// candidate and is retried on the next pass.
			logf(slog.LevelWarn, "worker: repack — %s: %v (tape left as-is; stopping the repack pass, will retry next pass)", src.Barcode, err)
			return nil
		}
	}
	return nil
}

// stagedRepackFile is one live file drained into the repack buffer:
// its placement row (still pointing at the source tape), the buffer
// locator, and the sha the staged bytes verified against.
type stagedRepackFile struct {
	file    LiveTapeFile
	locator string
	sha     string
}

// repackTape runs the three phases for one candidate tape. It returns
// an error after cleanup; the caller leaves the tape as-is and stops
// the pass. candIDs lists every tape waiting to be repacked (including
// src) — none of them may receive repacked bytes.
func repackTape(db *sql.DB, cfg Config, ch Changer, cache Cache, src RepackTape, files []LiveTapeFile, candIDs []int64) error {
	start := time.Now()
	var live int64
	for _, f := range files {
		live += f.Size
	}
	// File backend: make sure the whole drain fits under the buffer
	// ceiling up front rather than dying an hour in. S3 backends have
	// no meaningful local ceiling (Usage reports ok=false).
	if total, used, ok := cache.Usage(); ok && total > 0 && cfg.BufferMaxPct > 0 {
		ceiling := total * int64(cfg.BufferMaxPct) / 100
		if used+live > ceiling {
			return fmt.Errorf("repack buffer needs %s free to drain %s (has %s free, ceiling %d%% used)",
				humanBytes(live), src.Barcode, humanBytes(total-used), cfg.BufferMaxPct)
		}
	}
	if err := ch.Load(src.Barcode); err != nil {
		return fmt.Errorf("cannot load: %w", err)
	}
	staged, derr := drainTapeToBuffer(cfg, cache, src, files)
	if derr != nil {
		unloadLogged(ch, "aborted repack drain")
		deleteStaged(cache, staged, src.Barcode)
		return derr
	}
	if werr := writeStagedToTapes(db, cfg, ch, cache, src, staged, candIDs); werr != nil {
		deleteStaged(cache, staged, src.Barcode)
		unloadLogged(ch, "aborted repack write-out")
		return werr
	}
	if err := markTapeRetired(db, src.ID); err != nil {
		return err
	}
	if err := ch.Unload(); err != nil {
		return err
	}
	logf(slog.LevelInfo, "worker: repack — %s retired: %d file(s), %s rewritten in %s, %s reclaimed (erase + 'tapeberg tape reuse %s' to reuse)",
		src.Barcode, len(staged), humanBytes(live), time.Since(start).Round(time.Second), humanBytes(src.Dead), src.Barcode)
	return nil
}

// drainTapeToBuffer reads every live file off the source tape in
// tape-file order — one forward pass, the drive never repositions —
// and streams each into the repack buffer through a pipe, so no
// full-size temp copy ever hits local disk. Each file is sha-verified
// against the catalog verifier (the shard's sha for RAIT shards, the
// part's for multipart parts, the object's otherwise), and the buffer's
// own sha of the staged bytes is checked to match, so a corrupt buffer
// write fails loudly before anything is trusted.
func drainTapeToBuffer(cfg Config, cache Cache, src RepackTape, files []LiveTapeFile) ([]stagedRepackFile, error) {
	staged := make([]stagedRepackFile, 0, len(files))
	cur := int64(0) // drive position: start of this file after each read
	every := progressEvery(len(files))
	for i, f := range files {
		loc, sha, err := stageOneFile(cfg, cache, src, f, &cur)
		if err != nil {
			return staged, err
		}
		staged = append(staged, stagedRepackFile{file: f, locator: loc, sha: sha})
		logf(slog.LevelDebug, "worker: repack — %s drain %d/%d: staged file %d (%s)",
			src.Barcode, i+1, len(files), f.PhysicalFile, humanBytes(f.Size))
		if every > 0 && (i+1)%every == 0 {
			var done int64
			for _, s := range staged {
				done += s.file.Size
			}
			logf(slog.LevelInfo, "worker: repack — %s drain %d/%d file(s), %s staged",
				src.Barcode, i+1, len(files), humanBytes(done))
		}
	}
	logf(slog.LevelInfo, "worker: repack — %s drain complete: %d file(s) staged", src.Barcode, len(staged))
	return staged, nil
}

// stageOneFile reads tape file f at the current drive position
// straight into the repack buffer and returns the buffer locator plus
// the sha both sides agreed on. Whichever side fails first owns the
// error: a buffer write failure closes the pipe with its cause so the
// blocked tape read fails fast (instead of deadlocking on a full
// pipe), and the reported error is the FIRST failure's cause — not the
// closed-pipe symptom the other side then sees.
func stageOneFile(cfg Config, cache Cache, src RepackTape, f LiveTapeFile, cur *int64) (string, string, error) {
	ctx := context.Background()
	pr, pw := io.Pipe()
	const (
		tapeFailedFirst   = 1
		bufferFailedFirst = 2
	)
	var firstFailure atomic.Int32
	type putResult struct {
		co  CacheObject
		err error
	}
	res := make(chan putResult, 1)
	go func() {
		co, err := cache.Put(ctx, fmt.Sprintf("repack-%s-%d-", src.Barcode, f.TapeFileID), pr)
		if err != nil {
			firstFailure.CompareAndSwap(0, bufferFailedFirst)
			// unblock (and fail) the tape-side write immediately
			pw.CloseWithError(fmt.Errorf("buffer write: %w", err))
		}
		res <- putResult{co, err}
	}()
	sha, newCur, rerr := readTapeFileTo(cfg.Drive, src.Barcode, f.PhysicalFile, *cur, pw)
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
		// the tape read only saw the closed pipe; the buffer error is
		// the actual cause
		rerr = put.err
	}
	if rerr != nil {
		if put.co.Locator != "" {
			cache.Delete(ctx, put.co.Locator)
		}
		return "", "", fmt.Errorf("file %d: %w", f.PhysicalFile, rerr)
	}
	if f.Sha256 != "" && sha != f.Sha256 {
		cache.Delete(ctx, put.co.Locator)
		return "", "", fmt.Errorf("file %d checksum mismatch: got %s, expected %s (tape SUSPECT)",
			f.PhysicalFile, sha, f.Sha256)
	}
	if put.co.SHA256 != sha {
		cache.Delete(ctx, put.co.Locator)
		return "", "", fmt.Errorf("file %d: buffer staged bytes hash %s, tape read hash %s",
			f.PhysicalFile, put.co.SHA256, sha)
	}
	return put.co.Locator, sha, nil
}

// writeStagedToTapes streams the staged files from the buffer onto
// target tapes and moves their placement rows. It uses the same
// tapeWriteSession + CTA-style flush batching as the normal archive
// path (issue #131): the device opens once per target tape, each file
// gets an immediate filemark, and one MTWEOF 0 barrier per
// TapeFlushFiles/TapeFlushBytes batch makes everything durable — then
// and only then are placement rows moved and staged buffer entries
// deleted. The old per-file open/position/close cycle shoeshined the
// drive on every file (visible on a 1,900-file repack as hours of
// back-and-forth between files).
func writeStagedToTapes(db *sql.DB, cfg Config, ch Changer, cache Cache, src RepackTape, staged []stagedRepackFile, candIDs []int64) error {
	sess := &tapeWriteSession{}
	defer sess.abort() // no-op once closed; error paths close explicitly
	flushFiles, flushBytes := cfg.flushLimits()
	lastLoaded := src.Barcode // the drive holds the source after the drain
	every := progressEvery(len(staged))
	written := int64(0)

	// pendingStaged is a file written to the CURRENT tape whose bytes
	// are behind an immediate filemark: durable only after the next
	// flush barrier, catalogued only after that.
	type pendingStaged struct {
		f        LiveTapeFile
		tape     *Tape
		sf       stagedRepackFile
		physical int64
	}
	var pending []pendingStaged
	var pendingBytes int64

	flushBatch := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := sess.flush(); err != nil {
			return err
		}
		// Barrier passed: the bytes are on media. Now move the rows
		// (archive_id must be assigned here, after the flush, so each
		// row sees the previous one — the old per-file path assigned
		// before the write, which only worked because rows moved
		// immediately) and free the buffer copies.
		for _, p := range pending {
			archiveID, err := nextArchiveID(db, p.tape.ID)
			if err != nil {
				return err
			}
			if err := moveTapeFile(db, p.f.TapeFileID, p.tape.ID, p.f.ObjectID, p.f.PartNumber, p.f.ShardNumber, archiveID, p.physical, p.f.Size); err != nil {
				return err
			}
			if err := addTapeWritten(db, p.tape.ID, p.f.Size); err != nil {
				return err
			}
			if err := cache.Delete(context.Background(), p.sf.locator); err != nil {
				logf(slog.LevelWarn, "worker: repack — buffer delete %s FAILED: %v", p.sf.locator, err)
			}
		}
		pending = pending[:0]
		pendingBytes = 0
		return nil
	}

	for i, sf := range staged {
		f := sf.file
		p, err := repackWriteOne(db, cfg, ch, cache, src.ID, src.Barcode, &f, sf, candIDs, &lastLoaded, sess, flushBatch)
		if err != nil {
			// Salvage what the barrier can still make durable before
			// the abort; rows for flushed files were already moved.
			if ferr := flushBatch(); ferr != nil {
				logf(slog.LevelWarn, "worker: repack — %s: salvage flush FAILED: %v", src.Barcode, ferr)
			}
			sess.close()
			return err
		}
		pending = append(pending, pendingStaged{f: f, tape: p.tape, sf: sf, physical: p.physical})
		pendingBytes += f.Size
		written += f.Size
		logf(slog.LevelDebug, "worker: repack — %s write-out %d/%d: wrote file %d (%s)",
			src.Barcode, i+1, len(staged), f.PhysicalFile, humanBytes(f.Size))
		if every > 0 && (i+1)%every == 0 {
			logf(slog.LevelInfo, "worker: repack — %s write-out %d/%d file(s), %s written",
				src.Barcode, i+1, len(staged), humanBytes(written))
		}
		if len(pending) >= flushFiles || pendingBytes >= flushBytes {
			if err := flushBatch(); err != nil {
				sess.close()
				return err
			}
		}
	}
	if err := flushBatch(); err != nil {
		sess.close()
		return err
	}
	return sess.close()
}

// repackWriteResult is one file the session accepted: the tape it
// landed on and the physical file position.
type repackWriteResult struct {
	tape     *Tape
	physical int64
}

// repackWriteOne targets, mounts and writes ONE staged file into the
// active tape session, flushing first whenever the target tape
// changes (a session belongs to one tape). Targets exclude the source
// and every other repack candidate — live bytes must not land on a
// tape that is itself scheduled for a rewrite. RAIT shards pick
// targets through pickShardTarget so a repacked shard never lands on
// a sibling shard's tape. The staged bytes are re-hashed on the way
// to the drive: a buffer object that decayed between phases aborts
// the repack before the placement row moves.
func repackWriteOne(db *sql.DB, cfg Config, ch Changer, cache Cache, srcTape int64, srcBarcode string, f *LiveTapeFile, sf stagedRepackFile, candIDs []int64, lastLoaded *string, sess *tapeWriteSession, flushBatch func() error) (repackWriteResult, error) {
	exclude := append([]int64{srcTape}, candIDs...)
	for try := 0; try < 8; try++ {
		var tape *Tape
		var err error
		if f.ShardNumber >= 0 {
			tape, err = pickShardTarget(db, cfg.Pool, f.Size, exclude, f.ObjectID, f.PartNumber)
		} else {
			tape, err = pickTapeExcludingAny(db, cfg.Pool, f.Size, exclude, cfg.TapeFullFloorPct)
		}
		if err != nil {
			return repackWriteResult{}, err
		}
		// A session belongs to one tape: barrier + close before the
		// changer switches media; Load() itself is idempotent, so a
		// same-tape next file does not need a load.
		if sess.active() && sess.barcode != tape.Barcode {
			flushBatch()
			if err := sess.close(); err != nil {
				return repackWriteResult{}, err
			}
		}
		if !sess.active() {
			if tape.Barcode != *lastLoaded {
				if err := ch.Load(tape.Barcode); err != nil {
					return repackWriteResult{}, err
				}
				*lastLoaded = tape.Barcode
			}
			if err := sess.start(cfg.Drive, tape.Barcode); err != nil {
				return repackWriteResult{}, err
			}
		}
		logf(slog.LevelInfo, "worker: repack — %s file %d → tape %s", srcBarcode, f.PhysicalFile, tape.Barcode)
		rc, err := cache.Get(context.Background(), sf.locator)
		if err != nil {
			return repackWriteResult{}, err
		}
		h := sha256.New()
		physical, werr := sess.write(io.TeeReader(rc, h))
		rc.Close()
		if werr == ErrTapeFull {
			// Salvage files already written to this tape: barrier,
			// commit their rows, free their buffer copies. The partial
			// file has no filemark and the tape is marked full, so the
			// interrupted write is overwritten by nothing and the tape
			// is never written again.
			flushBatch()
			sess.close()
			if err := markTapeFull(db, tape.ID); err != nil {
				return repackWriteResult{}, err
			}
			continue // target filled mid-write; retry the file elsewhere
		}
		if werr != nil {
			return repackWriteResult{}, werr
		}
		if got := hex.EncodeToString(h.Sum(nil)); got != sf.sha {
			return repackWriteResult{}, fmt.Errorf("file %d: staged bytes hash %s but %s got %s — buffer copy decayed",
				f.PhysicalFile, sf.sha, tape.Barcode, got)
		}
		return repackWriteResult{tape: tape, physical: physical}, nil
	}
	return repackWriteResult{}, fmt.Errorf("ran out of target tapes")
}

// deleteStaged removes a tape's buffer entries after an abort. The
// source tape still holds every byte, so a failed delete only wastes
// buffer space until the same file is re-staged over it.
func deleteStaged(cache Cache, staged []stagedRepackFile, barcode string) {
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
			if err := cache.Delete(context.Background(), loc); err != nil {
				failures.Add(1)
				logf(slog.LevelWarn, "worker: repack — buffer delete %s FAILED: %v", loc, err)
			}
		}(sf.locator)
	}
	wg.Wait()
	if n := failures.Load(); n > 0 {
		logf(slog.LevelWarn, "worker: repack — %s: %d staged buffer entries could not be deleted", barcode, n)
	}
}

// deadPct is a tape's dead bytes as a percentage of its CAPACITY —
// dead space relative to what a repack of the whole tape can reclaim,
// not to the used bytes (two files with one deleted must not read as
// 50% dead on a 1.5TB tape).
func deadPct(t RepackTape) int64 {
	if t.Capacity <= 0 {
		return 0
	}
	return t.Dead * 100 / t.Capacity
}

// progressEvery picks an INFO progress interval for a phase: about ten
// steps for long runs, none for short ones (the phase-completion logs
// cover those), never more often than every 8 files.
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
