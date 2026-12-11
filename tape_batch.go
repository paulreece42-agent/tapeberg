package main

import (
	"database/sql"
	"fmt"
	"log/slog"
)

const (
	defaultTapeFlushFiles = 200
	defaultTapeFlushBytes = int64(32_000_000_000) // CTA's default: 32 GB
)

// pendingArchive is one tape file written with an immediate filemark
// whose catalog/cache finalization is waiting on the next flush barrier.
type pendingArchive struct {
	req      ArchiveReq
	tape     *Tape
	physical int64
}

// writeBatch is the CTA-style transaction boundary shared by every
// tape write path: writes accumulate behind immediate filemarks, one
// MTWEOF 0 flush makes the whole batch durable, and only then is each
// item finalized (catalog rows moved, cache/buffer copies deleted).
// The same cadence (TapeFlushFiles/TapeFlushBytes), barrier and
// finalize ordering apply everywhere — an optimization to one path is
// an optimization to all. The function fields are seams for tests;
// newArchiveBatch and newRepackBatch wire the real implementations.
type writeBatch[T any] struct {
	pending    []T
	bytes      int64
	sizeOf     func(T) int64
	flushFn    func() error
	finalizeFn func(T) error
	abortFn    func(T) error
}

func (b *writeBatch[T]) add(item T) {
	if b.sizeOf != nil {
		b.bytes += b.sizeOf(item)
	}
	b.pending = append(b.pending, item)
}

func (b *writeBatch[T]) due(cfg Config) bool {
	if len(b.pending) == 0 {
		return false
	}
	files, bytes := cfg.flushLimits()
	return len(b.pending) >= files || b.bytes >= bytes
}

// flush writes the durability barrier, then finalizes each pending
// item in write order. A flush failure leaves the whole batch
// uncommitted; a finalize failure leaves the unfinalized suffix for
// abort/retry (already-finalized entries are removed as they complete).
func (b *writeBatch[T]) flush() error {
	if len(b.pending) == 0 {
		return nil
	}
	if b.flushFn != nil {
		logf(slog.LevelInfo, "worker: flushing %d file(s) (%d bytes)", len(b.pending), b.bytes)
		if err := b.flushFn(); err != nil {
			logf(slog.LevelError, "worker: flush FAILED: %v", err)
			return err
		}
		logf(slog.LevelInfo, "worker: flush complete (%d file(s), %d bytes)", len(b.pending), b.bytes)
	}
	for len(b.pending) > 0 {
		p := b.pending[0]
		if b.finalizeFn != nil {
			if err := b.finalizeFn(p); err != nil {
				logf(slog.LevelError, "worker: finalize FAILED: %v", err)
				return err
			}
		}
		if b.sizeOf != nil {
			b.bytes -= b.sizeOf(p)
		}
		b.pending = b.pending[1:]
	}
	b.bytes = 0
	return nil
}

// abort hands unfinalized items to abortFn — the safe outcome when the
// flush barrier failed or the worker is exiting: the bytes' other copy
// (cache file, repack buffer, source tape) still holds them.
func (b *writeBatch[T]) abort() {
	for _, p := range b.pending {
		if b.abortFn != nil {
			if err := b.abortFn(p); err != nil {
				logf(slog.LevelError, "worker: batch abort FAILED: %v", err)
			}
		}
	}
	b.pending = nil
	b.bytes = 0
}

func (c Config) flushLimits() (files int, bytes int64) {
	files, bytes = c.TapeFlushFiles, c.TapeFlushBytes
	if files <= 0 {
		files = defaultTapeFlushFiles
	}
	if bytes <= 0 {
		bytes = defaultTapeFlushBytes
	}
	return files, bytes
}

// archiveBatch is the archive flavor of writeBatch: pending archive
// requests, finalized by finalizeArchive, aborted back to the pending
// queue.
type archiveBatch struct {
	writeBatch[pendingArchive]
}

func newArchiveBatch(db *sql.DB, cfg Config, sess *tapeWriteSession) *archiveBatch {
	b := &archiveBatch{}
	b.sizeOf = func(p pendingArchive) int64 { return p.req.Size }
	b.flushFn = func() error {
		if sess == nil || !sess.active() {
			return fmt.Errorf("cannot flush archive batch: tape session is not open")
		}
		dirty := sess.dirty
		if err := sess.flush(); err != nil {
			return err
		}
		if dirty {
			logf(slog.LevelInfo, "worker: %s: flushed %d file(s) (%d bytes)", sess.barcode, len(b.pending), b.bytes)
		}
		return nil
	}
	b.finalizeFn = func(p pendingArchive) error {
		return finalizeArchive(db, cfg, p)
	}
	b.abortFn = func(p pendingArchive) error {
		return setArchivePending(db, p.req.ID)
	}
	return b
}
