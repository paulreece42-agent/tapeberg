package tape

import (
	"log/slog"

	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
)

// WriteBatch is the CTA-style transaction boundary shared by every
// tape write path: writes accumulate behind immediate filemarks, one
// MTWEOF 0 flush makes the whole batch durable, and only then is each
// item finalized (catalog rows moved, cache/buffer copies deleted).
// The same cadence (TapeFlushFiles/TapeFlushBytes), barrier and
// finalize ordering apply everywhere — an optimization to one path is
// an optimization to all.
type WriteBatch[T any] struct {
	Pending    []T
	Bytes      int64
	SizeOf     func(T) int64
	FlushFn    func() error
	FinalizeFn func(T) error
	AbortFn    func(T) error
}

func (b *WriteBatch[T]) Add(item T) {
	if b.SizeOf != nil {
		b.Bytes += b.SizeOf(item)
	}
	b.Pending = append(b.Pending, item)
}

func (b *WriteBatch[T]) Due(cfg config.Config) bool {
	if len(b.Pending) == 0 {
		return false
	}
	files, bytes := cfg.FlushLimits()
	return len(b.Pending) >= files || b.Bytes >= bytes
}

// Flush writes the durability barrier, then finalizes each pending
// item in write order. A flush failure leaves the whole batch
// uncommitted; a finalize failure leaves the unfinalized suffix for
// abort/retry (already-finalized entries are removed as they complete).
func (b *WriteBatch[T]) Flush() error {
	if len(b.Pending) == 0 {
		return nil
	}
	if b.FlushFn != nil {
		logx.Logf(slog.LevelInfo, "worker: flushing %d file(s) (%d bytes)", len(b.Pending), b.Bytes)
		if err := b.FlushFn(); err != nil {
			logx.Logf(slog.LevelError, "worker: flush FAILED: %v", err)
			return err
		}
		logx.Logf(slog.LevelInfo, "worker: flush complete (%d file(s), %d bytes)", len(b.Pending), b.Bytes)
	}
	for len(b.Pending) > 0 {
		p := b.Pending[0]
		if b.FinalizeFn != nil {
			if err := b.FinalizeFn(p); err != nil {
				logx.Logf(slog.LevelError, "worker: finalize FAILED: %v", err)
				return err
			}
		}
		if b.SizeOf != nil {
			b.Bytes -= b.SizeOf(p)
		}
		b.Pending = b.Pending[1:]
	}
	b.Bytes = 0
	return nil
}

// Abort hands unfinalized items to AbortFn — the safe outcome when the
// flush barrier failed or the worker is exiting: the bytes' other copy
// (cache file, repack buffer, source tape) still holds them.
func (b *WriteBatch[T]) Abort() {
	for _, p := range b.Pending {
		if b.AbortFn != nil {
			if err := b.AbortFn(p); err != nil {
				logx.Logf(slog.LevelError, "worker: batch abort FAILED: %v", err)
			}
		}
	}
	b.Pending = nil
	b.Bytes = 0
}
