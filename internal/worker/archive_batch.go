package worker

import (
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

// pendingArchive is one tape file written with an immediate filemark
// whose catalog/cache finalization is waiting on the next flush barrier.
type pendingArchive struct {
	req      catalog.ArchiveReq
	tape     *catalog.Tape
	physical int64
	finalize func(tp *catalog.Tape, physical int64) error
	abort    func() error
}

// archiveBatch is the archive flavor of tape.WriteBatch: pending
// archive/repack writes, finalized post-barrier, aborted back to
// their durable queue state.
type archiveBatch struct {
	tape.WriteBatch[pendingArchive]
}

func newArchiveBatch(db *sql.DB, cfg config.Config, sess *tape.WriteSession) *archiveBatch {
	b := &archiveBatch{}
	b.SizeOf = func(p pendingArchive) int64 { return p.req.Size }
	b.FlushFn = func() error {
		if sess == nil || !sess.Active() {
			return fmt.Errorf("cannot flush archive batch: tape session is not open")
		}
		dirty := sess.Dirty()
		if err := sess.Flush(); err != nil {
			return err
		}
		if dirty {
			logx.Logf(slog.LevelInfo, "worker: %s: flushed %d file(s) (%d bytes)", sess.Barcode(), len(b.Pending), b.Bytes)
		}
		return nil
	}
	b.FinalizeFn = func(p pendingArchive) error {
		if p.finalize != nil {
			return p.finalize(p.tape, p.physical)
		}
		return finalizeArchive(db, cfg, p)
	}
	b.AbortFn = func(p pendingArchive) error {
		if p.abort != nil {
			return p.abort()
		}
		return catalog.SetArchivePending(db, p.req.ID)
	}
	return b
}
