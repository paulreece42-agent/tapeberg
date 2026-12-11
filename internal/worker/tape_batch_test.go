package worker

import (
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

func TestArchiveBatchFlushPrecedesFinalize(t *testing.T) {
	var events []string
	b := &archiveBatch{WriteBatch: tape.WriteBatch[pendingArchive]{
		Pending: []pendingArchive{
			{req: catalog.ArchiveReq{ID: 1, Size: 10}, physical: 7},
			{req: catalog.ArchiveReq{ID: 2, Size: 20}, physical: 8},
		},
		Bytes: 30,
		FlushFn: func() error {
			events = append(events, "flush")
			return nil
		},
		FinalizeFn: func(p pendingArchive) error {
			events = append(events, fmt.Sprintf("finalize-%d@%d", p.req.ID, p.physical))
			return nil
		},
		AbortFn: func(pendingArchive) error { return nil },
	}}
	if err := b.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	want := []string{"flush", "finalize-1@7", "finalize-2@8"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if len(b.Pending) != 0 || b.Bytes != 0 {
		t.Fatalf("batch not reset: pending=%d bytes=%d", len(b.Pending), b.Bytes)
	}
}

func TestArchiveBatchFlushErrorLeavesBatchUncommitted(t *testing.T) {
	boom := errors.New("flush failed")
	finalized := 0
	b := &archiveBatch{WriteBatch: tape.WriteBatch[pendingArchive]{
		Pending: []pendingArchive{{req: catalog.ArchiveReq{ID: 1}, physical: 3}},
		Bytes:   10,
		FlushFn: func() error { return boom },
		FinalizeFn: func(pendingArchive) error {
			finalized++
			return nil
		},
		AbortFn: func(pendingArchive) error { return nil },
	}}
	if err := b.Flush(); !errors.Is(err, boom) {
		t.Fatalf("flush error = %v, want %v", err, boom)
	}
	if finalized != 0 {
		t.Fatalf("finalize called %d times before a successful flush", finalized)
	}
	if len(b.Pending) != 1 || b.Bytes != 10 {
		t.Fatalf("failed flush must leave batch intact: pending=%d bytes=%d", len(b.Pending), b.Bytes)
	}
}

func TestArchiveBatchDue(t *testing.T) {
	byFiles := config.Config{TapeFlushFiles: 2, TapeFlushBytes: 1_000_000}
	b := &archiveBatch{}
	b.SizeOf = func(p pendingArchive) int64 { return p.req.Size }
	b.Add(pendingArchive{req: catalog.ArchiveReq{Size: 40}})
	if b.Due(byFiles) {
		t.Fatal("one file / 40 bytes should not flush a 2-file batch")
	}
	b.Add(pendingArchive{req: catalog.ArchiveReq{Size: 60}})
	if !b.Due(byFiles) {
		t.Fatal("file-count threshold should flush the batch")
	}

	byBytes := config.Config{TapeFlushFiles: 100, TapeFlushBytes: 100}
	b = &archiveBatch{}
	b.SizeOf = func(p pendingArchive) int64 { return p.req.Size }
	b.Add(pendingArchive{req: catalog.ArchiveReq{Size: 40}})
	if b.Due(byBytes) {
		t.Fatal("40 bytes should not flush a 100-byte batch")
	}
	b.Add(pendingArchive{req: catalog.ArchiveReq{Size: 60}})
	if !b.Due(byBytes) {
		t.Fatal("byte threshold should flush the batch")
	}
}

func TestArchiveBatchAbortRequeuesPending(t *testing.T) {
	var requeued []int64
	b := &archiveBatch{WriteBatch: tape.WriteBatch[pendingArchive]{
		Pending: []pendingArchive{
			{req: catalog.ArchiveReq{ID: 11}},
			{req: catalog.ArchiveReq{ID: 12}},
		},
		Bytes: 50,
		AbortFn: func(p pendingArchive) error {
			requeued = append(requeued, p.req.ID)
			return nil
		},
	}}
	b.Abort()
	if !reflect.DeepEqual(requeued, []int64{11, 12}) {
		t.Fatalf("requeued = %v, want [11 12]", requeued)
	}
	if len(b.Pending) != 0 || b.Bytes != 0 {
		t.Fatalf("abort should clear the batch: pending=%d bytes=%d", len(b.Pending), b.Bytes)
	}
}

func TestArchiveBatchFlushLogs(t *testing.T) {
	b := &archiveBatch{WriteBatch: tape.WriteBatch[pendingArchive]{
		Pending: []pendingArchive{
			{req: catalog.ArchiveReq{ID: 1, Size: 10}},
			{req: catalog.ArchiveReq{ID: 2, Size: 20}},
		},
		Bytes:      30,
		FlushFn:    func() error { return nil },
		FinalizeFn: func(pendingArchive) error { return nil },
	}}
	out := logx.CaptureForTest(slog.LevelInfo, func() {
		if err := b.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
	})
	for _, want := range []string{"flushing 2 file(s) (30 bytes)", "flush complete"} {
		if !strings.Contains(out, want) {
			t.Fatalf("flush log missing %q:\n%s", want, out)
		}
	}

	bErr := &archiveBatch{WriteBatch: tape.WriteBatch[pendingArchive]{
		Pending: []pendingArchive{{req: catalog.ArchiveReq{ID: 1, Size: 10}}},
		Bytes:   10,
		FlushFn: func() error { return errors.New("EIO") },
	}}
	out = logx.CaptureForTest(slog.LevelInfo, func() {
		if err := bErr.Flush(); err == nil {
			t.Fatal("flush should fail")
		}
	})
	if !strings.Contains(out, "flush FAILED") || !strings.Contains(out, "EIO") {
		t.Fatalf("flush failure was silent:\n%s", out)
	}

	bAbort := &archiveBatch{WriteBatch: tape.WriteBatch[pendingArchive]{
		Pending: []pendingArchive{{req: catalog.ArchiveReq{ID: 7}}},
		AbortFn: func(pendingArchive) error { return errors.New("db down") },
	}}
	out = logx.CaptureForTest(slog.LevelInfo, func() { bAbort.Abort() })
	if !strings.Contains(out, "batch abort FAILED") || !strings.Contains(out, "db down") {
		t.Fatalf("requeue failure was silent:\n%s", out)
	}
}
