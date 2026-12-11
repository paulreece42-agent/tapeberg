package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"syscall"
	"time"
	"unsafe"
)

// MTIOCTOP is _IOW('m', 1, struct mtop) on Linux: an 8-byte mtop
// (short mt_op, implicit padding, int mt_count).
const (
	mtWEOF   = 5
	mtWEOFI  = 35
	mtIOCTop = 0x40000000 | (8 << 16) | ('m' << 8) | 1
)

type mtop struct {
	Op    int16
	_     int16
	Count int32
}

// writeTapeFilemark is a seam for tests; production uses the MTWEOFI
// ioctl for per-file marks and MTWEOF with count 0 for the single
// end-of-batch synchronization point. The kernel also marks the stream
// idle after a successful immediate filemark, so closing the fd does
// not add an extra filemark.
var writeTapeFilemarkOp = func(f *os.File, op int16, count int32) error {
	return ioctlFilemark(f, op, count)
}

var writeTapeImmediateFilemark = func(f *os.File) error {
	return writeTapeFilemarkOp(f, mtWEOFI, 1)
}

var writeTapeFlush = func(f *os.File) error {
	return writeTapeFilemarkOp(f, mtWEOF, 0)
}

func ioctlFilemark(f *os.File, op int16, count int32) error {
	m := mtop{Op: op, Count: count}
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), uintptr(mtIOCTop), uintptr(unsafe.Pointer(&m)))
	if errno != 0 {
		name := "MTWEOF"
		if op == mtWEOFI {
			name = "MTWEOFI"
		}
		return os.NewSyscallError(name, errno)
	}
	return nil
}

// tapeWriteSession keeps one tape device open across a run of archive
// requests, writing one filemark per object/part instead of closing the
// device (and, on a robot, unloading the tape) for every file.
//
// The session is not safe for concurrent use; the worker is single-threaded
// for normal archives.
type tapeWriteSession struct {
	dev           string
	barcode       string
	fd            *os.File
	nextPhysical  int64
	startPhysical int64
	files         int
	dirty         bool // writes since the last MTWEOF 0 barrier
	used          bool // a normal archive path mounted a tape and owes an unload
	openedAt      time.Time
}

func (s *tapeWriteSession) active() bool { return s != nil && s.fd != nil }

// start positions the loaded tape at EOD and opens one write session. The
// caller must have already loaded barcode.
func (s *tapeWriteSession) start(dev, barcode string) error {
	if s.fd != nil {
		return fmt.Errorf("tape session already active on %s", s.barcode)
	}
	s.used = true
	if err := mtRetry(dev, 5, "eod"); err != nil {
		return err
	}
	fn, err := tapeFileNumber(dev)
	if err != nil {
		return err
	}
	if fn < 0 {
		// Same recovery as writeTapeFile: force movement to re-establish
		// the position rather than guessing a physical file number.
		if err := mtRetry(dev, 5, "rewind"); err != nil {
			return err
		}
		if err := mtRetry(dev, 5, "eod"); err != nil {
			return err
		}
		if fn, err = tapeFileNumber(dev); err != nil {
			return err
		}
		if fn < 0 {
			return fmt.Errorf("cannot determine tape position after rewind+eod (status reports file -1)")
		}
	}
	out, err := os.OpenFile(dev, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	s.dev = dev
	s.barcode = barcode
	s.fd = out
	s.nextPhysical = fn + 1
	s.startPhysical = fn + 1
	s.files = 0
	s.openedAt = time.Now()
	logf(slog.LevelInfo, "tape %s: write session open at physical file %d", barcode, s.startPhysical)
	return nil
}

// write appends one file and its immediate filemark from r. On success
// it returns the 1-based physical file position. The filemark is
// deliberately NOT a synchronization point: the caller must flush the
// session (MTWEOF with count 0) before treating any catalog entry for
// this file as durable. An error leaves the session open so the caller
// can flush any earlier successful files before releasing it.
func (s *tapeWriteSession) write(r io.Reader) (int64, error) {
	if s.fd == nil {
		return 0, fmt.Errorf("tape session is not open")
	}
	if err := copyToTape(s.fd, r); err != nil {
		if errors.Is(err, syscall.ENOSPC) {
			return 0, ErrTapeFull
		}
		return 0, err
	}
	if err := writeTapeImmediateFilemark(s.fd); err != nil {
		if errors.Is(err, syscall.ENOSPC) {
			return 0, ErrTapeFull
		}
		return 0, err
	}
	s.dirty = true
	physical := s.nextPhysical
	s.nextPhysical++
	s.files++
	return physical, nil
}

// flush is the CTA-style durability barrier: one MTWEOF with count 0
// flushes all immediate filemarks and data written since the previous
// flush without adding a filemark. The caller must invoke this before
// committing any catalog rows or removing cached bytes for the batch.
func (s *tapeWriteSession) flush() error {
	if s == nil || s.fd == nil || !s.dirty {
		return nil
	}
	fstart := time.Now()
	if err := writeTapeFlush(s.fd); err != nil {
		logf(slog.LevelError, "worker: %s: tape flush FAILED: %v", s.barcode, err)
		return err
	}
	s.dirty = false
	logf(slog.LevelInfo, "tape %s: flush barrier complete in %s", s.barcode, tapeDurs(time.Since(fstart)))
	return nil
}

// close ends the data session. It does not flush: callers must invoke
// flush() before treating any written file as durable. The kernel marks
// the stream idle after a successful immediate filemark, so close does
// not append an extra filemark.
func (s *tapeWriteSession) close() error {
	if s == nil || s.fd == nil {
		return nil
	}
	fd := s.fd
	s.fd = nil
	err := fd.Close()
	if s.files > 0 {
		logf(slog.LevelInfo, "tape %s: write session closed: wrote %d file(s) (physical %d-%d) in %s", s.barcode, s.files, s.startPhysical, s.nextPhysical-1, tapeDurs(time.Since(s.openedAt)))
	}
	s.barcode = ""
	s.nextPhysical = 0
	s.startPhysical = 0
	s.files = 0
	s.dirty = false
	return err
}

func (s *tapeWriteSession) abort() {
	if err := s.close(); err != nil {
		logf(slog.LevelWarn, "worker: tape session abort close FAILED: %v", err)
	}
}

// release closes the session and unloads a tape mounted by the normal
// archive path. EC manages its own DTEs.
func (s *tapeWriteSession) release(ch Changer) {
	if s == nil {
		return
	}
	if err := s.close(); err != nil {
		logf(slog.LevelWarn, "worker: tape session cleanup close FAILED: %v", err)
	}
	if s.used {
		if err := ch.Unload(); err != nil {
			logf(slog.LevelError, "worker: tape session cleanup unload failed: %v", err)
		}
		s.used = false
	}
}

// tapeWriteTarget couples a write session to its changer: the
// mount/switch lifecycle shared by the tape write paths (archive,
// repack). It owns the invariant that a session belongs to one tape —
// the in-flight batch is barrier-flushed BEFORE any media switch, so a
// batch's durability never straddles two tapes.
type tapeWriteTarget struct {
	sess   *tapeWriteSession
	ch     Changer
	drive  string
	loaded string // barcode the drive is known to hold ("" = empty/unknown)
}

// errBarrierFailed marks a flush-barrier failure inside mountForWrite:
// the pending batch is NOT durable and must not be treated as written.
// Callers pick their own cleanup (archive requeues, repack aborts).
var errBarrierFailed = errors.New("flush barrier failed")

// mountForWrite makes the target's session active on barcode. A
// session belonging to a different tape is barrier-flushed (via
// batchFlush) and closed first; media is loaded only when the drive
// does not already hold it — Load is idempotent, so a same-tape next
// file never reloads, and after release() the tracking resets so the
// empty drive always triggers a fresh load. label ("" for none) names
// the work that triggered the load in the operator log.
func (t *tapeWriteTarget) mountForWrite(barcode, label string, batchFlush func() error) error {
	if t.sess.active() && t.sess.barcode != barcode {
		if batchFlush != nil {
			if err := batchFlush(); err != nil {
				return fmt.Errorf("%w: %v", errBarrierFailed, err)
			}
		}
		if err := t.sess.close(); err != nil {
			return err
		}
	}
	if !t.sess.active() {
		if barcode != t.loaded {
			if label != "" {
				logf(slog.LevelInfo, "worker: loading tape %s for %s", barcode, label)
			}
			if err := t.ch.Load(barcode); err != nil {
				return err
			}
		}
		t.loaded = barcode
		return t.sess.start(t.drive, barcode)
	}
	return nil
}

// release closes the session, unloads the tape and resets mount
// tracking (the drive is empty afterwards).
func (t *tapeWriteTarget) release() {
	t.sess.release(t.ch)
	t.loaded = ""
}

func copyToTape(out io.Writer, in io.Reader) error {
	buf := make([]byte, tapeChunk)
	for {
		n, rerr := io.ReadFull(in, buf)
		if n > 0 {
			if _, err := out.Write(buf[:n]); err != nil {
				return err
			}
		}
		if rerr != nil {
			if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
				return nil
			}
			return rerr
		}
	}
}
