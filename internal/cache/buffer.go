package cache

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// ErrBufferFull is the sentinel the upload guards return once the
// buffer filesystem is at the configured ceiling: the S3 layer maps it
// to 507 InsufficientStorage (a 5xx, so clients back off and retry
// until the worker drains the buffer — issue #66), the CLI prints it
// plainly.
var ErrBufferFull = errors.New("buffer filesystem is at the configured ceiling — worker behind, or buffer too small")

// StatfsBuffer is the seam behind BufferUsage (tests stub it instead
// of cooking up a near-full filesystem). See SyscallStatfsBuffer for
// the real implementation.
var StatfsBuffer = SyscallStatfsBuffer

func SyscallStatfsBuffer(dir string) (total, avail uint64, err error) {
	var st syscall.Statfs_t
	if err = syscall.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	return uint64(st.Blocks) * uint64(st.Bsize), uint64(st.Bavail) * uint64(st.Bsize), nil
}

// BufferUsage reports total/used bytes of the filesystem the buffer
// directory lives on. Bavail (free-to-unprivileged) is used rather
// than Bfree so the guard trips before writes actually fail.
func BufferUsage(dir string) (total, used int64, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, 0, err
	}
	t, avail, err := StatfsBuffer(dir)
	if err != nil {
		return 0, 0, err
	}
	if t == 0 {
		return 0, 0, fmt.Errorf("statfs reports no capacity for %s", dir)
	}
	return int64(t), int64(t) - int64(avail), nil
}

// BufferFull is the upload-path guard (issue #66): refuse work when
// the staging filesystem is already over maxPct percent full, BEFORE
// staging another full object. A wedged worker (tape full, changer
// waiting on a human) otherwise turns every arriving upload into a
// full-size temp until the disk hits 100%. maxPct <= 0 disables.
func BufferFull(dir string, maxPct int) error {
	if maxPct <= 0 {
		return nil
	}
	total, used, err := BufferUsage(dir)
	if err != nil {
		return fmt.Errorf("buffer %s: %w", dir, err)
	}
	pct := int(used * 100 / total)
	if pct >= maxPct {
		return fmt.Errorf("%w: buffer on %s is %d%% full (max %d%%)", ErrBufferFull, dir, pct, maxPct)
	}
	return nil
}
