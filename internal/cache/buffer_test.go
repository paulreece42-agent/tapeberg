package cache

import (
	"errors"
	"strings"
	"testing"
)

func stubStatfs(t *testing.T, total, avail uint64, err error) {
	t.Helper()
	old := StatfsBuffer
	StatfsBuffer = func(dir string) (uint64, uint64, error) { return total, avail, err }
	t.Cleanup(func() { StatfsBuffer = old })
}

func TestBufferUsageMath(t *testing.T) {
	stubStatfs(t, 1000, 250, nil) // 75% used
	dir := t.TempDir()            // BufferUsage mkdirs for real; fake dirs would fail
	total, used, err := BufferUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1000 || used != 750 {
		t.Fatalf("BufferUsage: got total=%d used=%d, want 1000/750", total, used)
	}
}

func TestBufferFullUnderCeilingAllows(t *testing.T) {
	stubStatfs(t, 1000, 250, nil) // 75% used
	if err := BufferFull(t.TempDir(), 90); err != nil {
		t.Fatalf("75%% used must pass a 90%% ceiling, got %v", err)
	}
}

func TestBufferFullOverCeilingRefuses(t *testing.T) {
	stubStatfs(t, 1000, 50, nil) // 95% used
	err := BufferFull(t.TempDir(), 90)
	if err == nil {
		t.Fatalf("95%% used must trip a 90%% ceiling")
	}
	if !errors.Is(err, ErrBufferFull) {
		t.Fatalf("refusal must carry ErrBufferFull for the S3 507 mapping, got %v", err)
	}
	if !strings.Contains(err.Error(), "95% full") {
		t.Fatalf("message should include the measured percent, got %q", err)
	}
}

func TestBufferFullDisabledByZero(t *testing.T) {
	stubStatfs(t, 1000, 10, nil) // 99% used
	if err := BufferFull(t.TempDir(), 0); err != nil {
		t.Fatalf("0 must disable the ceiling, got %v", err)
	}
}

func TestBufferFullAtCeilingRefuses(t *testing.T) {
	stubStatfs(t, 1000, 100, nil) // exactly 90% used
	err := BufferFull(t.TempDir(), 90)
	if err == nil {
		t.Fatal(">= ceiling must refuse (at-90-of-90 leaves nothing, worker still staging)")
	}
}

func TestBufferFullProbeFailureFails(t *testing.T) {
	stubStatfs(t, 0, 0, errors.New("statfs: no such file"))
	err := BufferFull("/proc/nonexistent-subdir/never", 90)
	if err == nil {
		t.Fatal("a failed probe must fail the upload, not silently allow it")
	}
	if errors.Is(err, ErrBufferFull) {
		t.Fatal("probe failure is not a full buffer: must not map to 507")
	}
}

func TestBufferUsageRealFSBounds(t *testing.T) {
	old := StatfsBuffer
	StatfsBuffer = SyscallStatfsBuffer
	t.Cleanup(func() { StatfsBuffer = old })
	total, used, err := BufferUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if total <= 0 || used < 0 || used > total {
		t.Fatalf("real statfs out of bounds: total=%d used=%d", total, used)
	}
}
