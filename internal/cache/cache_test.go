package cache

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/paulreece42/tapeberg/internal/logx"
)

func TestNewCacheSelectsBackend(t *testing.T) {
	dir := t.TempDir()
	fc, err := New(Options{Kind: "file", BufferDir: dir})
	if err != nil {
		t.Fatalf("file backend: %v", err)
	}
	if _, ok := fc.(*FileCache); !ok {
		t.Fatalf("file backend has type %T", fc)
	}
	if fc.Workspace() != dir {
		t.Fatalf("file workspace = %q, want %q", fc.Workspace(), dir)
	}

	sc, err := New(Options{
		Kind:        "s3",
		S3Endpoint:  "http://127.0.0.1:8000",
		S3Bucket:    "tapeberg-cache",
		S3Prefix:    "prod/cache",
		S3Region:    "us-east-1",
		S3Key:       "access",
		S3Secret:    "secret",
		S3PathStyle: true,
		BufferDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("s3 backend: %v", err)
	}
	s3c, ok := sc.(*S3Cache)
	if !ok {
		t.Fatalf("s3 backend has type %T", sc)
	}
	if s3c.bucket != "tapeberg-cache" || s3c.prefix != "prod/cache/" {
		t.Fatalf("s3 bucket/prefix = %q/%q", s3c.bucket, s3c.prefix)
	}
	if sc.Describe() != "s3://tapeberg-cache/prod/cache/" {
		t.Fatalf("s3 description = %q", sc.Describe())
	}
}

func TestParseS3Endpoint(t *testing.T) {
	cases := []struct {
		in     string
		host   string
		secure bool
	}{
		{"http://192.0.2.145:8000", "192.0.2.145:8000", false},
		{"https://s3.example.com", "s3.example.com", true},
		{"127.0.0.1:9000", "127.0.0.1:9000", false},
	}
	for _, tc := range cases {
		host, secure, err := ParseS3Endpoint(tc.in)
		if err != nil {
			t.Fatalf("ParseS3Endpoint(%q): %v", tc.in, err)
		}
		if host != tc.host || secure != tc.secure {
			t.Fatalf("ParseS3Endpoint(%q) = %q,%v; want %q,%v", tc.in, host, secure, tc.host, tc.secure)
		}
	}
	if _, _, err := ParseS3Endpoint("http://host/path"); err == nil {
		t.Fatal("endpoint with a path should be rejected")
	}
}

func TestFileCacheRoundTrip(t *testing.T) {
	root := t.TempDir()
	c, err := New(Options{Kind: "file", BufferDir: root})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	payload := []byte("pluggable cache payload\x00with binary")
	obj, err := c.Put(ctx, "obj-", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if obj.Size != int64(len(payload)) {
		t.Fatalf("size = %d, want %d", obj.Size, len(payload))
	}
	sh := sha256.Sum256(payload)
	mh := md5.Sum(payload)
	if obj.SHA256 != hex.EncodeToString(sh[:]) || obj.MD5 != hex.EncodeToString(mh[:]) {
		t.Fatalf("hashes = %s/%s", obj.SHA256, obj.MD5)
	}
	if !strings.HasPrefix(obj.Locator, filepath.Join(root, "obj-")) {
		t.Fatalf("locator = %q, want under %q", obj.Locator, root)
	}
	if _, err := os.Stat(obj.Locator); err != nil {
		t.Fatalf("locator is not a real file: %v", err)
	}

	rc, err := c.Get(ctx, obj.Locator)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Get bytes = %q, err=%v", got, err)
	}

	rs, err := c.OpenSeeker(ctx, obj.Locator)
	if err != nil {
		t.Fatalf("OpenSeeker: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := rs.Read(buf); err != nil {
		t.Fatalf("seeker read: %v", err)
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	all, err := io.ReadAll(rs)
	rs.Close()
	if err != nil || !bytes.Equal(all, payload) {
		t.Fatalf("seeker bytes = %q, err=%v", all, err)
	}

	info, err := c.Stat(ctx, obj.Locator)
	if err != nil || !info.Exists || info.Size != int64(len(payload)) {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	path, cleanup, err := c.LocalPath(ctx, obj.Locator)
	if err != nil || path != obj.Locator {
		t.Fatalf("LocalPath = %q, %v", path, err)
	}
	cleanup()

	if err := c.Delete(ctx, obj.Locator); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := c.Delete(ctx, obj.Locator); err != nil {
		t.Fatalf("second Delete must be idempotent: %v", err)
	}
	info, err = c.Stat(ctx, obj.Locator)
	if err != nil || info.Exists {
		t.Fatalf("Stat after delete = %+v, %v", info, err)
	}
}

func TestFileCacheCheckWritableAndUsage(t *testing.T) {
	c, err := New(Options{Kind: "file", BufferDir: t.TempDir(), BufferMaxPct: 0})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CheckWritable(); err != nil {
		t.Fatalf("CheckWritable: %v", err)
	}
	total, used, ok := c.Usage()
	if !ok || total <= 0 || used < 0 {
		t.Fatalf("Usage = %d, %d, %v", total, used, ok)
	}
}

func TestBackpressureWaitsForWorkerToFreeSpace(t *testing.T) {
	old := StatfsBuffer
	t.Cleanup(func() { StatfsBuffer = old })
	calls := 0
	StatfsBuffer = func(string) (uint64, uint64, error) {
		calls++
		if calls <= 2 {
			return 100, 5, nil // 95% full
		}
		return 100, 50, nil // 50% full
	}
	dir := t.TempDir()
	base := NewFile(dir, 90)
	c := WrapBackpressure(base, time.Millisecond)
	st, err := c.Put(context.Background(), "obj-", strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if st.Size != 7 {
		t.Fatalf("size = %d", st.Size)
	}
	if calls < 4 { // two waits, one successful pre-check, FileCache's own check
		t.Fatalf("statfs calls = %d", calls)
	}
	b, err := os.ReadFile(st.Locator)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "payload" {
		t.Fatalf("content = %q", b)
	}
}

func TestBackpressureStopsWhenClientCancels(t *testing.T) {
	old := StatfsBuffer
	t.Cleanup(func() { StatfsBuffer = old })
	StatfsBuffer = func(string) (uint64, uint64, error) { return 100, 0, nil }
	dir := t.TempDir()
	c := WrapBackpressure(NewFile(dir, 90), time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Put(ctx, "obj-", strings.NewReader("payload"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("cancelled backpressure left files behind: %v", entries)
	}
}

type failingDeleteCache struct {
	Cache
	err error
}

func (f failingDeleteCache) Delete(context.Context, string) error { return f.err }

func TestDeleteLogged(t *testing.T) {
	out := logx.CaptureForTest(slog.LevelInfo, func() {
		err := DeleteLogged(context.Background(), failingDeleteCache{err: errors.New("denied")}, "/cache/x", "test cleanup")
		if err == nil {
			t.Fatal("DeleteLogged should return the backend error")
		}
	})
	if !strings.Contains(out, "cache: delete /cache/x FAILED (test cleanup): denied") {
		t.Fatalf("cache delete failure was silent:\n%s", out)
	}

	out = logx.CaptureForTest(slog.LevelDebug, func() {
		if err := DeleteLogged(context.Background(), failingDeleteCache{}, "/cache/x", "test cleanup"); err != nil {
			t.Fatalf("DeleteLogged failed: %v", err)
		}
	})
	if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "cache: deleted /cache/x (test cleanup)") {
		t.Fatalf("cache delete debug log missing:\n%s", out)
	}

	out = logx.CaptureForTest(slog.LevelInfo, func() {
		if err := DeleteLogged(context.Background(), failingDeleteCache{}, "/cache/x", "test cleanup"); err != nil {
			t.Fatalf("DeleteLogged failed: %v", err)
		}
	})
	if out != "" {
		t.Fatalf("routine cache delete should not log at INFO:\n%s", out)
	}
}

func TestFileCachePutKeyOverwritesAndPrunesDirs(t *testing.T) {
	root := t.TempDir()
	c := NewFile(root, 0)
	ctx := context.Background()

	obj1, err := c.PutKey(ctx, "repack/TB0001L5/42", strings.NewReader("first"))
	if err != nil {
		t.Fatalf("PutKey 1: %v", err)
	}
	obj2, err := c.PutKey(ctx, "repack/TB0001L5/42", strings.NewReader("second"))
	if err != nil {
		t.Fatalf("PutKey 2: %v", err)
	}
	if obj1.Locator != obj2.Locator {
		t.Fatalf("deterministic locator changed: %q vs %q", obj1.Locator, obj2.Locator)
	}
	b, err := os.ReadFile(obj2.Locator)
	if err != nil || string(b) != "second" {
		t.Fatalf("content = %q, err=%v", b, err)
	}
	if _, err := c.PutKey(ctx, "../escape", strings.NewReader("bad")); err == nil {
		t.Fatal("path traversal key must be rejected")
	}
	if err := c.Delete(ctx, obj2.Locator); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("empty parent dirs not pruned: entries=%v err=%v", entries, err)
	}
}

func TestIsTransient(t *testing.T) {
	if IsTransient(nil) {
		t.Fatal("nil must not be transient")
	}
	if IsTransient(os.ErrNotExist) {
		t.Fatal("ErrNotExist must not be transient")
	}
	if !IsTransient(syscall.ECONNREFUSED) {
		t.Fatal("ECONNREFUSED must be transient")
	}
	if !IsTransient(context.DeadlineExceeded) {
		t.Fatal("DeadlineExceeded must be transient")
	}
}
