package logx

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type failingCloser struct{}

func (failingCloser) Close() error { return errors.New("close boom") }

func TestRemoveScratchLoggedFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nonempty")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "keep"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := CaptureForTest(slog.LevelInfo, func() { _ = RemoveScratchLogged(path, "test cleanup") })
	if !strings.Contains(out, "cleanup: remove "+path+" FAILED (test cleanup)") {
		t.Fatalf("scratch removal failure was silent:\n%s", out)
	}
}

func TestCloseLoggedFailure(t *testing.T) {
	out := CaptureForTest(slog.LevelInfo, func() { CloseLogged(failingCloser{}, "test file") })
	if !strings.Contains(out, "test file close FAILED: close boom") {
		t.Fatalf("close failure was silent:\n%s", out)
	}
}
