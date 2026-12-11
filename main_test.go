package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/paulreece42/tapeberg/internal/logx"
)

func TestConfLogLevelAppliesAfterLoad(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "tapeberg.conf")
	if err := os.WriteFile(conf, []byte("log_level = error\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TAPEBERG_CONF", conf)
	t.Setenv("TAPEBERG_LOG_LEVEL", "")
	os.Unsetenv("TAPEBERG_LOG_LEVEL")
	t.Cleanup(func() { logx.Logger = logx.NewLoggerTo(os.Stderr, slog.LevelInfo) })
	if err := run([]string{"--help"}); err != nil {
		t.Fatalf("run(--help) = %v", err)
	}
	ctx := context.Background()
	if logx.Logger.Enabled(ctx, slog.LevelInfo) {
		t.Fatal("conf-file log_level=error was not applied: info lines still enabled")
	}
	if !logx.Logger.Enabled(ctx, slog.LevelError) {
		t.Fatal("error lines must stay enabled at log_level=error")
	}
}

func TestEnvLogLevelBeatsConfFile(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "tapeberg.conf")
	if err := os.WriteFile(conf, []byte("log_level = error\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TAPEBERG_CONF", conf)
	t.Setenv("TAPEBERG_LOG_LEVEL", "debug")
	t.Cleanup(func() { logx.Logger = logx.NewLoggerTo(os.Stderr, slog.LevelInfo) })
	if err := run([]string{"--help"}); err != nil {
		t.Fatalf("run(--help) = %v", err)
	}
	if !logx.Logger.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("env must beat conf file: debug not enabled")
	}
}
