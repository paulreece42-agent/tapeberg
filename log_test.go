package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestLogLevelsFilter(t *testing.T) {
	var buf bytes.Buffer
	lg := newLoggerTo(&buf, slog.LevelWarn)
	lg.Info("routine pass line")
	lg.Warn("no tape fits")
	lg.Error("reap FAILED")
	out := buf.String()
	if strings.Contains(out, "routine pass line") {
		t.Fatalf("info line leaked at warn level:\n%s", out)
	}
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "level=ERROR") {
		t.Fatalf("warn/error lines missing or mislabeled:\n%s", out)
	}
}

func TestLogTimestampIsISOWithZone(t *testing.T) {
	var buf bytes.Buffer
	lg := newLoggerTo(&buf, slog.LevelInfo)
	lg.Info("worker: something happened")
	m := regexp.MustCompile(`time=(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+[+-]\d{2}:\d{2})`)
	match := m.FindStringSubmatch(buf.String())
	if match == nil {
		t.Fatalf("no ISO-8601 timestamp in log line:\n%s", buf.String())
	}
	if _, err := time.Parse(time.RFC3339Nano, match[1]); err != nil {
		t.Fatalf("timestamp %q is not RFC3339-parseable: %v", match[1], err)
	}
}

func TestConfLogLevelAppliesAfterLoad(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "tapeberg.conf")
	if err := os.WriteFile(conf, []byte("log_level = error\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	withConfEnv(t, conf, func() {
		t.Setenv("TAPEBERG_LOG_LEVEL", "")
		os.Unsetenv("TAPEBERG_LOG_LEVEL")
		t.Cleanup(func() { logLogger = newLoggerTo(os.Stderr, slog.LevelInfo) })
		// run loads the conf file and then applies the level; --help is
		// the cheapest command that goes through that path.
		if err := run([]string{"--help"}); err != nil {
			t.Fatalf("run(--help) = %v", err)
		}
		ctx := context.Background()
		if logLogger.Enabled(ctx, slog.LevelInfo) {
			t.Fatal("conf-file log_level=error was not applied: info lines still enabled")
		}
		if !logLogger.Enabled(ctx, slog.LevelError) {
			t.Fatal("error lines must stay enabled at log_level=error")
		}
	})
}

func TestEnvLogLevelBeatsConfFile(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "tapeberg.conf")
	if err := os.WriteFile(conf, []byte("log_level = error\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	withConfEnv(t, conf, func() {
		t.Setenv("TAPEBERG_LOG_LEVEL", "debug")
		t.Cleanup(func() { logLogger = newLoggerTo(os.Stderr, slog.LevelInfo) })
		if err := run([]string{"--help"}); err != nil {
			t.Fatalf("run(--help) = %v", err)
		}
		if !logLogger.Enabled(context.Background(), slog.LevelDebug) {
			t.Fatal("env must beat conf file: debug not enabled")
		}
	})
}

func TestLogLevelFromEnv(t *testing.T) {
	cases := map[string]slog.Level{
		"":         slog.LevelInfo, // default stays at today's volume
		"info":     slog.LevelInfo,
		"DEBUG":    slog.LevelDebug,
		"warn":     slog.LevelWarn,
		"error":    slog.LevelError,
		"nonsense": slog.LevelInfo, // unknown values must not panic or nosedive to debug
	}
	for v, want := range cases {
		t.Setenv("TAPEBERG_LOG_LEVEL", v)
		t.Setenv("TAPEBERG_S3_DEBUG", "")
		if got := logLevelFromEnv(); got != want {
			t.Errorf("TAPEBERG_LOG_LEVEL=%q gave %v, want %v", v, got, want)
		}
	}
}

func TestS3DebugAliasesToDebugLevel(t *testing.T) {
	t.Setenv("TAPEBERG_LOG_LEVEL", "")
	os.Unsetenv("TAPEBERG_LOG_LEVEL")
	t.Setenv("TAPEBERG_S3_DEBUG", "1")
	if got := logLevelFromEnv(); got != slog.LevelDebug {
		t.Fatalf("TAPEBERG_S3_DEBUG with no explicit level = %v, want debug", got)
	}
	// An explicit level always wins over the legacy alias.
	t.Setenv("TAPEBERG_LOG_LEVEL", "error")
	if got := logLevelFromEnv(); got != slog.LevelError {
		t.Fatalf("explicit TAPEBERG_LOG_LEVEL=error must beat S3_DEBUG: got %v", got)
	}
}
