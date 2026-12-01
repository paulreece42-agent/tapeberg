package main

import (
	"bytes"
	"regexp"
	"strings"
	"testing"
	"time"

	"log/slog"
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
		if got := logLevelFromEnv(); got != want {
			t.Errorf("TAPEBERG_LOG_LEVEL=%q gave %v, want %v", v, got, want)
		}
	}
}
