package main

import (
	"testing"
	"time"
)

func TestLoadConfigAckTimeoutDefault(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.AckTimeout != time.Hour {
		t.Fatalf("AckTimeout default = %s, want 1h", cfg.AckTimeout)
	}
}

func TestLoadConfigAckTimeoutAcceptsDurations(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_ACK_TIMEOUT", "48h")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.AckTimeout != 48*time.Hour {
		t.Fatalf("AckTimeout = %s, want 48h", cfg.AckTimeout)
	}
}

func TestLoadConfigAckTimeoutRejectsBareNumbers(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_ACK_TIMEOUT", "48")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("bare '48' must be rejected so units are never guessed")
	}
}

func TestManualChangerAckWindowFallbacks(t *testing.T) {
	if got := (&ManualChanger{}).ackWindow(); got != time.Hour {
		t.Fatalf("unset ackWindow = %s, want 1h", got)
	}
	if got := (&ManualChanger{confirmWindow: 90 * time.Second}).ackWindow(); got != 90*time.Second {
		t.Fatalf("legacy confirmWindow = %s, want 90s", got)
	}
	if got := (&ManualChanger{AckWindow: 48 * time.Hour, confirmWindow: time.Second}).ackWindow(); got != 48*time.Hour {
		t.Fatalf("AckWindow = %s, want 48h (must win over legacy field)", got)
	}
}
