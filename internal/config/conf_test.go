package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func WithConfEnvForTest(t *testing.T, conf string, f func()) {
	t.Helper()
	oldDefaults := confDefaultPaths
	confDefaultPaths = nil
	if conf == "" {
		t.Setenv("TAPEBERG_CONF", "")
		os.Unsetenv("TAPEBERG_CONF")
	} else {
		t.Setenv("TAPEBERG_CONF", conf)
	}
	defer func() { confDefaultPaths = oldDefaults }()
	f()
}

func TestLoadConfEnvExplicitPath(t *testing.T) {
	dir := t.TempDir()

	// A missing explicit file is an error (it used to be skipped).
	missing := filepath.Join(dir, "tapeberg-vtl.conf.typo")
	WithConfEnvForTest(t, missing, func() {
		err := LoadConfEnv()
		if err == nil || !strings.Contains(err.Error(), missing) {
			t.Fatalf("LoadConfEnv with missing TAPEBERG_CONF = %v, want an error naming %s", err, missing)
		}
	})

	// An existing explicit file loads; env still wins over it.
	good := filepath.Join(dir, "tapeberg-vtl.conf")
	if err := os.WriteFile(good, []byte("pool = vtl\nbuffer = /var/lib/tapeberg-vtl\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	WithConfEnvForTest(t, good, func() {
		t.Setenv("TAPEBERG_POOL", "")
		os.Unsetenv("TAPEBERG_POOL")
		t.Setenv("TAPEBERG_BUFFER", "/from/env")
		if err := LoadConfEnv(); err != nil {
			t.Fatalf("LoadConfEnv(%s) = %v", good, err)
		}
		if got := os.Getenv("TAPEBERG_POOL"); got != "vtl" {
			t.Errorf("TAPEBERG_POOL = %q, want vtl from the conf file", got)
		}
		if got := os.Getenv("TAPEBERG_BUFFER"); got != "/from/env" {
			t.Errorf("TAPEBERG_BUFFER = %q, want the env value to win", got)
		}
	})

	// /dev/null (what the e2e suites use) is a valid empty conf.
	WithConfEnvForTest(t, os.DevNull, func() {
		if err := LoadConfEnv(); err != nil {
			t.Fatalf("LoadConfEnv(/dev/null) = %v", err)
		}
	})

	// Missing DEFAULT paths are still fine.
	WithConfEnvForTest(t, "", func() {
		if err := LoadConfEnv(); err != nil {
			t.Fatalf("LoadConfEnv with no conf files at all = %v", err)
		}
	})
}
