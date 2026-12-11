package ops

import (
	"strings"
	"testing"

	"github.com/paulreece42/tapeberg/internal/config"
)

func TestDoctorUnreachableCatalog(t *testing.T) {
	cfg := config.Config{
		DBURL:       "postgres://127.0.0.1:1/tapeberg_test_unreachable?connect_timeout=1",
		Drive:       "/nonexistent-nst-device",
		ChangerMode: "manual",
		AckDir:      t.TempDir(),
	}
	err := Doctor(cfg, nil)
	if err == nil {
		t.Fatal("doctor did not report the unreachable catalog")
	}
	if !strings.Contains(err.Error(), "doctor found problems") {
		t.Fatalf("unexpected error: %v", err)
	}
}
