package tape

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/paulreece42/tapeberg/internal/logx"
)

func stubReadBarcode(t *testing.T, read func(drive string) string) {
	t.Helper()
	old := readBarcode
	readBarcode = read
	t.Cleanup(func() { readBarcode = old })
}

func confirmChanger(t *testing.T) *ManualChanger {
	t.Helper()
	return &ManualChanger{
		AckDir:        t.TempDir(),
		confirmPoll:   5 * time.Millisecond,
		confirmWindow: 150 * time.Millisecond,
	}
}

func ackExists(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, AckFile))
	return err == nil
}

func TestConfirmLoadedMAMRevives(t *testing.T) {
	c := confirmChanger(t)
	stubReadBarcode(t, func(drive string) string {
		return "TB0010L5" // healthy MAM: instant confirmation
	})
	if err := c.confirmLoaded("TB0010L5", time.Now()); err != nil {
		t.Fatalf("healthy MAM should confirm the load, got %v", err)
	}
}

func TestConfirmLoadedFreshAckTrusted(t *testing.T) {
	c := confirmChanger(t)
	calls := 0
	stubReadBarcode(t, func(drive string) string {
		calls++
		return "" // MAM unreadable the whole time
	})
	time.AfterFunc(60*time.Millisecond, func() {
		if werr := os.WriteFile(filepath.Join(c.AckDir, AckFile), []byte("TB0010L5\n"), 0o644); werr != nil {
			t.Error(werr)
		}
	})
	if err := c.confirmLoaded("TB0010L5", time.Now()); err != nil {
		t.Fatalf("a fresh confirm-ack must be an explicit confirmation, got %v", err)
	}
	if ackExists(c.AckDir) {
		t.Fatal("confirm-ack file left behind after acceptance")
	}
	if calls < 2 {
		t.Fatal("confirm loop turned zero polls before the ack arrived")
	}
}

func TestConfirmLoadedMAMRevivesLate(t *testing.T) {
	c := confirmChanger(t)
	count := 0
	stubReadBarcode(t, func(drive string) string {
		count++
		if count <= 3 {
			return "" // MAM unreadable at first
		}
		return "TB0010L5" // operator reseats the cart, MAM returns
	})
	if err := c.confirmLoaded("TB0010L5", time.Now()); err != nil {
		t.Fatalf("MAM revival should confirm the load, got %v", err)
	}
	if ackExists(c.AckDir) {
		t.Fatal("ack file left behind after MAM-confirmed load")
	}
}

func TestConfirmLoadedWrongTapeStillFails(t *testing.T) {
	c := confirmChanger(t)
	stubReadBarcode(t, func(drive string) string { return "TB9999L5" })
	err := c.confirmLoaded("TB0010L5", time.Now())
	if err == nil {
		t.Fatal("a readable WRONG tape must still be a hard error")
	}
	if want := "wrong tape loaded"; len(err.Error()) < len(want) || err.Error()[:len(want)] != want {
		t.Fatalf("wrong-tape error text changed, got %q", err)
	}
}

func TestConfirmLoadedSilenceGivesUp(t *testing.T) {
	c := confirmChanger(t)
	stubReadBarcode(t, func(drive string) string { return "" })
	err := c.confirmLoaded("TB0010L5", time.Now())
	if err == nil {
		t.Fatal("silence (no MAM repair, no ack) must give up instead of proceeding on trust")
	}
	want := "cannot read loaded barcode for TB0010L5"
	if len(err.Error()) < len(want) || err.Error()[:len(want)] != want {
		t.Fatalf("give-up error text changed, got %q", err)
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

type failingUnloadChanger struct {
	Changer
	err error
}

func (f failingUnloadChanger) Unload() error { return f.err }

func TestUnloadLoggedFailure(t *testing.T) {
	out := logx.CaptureForTest(slog.LevelInfo, func() {
		UnloadLogged(failingUnloadChanger{err: errors.New("changer stuck")}, "test cleanup")
	})
	if !strings.Contains(out, "worker: unload FAILED (test cleanup): changer stuck") {
		t.Fatalf("unload failure was silent:\n%s", out)
	}
}
