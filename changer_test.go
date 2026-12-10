package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Unit tests for the manual changer's post-ack load confirmation
// (issue #57): a failing MAM read must never "proceed on trust" — the
// confirm loop keeps re-polling and only a confirmed MAM read or a
// fresh explicit `tapeberg ack <barcode>` lets it through.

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
	_, err := os.Stat(filepath.Join(dir, ackFile))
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
		if werr := os.WriteFile(filepath.Join(c.AckDir, ackFile), []byte("TB0010L5\n"), 0o644); werr != nil {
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
