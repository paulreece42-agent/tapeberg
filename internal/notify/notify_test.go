package notify

import (
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/paulreece42/tapeberg/internal/logx"
)

func TestNotifyLoggedFailure(t *testing.T) {
	old := Deliver
	Deliver = func(*Notifier, string) error { return errors.New("webhook 500") }
	defer func() { Deliver = old }()

	out := logx.CaptureForTest(slog.LevelInfo, func() {
		Logged(&Notifier{WebhookURL: "http://example.invalid"}, "test message")
	})
	if !strings.Contains(out, "notify FAILED: webhook 500") {
		t.Fatalf("notification failure was silent:\n%s", out)
	}
}
