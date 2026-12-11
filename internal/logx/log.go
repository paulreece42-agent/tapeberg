package logx

// Leveled operational logging (issue #73). The worker cron and the S3
// service previously emitted bare fmt.Print lines — no timestamps, no
// levels, indistinguishable severity, un-greppable by tooling — into a
// log file the operator reads post-mortem. Everything operational goes
// through this wrapper now: ISO-8601 timestamps with timezone, a level
// token, and TAPEBERG_LOG_LEVEL filtering.
//
// Deliberate boundaries:
//   - Interactive CLI output (status tables, doctor findings, the
//     recovery document, ingest confirmations) stays plain fmt — it is
//     the product, not the log.
//   - Message TEXT is preserved verbatim from the pre-slog lines (with
//     their "worker:" prefixes), so greps against the log file and the
//     e2e assertions keep matching; only the level/pass-through
//     changed.
//   - Default sink is stderr: the cron redirect (`>>log 2>&1`) lands
//     every line in the same file as before, and journald picks the
//     service up untouched.

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// NewLoggerTo creates a leveled text logger writing to w.
func NewLoggerTo(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level}))
}

// LevelFromEnv resolves the operational log level from TAPEBERG_LOG_LEVEL
// (and the legacy TAPEBERG_S3_DEBUG alias).
func LevelFromEnv() slog.Level {
	// TAPEBERG_S3_DEBUG is the pre-slog switch for the SigV4 mismatch
	// dump. Keep old runbooks working as an alias for debug level, but
	// only when no explicit TAPEBERG_LOG_LEVEL is set (env wins).
	if os.Getenv("TAPEBERG_LOG_LEVEL") == "" && os.Getenv("TAPEBERG_S3_DEBUG") != "" {
		return slog.LevelDebug
	}
	v := os.Getenv("TAPEBERG_LOG_LEVEL")
	if v == "" {
		v = "info"
	}
	switch strings.ToLower(v) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

var Logger = NewLoggerTo(os.Stderr, LevelFromEnv())

// Init re-applies TAPEBERG_LOG_LEVEL to the live logger. It MUST run
// after conf-file loading: conf-file values are exported into the
// environment there, and the package-level logger is built before that
// — so a `log_level = debug` in tapeberg.conf was silently ignored
// (issue #77).
func Init() {
	Logger = NewLoggerTo(os.Stderr, LevelFromEnv())
}

// Logf routes a formatted operational line through Logger.
func Logf(level slog.Level, format string, args ...any) {
	switch level {
	case slog.LevelDebug:
		if !Logger.Enabled(nil, slog.LevelDebug) {
			return
		}
		Logger.Debug(fmt.Sprintf(format, args...))
	case slog.LevelWarn:
		if !Logger.Enabled(nil, slog.LevelWarn) {
			return
		}
		Logger.Warn(fmt.Sprintf(format, args...))
	case slog.LevelError:
		if !Logger.Enabled(nil, slog.LevelError) {
			return
		}
		Logger.Error(fmt.Sprintf(format, args...))
	default:
		if !Logger.Enabled(nil, slog.LevelInfo) {
			return
		}
		Logger.Info(fmt.Sprintf(format, args...))
	}
}

// CaptureForTest redirects Logger into a buffer at level for the
// duration of fn and returns the logged text.
func CaptureForTest(level slog.Level, fn func()) string {
	old := Logger
	var buf bytes.Buffer
	Logger = NewLoggerTo(&buf, level)
	defer func() { Logger = old }()
	fn()
	return buf.String()
}

// RemoveScratchLogged removes a temporary local file and logs failures.
// Missing files are already in the desired state; every other failure is visible.
func RemoveScratchLogged(path, reason string) error {
	if path == "" {
		return nil
	}
	err := os.Remove(path)
	if err == nil {
		Logf(slog.LevelDebug, "cleanup: removed %s (%s)", path, reason)
		return nil
	}
	if os.IsNotExist(err) {
		return nil
	}
	Logf(slog.LevelWarn, "cleanup: remove %s FAILED (%s): %v", path, reason, err)
	return err
}

// CloseLogged closes c and logs any error at WARN.
func CloseLogged(c io.Closer, what string) {
	if c == nil {
		return
	}
	if err := c.Close(); err != nil {
		Logf(slog.LevelWarn, "%s close FAILED: %v", what, err)
		return
	}
	Logf(slog.LevelDebug, "%s closed", what)
}
