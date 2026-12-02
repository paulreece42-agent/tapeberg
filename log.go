package main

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
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// newLoggerTo is the seam unit tests capture output through.
func newLoggerTo(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level}))
}

// logLevelFromEnv is deliberately env-read rather than plumbed through
// Config: logging applies to every surface (worker, s3, admin CLI runs
// on dead configs) and must never depend on catalog wiring.
func logLevelFromEnv() slog.Level {
	// TAPEBERG_S3_DEBUG is the pre-slog switch for the SigV4 mismatch
	// dump. Keep old runbooks working as an alias for debug level, but
	// only when no explicit TAPEBERG_LOG_LEVEL is set (env wins).
	if os.Getenv("TAPEBERG_LOG_LEVEL") == "" && os.Getenv("TAPEBERG_S3_DEBUG") != "" {
		return slog.LevelDebug
	}
	switch strings.ToLower(envDefault("TAPEBERG_LOG_LEVEL", "info")) {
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

var logLogger = newLoggerTo(os.Stderr, logLevelFromEnv())

// initLogging re-applies TAPEBERG_LOG_LEVEL to the live logger. It MUST
// run after loadConfEnv(): conf-file values are exported into the
// environment there, and the package-level logger is built before that
// — so a `log_level = debug` in tapeberg.conf was silently ignored
// (issue #77). Called from run(); the initial env-only level above
// still covers anything that logs before run().
func initLogging() {
	logLogger = newLoggerTo(os.Stderr, logLevelFromEnv())
}

// logf routes a formatted operational line: the printf-style
// convenience for call sites that were fmt.Printf("...", ...).
func logf(level slog.Level, format string, args ...any) {
	switch level {
	case slog.LevelDebug:
		logLogger.Debug(fmt.Sprintf(format, args...))
	case slog.LevelWarn:
		logLogger.Warn(fmt.Sprintf(format, args...))
	case slog.LevelError:
		logLogger.Error(fmt.Sprintf(format, args...))
	default:
		logLogger.Info(fmt.Sprintf(format, args...))
	}
}
