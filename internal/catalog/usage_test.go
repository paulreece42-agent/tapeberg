package catalog

import (
	"testing"
	"time"
)

func TestUsageStoreAggregatesInMemory(t *testing.T) {
	s := NewUsageStore(nil, time.Hour)
	fixed := time.Date(2026, 12, 4, 12, 34, 0, 0, time.UTC)
	s.now = func() time.Time { return fixed }
	s.Record("alice", "photos", "put_obj", UsageCounters{BytesReceived: 100, Ops: 1, SuccessfulOps: 1})
	s.Record("alice", "photos", "put_obj", UsageCounters{BytesReceived: 50, Ops: 1, SuccessfulOps: 1})
	s.Record("alice", "photos", "get_obj", UsageCounters{BytesSent: 25, Ops: 1, SuccessfulOps: 1})
	if len(s.pending) != 2 {
		t.Fatalf("pending keys = %d, want 2", len(s.pending))
	}
	k := UsageKey{Hour: fixed.Truncate(time.Hour), User: "alice", Bucket: "photos", Category: "put_obj"}
	if got := s.pending[k]; got.BytesReceived != 150 || got.Ops != 2 || got.SuccessfulOps != 2 {
		t.Fatalf("aggregated put_obj = %+v, want 150 bytes / 2 ops", got)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close on an unstarted store: %v", err)
	}
}

func TestParseUsageOptions(t *testing.T) {
	opts, err := ParseUsageOptions([]string{
		"--uid", "alice", "--bucket=photos",
		"--start-date", "2026-12-01T00:00:00Z",
		"--end-date", "2026-12-08T00:00:00Z",
		"--show-entries=false", "--show-summary", "true",
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if opts.UID != "alice" || opts.Bucket != "photos" || opts.ShowEntries || !opts.ShowSummary {
		t.Fatalf("unexpected options: %+v", opts)
	}
	if opts.Start.Format(time.RFC3339) != "2026-12-01T00:00:00Z" ||
		opts.End.Format(time.RFC3339) != "2026-12-08T00:00:00Z" {
		t.Fatalf("unexpected time range: %s .. %s", opts.Start, opts.End)
	}
	if _, err := ParseUsageOptions([]string{"--bogus"}, true); err == nil {
		t.Fatal("unknown flag must be rejected")
	}
	if _, err := ParseUsageOptions([]string{"--show-entries=false"}, false); err == nil {
		t.Fatal("show flags must be rejected for usage trim")
	}
	if _, err := ParseUsageOptions([]string{
		"--start-date", "2026-12-08T00:00:00Z",
		"--end-date", "2026-12-01T00:00:00Z",
	}, true); err == nil {
		t.Fatal("reversed time range must be rejected")
	}
}
