package main

import (
	"net/http"
	"net/url"
	"testing"
	"time"
)

func TestUsageCategory(t *testing.T) {
	cases := []struct {
		method, bucket, key string
		query               string
		want                string
	}{
		{http.MethodGet, "", "", "", "list_buckets"},
		{http.MethodPut, "b", "", "", "create_bucket"},
		{http.MethodGet, "b", "", "", "list_bucket"},
		{http.MethodGet, "b", "", "location", "get_bucket_location"},
		{http.MethodPut, "b", "k", "", "put_obj"},
		{http.MethodGet, "b", "k", "", "get_obj"},
		{http.MethodHead, "b", "k", "", "head_obj"},
		{http.MethodDelete, "b", "k", "", "delete_obj"},
		{http.MethodPost, "b", "k", "restore", "restore_obj"},
		{http.MethodPost, "b", "k", "uploads", "multipart_create"},
		{http.MethodPut, "b", "k", "uploadId=u&partNumber=1", "multipart_upload"},
		{http.MethodGet, "b", "k", "uploadId=u", "multipart_list"},
		{http.MethodPost, "b", "k", "uploadId=u", "multipart_complete"},
		{http.MethodDelete, "b", "k", "uploadId=u", "multipart_abort"},
	}
	for _, tc := range cases {
		q, _ := url.ParseQuery(tc.query)
		if got := usageCategoryFor(tc.method, tc.bucket, tc.key, q); got != tc.want {
			t.Errorf("usageCategory(%s %q %q ?%s) = %q, want %q", tc.method, tc.bucket, tc.key, tc.query, got, tc.want)
		}
	}
}

func TestUsageStoreAggregatesInMemory(t *testing.T) {
	s := newUsageStore(nil, time.Hour)
	fixed := time.Date(2026, 12, 4, 12, 34, 0, 0, time.UTC)
	s.now = func() time.Time { return fixed }
	s.record("alice", "photos", "put_obj", usageDelta{BytesReceived: 100, Ops: 1, SuccessfulOps: 1})
	s.record("alice", "photos", "put_obj", usageDelta{BytesReceived: 50, Ops: 1, SuccessfulOps: 1})
	s.record("alice", "photos", "get_obj", usageDelta{BytesSent: 25, Ops: 1, SuccessfulOps: 1})
	if len(s.pending) != 2 {
		t.Fatalf("pending keys = %d, want 2", len(s.pending))
	}
	k := usageKey{Hour: fixed.Truncate(time.Hour), User: "alice", Bucket: "photos", Category: "put_obj"}
	if got := s.pending[k]; got.BytesReceived != 150 || got.Ops != 2 || got.SuccessfulOps != 2 {
		t.Fatalf("aggregated put_obj = %+v, want 150 bytes / 2 ops", got)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close on an unstarted store: %v", err)
	}
}

func TestParseUsageOptions(t *testing.T) {
	opts, err := parseUsageOptions([]string{
		"--uid", "alice", "--bucket=photos",
		"--start-date", "2026-12-01T00:00:00Z",
		"--end-date", "2026-12-08T00:00:00Z",
		"--show-entries=false", "--show-summary", "true",
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if opts.uid != "alice" || opts.bucket != "photos" || opts.showEntries || !opts.showSummary {
		t.Fatalf("unexpected options: %+v", opts)
	}
	if opts.start.Format(time.RFC3339) != "2026-12-01T00:00:00Z" ||
		opts.end.Format(time.RFC3339) != "2026-12-08T00:00:00Z" {
		t.Fatalf("unexpected time range: %s .. %s", opts.start, opts.end)
	}
	if _, err := parseUsageOptions([]string{"--bogus"}, true); err == nil {
		t.Fatal("unknown flag must be rejected")
	}
	if _, err := parseUsageOptions([]string{"--show-entries=false"}, false); err == nil {
		t.Fatal("show flags must be rejected for usage trim")
	}
	if _, err := parseUsageOptions([]string{
		"--start-date", "2026-12-08T00:00:00Z",
		"--end-date", "2026-12-01T00:00:00Z",
	}, true); err == nil {
		t.Fatal("reversed time range must be rejected")
	}
}

func TestBillingConfig(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://example/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_BILLING", "")
	t.Setenv("TAPEBERG_BILLING_FLUSH_SECONDS", "")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Billing {
		t.Fatal("billing must default to enabled")
	}
	if cfg.BillingFlushSeconds != defaultBillingFlushSeconds {
		t.Fatalf("flush interval = %d, want %d", cfg.BillingFlushSeconds, defaultBillingFlushSeconds)
	}
	t.Setenv("TAPEBERG_BILLING", "false")
	t.Setenv("TAPEBERG_BILLING_FLUSH_SECONDS", "42")
	cfg, err = LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Billing {
		t.Fatal("billing=false must disable accounting")
	}
	if cfg.BillingFlushSeconds != 42 {
		t.Fatalf("flush interval = %d, want 42", cfg.BillingFlushSeconds)
	}
	t.Setenv("TAPEBERG_BILLING_FLUSH_SECONDS", "0")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("zero flush interval must be rejected")
	}
}
