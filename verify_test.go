package main

import (
	"testing"
	"time"
)

func TestObjectDurabilityState(t *testing.T) {
	cases := []struct {
		name  string
		d     ObjectDurability
		safe  bool
		state string
	}{
		{
			name:  "single pending",
			d:     ObjectDurability{Completed: true, StorageClass: "STANDARD"},
			safe:  false,
			state: "pending",
		},
		{
			name:  "single on tape",
			d:     ObjectDurability{Completed: true, StorageClass: "GLACIER", PlacedParts: 1},
			safe:  true,
			state: "safe",
		},
		{
			name:  "glacier without placement is incomplete",
			d:     ObjectDurability{Completed: true, StorageClass: "GLACIER"},
			safe:  false,
			state: "incomplete",
		},
		{
			name:  "multipart partial",
			d:     ObjectDurability{Completed: true, StorageClass: "GLACIER", ExpectedParts: 3, PlacedParts: 2},
			safe:  false,
			state: "incomplete",
		},
		{
			name:  "multipart complete",
			d:     ObjectDurability{Completed: true, StorageClass: "GLACIER", ExpectedParts: 3, PlacedParts: 3},
			safe:  true,
			state: "safe",
		},
		{
			name:  "restored single stays safe",
			d:     ObjectDurability{Completed: true, StorageClass: "STANDARD", PlacedParts: 1},
			safe:  true,
			state: "safe",
		},
		{
			name:  "upload in progress",
			d:     ObjectDurability{Completed: false, StorageClass: "STANDARD"},
			safe:  false,
			state: "uploading",
		},
		{
			name:  "deleted",
			d:     ObjectDurability{Completed: true, Deleted: true, StorageClass: "GLACIER", PlacedParts: 1},
			safe:  false,
			state: "deleted",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.d.Safe(); got != tc.safe {
				t.Fatalf("Safe() = %v, want %v", got, tc.safe)
			}
			if got := tc.d.State(); got != tc.state {
				t.Fatalf("State() = %q, want %q", got, tc.state)
			}
		})
	}
}

func TestNewVerifyReport(t *testing.T) {
	objs := []ObjectDurability{
		{Key: "a", Completed: true, StorageClass: "GLACIER", PlacedParts: 1},
		{Key: "b", Completed: true, StorageClass: "STANDARD"},
		{Key: "c", Completed: true, StorageClass: "GLACIER", ExpectedParts: 2, PlacedParts: 1},
		{Key: "d", Completed: false, StorageClass: "STANDARD"},
	}
	r := newVerifyReport("bucket", "pre", objs)
	if r.Objects != 4 || r.Safe != 1 || r.Unsafe != 3 || r.Pending != 1 || r.Incomplete != 1 || r.Uploading != 1 {
		t.Fatalf("unexpected report counts: %+v", r)
	}
	if r.Durable {
		t.Fatal("report with unsafe objects must not be durable")
	}
	if r.Entries[0].PartsRequired != 1 || r.Entries[2].PartsRequired != 2 {
		t.Fatalf("unexpected required parts: %+v", r.Entries)
	}
}

func TestParseVerifyArgs(t *testing.T) {
	bucket, prefix, jsonOut, all, err := parseVerifyArgs([]string{"--json", "bucket", "--all", "pre/"})
	if err != nil {
		t.Fatal(err)
	}
	if bucket != "bucket" || prefix != "pre/" || !jsonOut || !all {
		t.Fatalf("unexpected parse: bucket=%q prefix=%q json=%v all=%v", bucket, prefix, jsonOut, all)
	}
	if _, _, _, _, err := parseVerifyArgs([]string{"--bogus", "bucket"}); err == nil {
		t.Fatal("unknown flag must be rejected")
	}
	if _, _, _, _, err := parseVerifyArgs(nil); err == nil {
		t.Fatal("missing bucket must be rejected")
	}
}

func TestVerifyEntryTimestamp(t *testing.T) {
	// JSON uses time.Time's RFC3339 representation; this guards the
	// field type so a future refactor does not silently emit a Go
	// duration or a Unix integer in the handoff report.
	e := verifyEntry{CreatedAt: time.Unix(0, 0).UTC()}
	if e.CreatedAt.Format(time.RFC3339) != "1970-01-01T00:00:00Z" {
		t.Fatalf("unexpected timestamp format %q", e.CreatedAt.Format(time.RFC3339))
	}
}
