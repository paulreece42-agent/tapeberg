package catalog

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
	r := NewVerifyReport("bucket", "pre", objs)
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

func TestVerifyEntryTimestamp(t *testing.T) {
	e := VerifyEntry{CreatedAt: time.Unix(0, 0).UTC()}
	if e.CreatedAt.Format(time.RFC3339) != "1970-01-01T00:00:00Z" {
		t.Fatalf("unexpected timestamp format %q", e.CreatedAt.Format(time.RFC3339))
	}
}
