package catalog

import (
	"testing"
	"time"
)

func TestSummarizeRepackFiles(t *testing.T) {
	t1 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)
	files := []RepackFile{
		{ID: 1, Size: 100, State: "pending", UpdatedAt: t1},
		{ID: 2, Size: 200, State: "spilled", UpdatedAt: t2},
		{ID: 3, Size: 300, State: "moved", UpdatedAt: t1},
		{ID: 4, Size: 400, State: "verified", UpdatedAt: t1},
		{ID: 5, Size: 500, State: "spilled", ObjectDeleted: true, UpdatedAt: t2.Add(time.Minute)},
	}
	s := SummarizeRepackFiles(files)
	if s.Total != 4 || s.Deleted != 1 {
		t.Fatalf("total/deleted = %d/%d, want 4/1", s.Total, s.Deleted)
	}
	if s.Pending != 1 || s.Spilled != 1 || s.Moved != 1 || s.Verified != 1 {
		t.Fatalf("counts = %+v", s)
	}
	if s.TotalBytes != 1000 || s.SpilledBytes != 900 || s.MovedBytes != 700 {
		t.Fatalf("bytes = %+v", s)
	}
	if !s.LatestUpdate.Equal(t2) {
		t.Fatalf("LatestUpdate = %s, want %s (deleted rows ignored)", s.LatestUpdate, t2)
	}
}

func TestSafeToDestroyReportSafe(t *testing.T) {
	if !(SafeToDestroyReport{}).Safe() {
		t.Fatal("empty blockers should be safe")
	}
	r := SafeToDestroyReport{Blockers: []string{"1 live file"}}
	if r.Safe() {
		t.Fatal("report with blockers must not be safe")
	}
}
