package catalog

import (
	"testing"

	"github.com/lib/pq"
)

func TestPQArrayNilVsEmpty(t *testing.T) {
	// Guard against the pq.Array(nil) -> SQL NULL trap where
	// `id != ALL(NULL)` rejects every tape row.
	v, err := pq.Array([]int64{}).Value()
	if err != nil {
		t.Fatal(err)
	}
	if v != "{}" {
		t.Fatalf("pq.Array([]int64{}).Value() = %#v, want \"{}\"", v)
	}
	vNil, err := pq.Array([]int64(nil)).Value()
	if err != nil {
		t.Fatal(err)
	}
	if vNil != nil {
		t.Fatalf("expected pq.Array(nil) to yield nil Value(), got %#v", vNil)
	}
}
