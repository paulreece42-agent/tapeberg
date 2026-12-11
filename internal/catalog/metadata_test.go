package catalog

import (
	"reflect"
	"testing"
)

func TestUserMetadataJSONRoundTrip(t *testing.T) {
	in := map[string]string{
		"rgwx-source-mtime": "1700000000",
		"rgwx-source-key":   "bucket/key",
	}
	out := DecodeUserMetadata([]byte(EncodeUserMetadata(in)))
	if !reflect.DeepEqual(out, in) {
		t.Fatalf("round trip = %#v, want %#v", out, in)
	}
	if got := DecodeUserMetadata([]byte("{}")); len(got) != 0 {
		t.Fatalf("empty object should decode to empty map, got %#v", got)
	}
	if got := DecodeUserMetadata(nil); got != nil {
		t.Fatalf("nil column should decode to nil map, got %#v", got)
	}
}
