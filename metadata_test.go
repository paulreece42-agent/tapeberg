package main

import (
	"net/http"
	"reflect"
	"testing"
)

func TestUserMetadataFromHeader(t *testing.T) {
	h := http.Header{}
	h.Add("X-Amz-Meta-Rgwx-Source-Mtime", "1700000000")
	h.Add("X-Amz-Meta-Rgwx-Source-Key", "bucket/key")
	h.Add("X-Amz-Meta-Empty", "")
	h.Add("Content-Type", "text/plain") // not metadata

	got := userMetadataFromHeader(h)
	want := map[string]string{
		"rgwx-source-mtime": "1700000000",
		"rgwx-source-key":   "bucket/key",
		"empty":             "",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("userMetadataFromHeader = %#v, want %#v", got, want)
	}
	if got := userMetadataFromHeader(http.Header{}); got != nil {
		t.Fatalf("empty headers should yield nil metadata, got %#v", got)
	}
}

func TestUserMetadataJSONRoundTrip(t *testing.T) {
	in := map[string]string{
		"rgwx-source-mtime": "1700000000",
		"rgwx-source-key":   "bucket/key",
	}
	out := decodeUserMetadata([]byte(encodeUserMetadata(in)))
	if !reflect.DeepEqual(out, in) {
		t.Fatalf("round trip = %#v, want %#v", out, in)
	}
	if got := decodeUserMetadata([]byte("{}")); len(got) != 0 {
		t.Fatalf("empty object should decode to empty map, got %#v", got)
	}
	if got := decodeUserMetadata(nil); got != nil {
		t.Fatalf("nil column should decode to nil map, got %#v", got)
	}
}
