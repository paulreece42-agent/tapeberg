package main

import (
	"net/http"
	"testing"
)

func TestIsCloudTierRequest(t *testing.T) {
	if isCloudTierRequest(http.Header{}) {
		t.Fatal("empty headers must not be treated as cloud-tier")
	}
	h := http.Header{}
	h.Set("x-rgw-cloud", "true")
	if !isCloudTierRequest(h) {
		t.Fatal("x-rgw-cloud: true should mark a cloud-tier request")
	}
	h = http.Header{}
	h.Set("X-Amz-Meta-Rgwx-Source-Key", "bucket/key")
	if !isCloudTierRequest(h) {
		t.Fatal("rgwx-source-key metadata should mark a cloud-tier request")
	}
	h = http.Header{}
	h.Set("X-Amz-Meta-Other", "value")
	if isCloudTierRequest(h) {
		t.Fatal("unrelated metadata must not mark a cloud-tier request")
	}
}

func TestMultipartETagFromRequest(t *testing.T) {
	req := completeMultipartXML{Parts: []completePartXML{{PartNumber: 1, ETag: `""`}}}
	if got, want := multipartETagFromRequest(req), "d41d8cd98f00b204e9800998ecf8427e-1"; got != want {
		t.Fatalf("multipartETagFromRequest = %q, want %q", got, want)
	}
	req.Parts[0].ETag = "not-hex"
	if got := multipartETagFromRequest(req); got != "" {
		t.Fatalf("invalid ETag should return empty, got %q", got)
	}
}
