package cli

import "testing"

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
