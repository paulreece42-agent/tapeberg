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

func TestParseTapeRepackArgs(t *testing.T) {
	bc, dry, noDest, resume, err := parseTapeRepackArgs([]string{"--dry-run", "TB0001L5", "--no-destroy", "--resume"})
	if err != nil {
		t.Fatal(err)
	}
	if bc != "TB0001L5" || !dry || !noDest || !resume {
		t.Fatalf("unexpected parse: bc=%q dry=%v noDest=%v resume=%v", bc, dry, noDest, resume)
	}
	if _, _, _, _, err := parseTapeRepackArgs([]string{"--bogus", "TB0001L5"}); err == nil {
		t.Fatal("unknown flag must be rejected")
	}
	if _, _, _, _, err := parseTapeRepackArgs(nil); err == nil {
		t.Fatal("missing barcode must be rejected")
	}
	if _, _, _, _, err := parseTapeRepackArgs([]string{"TB0001L5", "TB0002L5"}); err == nil {
		t.Fatal("extra positional arg must be rejected")
	}
}

func TestParseTapeReprieveArgs(t *testing.T) {
	bc, clr, err := parseTapeReprieveArgs([]string{"--clear", "TB0001L5"})
	if err != nil || bc != "TB0001L5" || !clr {
		t.Fatalf("got bc=%q clear=%v err=%v", bc, clr, err)
	}
	bc, clr, err = parseTapeReprieveArgs([]string{"TB0001L5"})
	if err != nil || bc != "TB0001L5" || clr {
		t.Fatalf("got bc=%q clear=%v err=%v", bc, clr, err)
	}
	if _, _, err := parseTapeReprieveArgs([]string{"--bogus", "TB0001L5"}); err == nil {
		t.Fatal("unknown flag must be rejected")
	}
}
