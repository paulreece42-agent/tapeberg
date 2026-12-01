package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRecoveryDocArithmetic(t *testing.T) {
	var buf bytes.Buffer
	err := renderCatalogRecoveryDoc(&buf, catalogBackupDoc{
		DateUTC:    "2026-12-01 02:00 UTC",
		Key:        "catalog-backup-20261201T020000Z.tar",
		Bucket:     "_catalog",
		Size:       12345,
		SHA256:     "tarsha123",
		Schema:     "public",
		Pool:       "vtl",
		Tape:       "000123L5",
		Filenumber: 7,
		FsfCount:   6,
		Device:     "/dev/nst0",
		PlainName:  "catalog-backup-20261201T020000Z.sql.gz",
		PlainSHA:   "plainsha456",
		CustomName: "catalog-backup-20261201T020000Z.dump",
		CustomSHA:  "customsha789",
	})
	if err != nil {
		t.Fatal(err)
	}
	doc := buf.String()
	// fsf count must be FileNo-1 — an off-by-one here strands a real
	// recovery on the wrong file.
	if !strings.Contains(doc, "fsf 6\n") {
		t.Fatalf("doc must instruct 'mt fsf 6' for file 7, doc:\n%s", doc)
	}
	for _, want := range []string{
		"000123L5",
		"tar -xvf /dev/nst0", // tar straight off the device: the user-facing ask
		"bs=262144",          // dd fallback stays documented
		"catalog-backup-20261201T020000Z.tar",
		"plainsha456", "customsha789", "tarsha123",
		"zcat", "psql -d tapeberg", "pg_restore", "lsscsi", "rewind",
		"Tape: **000123L5**, physical tape file number 7",
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("recovery doc missing %q", want)
		}
	}
}

func TestRecoveryDocFirstFileHasNoFsf(t *testing.T) {
	var buf bytes.Buffer
	err := renderCatalogRecoveryDoc(&buf, catalogBackupDoc{
		Key: "k", Bucket: "_catalog", SHA256: "s", Schema: "public",
		Pool: "p", Tape: "T", Filenumber: 1, FsfCount: 0,
		PlainName: "p", PlainSHA: "ps", CustomName: "c", CustomSHA: "cs",
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "mt fsf") && !strings.Contains(buf.String(), "nothing to skip") {
		t.Fatalf("file 1 must not be given an fsf skip:\n%s", buf.String())
	}
}

func TestRunPgDumpFailsLoudly(t *testing.T) {
	// No live Postgres needed: with an unreachable DB BOTH dumps must
	// fail loudly — a silent success writing an empty tar would print
	// recovery instructions for bytes that contain nothing.
	cfg := Config{Schema: "public", DBURL: "postgres://127.0.0.1:1/nope"}
	dir := t.TempDir()
	if err := runPgDump(cfg, dir+"/d.sql.gz", dir+"/d.dump"); err == nil {
		t.Fatal("runPgDump on an unreachable database must fail loudly")
	}
}
