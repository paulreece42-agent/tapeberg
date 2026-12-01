package main

// backup-catalog catalogs its own survival kit: a plain-SQL pg_dump of
// the catalog schema, compressed with gzip, archived to tape through
// the ordinary (non-EC) worker path — then it prints tool-less
// disaster-recovery instructions to stdout, written so the printout is
// the only artifact needed to get a lost catalog back (cron + mail
// friendly: everything actionable is plain text).
//
// Why these choices: EC pools are refused (the request explicitly wants
// recovery achievable without assembling shards); the dump is plain SQL
// rather than pg_dump's custom format so recovery needs only zcat and
// psql, never matching pg_restore versions; and the on-tape object is a
// raw byte stream behind one filemark (see writeTapeFile), which a bare
// `mt fsf` + `dd` can retrieve.

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"text/template"
	"time"
)

const catalogBackupBucket = "_catalog"

// catalogDumpTimeoutDefault caps how long the command waits for the
// worker to move the dump to tape before failing loudly (env
// TAPEBERG_BACKUP_TIMEOUT_MIN, 0 disables the cap).
const catalogDumpTimeoutDefault = 30

type catalogBackupDoc struct {
	DateUTC    string
	Key        string
	Bucket     string
	Size       int64
	SHA256     string
	Schema     string
	Pool       string
	Tape       string // barcode
	Filenumber int64  // 1-based tape file number of the dump stream
	FsfCount   int64  // files to skip past: Filenumber-1 (0 = first file)
	Device     string // cfg.Drive when configured; empty → placeholders
	Objects    int64  // live object rows covered by the dump (assertable)
	Placements int64  // tape_files rows covered by the dump (assertable)
}

func cmdBackupCatalog(cfg Config, timeoutMin int) error {
	db, err := openDB(cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()

	// The backup bucket is system-owned (owner 0) in this rig's pool.
	if err := createBucketIfAbsent(db, catalogBackupBucket, cfg.Pool, 0); err != nil {
		return fmt.Errorf("ensuring bucket %s: %w", catalogBackupBucket, err)
	}
	pool, err := bucketPool(db, catalogBackupBucket)
	if err != nil {
		return err
	}
	if pool != cfg.Pool {
		return fmt.Errorf("bucket %s archives to pool %q but this process serves pool %q (TAPEBERG_POOL) — rebind it with 'tapeberg bucket set-pool %s %s'",
			catalogBackupBucket, pool, cfg.Pool, catalogBackupBucket, cfg.Pool)
	}
	// Tool-less recovery is only possible for a single-copy layout: an
	// EC pool would need shard reassembly the instructions cannot ask a
	// bare-bones client to do. Refuse loudly instead of writing a
	// recovery document that quietly lies.
	if ec, err := poolEC(db, pool); err != nil {
		return err
	} else if ec != nil {
		return fmt.Errorf("pool %q uses erasure coding — backup-catalog refuses it: the printed recovery steps dd single files and cannot reassemble shards. Bind %s to a plain pool with 'tapeberg bucket set-pool %s <plain-pool>'",
			pool, catalogBackupBucket, catalogBackupBucket)
	}

	// 1. Dump + compress into a temp dir under the staging buffer (same
	// filesystem rules as any staged upload; removed on exit).
	tmpDir, err := os.MkdirTemp(cfg.BufferDir, "catalog-dump-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)
	dumpPath := tmpDir + "/catalog-backup.sql"
	if err := runPgDump(cfg, dumpPath); err != nil {
		return err
	}
	key := fmt.Sprintf("catalog-backup-%s.sql.gz", time.Now().UTC().Format("20060102T150405Z"))
	// Row counts the dump contains ("at dump time"): the instructions
	// become assertable — on restore these counts must reappear.
	var objects, placements int64
	if err := db.QueryRow(`SELECT
		(SELECT count(*) FROM objects WHERE deleted_at IS NULL),
		(SELECT count(*) FROM tape_files)`).Scan(&objects, &placements); err != nil {
		return err
	}

	// 2. Archive it the usual way (staging → buffer → tape via the
	// worker). Same path as `tapeberg ingest`, identical catalog rows.
	in, err := os.Open(dumpPath)
	if err != nil {
		return err
	}
	obj, err := ingestStream(db, cfg, catalogBackupBucket, key, in, pool, 0)
	in.Close()
	if err != nil {
		return err
	}
	fmt.Printf("queued %s into bucket %s (%d bytes, sha256 %s) — waiting for the worker to write it to tape...\n",
		key, catalogBackupBucket, obj.Size, obj.SHA256)

	// 3. Wait for the object to reach tape (GLACIER), then read its
	// placement — the instructions are meaningless until the bytes are
	// really there, and stale "here's a tape number" text is worse than
	// a loud failure.
	tape, fileNo, err := waitForCatalogBackupPlacement(db, obj.ID, timeoutMin)
	if err != nil {
		return err
	}
	doc := catalogBackupDoc{
		DateUTC:    time.Now().UTC().Format("2006-01-02 15:04 UTC"),
		Key:        key,
		Bucket:     catalogBackupBucket,
		Size:       obj.Size,
		SHA256:     obj.SHA256,
		Schema:     cfg.Schema,
		Pool:       pool,
		Tape:       tape,
		Filenumber: fileNo,
		FsfCount:   fileNo - 1,
		Device:     cfg.Drive,
		Objects:    objects,
		Placements: placements,
	}
	return renderCatalogRecoveryDoc(os.Stdout, doc)
}

// runPgDump writes a plain-text dump of cfg.Schema (gzipped) to path.
// Plain SQL over -Fc: recovery must not depend on a matching pg_restore
// version, only on gunzip and psql.
func runPgDump(cfg Config, path string) error {
	dumpStderr := &errBuffer{}
	gzStderr := &errBuffer{}
	dump := exec.Command("pg_dump", "--no-owner", "--no-privileges",
		"--format=plain", "-n", cfg.Schema, cfg.DBURL)
	dump.Stderr = dumpStderr
	pgDumpOut, err := dump.StdoutPipe()
	if err != nil {
		return err
	}
	gz := exec.Command("gzip", "-1")
	gz.Stdin = pgDumpOut
	gz.Stderr = gzStderr
	out, err := os.Create(path)
	if err != nil {
		return err
	}
	defer out.Close()
	gz.Stdout = out
	if err := gz.Start(); err != nil {
		return fmt.Errorf("starting gzip: %w", err)
	}
	if err := dump.Start(); err != nil {
		pgDumpOut.Close() // release gzip's stdin so it can exit
		_ = gz.Wait()
		return fmt.Errorf("starting pg_dump: %w", err)
	}
	if err := dump.Wait(); err != nil {
		pgDumpOut.Close() // unblock gzip so it exits after draining
		_ = gz.Wait()
		return fmt.Errorf("pg_dump failed: %v: %s", err, dumpStderr.String())
	}
	pgDumpOut.Close()
	if err := gz.Wait(); err != nil {
		return fmt.Errorf("gzip failed: %v: %s", err, gzStderr.String())
	}
	return nil
}

type errBuffer struct{ b []byte }

func (e *errBuffer) Write(p []byte) (int, error) {
	e.b = append(e.b, p...)
	return len(p), nil
}

func (e *errBuffer) String() string { return string(e.b) }

// waitForCatalogBackupPlacement polls until the object is fully on tape
// (storage class GLACIER), then returns its tape barcode and 1-based
// tape file number. Fails loudly: a silently-waiting backup command
// would leave the cron output empty, but a stale or missing placement
// is worse than an error, so both are surfaced. timeoutMinutes 0 = no
// deadline (the worker owns the tape; it may legitimately be busy).
func waitForCatalogBackupPlacement(db *sql.DB, objectID int64, timeoutMinutes int) (string, int64, error) {
	var deadline time.Time
	if timeoutMinutes > 0 {
		deadline = time.Now().Add(time.Duration(timeoutMinutes) * time.Minute)
	}
	for {
		class := ""
		live := false
		err := db.QueryRow(`SELECT storage_class, (disk_path IS NULL AND storage_class = 'GLACIER')
			FROM objects WHERE id = $1 AND deleted_at IS NULL`, objectID).Scan(&class, &live)
		if err != nil {
			return "", 0, err
		}
		if live && class == "GLACIER" {
			var tape string
			var fileNo int64
			err := db.QueryRow(`
				SELECT t.barcode, tf.archive_id
				FROM tape_files tf JOIN tapes t ON t.id = tf.tape_id
				WHERE tf.object_id = $1 AND tf.part_number = 1`, objectID).Scan(&tape, &fileNo)
			if errors.Is(err, sql.ErrNoRows) {
				return "", 0, fmt.Errorf("object %d is GLACIER but has no tape_files placement — catalog inconsistency; refusing to print instructions", objectID)
			}
			if err != nil {
				return "", 0, err
			}
			return tape, fileNo, nil
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return "", 0, fmt.Errorf("dump is not on tape after %d minute(s) — its archive request is still pending (worker running? tape space?). Free media or run one worker pass, then re-run backup-catalog once the queue drains", timeoutMinutes)
		}
		time.Sleep(2 * time.Second)
	}
}

const catalogRecoveryTemplate = `# TAPEBERG CATALOG DISASTER RECOVERY INSTRUCTIONS

Generated {{.DateUTC}} by tapeberg backup-catalog.

## What is stored, and where

A complete logical dump of the tapeberg catalog (Postgres schema
{{.Schema}}), compressed with gzip. It was written to tape
**{{.Tape}}** as an ordinary object, key {{.Key}} in bucket
{{.Bucket}} ({{.Size}} bytes on tape: one raw byte stream behind a
single tape filemark — not an archive; plain dd reads it back).

- SHA-256 of the dump file (verify after reading): {{.SHA256}}
- Tape: **{{.Tape}}**, physical tape file number {{.Filenumber}}
  (tape files count from the beginning of the tape, starting at 1).
- Contents at dump time: {{.Objects}} live object rows, {{.Placements}}
  tape placement rows. After a restore these counts must match.

## Recovering (any Linux box with mt, dd, gzip and PostgreSQL)

1. Load tape **{{.Tape}}** into the drive and CONFIRM the cartridge label
   matches the barcode — mixed-up carts are the classic recovery failure.
2. Find the drive's NON-rewinding device node: lsscsi -g — the tape entry's
   non-rewinding path (ends in nst, e.g. /dev/nst0). Every command below
   uses that node; the rewinding /dev/stN name would undo the positioning.
3. Rewind the tape:
       mt -f {{.Device}} rewind
4. Skip forward to the dump. It is tape file {{.Filenumber}}, and
   files are 1-based, so skip {{.FsfCount}} file(s) with mt fsf; after
   {{.FsfCount}} skip(s) the head sits exactly on it:{{if .FsfCount}}
       mt -f {{.Device}} fsf {{.FsfCount}}{{else}}
       (it is the first file on the tape; nothing to skip){{end}}
5. Read it. dd stops when reading returns zero at the filemark:
       dd if={{.Device}} bs=262144 of={{.Key}}
6. Verify BEFORE trusting it:
       sha256sum {{.Key}}
   It MUST print {{.SHA256}}. If it does not, stop: check the cartridge
   barcode, then the adjacent file numbers — off-by-one positioning is
   the classic error.
7. Load the dump into a fresh database (createdb comes with postgresql
   client tools):
       createdb tapeberg
       zcat {{.Key}} | psql -d tapeberg
8. Point TAPEBERG_DB_URL at the restored database and sanity check:
       tapeberg status
       tapeberg doctor
   The rebuilt catalog carries every tape placement (tape_files), so
   tapeberg restore and the S3 interface work as before. The only data
   NOT covered: objects still staged in the disk buffer — archived
   objects (GLACIER) are all in the dump.

## Notes

- The dump describes placements; it does NOT contain tape data. The
  tapes themselves are the other half of the backup. Store the latest
  backup tape(s) away from this machine.
- Keep at least the two most recent backups before recycling any tape.
- One line of plain curl-free truth: everything above needs only mt,
  dd, zcat and psql — no tapeberg binaries, no matching pg_restore
  versions.
- Cron form: tapeberg backup-catalog | mail -s 'tapeberg catalog backup' you@example.com
`

// renderCatalogRecoveryDoc prints the tool-less recovery instructions.
// Every number comes from the catalog row written moments ago; the
// template's arithmetic (fsf = filenumber - 1) is pinned in up tests so
// the printout can never quietly lie about positioning.
func renderCatalogRecoveryDoc(w io.Writer, d catalogBackupDoc) error {
	doc := d
	if doc.Device == "" {
		doc.Device = "/dev/nst0"
	}
	tmpl, err := template.New("recovery").Parse(catalogRecoveryTemplate)
	if err != nil {
		return err
	}
	return tmpl.Execute(w, doc)
}
