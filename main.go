// Tapeberg: a personal Glacier on your own tape.
//
// Configuration comes from the environment (or /etc/tapeberg.conf /
// ~/.config/tapeberg.conf / $TAPEBERG_CONF):
//
//	TAPEBERG_DB_URL       required  postgres://... (see docs/database.md)
//	TAPEBERG_DRIVE        required  non-rewinding tape device, e.g. /dev/nst1
//	TAPEBERG_BUFFER       local cache dir (required for CACHE=file); for CACHE=s3 it is optional transient workspace
//	TAPEBERG_CHANGER      robot | manual (default robot)
//	TAPEBERG_CHANGER_DEV  /dev/sgN for robot mode (default: auto-discover)
//	TAPEBERG_ACK_DIR      prompt/ack dir for manual mode (default /run/tapeberg)
//	TAPEBERG_ACK_TIMEOUT  manual-changer prompt wait before giving up (default 1h)
//	TAPEBERG_TAPE_FLUSH_FILES  normal archive files per sync flush (default 200)
//	TAPEBERG_TAPE_FLUSH_BYTES  normal archive bytes per sync flush (default 32GB)
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/paulreece42/tapeberg/internal/cli"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/ops"
	"github.com/paulreece42/tapeberg/internal/s3"
	"github.com/paulreece42/tapeberg/internal/worker"
)

const usageText = `tapeberg — a personal Glacier on your own tape

usage:
  tapeberg ingest <src-path> [key] [--bucket B]   stage a file for archival into B's pool (default bucket: tapeberg)
  tapeberg backup-catalog           pg_dump the catalog to tape (plain + custom in one tar); prints tool-less recovery instructions
  tapeberg restore <key> [days] [--bucket B]   queue a Glacier-style restore (default 1 day, max 30)
  tapeberg get <key> [--bucket B]    cat a restored object to stdout
  tapeberg rm <key> [--bucket B]     soft-delete an object (tape bytes reclaimed at repack)
  tapeberg tape ls [--pool P] [--state S]   list tapes: pool, state, live/dead bytes
  tapeberg tape add <barcode> [capacity] [--pool P]  register a tape (capacity like 1500GB; default 1500GB, LTO-5; pool default $TAPEBERG_POOL)
  tapeberg tape mv <barcode>... --to <pool>   move tapes (and the objects on them) to another pool/library
  tapeberg tape set-state <barcode> active|full|retired   e.g. stop writes to a tape, or retire an empty one
  tapeberg tape reprieve <barcode> [--clear]   exclude a tape from new archive placement (or clear)
  tapeberg tape safe-to-destroy <barcode>   exit 0 only when the catalog proves the tape can be erased safely
  tapeberg tape repack <barcode> [--dry-run] [--no-destroy] [--resume]   drain, re-archive, verify, and self-reuse a tape
  tapeberg tape reuse <barcode>      put a retired, fully dead tape back in service (erase it first)
  tapeberg tape rm <barcode>... [--force]   unregister a tape from the catalog (retired, or --force for a never-written one)
  tapeberg pool ls                   list pools: tapes by state, bound buckets, usage, EC policy
  tapeberg pool add <name> [--description X]   create a pool (then run a worker with TAPEBERG_POOL=<name>)
  tapeberg pool rm <name>            remove an unused pool (no tapes, buckets or queued work)
  tapeberg pool set <name> --ec-k 2 --ec-m 1   RAIT stripe per archive (or --no-ec)
  tapeberg bucket ls                 list buckets: bound pool, owner, object counts
  tapeberg bucket create <name> --pool P [--owner UID]   create a bucket bound to pool P
  tapeberg bucket set-pool <name> <pool>   rebind: new archives go to <pool>; existing objects stay put
  tapeberg bucket rm <name>          remove a bucket that never held objects
  tapeberg user <subcommand>         manage S3 users (add/rm/ls/info/suspend/unsuspend; --full-name, --email, --admin)
  tapeberg key <subcommand>         manage S3 keys (add --uid, rm --access-key; users may hold several)
  tapeberg status                    catalog + queue summary
  tapeberg version                   print version, commit, and dirty flag
  tapeberg verify <bucket> [prefix] [--json] [--all]   report whether objects are durable on tape (exit 1 if any are not)
  tapeberg usage show [--uid U] [--bucket B] [--start-date T] [--end-date T]   RGW-style hourly usage JSON for billing
  tapeberg usage trim [--uid U] [--bucket B] [--start-date T] [--end-date T]   delete selected hourly rollups
  tapeberg worker                   drain archive/restore queues once (run from cron)
  tapeberg s3 [listen-addr]          serve the S3/Glacier wire protocol (default :7333)
  tapeberg doctor [--notify-test]    readiness check (catalog, drive, changer, notifier)
  tapeberg ack <what>                acknowledge a manual-changer prompt
`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "tapeberg:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if err := config.LoadConfEnv(); err != nil {
		return fmt.Errorf("conf: %w", err)
	}
	logx.Init()
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		fmt.Print(usageText)
		return nil
	}
	cmd, rest := args[0], args[1:]

	// ack does not need the catalog or a drive.
	if cmd == "ack" {
		if len(rest) != 1 {
			return fmt.Errorf("usage: tapeberg ack <what>")
		}
		return cli.RunAck(rest[0])
	}

	// version does not need the catalog or a drive.
	if cmd == "version" {
		if len(rest) != 0 {
			return fmt.Errorf("usage: tapeberg version")
		}
		return cli.PrintVersion(os.Stdout)
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	switch cmd {
	case "ingest":
		bucket, explicit := cli.BucketFlag(rest)
		pos := cli.PositionalArgs(rest)
		if len(pos) < 1 || len(pos) > 2 {
			return fmt.Errorf("usage: tapeberg ingest <src-path> [key] [--bucket B]")
		}
		key := filepath.Base(pos[0])
		if len(pos) == 2 {
			key = pos[1]
		}
		if key != filepath.Base(key) {
			return fmt.Errorf("key must not contain path separators (v0)")
		}
		if err := s3.CheckObjectKey(key); err != nil {
			return err
		}
		return cli.Ingest(cfg, bucket, explicit, pos[0], key)
	case "restore":
		bucket, _ := cli.BucketFlag(rest)
		pos := cli.PositionalArgs(rest)
		if len(pos) < 1 || len(pos) > 2 {
			return fmt.Errorf("usage: tapeberg restore <key> [days] [--bucket B]")
		}
		days := 1
		if len(pos) == 2 {
			days, err = strconv.Atoi(pos[1])
			if err != nil || days < 1 || days > 30 {
				return fmt.Errorf("days must be an integer 1-30")
			}
		}
		return cli.Restore(cfg, bucket, pos[0], days)
	case "get":
		bucket, _ := cli.BucketFlag(rest)
		pos := cli.PositionalArgs(rest)
		if len(pos) != 1 {
			return fmt.Errorf("usage: tapeberg get <key> [--bucket B]")
		}
		return cli.Get(cfg, bucket, pos[0])
	case "tape":
		return cli.Tape(cfg, rest)
	case "user":
		return cli.User(cfg, rest)
	case "key":
		return cli.Key(cfg, rest)
	case "rm":
		bucket, _ := cli.BucketFlag(rest)
		pos := cli.PositionalArgs(rest)
		if len(pos) != 1 {
			return fmt.Errorf("usage: tapeberg rm <key> [--bucket B]")
		}
		return cli.Rm(cfg, bucket, pos[0])
	case "pool":
		return cli.Pool(cfg, rest)
	case "bucket":
		return cli.Bucket(cfg, rest)
	case "backup-catalog":
		if len(cli.PositionalArgs(rest)) > 0 {
			return fmt.Errorf("usage: tapeberg backup-catalog")
		}
		return ops.BackupCatalog(cfg, config.EnvIntDefault("TAPEBERG_BACKUP_TIMEOUT_MIN", ops.CatalogDumpTimeoutDefault))
	case "status":
		return cli.Status(cfg)
	case "verify":
		return cli.Verify(cfg, rest)
	case "usage":
		return cli.Usage(cfg, rest)
	case "worker":
		return worker.Run(cfg)
	case "s3":
		listen := ""
		if len(rest) > 1 {
			return fmt.Errorf("usage: tapeberg s3 [listen-addr]")
		}
		if len(rest) == 1 {
			listen = rest[0]
		}
		return s3.Serve(cfg, listen)
	case "doctor":
		return ops.Doctor(cfg, rest)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n%s", cmd, usageText)
		os.Exit(2)
	}
	return nil
}
