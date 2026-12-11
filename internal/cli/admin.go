package cli

import (
	"bufio"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/tape"
	"github.com/paulreece42/tapeberg/internal/worker"
)

func Tape(cfg config.Config, args []string) error {
	const usage = "usage: tapeberg tape ls [--pool P] [--state S] | add <barcode> [capacity] [--pool P] | mv <barcode>... --to <pool> | set-state <barcode> active|full|retired | reprieve <barcode> [--clear] | safe-to-destroy <barcode> | repack <barcode> [--dry-run] [--no-destroy] [--resume] | reuse <barcode> | rm <barcode>... [--force]"
	if len(args) < 1 {
		return errors.New(usage)
	}
	return withDB(cfg, func(db *sql.DB) error {
		switch args[0] {
		case "ls":
			pool, _ := FlagValue(args, "--pool")
			state, _ := FlagValue(args, "--state")
			tapes, err := catalog.ListTapes(db, pool, state)
			if err != nil {
				return err
			}
			for _, t := range tapes {
				st := t.State
				if t.Cleaning {
					st += " (cleaning)"
				}
				if t.Reprieved {
					st += " (reprieved)"
				}
				dead := t.Written - t.LiveBytes
				if dead < 0 {
					dead = 0
				}
				fmt.Printf("%s\tpool %s\t%s\t%s written of %s\t%d live file(s), %s live, %s dead\n",
					t.Barcode, t.Pool, st, catalog.HumanBytes(t.Written), catalog.HumanBytes(t.CapacityBytes),
					t.LiveFiles, catalog.HumanBytes(t.LiveBytes), catalog.HumanBytes(dead))
			}
			return nil
		case "add":
			pos := PositionalArgs(args[1:])
			if len(pos) < 1 || len(pos) > 2 {
				return fmt.Errorf("usage: tapeberg tape add <barcode> [capacity] [--pool P]")
			}
			capacity := int64(1500000000000) // LTO-5 native nominal
			if len(pos) == 2 {
				var err error
				if capacity, err = parseCapacity(pos[1]); err != nil {
					return err
				}
			}
			pool := cfg.Pool
			if p, ok := FlagValue(args, "--pool"); ok {
				pool = p
			}
			if err := catalog.AddTape(db, pos[0], pool, capacity); err != nil {
				return err
			}
			fmt.Printf("registered tape %s (pool %s, capacity hint %s — EOM is authoritative)\n", pos[0], pool, catalog.HumanBytes(capacity))
			fmt.Printf("next: put it in the library that serves pool %s, then 'tapeberg doctor' there\n", pool)
			return nil
		case "mv":
			to, ok := FlagValue(args, "--to")
			barcodes := PositionalArgs(args[1:])
			if !ok || to == "" || len(barcodes) == 0 {
				return fmt.Errorf("usage: tapeberg tape mv <barcode>... --to <pool>")
			}
			live, err := catalog.MoveTapes(db, barcodes, to)
			if err != nil {
				return err
			}
			fmt.Printf("moved %s to pool %s\n", strings.Join(barcodes, ", "), to)
			if live > 0 {
				fmt.Printf("they hold %d live file(s): the cartridge(s) must now sit in the library that serves pool %s —\n", live, to)
				fmt.Println("restores of their objects are queued there from now on")
			}
			return nil
		case "set-state":
			if len(args) != 3 {
				return fmt.Errorf("usage: tapeberg tape set-state <barcode> active|full|retired")
			}
			if err := catalog.SetTapeState(db, args[1], args[2]); err != nil {
				return err
			}
			fmt.Printf("tape %s is now %s\n", args[1], args[2])
			return nil
		case "reprieve":
			barcode, clearFlag, err := parseTapeReprieveArgs(args[1:])
			if err != nil {
				return err
			}
			if err := catalog.SetTapeReprieved(db, barcode, !clearFlag); err != nil {
				return err
			}
			if clearFlag {
				fmt.Printf("tape %s reprieve cleared (eligible for new writes again)\n", barcode)
			} else {
				fmt.Printf("tape %s reprieved (excluded from new archive placement)\n", barcode)
			}
			return nil
		case "safe-to-destroy":
			if len(args) != 2 || strings.HasPrefix(args[1], "--") {
				return fmt.Errorf("usage: tapeberg tape safe-to-destroy <barcode>")
			}
			rep, err := catalog.CheckSafeToDestroy(db, args[1])
			if err != nil {
				return err
			}
			if rep.Safe() {
				fmt.Printf("SAFE: %s has 0 live files, 0 in-flight requests, and no unmoved repack files (state=%s)\n",
					rep.Barcode, rep.State)
				return nil
			}
			fmt.Printf("UNSAFE: %s cannot be destroyed:\n", rep.Barcode)
			for _, b := range rep.Blockers {
				fmt.Printf("  - %s\n", b)
			}
			return fmt.Errorf("tape %s is not safe to destroy (%d blocker(s))", rep.Barcode, len(rep.Blockers))
		case "repack":
			barcode, dryRun, noDestroy, resume, err := parseTapeRepackArgs(args[1:])
			if err != nil {
				return err
			}
			var ch tape.Changer
			if !dryRun {
				ch, err = tape.NewChanger(cfg)
				if err != nil {
					return err
				}
			}
			opts := worker.RepackOptions{
				DryRun:        dryRun,
				NoDestroy:     noDestroy,
				Resume:        resume,
				NotifyHeadsUp: !dryRun,
				Out:           os.Stdout,
				ConfirmResume: func(sum catalog.RepackJournalSummary) error {
					fmt.Printf("in-flight repack found for %s (%d live file(s): %d pending, %d spilled, %d moved, %d verified; last update %s)\n",
						barcode, sum.Total, sum.Pending, sum.Spilled, sum.Moved, sum.Verified, sum.LatestUpdate.Format("2006-01-02 15:04:05"))
					fmt.Print("resume this repack? [y/N]: ")
					line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
					ans := strings.ToLower(strings.TrimSpace(line))
					if ans != "y" && ans != "yes" {
						return fmt.Errorf("aborted (pass --resume to resume directly)")
					}
					return nil
				},
			}
			return worker.RepackTapeByBarcode(db, cfg, ch, barcode, opts)
		case "reuse":
			if len(args) != 2 {
				return fmt.Errorf("usage: tapeberg tape reuse <barcode>")
			}
			dropped, err := catalog.ReuseTape(db, args[1])
			if err != nil {
				return err
			}
			fmt.Printf("tape %s is active again (empty in the catalog; %d stale placement row(s) of deleted objects dropped)\n", args[1], dropped)
			fmt.Printf("recommended before it's written: 'mt -f <drive> erase' — the deleted data is still physically on it\n")
			fmt.Println("and occupies capacity until erased (new writes append after it and stay correct)")
			return nil
		case "rm":
			force := false
			var toks []string
			for _, a := range args[1:] {
				if a == "--force" {
					force = true
					continue
				}
				toks = append(toks, a)
			}
			barcodes := PositionalArgs(toks)
			if len(barcodes) == 0 {
				return fmt.Errorf("usage: tapeberg tape rm <barcode>... [--force]")
			}
			removed := 0
			for _, bc := range barcodes {
				dropped, detached, err := catalog.RemoveTape(db, bc, force)
				if err != nil {
					return err
				}
				removed++
				fmt.Printf("tape %s removed from the catalog", bc)
				if dropped > 0 {
					fmt.Printf(" (%d dead placement row(s) of deleted objects dropped)", dropped)
				}
				fmt.Println()
				if detached > 0 {
					fmt.Printf("%d past archive request(s) keep their rows but no longer name this tape\n", detached)
				}
			}
			if removed > 0 {
				fmt.Println("if any of these cartridges still sits in a library, pull it out — the next 'doctor' inventory would otherwise flag a ghost slot")
			}
			return nil
		default:
			return fmt.Errorf("unknown tape subcommand %q (have: ls add mv set-state reprieve safe-to-destroy repack reuse rm)", args[0])
		}
	})
}

func parseTapeReprieveArgs(args []string) (barcode string, clear bool, err error) {
	const usage = "usage: tapeberg tape reprieve <barcode> [--clear]"
	for _, a := range args {
		switch {
		case a == "--clear":
			clear = true
		case strings.HasPrefix(a, "--"):
			return "", false, fmt.Errorf("unknown reprieve flag %q (%s)", a, usage)
		case barcode == "":
			barcode = a
		default:
			return "", false, errors.New(usage)
		}
	}
	if barcode == "" {
		return "", false, errors.New(usage)
	}
	return barcode, clear, nil
}

func parseTapeRepackArgs(args []string) (barcode string, dryRun, noDestroy, resume bool, err error) {
	const usage = "usage: tapeberg tape repack <barcode> [--dry-run] [--no-destroy] [--resume]"
	for _, a := range args {
		switch {
		case a == "--dry-run":
			dryRun = true
		case a == "--no-destroy":
			noDestroy = true
		case a == "--resume":
			resume = true
		case strings.HasPrefix(a, "--"):
			return "", false, false, false, fmt.Errorf("unknown repack flag %q (%s)", a, usage)
		case barcode == "":
			barcode = a
		default:
			return "", false, false, false, errors.New(usage)
		}
	}
	if barcode == "" {
		return "", false, false, false, errors.New(usage)
	}
	return barcode, dryRun, noDestroy, resume, nil
}

func User(cfg config.Config, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: tapeberg user add <uid> [--full-name X] [--email Y] [--admin] | rm <uid> | ls | info <uid> | suspend <uid> | unsuspend <uid>")
	}
	return withDB(cfg, func(db *sql.DB) error {
		sub, rest := args[0], args[1:]
		switch sub {
		case "add":
			if len(rest) < 1 {
				return fmt.Errorf("usage: tapeberg user add <uid> [--full-name X] [--email Y] [--admin]")
			}
			uid := rest[0]
			fullName, _ := FlagValue(rest, "--full-name")
			if fullName == "" {
				fullName = uid
			}
			email, _ := FlagValue(rest, "--email")
			if exists, _ := catalog.DBUserExists(db, uid); exists {
				return fmt.Errorf("user %q already exists", uid)
			}
			if err := catalog.DBUserAdd(db, uid, fullName, email, HasFlag(rest, "--admin")); err != nil {
				return err
			}
			access, secret, err := catalog.DBKeyAdd(db, uid)
			if err != nil {
				return err
			}
			fmt.Printf("user %s created (full name: %s, email: %s, admin: %v)\n", uid, fullName, email, HasFlag(rest, "--admin"))
			fmt.Printf("access_key: %s\nsecret_key: %s\n", access, secret)
			fmt.Println("note: the endpoint switches from the static/env key to DB users as soon as one user exists")
			return nil
		case "rm":
			if len(rest) != 1 {
				return fmt.Errorf("usage: tapeberg user rm <uid>")
			}
			if err := catalog.DBUserRm(db, rest[0]); err != nil {
				return err
			}
			fmt.Printf("user %s removed (their keys are gone; their objects remain, owner-orphaned)\n", rest[0])
			return nil
		case "ls":
			users, err := catalog.DBUserList(db)
			if err != nil {
				return err
			}
			if len(users) == 0 {
				fmt.Println("no users (endpoint uses the static/env key, or unsigned dev mode)")
				return nil
			}
			for _, u := range users {
				admin := ""
				if u.IsAdmin {
					admin = " [admin]"
				}
				susp := ""
				if u.Suspended {
					susp = " [suspended]"
				}
				fmt.Printf("%s\t%s\t%s\t%d key(s)%s%s\n", u.UID, u.FullName, u.Email, u.Keys, admin, susp)
			}
			return nil
		case "info":
			if len(rest) != 1 {
				return fmt.Errorf("usage: tapeberg user info <uid>")
			}
			u, err := catalog.DBUserGet(db, rest[0])
			if err != nil {
				return err
			}
			fmt.Printf("uid: %s\nfull name: %s\nemail: %s\nadmin: %v\nsuspended: %v\nkeys: %d\n",
				u.UID, u.FullName, u.Email, u.IsAdmin, u.Suspended, u.Keys)
			keys, err := catalog.DBUserKeys(db, u.UID)
			if err != nil {
				return err
			}
			for _, k := range keys {
				fmt.Printf("access_key: %s\nsecret_key: %s\n", k.Access, k.Secret)
			}
			return nil
		case "suspend", "unsuspend":
			if len(rest) != 1 {
				return fmt.Errorf("usage: tapeberg user %s <uid>", sub)
			}
			if err := catalog.DBUserSetSuspended(db, rest[0], sub == "suspend"); err != nil {
				return err
			}
			verb := "suspended"
			if sub == "unsuspend" {
				verb = "unsuspended"
			}
			fmt.Printf("user %s %s\n", rest[0], verb)
			return nil
		default:
			return fmt.Errorf("unknown user subcommand %q (have: add rm ls info suspend unsuspend)", sub)
		}
	})
}

func Key(cfg config.Config, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: tapeberg key add --uid <uid> | rm --access-key <key>")
	}
	return withDB(cfg, func(db *sql.DB) error {
		switch args[0] {
		case "add":
			uid, ok := FlagValue(args, "--uid")
			if !ok {
				return fmt.Errorf("usage: tapeberg key add --uid <uid>")
			}
			access, secret, err := catalog.DBKeyAdd(db, uid)
			if err != nil {
				return err
			}
			fmt.Printf("access_key: %s\nsecret_key: %s\n", access, secret)
			return nil
		case "rm":
			access, ok := FlagValue(args, "--access-key")
			if !ok {
				return fmt.Errorf("usage: tapeberg key rm --access-key <key>")
			}
			if err := catalog.DBKeyRm(db, access); err != nil {
				return err
			}
			fmt.Printf("key %s removed\n", access)
			return nil
		default:
			return fmt.Errorf("unknown key subcommand %q (have: add rm)", args[0])
		}
	})
}

func Pool(cfg config.Config, args []string) error {
	const usage = "usage: tapeberg pool ls | add <name> [--description X] | rm <name> | set <name> [--ec-k N --ec-m M | --no-ec]"
	if len(args) < 1 {
		return errors.New(usage)
	}
	return withDB(cfg, func(db *sql.DB) error {
		switch args[0] {
		case "ls":
			pools, err := catalog.ListPools(db)
			if err != nil {
				return err
			}
			for _, p := range pools {
				ec := "single copy"
				if p.ECK > 0 {
					ec = fmt.Sprintf("RAIT %d+%d (survives %d tape loss(es))", p.ECK, p.ECM, p.ECM)
				}
				fmt.Printf("%s\t%d tape(s) (%d active, %d full, %d retired/lost)\t%d bucket(s)\t%s written of %s\t%s\n",
					p.Name, p.Tapes, p.Active, p.Full, p.Gone, p.Buckets,
					catalog.HumanBytes(p.WrittenBytes), catalog.HumanBytes(p.CapacityBytes), ec)
			}
			return nil
		case "add":
			if len(args) < 2 || strings.HasPrefix(args[1], "--") {
				return fmt.Errorf("usage: tapeberg pool add <name> [--description X]")
			}
			desc, _ := FlagValue(args, "--description")
			if err := catalog.AddPool(db, args[1], desc); err != nil {
				return err
			}
			fmt.Printf("pool %s created (single copy; 'tapeberg pool set %s --ec-k N --ec-m M' for RAIT)\n", args[1], args[1])
			fmt.Printf("next: register its tapes, bind buckets ('tapeberg bucket create <name> --pool %s'),\n", args[1])
			fmt.Printf("      and run a worker with TAPEBERG_POOL=%s on the node whose library holds those tapes\n", args[1])
			return nil
		case "rm":
			if len(args) != 2 {
				return fmt.Errorf("usage: tapeberg pool rm <name>")
			}
			if err := catalog.RemovePool(db, args[1]); err != nil {
				return err
			}
			fmt.Printf("pool %s removed\n", args[1])
			return nil
		case "set":
			if len(args) < 2 {
				return fmt.Errorf("usage: tapeberg pool set <name> [--ec-k N --ec-m M | --no-ec]")
			}
			pool := args[1]
			if HasFlag(args, "--no-ec") {
				if err := catalog.SetPoolEC(db, pool, 0, 0); err != nil {
					return err
				}
				fmt.Printf("pool %s: erasure coding off (new archives are single-copy)\n", pool)
				return nil
			}
			k, _ := FlagValue(args, "--ec-k")
			m, _ := FlagValue(args, "--ec-m")
			if k == "" || m == "" {
				return fmt.Errorf("pool set needs --ec-k and --ec-m (or --no-ec)")
			}
			ki, err1 := strconv.Atoi(k)
			mi, err2 := strconv.Atoi(m)
			if err1 != nil || err2 != nil || ki < 1 || mi < 1 {
				return fmt.Errorf("--ec-k and --ec-m must be positive integers")
			}
			if err := catalog.SetPoolEC(db, pool, ki, mi); err != nil {
				return err
			}
			fmt.Printf("pool %s: RAIT %d+%d — new archives stripe across %d distinct tapes; any %d tape losses survive\n",
				pool, ki, mi, ki+mi, mi)
			fmt.Println("note: the policy freezes onto each object at archive time; existing objects keep their shape")
			return nil
		default:
			return fmt.Errorf("unknown pool subcommand %q (have: ls add rm set)", args[0])
		}
	})
}

func Bucket(cfg config.Config, args []string) error {
	const usage = "usage: tapeberg bucket ls | create <name> --pool P [--owner UID] | set-pool <name> <pool> | rm <name>"
	if len(args) < 1 {
		return errors.New(usage)
	}
	return withDB(cfg, func(db *sql.DB) error {
		switch args[0] {
		case "ls":
			buckets, err := catalog.ListAllBuckets(db)
			if err != nil {
				return err
			}
			for _, b := range buckets {
				pool := b.Pool
				if b.PoolMissing {
					pool += " (NO SUCH POOL — 'tapeberg bucket set-pool')"
				}
				owner := b.Owner
				if owner == "" {
					owner = "(system)"
				}
				fmt.Printf("%s\tpool %s\towner %s\t%d object(s), %s\t%d deleted\n",
					b.Name, pool, owner, b.Objects, catalog.HumanBytes(b.Bytes), b.Deleted)
			}
			return nil
		case "create":
			if len(args) < 2 || strings.HasPrefix(args[1], "--") {
				return fmt.Errorf("usage: tapeberg bucket create <name> --pool P [--owner UID]")
			}
			pool, ok := FlagValue(args, "--pool")
			if !ok || pool == "" {
				return fmt.Errorf("bucket create needs --pool (S3 CreateBucket binds to the endpoint's TAPEBERG_POOL; the CLI makes you choose)")
			}
			owner, _ := FlagValue(args, "--owner")
			if err := catalog.CreateBucketCLI(db, args[1], pool, owner); err != nil {
				return err
			}
			fmt.Printf("bucket %s created, bound to pool %s\n", args[1], pool)
			return nil
		case "set-pool":
			if len(args) != 3 {
				return fmt.Errorf("usage: tapeberg bucket set-pool <name> <pool>")
			}
			queued, openUploads, err := catalog.SetBucketPool(db, args[1], args[2])
			if err != nil {
				return err
			}
			fmt.Printf("bucket %s now bound to pool %s: new archives go to its tapes\n", args[1], args[2])
			fmt.Println("objects already on tape stay where they are (restores follow their tapes)")
			if queued > 0 {
				fmt.Printf("note: %d archive(s) already queued for this bucket keep their original pool\n", queued)
			}
			if openUploads > 0 {
				fmt.Printf("note: %d open multipart upload(s) were pinned to the old pool — their parts keep queueing there\n", openUploads)
			}
			return nil
		case "rm":
			if len(args) != 2 {
				return fmt.Errorf("usage: tapeberg bucket rm <name>")
			}
			if err := catalog.RemoveBucket(db, args[1]); err != nil {
				return err
			}
			fmt.Printf("bucket %s removed\n", args[1])
			return nil
		default:
			return fmt.Errorf("unknown bucket subcommand %q (have: ls create set-pool rm)", args[0])
		}
	})
}
