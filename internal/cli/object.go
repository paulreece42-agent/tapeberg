package cli

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/ops"
)

func Ingest(cfg config.Config, bucket string, explicit bool, src, key string) error {
	return withDB(cfg, func(db *sql.DB) error {
		pool, err := catalog.BucketPool(db, bucket)
		if errors.Is(err, catalog.ErrNotFound) {
			return fmt.Errorf("bucket %q does not exist ('tapeberg bucket ls'; 'tapeberg bucket create %s --pool P')", bucket, bucket)
		}
		if err != nil {
			return err
		}
		if !explicit && pool != cfg.Pool {
			return fmt.Errorf("bucket %q archives to pool %q, but this process serves pool %q (TAPEBERG_POOL) — "+
				"pass --bucket for a bucket bound to %q ('tapeberg bucket create <name> --pool %s'), or rebind with 'tapeberg bucket set-pool %s %s'",
				bucket, pool, cfg.Pool, cfg.Pool, cfg.Pool, bucket, cfg.Pool)
		}
		in, err := os.Open(src)
		if err != nil {
			return err
		}
		defer in.Close()
		obj, err := ops.IngestStream(context.Background(), db, cfg, bucket, key, in, pool, 0, "system", nil)
		if err != nil {
			return err
		}
		fmt.Printf("ingested %s into bucket %s (%d bytes, sha256 %s) — queued for pool %s\n", key, bucket, obj.Size, obj.SHA256, pool)
		return nil
	})
}

func Restore(cfg config.Config, bucket, key string, days int) error {
	return withDB(cfg, func(db *sql.DB) error {
		obj, err := catalog.GetObjectIn(db, bucket, key)
		if err != nil {
			return err
		}
		if obj.StorageClass == "STANDARD" && obj.DiskPath != "" {
			fmt.Printf("%s is already on disk (restored); no new request needed\n", key)
			return nil
		}
		pool, err := catalog.CreateRetrieveRequest(db, obj.ID, days, cfg.Pool)
		if err != nil {
			return err
		}
		fmt.Printf("restore queued for %s in pool %s (pin %d days) — the %s worker drains it\n", key, pool, days, pool)
		return nil
	})
}

func Get(cfg config.Config, bucket, key string) error {
	return withDB(cfg, func(db *sql.DB) error {
		obj, err := catalog.GetObjectIn(db, bucket, key)
		if err != nil {
			return err
		}
		if mp, err := catalog.IsMultipart(db, obj.ID); err != nil {
			return err
		} else if mp {
			parts, err := catalog.ListParts(db, obj.ID)
			if err != nil {
				return err
			}
			for _, p := range parts {
				if p.DiskPath == "" {
					return fmt.Errorf("InvalidObjectState: object is in storage class %s — run 'tapeberg restore %s' first", obj.StorageClass, restoreArgs(bucket, key))
				}
			}
			for _, p := range parts {
				rc, err := cfg.CacheForLocator(p.DiskPath).Get(context.Background(), p.DiskPath)
				if err != nil {
					return err
				}
				if _, err := io.Copy(os.Stdout, rc); err != nil {
					rc.Close()
					return err
				}
				rc.Close()
			}
			return nil
		}
		if obj.StorageClass != "STANDARD" || obj.DiskPath == "" {
			return fmt.Errorf("InvalidObjectState: object is in storage class %s — run 'tapeberg restore %s' first", obj.StorageClass, restoreArgs(bucket, key))
		}
		rc, err := cfg.CacheForLocator(obj.DiskPath).Get(context.Background(), obj.DiskPath)
		if err != nil {
			return err
		}
		defer rc.Close()
		_, err = io.Copy(os.Stdout, rc)
		return err
	})
}

func Rm(cfg config.Config, bucket, key string) error {
	return withDB(cfg, func(db *sql.DB) error {
		obj, err := catalog.GetObjectIn(db, bucket, key)
		if err != nil {
			if errors.Is(err, catalog.ErrNotFound) {
				fmt.Printf("%s: already gone (no such object)\n", key)
				return nil
			}
			return err
		}
		files, err := catalog.SoftDeleteObject(db, obj.ID)
		if err != nil {
			return err
		}
		for _, f := range files {
			if f != "" {
				_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(f), f, "rm "+key)
			}
		}
		fmt.Printf("%s: deleted (tombstoned; tape bytes reclaimed at repack)\n", key)
		return nil
	})
}

func Status(cfg config.Config) error {
	return withDB(cfg, func(db *sql.DB) error {
		if err := catalog.PrintStatus(db); err != nil {
			return err
		}
		g, u, r, rp := cfg.Cache(), cfg.UploadCache(), cfg.RestoreCache(), cfg.RepackCache()
		if cache.Identity(u) == cache.Identity(g) && cache.Identity(r) == cache.Identity(g) && cache.Identity(rp) == cache.Identity(g) {
			label := "cache"
			if g.Kind() == "file" {
				label = "buffer"
			}
			printCacheStatus(label, g, cache.MaxPct(g, cfg.BufferMaxPct))
			return nil
		}
		printCacheStatus("upload cache", u, cache.MaxPct(u, cfg.BufferMaxPct))
		printCacheStatus("restore cache", r, cache.MaxPct(r, cfg.BufferMaxPct))
		if cache.Identity(rp) != cache.Identity(g) && cache.Identity(rp) != cache.Identity(u) && cache.Identity(rp) != cache.Identity(r) {
			printCacheStatus("repack cache", rp, cache.MaxPct(rp, cfg.BufferMaxPct))
		}
		if cache.Identity(g) != cache.Identity(u) && cache.Identity(g) != cache.Identity(r) {
			printCacheStatus("cache", g, cache.MaxPct(g, cfg.BufferMaxPct))
		}
		return nil
	})
}

func printCacheStatus(label string, c cache.Cache, maxPct int) {
	if c.Kind() == "file" {
		if t, used, err := cache.BufferUsage(c.Workspace()); err != nil {
			fmt.Printf("%s: (%v)\n", label, err)
		} else {
			pct := 0
			if t > 0 {
				pct = int(used * 100 / t)
			}
			fmt.Printf("%s: %.1f/%.1f GiB (%d%% used", label, float64(used)/(1<<30), float64(t)/(1<<30), pct)
			if maxPct > 0 {
				fmt.Printf(", upload ceiling %d%%", maxPct)
			}
			fmt.Println(")")
		}
		return
	}
	fmt.Printf("%s: %s (%s backend)\n", label, c.Describe(), c.Kind())
}

func parseVerifyArgs(args []string) (bucket, prefix string, jsonOut, all bool, err error) {
	var pos []string
	for _, a := range args {
		switch a {
		case "--json":
			jsonOut = true
		case "--all":
			all = true
		default:
			if strings.HasPrefix(a, "--") {
				return "", "", false, false, fmt.Errorf("unknown flag %q", a)
			}
			pos = append(pos, a)
		}
	}
	if len(pos) < 1 || len(pos) > 2 {
		return "", "", false, false, fmt.Errorf("usage: tapeberg verify <bucket> [prefix] [--json] [--all]")
	}
	if len(pos) == 2 {
		prefix = pos[1]
	}
	return pos[0], prefix, jsonOut, all, nil
}

func Verify(cfg config.Config, args []string) error {
	bucket, prefix, jsonOut, all, err := parseVerifyArgs(args)
	if err != nil {
		return err
	}
	return withDB(cfg, func(db *sql.DB) error {
		objs, err := catalog.ListObjectDurability(db, bucket, prefix)
		if err != nil {
			return err
		}
		r := catalog.NewVerifyReport(bucket, prefix, objs)
		if jsonOut {
			if err := printJSON(r); err != nil {
				return err
			}
		} else {
			catalog.PrintVerifyReport(os.Stdout, r, all)
		}
		if !r.Durable {
			return fmt.Errorf("%d object(s) in bucket %q are not durable on tape", r.Unsafe, bucket)
		}
		return nil
	})
}

func Usage(cfg config.Config, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: tapeberg usage show [--uid U] [--bucket B] [--start-date T] [--end-date T] [--show-entries=true] [--show-summary=true] | trim [--uid U] [--bucket B] [--start-date T] [--end-date T]")
	}
	switch args[0] {
	case "show":
		opts, err := catalog.ParseUsageOptions(args[1:], true)
		if err != nil {
			return err
		}
		return withDB(cfg, func(db *sql.DB) error {
			report, err := catalog.LoadUsageReport(db, opts)
			if err != nil {
				return err
			}
			return printJSON(report)
		})
	case "trim":
		opts, err := catalog.ParseUsageOptions(args[1:], false)
		if err != nil {
			return err
		}
		return withDB(cfg, func(db *sql.DB) error {
			n, err := catalog.TrimUsage(db, opts)
			if err != nil {
				return err
			}
			fmt.Printf("removed %d usage rollup row(s)\n", n)
			return nil
		})
	case "help", "-h", "--help":
		fmt.Println("usage: tapeberg usage show [--uid U] [--bucket B] [--start-date T] [--end-date T] [--show-entries=true] [--show-summary=true]")
		fmt.Println("       tapeberg usage trim [--uid U] [--bucket B] [--start-date T] [--end-date T]")
		return nil
	default:
		return fmt.Errorf("unknown usage subcommand %q (have: show trim)", args[0])
	}
}
