// Erasure-coded archive and restore passes: stripe one object/part
// across k+m tapes (parallel across drives when available), and read
// k surviving shards back, reconstructing missing ones from parity.
package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/paulreece42/tapeberg/internal/cache"
	"github.com/paulreece42/tapeberg/internal/catalog"
	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
	"github.com/paulreece42/tapeberg/internal/tape"
)

func ecDrives(cfg config.Config) []string {
	if len(cfg.Drives) > 0 {
		return cfg.Drives
	}
	return []string{cfg.Drive}
}

func ecArchive(db *sql.DB, cfg config.Config, ch tape.Changer, req *catalog.ArchiveReq, ec *catalog.ECConfig) error {
	logx.Logf(slog.LevelInfo, "worker: RAIT archiving %s (%d bytes) as %d+%d", archiveLogLabel(req), req.Size, ec.K, ec.M)
	srcPath, cleanup, err := cfg.CacheForLocator(req.DiskPath).LocalPath(context.Background(), req.DiskPath)
	if err != nil {
		return catalog.FailArchive(db, req.ID, "ec source: "+err.Error())
	}
	defer cleanup()
	shards, err := tape.ECEncodeFile(srcPath, ec.K, ec.M, cfg.Cache().Workspace(),
		fmt.Sprintf("ec-%d-%d", req.ObjectID, req.PartNumber))
	if err != nil {
		return catalog.FailArchive(db, req.ID, "ec encode: "+err.Error())
	}
	logx.Logf(slog.LevelInfo, "worker: RAIT encoded %s as %d+%d (%d shard(s))", archiveLogLabel(req), ec.K, ec.M, len(shards))
	defer func() {
		for _, s := range shards {
			_ = logx.RemoveScratchLogged(s.Path, "EC shard cleanup")
		}
	}()

	drives := ecDrives(cfg)
	multi, haveMulti := ch.(tape.MultiDriveChanger)
	parallel := haveMulti && len(drives) > 1
	usedDTEs := 0
	singleLoaded := false
	defer func() {
		for d := 0; d < usedDTEs; d++ {
			tape.UnloadDTELogged(multi, d, "EC archive cleanup")
		}
		if singleLoaded {
			tape.UnloadLogged(ch, "EC archive cleanup")
		}
	}()

	targets := make([]*catalog.Tape, len(shards))
	used := []int64{}
	for i := range shards {
		t, err := catalog.PickShardTarget(db, cfg.Pool, shards[i].Size, used, req.ObjectID, int64(req.PartNumber))
		if err != nil {
			if errors.Is(err, catalog.ErrNotFound) {
				return errArchiveWaiting
			}
			return catalog.FailArchive(db, req.ID, fmt.Sprintf("ec stripe: %v", err))
		}
		used = append(used, t.ID)
		targets[i] = t
	}

	done := make([]bool, len(shards))
	for round := 0; round < 16; round++ {
		var batch []int
		for i := range shards {
			if !done[i] {
				batch = append(batch, i)
			}
		}
		if len(batch) == 0 {
			break
		}
		if parallel && len(batch) > len(drives) {
			batch = batch[:len(drives)]
		}
		if !parallel {
			batch = batch[:1]
		}

		for j, i := range batch {
			logx.Logf(slog.LevelInfo, "worker: RAIT shard %d/%d for %s → tape %s", i+1, len(shards), archiveLogLabel(req), targets[i].Barcode)
			if parallel {
				if err := multi.LoadInto(targets[i].Barcode, j); err != nil {
					return catalog.FailArchive(db, req.ID, "ec load "+targets[i].Barcode+": "+err.Error())
				}
				if j >= usedDTEs {
					usedDTEs = j + 1
				}
			} else if err := ch.Load(targets[i].Barcode); err != nil {
				return catalog.FailArchive(db, req.ID, "ec load "+targets[i].Barcode+": "+err.Error())
			} else {
				singleLoaded = true
			}
		}

		type result struct {
			physical int64
			err      error
		}
		results := make([]result, len(batch))
		if parallel {
			var wg sync.WaitGroup
			for j, i := range batch {
				wg.Add(1)
				go func(j, i int) {
					defer wg.Done()
					p, e := tape.WriteFile(drives[j], targets[i].Barcode, shards[i].Path)
					results[j] = result{p, e}
				}(j, i)
			}
			wg.Wait()
		} else {
			i := batch[0]
			p, e := tape.WriteFile(cfg.Drive, targets[i].Barcode, shards[i].Path)
			results[0] = result{p, e}
		}

		for j, i := range batch {
			switch results[j].err {
			case nil:
				aid, err := catalog.NextArchiveID(db, targets[i].ID)
				if err != nil {
					return err
				}
				if err := catalog.InsertShardTapeFile(db, targets[i].ID, req.ObjectID, int64(req.PartNumber), int64(i), aid, results[j].physical, shards[i].Size); err != nil {
					return err
				}
				if err := catalog.InsertShardVerifier(db, req.ObjectID, int64(req.PartNumber), int64(i), shards[i].Size, shards[i].SHA256); err != nil {
					return err
				}
				if err := catalog.AddTapeWritten(db, targets[i].ID, shards[i].Size); err != nil {
					return err
				}
				done[i] = true
			case tape.ErrTapeFull:
				if err := catalog.MarkTapeFull(db, targets[i].ID); err != nil {
					return err
				}
				nt, err := catalog.PickShardTarget(db, cfg.Pool, shards[i].Size, used, req.ObjectID, int64(req.PartNumber))
				if err != nil {
					if errors.Is(err, catalog.ErrNotFound) {
						return errArchiveWaiting
					}
					return catalog.FailArchive(db, req.ID, fmt.Sprintf("ec retry shard %d: %v", i, err))
				}
				used = append(used, nt.ID)
				targets[i] = nt
			default:
				return catalog.FailArchive(db, req.ID, fmt.Sprintf("ec write %s: %v", targets[i].Barcode, results[j].err))
			}
		}
	}
	for i := range done {
		if !done[i] {
			return catalog.FailArchive(db, req.ID, "ec stripe: ran out of tapes for shards")
		}
	}

	if err := catalog.SetObjectEC(db, req.ObjectID, ec.K, ec.M); err != nil {
		return err
	}
	if err := catalog.MarkArchiveWritten(db, req.ID, cfg.Billing); err != nil {
		return err
	}
	if err := catalog.SetPartDiskPath(db, req.ObjectID, req.PartNumber, ""); err != nil {
		return err
	}
	if pend, err := catalog.ObjectPendingParts(db, req.ObjectID); err != nil {
		return err
	} else if pend == 0 {
		if err := catalog.ObjectToGlacier(db, req.ObjectID); err != nil {
			return err
		}
	}
	_ = cache.DeleteLogged(context.Background(), cfg.CacheForLocator(req.DiskPath), req.DiskPath, "EC archive "+req.Key)
	tapes := make([]string, 0, len(shards))
	for i, t := range targets {
		if i == 0 || t.Barcode != targets[i-1].Barcode {
			tapes = append(tapes, t.Barcode)
		}
	}
	logArchivePlacement(db, *req, fmt.Sprintf("RAIT %d+%d across %s", ec.K, ec.M, strings.Join(tapes, "+")))
	return nil
}

func ecRestorePart(db *sql.DB, cfg config.Config, ch tape.Changer, objectID, partNumber int64, ec *catalog.ECConfig, size int64, wantSHA, dst string) error {
	placements, err := catalog.ShardPlacements(db, objectID, partNumber)
	if err != nil {
		return err
	}
	if len(placements) < ec.K {
		return fmt.Errorf("ec: only %d of %d shards placed (need %d)", len(placements), ec.K+ec.M, ec.K)
	}

	plan := make([]*catalog.ShardPlacement, 0, ec.K)
	for i := range placements {
		if placements[i].ShardNumber < int64(ec.K) {
			plan = append(plan, &placements[i])
		}
	}
	for i := range placements {
		if len(plan) >= ec.K {
			break
		}
		if placements[i].ShardNumber >= int64(ec.K) {
			plan = append(plan, &placements[i])
		}
	}
	if len(plan) < ec.K {
		return fmt.Errorf("ec: only %d readable shards (need %d)", len(plan), ec.K)
	}

	paths := make([]string, ec.K+ec.M)
	for _, p := range plan {
		tmp := fmt.Sprintf("%s/ecshard-%d-%d-%d", cfg.RestoreCache().Workspace(), objectID, partNumber, p.ShardNumber)
		logx.Logf(slog.LevelInfo, "worker: RAIT object %d part %d: reading shard %d from %s (physical %d)",
			objectID, partNumber, p.ShardNumber, p.Barcode, p.PhysicalFile)
		if err := ch.Load(p.Barcode); err != nil {
			return err
		}
		sha, rerr := tape.ReadFile(cfg.Drive, p.Barcode, p.PhysicalFile, tmp)
		if rerr != nil {
			_ = logx.RemoveScratchLogged(tmp, "EC shard read")
			tape.UnloadLogged(ch, "EC shard read failure")
			return fmt.Errorf("ec shard %d read from %s: %w", p.ShardNumber, p.Barcode, rerr)
		}
		if sha != p.SHA256 {
			_ = logx.RemoveScratchLogged(tmp, "EC shard checksum mismatch")
			tape.UnloadLogged(ch, "EC shard checksum mismatch")
			return fmt.Errorf("ec shard %d checksum mismatch: %s gave %s, expected %s",
				p.ShardNumber, p.Barcode, sha, p.SHA256)
		}
		paths[p.ShardNumber] = tmp
		logx.Logf(slog.LevelDebug, "worker: RAIT object %d part %d: shard %d verified", objectID, partNumber, p.ShardNumber)
	}
	tape.UnloadLogged(ch, "EC restore reads complete")
	defer func() {
		for _, p := range paths {
			if p != "" {
				_ = logx.RemoveScratchLogged(p, "EC shard cleanup")
			}
		}
	}()

	logx.Logf(slog.LevelInfo, "worker: RAIT object %d part %d: decoding %d+%d stripe", objectID, partNumber, ec.K, ec.M)
	temps, derr := tape.ECDecodeFile(paths, ec.K, ec.M, size, dst)
	defer func() {
		for _, t := range temps {
			_ = logx.RemoveScratchLogged(t, "EC decode temp")
		}
	}()
	if derr != nil {
		return derr
	}
	if wantSHA != "" {
		sha, err := tape.SHA256File(dst)
		if err != nil {
			return err
		}
		if sha != wantSHA {
			return fmt.Errorf("ec decoded bytes differ: got %s, expected %s", sha, wantSHA)
		}
	}
	return nil
}
