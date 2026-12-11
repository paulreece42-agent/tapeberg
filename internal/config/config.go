package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/paulreece42/tapeberg/internal/cache"
)

const (
	DefaultTapeFlushFiles      = 200
	DefaultTapeFlushBytes      = int64(32_000_000_000) // CTA's default: 32 GB
	DefaultBillingFlushSeconds = 300
)

// Config is the validated environment configuration.
type Config struct {
	DBURL     string
	Drive     string
	BufferDir string
	// UploadBufferDir/RestoreBufferDir override BufferDir for the two
	// cache roles. Empty means "use BufferDir". For CACHE=s3 they only
	// relocate the transient workspace; persistent bytes stay in the
	// configured bucket.
	UploadBufferDir  string
	RestoreBufferDir string
	ChangerMode      string
	ChangerDev       string
	AckDir           string
	// AckTimeout is how long manual-changer prompts (load acks and the
	// MAM-unavailable confirm loop) wait for the operator before giving
	// up (TAPEBERG_ACK_TIMEOUT, default 1h). Tape moves are physical:
	// an overnight repack that needs a swap at 4am should still be
	// waiting at 9am.
	AckTimeout time.Duration
	Pool       string // tape pool this rig draws from (isolation)
	// Schema is the Postgres schema holding the catalog (TAPEBERG_SCHEMA,
	// default public). Used by backup-catalog's pg_dump -n; keep it in
	// sync with the search_path the rest of the binary uses.
	Schema string
	Auth   string // auth backend: builtin (default), ldap/ad later
	// CacheKind selects the staging/restore backend: file (default) or s3.
	CacheKind string
	// S3-compatible cache backend settings (used when CacheKind=s3).
	CacheS3Endpoint  string
	CacheS3Bucket    string
	CacheS3Prefix    string
	CacheS3Region    string
	CacheS3Key       string
	CacheS3Secret    string
	CacheS3PathStyle bool
	// CacheStore is the constructed backend. Config values built
	// directly may leave it nil; Cache() then falls back to file.
	CacheStore cache.Cache
	// UploadCacheStore/RestoreCacheStore/RepackCacheStore are optional
	// directional backends built by LoadConfig. Nil means "use CacheStore".
	UploadCacheStore  cache.Cache
	RestoreCacheStore cache.Cache
	RepackCacheStore  cache.Cache
	// RepackBufferDir is the file-backend root for the repack staging
	// cache (REPACK_BUFFER); empty means "use BufferDir".
	RepackBufferDir string
	// UploadBackpressure makes uploads wait at the buffer ceiling for
	// the worker instead of failing immediately with ErrBufferFull.
	// Default false preserves the fail-fast 507 behavior.
	UploadBackpressure bool
	// Billing enables hourly per-user/per-bucket usage rollups for
	// external billing. It defaults to true; false skips all usage
	// writes in the S3 endpoint and worker (existing rollups stay
	// readable with `tapeberg usage`).
	Billing bool
	// BillingFlushSeconds is how long the S3 process aggregates request
	// counters in memory before flushing a batch to the catalog. A
	// graceful shutdown flushes immediately; SIGKILL can lose the
	// current interval.
	BillingFlushSeconds int
	// RepackThreshold is the dead-bytes percentage that makes the
	// worker rewrite a tape (CTA-style repack). 0 disables.
	RepackThreshold int
	// RepackAutoReuse makes the worker's repack pass quick-erase and
	// reuse the source tape after phase-3 verification (default false:
	// worker retires the source tape for manual reuse, while
	// `tapeberg tape repack` self-reuses unless --no-destroy).
	RepackAutoReuse bool
	// TapeFullFloorPct: a tape with less than this percent of FREE
	// capacity counts as "full enough" and PickTape skips it for new
	// writes (unless nothing else fits — the floor is lifted rather
	// than stalling). Tops off near-full tapes cost a manual-changer
	// human a swap for the last dribble, and written_bytes drifts a
	// few percent from real media (issue #58). 0 disables the floor.
	TapeFullFloorPct int
	// BufferMaxPct: refuse uploads once the staging filesystem is this
	// many percent full (issue #66) — 507 InsufficientStorage on the
	// headers, so clients back off instead of filling the disk while
	// the worker waits on a tape. 0 disables the ceiling.
	BufferMaxPct int
	// StaleJobMinutes: in-flight jobs (archive 'assigned', retrieve
	// 'restoring') whose assigned_at is older than this are reaped back
	// to 'pending' at worker startup — a dead worker's rows would only
	// ever be recovered by manual SQL (issue #33). The startup holds the
	// exclusive buffer lock, so reaped rows can only be ours or (on a
	// future shared catalog) a long-dead remote node's. Defaults to 30;
	// 0 reaps any in-flight row (single-worker purists).
	StaleJobMinutes int
	// UploadTTLDays is how long an open multipart upload may sit
	// un-completed and un-aborted before the worker janitor
	// tombstones it (S3 lifecycle "AbortIncompleteMultipartUpload").
	// Default 7. 0 disables the sweep.
	UploadTTLDays int
	// TapeFlushFiles/TapeFlushBytes are the CTA-style batching limits for
	// normal tape archives: write immediate filemarks, then issue one
	// synchronous MTWEOF 0 barrier after this many files or bytes (whichever
	// comes first), and only then finalize catalog/cache state. Defaults
	// match CTA (200 files / 32 GB). A value of 1 restores per-file sync
	// flushing; the worker always flushes at end of queue and tape changes.
	TapeFlushFiles int
	TapeFlushBytes int64
	// Part size policy (multipart). Min applies to every part except
	// the final one, enforced S3-style at CompleteMultipartUpload; max
	// is enforced per UploadPart. On tape rigs raise the minimum —
	// small parts shoe-shine the drive and litter the catalog.
	PartMinBytes int64
	PartMaxBytes int64
	// Drives are all tape drives available to this rig, in DTE order
	// (TAPEBERG_DRIVES). RAIT shard stripes write/read in parallel
	// across them; the first entry is the single-drive path's drive.
	Drives   []string
	S3Listen string
	S3Key    string
	S3Secret string
}

func (c Config) cacheOptions() cache.Options {
	return cache.Options{
		Kind:         c.CacheKind,
		BufferDir:    c.BufferDir,
		BufferMaxPct: c.BufferMaxPct,
		S3Endpoint:   c.CacheS3Endpoint,
		S3Bucket:     c.CacheS3Bucket,
		S3Prefix:     c.CacheS3Prefix,
		S3Region:     c.CacheS3Region,
		S3Key:        c.CacheS3Key,
		S3Secret:     c.CacheS3Secret,
		S3PathStyle:  c.CacheS3PathStyle,
	}
}

func (c Config) selectCache(store cache.Cache, dir string) cache.Cache {
	if store != nil {
		return store
	}
	if c.CacheStore != nil {
		return c.CacheStore
	}
	root := c.BufferDir
	if dir != "" {
		root = dir
	}
	return cache.NewFile(root, c.BufferMaxPct)
}

// Cache returns the configured generic backend, defaulting to the
// local-directory implementation for Config values built directly.
func (c Config) Cache() cache.Cache {
	return c.selectCache(nil, "")
}

// UploadCache returns the cache used for staged uploads.
func (c Config) UploadCache() cache.Cache {
	base := c.selectCache(c.UploadCacheStore, c.UploadBufferDir)
	if c.UploadBackpressure && base.Kind() == "file" {
		return cache.WrapBackpressure(base, time.Second)
	}
	return base
}

// RestoreCache returns the cache used for restored/pinned bytes.
func (c Config) RestoreCache() cache.Cache {
	return c.selectCache(c.RestoreCacheStore, c.RestoreBufferDir)
}

// RepackCache returns the staging cache the worker drains a tape
// through while repacking it (issue #126).
func (c Config) RepackCache() cache.Cache {
	return c.selectCache(c.RepackCacheStore, c.RepackBufferDir)
}

// CacheForLocator returns the configured cache that can read/delete a
// locator. File locators are absolute paths and any file backend can
// open them; S3 locators name their bucket, so the matching directional
// backend must be used when upload and restore live in different
// buckets (or one is local and the other is S3).
func (c Config) CacheForLocator(locator string) cache.Cache {
	if strings.HasPrefix(locator, "s3://") {
		bucket, _, err := cache.ParseS3Locator(locator)
		var fallback cache.Cache
		for _, cand := range []cache.Cache{c.RestoreCache(), c.UploadCache(), c.RepackCache(), c.Cache()} {
			if cand == nil || cand.Kind() != "s3" {
				continue
			}
			if fallback == nil {
				fallback = cand
			}
			if cb, ok := cache.BucketOf(cand); ok && err == nil && cb == bucket {
				return cand
			}
		}
		if fallback != nil {
			return fallback
		}
		return c.Cache()
	}
	cleanLoc := filepath.Clean(locator)
	var fallback cache.Cache
	for _, cand := range []cache.Cache{c.UploadCache(), c.RestoreCache(), c.RepackCache(), c.Cache()} {
		if cand == nil || cand.Kind() != "file" {
			continue
		}
		if fallback == nil {
			fallback = cand
		}
		root := filepath.Clean(cand.Describe())
		if rel, err := filepath.Rel(root, cleanLoc); err == nil && rel != "." && !strings.HasPrefix(rel, "..") {
			return cand
		}
	}
	if fallback != nil {
		return fallback
	}
	return c.Cache()
}

// FlushLimits returns the configured CTA batch flush thresholds.
func (c Config) FlushLimits() (files int, bytes int64) {
	files, bytes = c.TapeFlushFiles, c.TapeFlushBytes
	if files <= 0 {
		files = DefaultTapeFlushFiles
	}
	if bytes <= 0 {
		bytes = DefaultTapeFlushBytes
	}
	return files, bytes
}

// withCachePrefix returns a Config whose cache settings are read from
// <PREFIX>_CACHE, <PREFIX>_BUFFER and <PREFIX>_CACHE_S3_* on top of c.
func (c Config) withCachePrefix(prefix string) (Config, error) {
	p := "TAPEBERG_" + strings.ToUpper(strings.Trim(prefix, "_"))
	if p == "TAPEBERG_" {
		return c, nil
	}
	p += "_"
	c.CacheKind = EnvDefault(p+"CACHE", c.CacheKind)
	c.BufferDir = EnvDefault(p+"BUFFER", c.BufferDir)
	c.BufferMaxPct = EnvIntDefault(p+"BUFFER_MAX_PCT", c.BufferMaxPct)
	c.CacheS3Endpoint = EnvDefault(p+"CACHE_S3_ENDPOINT", c.CacheS3Endpoint)
	c.CacheS3Bucket = EnvDefault(p+"CACHE_S3_BUCKET", c.CacheS3Bucket)
	c.CacheS3Prefix = EnvDefault(p+"CACHE_S3_PREFIX", c.CacheS3Prefix)
	c.CacheS3Region = EnvDefault(p+"CACHE_S3_REGION", c.CacheS3Region)
	c.CacheS3Key = EnvDefault(p+"CACHE_S3_KEY", c.CacheS3Key)
	c.CacheS3Secret = EnvDefault(p+"CACHE_S3_SECRET", c.CacheS3Secret)
	pathStyle, err := envBool(p+"CACHE_S3_PATH_STYLE", c.CacheS3PathStyle)
	if err != nil {
		return c, err
	}
	c.CacheS3PathStyle = pathStyle
	return c, nil
}

// Load reads and validates the environment configuration.
func Load() (Config, error) {
	c := Config{
		DBURL:            os.Getenv("TAPEBERG_DB_URL"),
		Drive:            os.Getenv("TAPEBERG_DRIVE"),
		BufferDir:        os.Getenv("TAPEBERG_BUFFER"),
		UploadBufferDir:  os.Getenv("TAPEBERG_UPLOAD_BUFFER"),
		RestoreBufferDir: os.Getenv("TAPEBERG_RESTORE_BUFFER"),
		ChangerMode:      EnvDefault("TAPEBERG_CHANGER", "robot"),
		ChangerDev:       os.Getenv("TAPEBERG_CHANGER_DEV"),
		AckDir:           EnvDefault("TAPEBERG_ACK_DIR", "/run/tapeberg"),
		Pool:             EnvDefault("TAPEBERG_POOL", "default"),
		Auth:             EnvDefault("TAPEBERG_AUTH", "builtin"),
		CacheKind:        EnvDefault("TAPEBERG_CACHE", "file"),
		CacheS3Endpoint:  os.Getenv("TAPEBERG_CACHE_S3_ENDPOINT"),
		CacheS3Bucket:    os.Getenv("TAPEBERG_CACHE_S3_BUCKET"),
		CacheS3Prefix:    os.Getenv("TAPEBERG_CACHE_S3_PREFIX"),
		CacheS3Region:    EnvDefault("TAPEBERG_CACHE_S3_REGION", "us-east-1"),
		CacheS3Key:       os.Getenv("TAPEBERG_CACHE_S3_KEY"),
		CacheS3Secret:    os.Getenv("TAPEBERG_CACHE_S3_SECRET"),
		RepackThreshold:  EnvIntDefault("TAPEBERG_REPACK_THRESHOLD", 50),
		TapeFullFloorPct: EnvIntDefault("TAPEBERG_TAPE_FULL_FLOOR_PCT", 5),
		BufferMaxPct:     EnvIntDefault("TAPEBERG_BUFFER_MAX_PCT", 90),
		StaleJobMinutes:  EnvIntDefault("TAPEBERG_STALE_JOB_MINUTES", 30),
		UploadTTLDays:    EnvIntDefault("TAPEBERG_UPLOAD_TTL_DAYS", 7),
		PartMinBytes:     int64(EnvIntDefault("TAPEBERG_PART_MIN_BYTES", 5<<20)),
		PartMaxBytes:     int64(EnvIntDefault("TAPEBERG_PART_MAX_BYTES", 5<<30)),
		Schema:           EnvDefault("TAPEBERG_SCHEMA", "public"),
		Drives:           splitCSV(os.Getenv("TAPEBERG_DRIVES")),
		S3Listen:         EnvDefault("TAPEBERG_S3_LISTEN", ":7333"),
		S3Key:            os.Getenv("TAPEBERG_S3_KEY"),
		S3Secret:         os.Getenv("TAPEBERG_S3_SECRET"),
	}
	var err error
	if c.CacheS3PathStyle, err = envBool("TAPEBERG_CACHE_S3_PATH_STYLE", true); err != nil {
		return c, err
	}
	if c.AckTimeout, err = envDuration("TAPEBERG_ACK_TIMEOUT", time.Hour); err != nil {
		return c, err
	}
	if c.UploadBackpressure, err = envBool("TAPEBERG_UPLOAD_BACKPRESSURE", false); err != nil {
		return c, err
	}
	if c.RepackAutoReuse, err = envBool("TAPEBERG_REPACK_AUTO_REUSE", false); err != nil {
		return c, err
	}
	if c.Billing, err = envBool("TAPEBERG_BILLING", true); err != nil {
		return c, err
	}
	if c.BillingFlushSeconds, err = envPositive("TAPEBERG_BILLING_FLUSH_SECONDS", DefaultBillingFlushSeconds); err != nil {
		return c, err
	}
	if c.TapeFlushFiles, err = envPositive("TAPEBERG_TAPE_FLUSH_FILES", DefaultTapeFlushFiles); err != nil {
		return c, err
	}
	if c.TapeFlushBytes, err = envPositive("TAPEBERG_TAPE_FLUSH_BYTES", DefaultTapeFlushBytes); err != nil {
		return c, err
	}
	var missing []string
	if c.DBURL == "" {
		missing = append(missing, "TAPEBERG_DB_URL")
	}
	if c.Drive == "" {
		missing = append(missing, "TAPEBERG_DRIVE")
	}
	kind := strings.ToLower(strings.TrimSpace(c.CacheKind))
	if kind == "" {
		kind = "file"
	}
	if kind != "file" && kind != "s3" {
		return c, fmt.Errorf("TAPEBERG_CACHE must be 'file' or 's3'")
	}
	c.CacheKind = kind
	if kind == "file" && c.BufferDir == "" {
		missing = append(missing, "TAPEBERG_BUFFER")
	}
	if kind == "s3" && c.BufferDir == "" {
		// Persistent cache data lives in the bucket; this is only a
		// transient workspace for EC/repack/catalog backups.
		c.BufferDir = filepath.Join(os.TempDir(), "tapeberg-cache")
	}
	if c.ChangerMode != "robot" && c.ChangerMode != "manual" {
		return c, fmt.Errorf("TAPEBERG_CHANGER must be 'robot' or 'manual'")
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("missing environment: %s", missing)
	}
	if c.CacheStore, err = cache.New(c.cacheOptions()); err != nil {
		return c, err
	}
	// Directional cache backends. UPLOAD_CACHE / RESTORE_CACHE / REPACK_CACHE
	// select file or s3 independently; their *_S3_* and *_BUFFER settings
	// override the generic CACHE_* values.
	for _, spec := range []struct {
		prefix string
		dir    *string
		store  *cache.Cache
	}{
		{"UPLOAD", &c.UploadBufferDir, &c.UploadCacheStore},
		{"RESTORE", &c.RestoreBufferDir, &c.RestoreCacheStore},
		{"REPACK", &c.RepackBufferDir, &c.RepackCacheStore},
	} {
		sub, err := c.withCachePrefix(spec.prefix)
		if err != nil {
			return c, err
		}
		store, err := cache.New(sub.cacheOptions())
		if err != nil {
			return c, fmt.Errorf("%s cache: %w", strings.ToLower(spec.prefix), err)
		}
		*spec.dir, *spec.store = sub.BufferDir, store
	}
	return c, nil
}

func EnvDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func EnvIntDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func ParseBoolText(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	}
	return false, fmt.Errorf("expected true or false, got %q", s)
}

func envBool(key string, def bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	b, err := ParseBoolText(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}

// envDuration parses a Go duration string ("48h", "90m", "2h30m").
// Bare integers are REJECTED on purpose: "48" meaning 48 hours vs 48
// seconds is exactly the kind of ambiguity that strands an operator.
func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w (want e.g. 48h, 90m, 2h30m; bare numbers are rejected so units are never guessed)", key, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s: must be positive, got %s", key, d)
	}
	return d, nil
}

func envPositive[T ~int | ~int64](key string, def T) (T, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, v)
	}
	return T(n), nil
}

// splitCSV splits a comma-separated env value (TAPEBERG_DRIVES); empty
// entries dropped. Empty env -> nil (single-drive rig).
func splitCSV(v string) []string {
	var out []string
	for _, f := range strings.Split(v, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}
