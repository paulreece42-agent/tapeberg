package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/paulreece42/tapeberg/internal/cache"
)

func loadCacheTestConfig(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"TAPEBERG_CACHE", "TAPEBERG_UPLOAD_BUFFER", "TAPEBERG_RESTORE_BUFFER",
		"TAPEBERG_UPLOAD_CACHE", "TAPEBERG_RESTORE_CACHE",
		"TAPEBERG_UPLOAD_BUFFER_MAX_PCT", "TAPEBERG_RESTORE_BUFFER_MAX_PCT",
		"TAPEBERG_CACHE_S3_ENDPOINT", "TAPEBERG_CACHE_S3_BUCKET",
		"TAPEBERG_CACHE_S3_PREFIX", "TAPEBERG_CACHE_S3_REGION",
		"TAPEBERG_CACHE_S3_KEY", "TAPEBERG_CACHE_S3_SECRET",
		"TAPEBERG_CACHE_S3_PATH_STYLE",
		"TAPEBERG_UPLOAD_CACHE_S3_ENDPOINT", "TAPEBERG_UPLOAD_CACHE_S3_BUCKET",
		"TAPEBERG_UPLOAD_CACHE_S3_PREFIX", "TAPEBERG_UPLOAD_CACHE_S3_REGION",
		"TAPEBERG_UPLOAD_CACHE_S3_KEY", "TAPEBERG_UPLOAD_CACHE_S3_SECRET",
		"TAPEBERG_UPLOAD_CACHE_S3_PATH_STYLE",
		"TAPEBERG_RESTORE_CACHE_S3_ENDPOINT", "TAPEBERG_RESTORE_CACHE_S3_BUCKET",
		"TAPEBERG_RESTORE_CACHE_S3_PREFIX", "TAPEBERG_RESTORE_CACHE_S3_REGION",
		"TAPEBERG_RESTORE_CACHE_S3_KEY", "TAPEBERG_RESTORE_CACHE_S3_SECRET",
		"TAPEBERG_RESTORE_CACHE_S3_PATH_STYLE",
		"TAPEBERG_UPLOAD_BACKPRESSURE",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("TAPEBERG_DB_URL", "postgres://127.0.0.1/tapeberg?connect_timeout=1")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
}

func TestLoadConfigAckTimeout(t *testing.T) {
	loadCacheTestConfig(t)
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AckTimeout != time.Hour {
		t.Fatalf("AckTimeout default = %s, want 1h", cfg.AckTimeout)
	}

	t.Setenv("TAPEBERG_ACK_TIMEOUT", "48h")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AckTimeout != 48*time.Hour {
		t.Fatalf("AckTimeout = %s, want 48h", cfg.AckTimeout)
	}

	t.Setenv("TAPEBERG_ACK_TIMEOUT", "48")
	if _, err := Load(); err == nil {
		t.Fatal("bare '48' must be rejected so units are never guessed")
	}
}

func TestFlushLimits(t *testing.T) {
	files, bytes := (Config{}).FlushLimits()
	if files != DefaultTapeFlushFiles || bytes != DefaultTapeFlushBytes {
		t.Fatalf("defaults = %d files/%d bytes, want %d/%d", files, bytes, DefaultTapeFlushFiles, DefaultTapeFlushBytes)
	}

	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_TAPE_FLUSH_FILES", "7")
	t.Setenv("TAPEBERG_TAPE_FLUSH_BYTES", "123456789")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.TapeFlushFiles != 7 || cfg.TapeFlushBytes != 123456789 {
		t.Fatalf("flush limits = %d/%d, want 7/123456789", cfg.TapeFlushFiles, cfg.TapeFlushBytes)
	}

	for _, key := range []string{"TAPEBERG_TAPE_FLUSH_FILES", "TAPEBERG_TAPE_FLUSH_BYTES"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("TAPEBERG_TAPE_FLUSH_FILES", "7")
			t.Setenv("TAPEBERG_TAPE_FLUSH_BYTES", "123456789")
			t.Setenv(key, "0")
			if _, err := Load(); err == nil {
				t.Fatalf("%s=0 should fail", key)
			}
		})
	}
}

func TestLoadConfigS3CacheUsesTempWorkspace(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_CACHE", "s3")
	t.Setenv("TAPEBERG_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_CACHE_S3_BUCKET", "cache-bucket")
	t.Setenv("TAPEBERG_BUFFER", "")
	t.Setenv("TMPDIR", tmp)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.CacheKind != "s3" {
		t.Fatalf("CacheKind = %q", cfg.CacheKind)
	}
	if cfg.BufferDir != filepath.Join(tmp, "tapeberg-cache") {
		t.Fatalf("BufferDir = %q", cfg.BufferDir)
	}
	if _, ok := cfg.CacheStore.(*cache.S3Cache); !ok {
		t.Fatalf("CacheStore type = %T", cfg.CacheStore)
	}
}

func TestLoadConfigRejectsUnknownCache(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://u@127.0.0.1:5432/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_CACHE", "redis")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	if _, err := Load(); err == nil {
		t.Fatal("unknown cache backend should fail")
	}
}

func TestLoadConfigDirectionalBuffers(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	upload := t.TempDir()
	restore := t.TempDir()
	t.Setenv("TAPEBERG_BUFFER", generic)
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", upload)
	t.Setenv("TAPEBERG_RESTORE_BUFFER", restore)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Cache().Describe(); got != generic {
		t.Fatalf("generic cache = %q, want %q", got, generic)
	}
	if got := cfg.UploadCache().Describe(); got != upload {
		t.Fatalf("upload cache = %q, want %q", got, upload)
	}
	if got := cfg.RestoreCache().Describe(); got != restore {
		t.Fatalf("restore cache = %q, want %q", got, restore)
	}
	if cfg.UploadBackpressure {
		t.Fatal("UploadBackpressure should default to false")
	}
}

func TestLoadConfigDirectionalBackends(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	upload := t.TempDir()
	restoreWorkspace := t.TempDir()
	t.Setenv("TAPEBERG_CACHE", "file")
	t.Setenv("TAPEBERG_BUFFER", generic)
	t.Setenv("TAPEBERG_UPLOAD_CACHE", "file")
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", upload)
	t.Setenv("TAPEBERG_RESTORE_CACHE", "s3")
	t.Setenv("TAPEBERG_RESTORE_BUFFER", restoreWorkspace)
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_BUCKET", "restore-bucket")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_PREFIX", "restore-prefix")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_KEY", "restore-key")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_SECRET", "restore-secret")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Cache().Kind() != "file" || cfg.Cache().Describe() != generic {
		t.Fatalf("generic cache = %s %q, want file %q", cfg.Cache().Kind(), cfg.Cache().Describe(), generic)
	}
	if cfg.UploadCache().Kind() != "file" || cfg.UploadCache().Describe() != upload {
		t.Fatalf("upload cache = %s %q, want file %q", cfg.UploadCache().Kind(), cfg.UploadCache().Describe(), upload)
	}
	if cfg.RestoreCache().Kind() != "s3" {
		t.Fatalf("restore cache kind = %q, want s3", cfg.RestoreCache().Kind())
	}
	if got := cfg.RestoreCache().Describe(); got != "s3://restore-bucket/restore-prefix/" {
		t.Fatalf("restore cache = %q", got)
	}
	if got := cfg.RestoreCache().Workspace(); got != restoreWorkspace {
		t.Fatalf("restore workspace = %q, want %q", got, restoreWorkspace)
	}
}

func TestLoadConfigDirectionalBackendsDefaultToGeneric(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	t.Setenv("TAPEBERG_BUFFER", generic)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.UploadCache().Describe(); got != generic {
		t.Fatalf("upload cache = %q, want generic %q", got, generic)
	}
	if got := cfg.RestoreCache().Describe(); got != generic {
		t.Fatalf("restore cache = %q, want generic %q", got, generic)
	}
}

func TestLoadConfigRestoreS3UploadFallsBackToGenericFile(t *testing.T) {
	loadCacheTestConfig(t)
	generic := t.TempDir()
	t.Setenv("TAPEBERG_CACHE", "file")
	t.Setenv("TAPEBERG_BUFFER", generic)
	t.Setenv("TAPEBERG_RESTORE_CACHE", "s3")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_RESTORE_CACHE_S3_BUCKET", "restore-bucket")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.UploadCache().Kind(); got != "file" {
		t.Fatalf("upload cache kind = %q, want file", got)
	}
	if got := cfg.UploadCache().Describe(); got != generic {
		t.Fatalf("upload cache = %q, want generic %q", got, generic)
	}
	if got := cfg.RestoreCache().Kind(); got != "s3" {
		t.Fatalf("restore cache kind = %q, want s3", got)
	}
}

func TestCacheForLocatorMixedBackends(t *testing.T) {
	generic := cache.NewFile("/generic", 0)
	upload := cache.NewFile("/nvme", 0)
	restore, err := cache.New(cache.Options{
		Kind:       "s3",
		S3Endpoint: "http://127.0.0.1:3900",
		S3Bucket:   "restore-bucket",
		S3Prefix:   "restore/",
		BufferDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{CacheStore: generic, UploadCacheStore: upload, RestoreCacheStore: restore}

	if got := cfg.CacheForLocator("/nvme/obj-1"); got != upload {
		t.Fatalf("file locator cache = %T %q, want upload file cache", got, got.Describe())
	}
	if got := cfg.CacheForLocator("s3://restore-bucket/restore/obj-2"); got != restore {
		t.Fatalf("s3 locator cache = %T %q, want restore s3 cache", got, got.Describe())
	}

	uploadS3, err := cache.New(cache.Options{
		Kind:       "s3",
		S3Endpoint: "http://127.0.0.1:3900",
		S3Bucket:   "upload-bucket",
		S3Prefix:   "up/",
		BufferDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	restoreFile := cache.NewFile("/hdd", 0)
	cfg = Config{CacheStore: uploadS3, UploadCacheStore: uploadS3, RestoreCacheStore: restoreFile}
	if got := cfg.CacheForLocator("s3://upload-bucket/up/obj-3"); got != uploadS3 {
		t.Fatalf("s3 locator cache = %T, want upload s3 cache", got)
	}
	if got := cfg.CacheForLocator("/hdd/restore-4"); got != restoreFile {
		t.Fatalf("file locator cache = %T, want restore file cache", got)
	}

	repackS3, err := cache.New(cache.Options{
		Kind:       "s3",
		S3Endpoint: "http://127.0.0.1:3900",
		S3Bucket:   "repack-bucket",
		S3Prefix:   "spill/",
		BufferDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.RepackCacheStore = repackS3
	if got := cfg.CacheForLocator("s3://repack-bucket/spill/repack/T1/1"); got != repackS3 {
		t.Fatalf("repack s3 locator cache = %T %q, want repack s3 cache", got, got.Describe())
	}

	repackFile := cache.NewFile("/repack-buf", 0)
	cfg = Config{
		CacheStore:        generic,
		UploadCacheStore:  upload,
		RestoreCacheStore: restoreFile,
		RepackCacheStore:  repackFile,
	}
	if got := cfg.CacheForLocator("/repack-buf/repack/TB0001L5/1"); got != repackFile {
		t.Fatalf("repack file locator cache = %q, want %q", got.Describe(), repackFile.Describe())
	}
}

func TestLoadConfigUploadFileOverridesGenericS3(t *testing.T) {
	loadCacheTestConfig(t)
	upload := t.TempDir()
	t.Setenv("TAPEBERG_CACHE", "s3")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_CACHE_S3_BUCKET", "generic-bucket")
	t.Setenv("TAPEBERG_CACHE_S3_PREFIX", "generic/")
	t.Setenv("TAPEBERG_CACHE_S3_KEY", "generic-key")
	t.Setenv("TAPEBERG_CACHE_S3_SECRET", "generic-secret")
	t.Setenv("TAPEBERG_UPLOAD_CACHE", "file")
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", upload)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.UploadCache().Kind(); got != "file" {
		t.Fatalf("upload cache kind = %q, want file", got)
	}
	if got := cfg.UploadCache().Describe(); got != upload {
		t.Fatalf("upload cache = %q, want %q", got, upload)
	}
	if got := cfg.RestoreCache().Kind(); got != "s3" {
		t.Fatalf("restore cache kind = %q, want s3", got)
	}
	if got := cfg.RestoreCache().Describe(); got != "s3://generic-bucket/generic/" {
		t.Fatalf("restore cache = %q", got)
	}
}

func TestLoadConfigDirectionalS3Workspaces(t *testing.T) {
	loadCacheTestConfig(t)
	t.Setenv("TAPEBERG_CACHE", "s3")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_CACHE_S3_ENDPOINT", "http://127.0.0.1:3900")
	t.Setenv("TAPEBERG_CACHE_S3_BUCKET", "tapeberg-cache")
	t.Setenv("TAPEBERG_UPLOAD_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_RESTORE_BUFFER", t.TempDir())

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.UploadCache().Kind() != "s3" || cfg.RestoreCache().Kind() != "s3" {
		t.Fatalf("directional overrides must keep the generic s3 backend, got %s/%s", cfg.UploadCache().Kind(), cfg.RestoreCache().Kind())
	}
	if got := cfg.UploadCache().Workspace(); got != os.Getenv("TAPEBERG_UPLOAD_BUFFER") {
		t.Fatalf("upload workspace = %q", got)
	}
	if got := cfg.RestoreCache().Workspace(); got != os.Getenv("TAPEBERG_RESTORE_BUFFER") {
		t.Fatalf("restore workspace = %q", got)
	}
}

func TestLoadConfigUploadBackpressure(t *testing.T) {
	loadCacheTestConfig(t)
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_UPLOAD_BACKPRESSURE", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.UploadBackpressure {
		t.Fatal("UploadBackpressure = false")
	}
	if _, ok := cfg.UploadCache().(*cache.BackpressureCache); !ok {
		t.Fatalf("upload cache type = %T, want *cache.BackpressureCache", cfg.UploadCache())
	}
	if _, ok := cfg.RestoreCache().(*cache.BackpressureCache); ok {
		t.Fatal("restore cache must not apply upload backpressure")
	}
}

func TestBillingConfig(t *testing.T) {
	t.Setenv("TAPEBERG_DB_URL", "postgres://example/db")
	t.Setenv("TAPEBERG_DRIVE", "/dev/null")
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_CHANGER", "manual")
	t.Setenv("TAPEBERG_BILLING", "")
	t.Setenv("TAPEBERG_BILLING_FLUSH_SECONDS", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Billing {
		t.Fatal("billing must default to enabled")
	}
	if cfg.BillingFlushSeconds != DefaultBillingFlushSeconds {
		t.Fatalf("flush interval = %d, want %d", cfg.BillingFlushSeconds, DefaultBillingFlushSeconds)
	}
	t.Setenv("TAPEBERG_BILLING", "false")
	t.Setenv("TAPEBERG_BILLING_FLUSH_SECONDS", "42")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Billing {
		t.Fatal("billing=false must disable accounting")
	}
	if cfg.BillingFlushSeconds != 42 {
		t.Fatalf("flush interval = %d, want 42", cfg.BillingFlushSeconds)
	}
	t.Setenv("TAPEBERG_BILLING_FLUSH_SECONDS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("zero flush interval must be rejected")
	}
}

func TestRepackAutoReuseConfig(t *testing.T) {
	loadCacheTestConfig(t)
	t.Setenv("TAPEBERG_BUFFER", t.TempDir())
	t.Setenv("TAPEBERG_REPACK_AUTO_REUSE", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RepackAutoReuse {
		t.Fatal("RepackAutoReuse must default to false")
	}
	t.Setenv("TAPEBERG_REPACK_AUTO_REUSE", "true")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.RepackAutoReuse {
		t.Fatal("TAPEBERG_REPACK_AUTO_REUSE=true must enable RepackAutoReuse")
	}
}
