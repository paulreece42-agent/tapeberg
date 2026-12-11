package cache

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/paulreece42/tapeberg/internal/logx"
)

// Object is a fully written cache entry. Locator is the opaque value
// stored in objects.disk_path / object_parts.disk_path; it is a filesystem
// path for the file backend and an s3://bucket/key URI for the S3 backend.
type Object struct {
	Locator string
	Size    int64
	SHA256  string
	MD5     string
}

// Info is the result of a cache Stat.
type Info struct {
	Exists bool
	Size   int64
}

// Cache is the pluggable storage backend for Tapeberg's staging/restore
// cache. Implementations must be safe for concurrent use by the S3 server.
type Cache interface {
	Kind() string
	Describe() string
	Put(ctx context.Context, hint string, r io.Reader) (Object, error)
	// PutKey writes r to a deterministic relative key (overwriting in
	// place on retry so crash-resume never leaves duplicate objects).
	PutKey(ctx context.Context, key string, r io.Reader) (Object, error)
	Get(ctx context.Context, locator string) (io.ReadCloser, error)
	OpenSeeker(ctx context.Context, locator string) (io.ReadSeekCloser, error)
	Stat(ctx context.Context, locator string) (Info, error)
	Delete(ctx context.Context, locator string) error
	// LocalPath materializes locator as a local file for operations that
	// need a real path (EC/repack/catalog backup). The returned cleanup
	// removes any temporary copy; it is a no-op for the file backend.
	LocalPath(ctx context.Context, locator string) (path string, cleanup func(), err error)
	// Workspace is a local scratch directory for transient files.
	Workspace() string
	// CheckWritable applies the backend's upload ceiling. The S3 backend
	// has no local-disk ceiling.
	CheckWritable() error
	// Usage reports local capacity when meaningful. ok=false for backends
	// (like S3) that don't expose a useful byte ceiling.
	Usage() (total, used int64, ok bool)
}

// Options configures a Cache instance.
type Options struct {
	Kind         string
	BufferDir    string
	BufferMaxPct int
	S3Endpoint   string
	S3Bucket     string
	S3Prefix     string
	S3Region     string
	S3Key        string
	S3Secret     string
	S3PathStyle  bool
}

// New constructs a file or S3 cache from opts.
func New(opts Options) (Cache, error) {
	switch strings.ToLower(strings.TrimSpace(opts.Kind)) {
	case "", "file":
		return NewFile(opts.BufferDir, opts.BufferMaxPct), nil
	case "s3":
		return newS3Cache(opts)
	default:
		return nil, fmt.Errorf("unknown cache backend %q (have: file, s3)", opts.Kind)
	}
}

// NewFile constructs a local-directory cache backend.
func NewFile(root string, maxPct int) *FileCache {
	return &FileCache{root: root, workspace: root, maxPct: maxPct}
}

// WrapBackpressure wraps base so uploads wait for space when the buffer
// filesystem hits its ceiling.
func WrapBackpressure(base Cache, poll time.Duration) Cache {
	return &BackpressureCache{Cache: base, poll: poll}
}

// Identity uniquely identifies a cache backend instance for deduplicating
// status and doctor output.
func Identity(c Cache) string {
	endpoint := ""
	if s3, ok := c.(*S3Cache); ok {
		endpoint = s3.endpoint
	}
	return c.Kind() + "\x00" + c.Describe() + "\x00" + c.Workspace() + "\x00" + endpoint
}

// MaxPct extracts the local buffer ceiling percentage when c is file-backed.
func MaxPct(c Cache, fallback int) int {
	if bp, ok := c.(*BackpressureCache); ok {
		c = bp.Cache
	}
	if fc, ok := c.(*FileCache); ok {
		return fc.maxPct
	}
	return fallback
}

// BucketOf returns the S3 bucket name if c is an S3 cache.
func BucketOf(c Cache) (string, bool) {
	if bp, ok := c.(*BackpressureCache); ok {
		c = bp.Cache
	}
	if s3, ok := c.(*S3Cache); ok {
		return s3.bucket, true
	}
	return "", false
}

// DeleteLogged removes a staged/restored cache object and records
// failures instead of letting them disappear into an ignored error.
// Routine successes are DEBUG; failures are WARN so the cron/service
// logs show when the catalog no longer points at bytes that are still
// occupying the cache.
func DeleteLogged(ctx context.Context, c Cache, locator, reason string) error {
	if locator == "" {
		return nil
	}
	if err := c.Delete(ctx, locator); err != nil {
		logx.Logf(slog.LevelWarn, "cache: delete %s FAILED (%s): %v", locator, reason, err)
		return err
	}
	logx.Logf(slog.LevelDebug, "cache: deleted %s (%s)", locator, reason)
	return nil
}

// PutFile streams a local file into c.
func PutFile(ctx context.Context, c Cache, hint, path string) (Object, error) {
	f, err := os.Open(path)
	if err != nil {
		return Object{}, err
	}
	defer logx.CloseLogged(f, "cache upload source")
	return c.Put(ctx, hint, f)
}

// BackpressureCache wraps an upload cache so a full buffer waits for
// the worker to drain instead of failing the request immediately.
type BackpressureCache struct {
	Cache
	poll time.Duration
}

func (c *BackpressureCache) Put(ctx context.Context, hint string, r io.Reader) (Object, error) {
	return c.putWithRetry(ctx, func() (Object, error) {
		return c.Cache.Put(ctx, hint, r)
	})
}

func (c *BackpressureCache) PutKey(ctx context.Context, key string, r io.Reader) (Object, error) {
	return c.putWithRetry(ctx, func() (Object, error) {
		return c.Cache.PutKey(ctx, key, r)
	})
}

func (c *BackpressureCache) putWithRetry(ctx context.Context, fn func() (Object, error)) (Object, error) {
	poll := c.poll
	if poll <= 0 {
		poll = time.Second
	}
	waited := false
	lastLog := time.Time{}
	for {
		err := c.CheckWritable()
		if err == nil {
			st, perr := fn()
			if perr == nil || !errors.Is(perr, ErrBufferFull) {
				return st, perr
			}
			// A concurrent upload consumed the headroom between our
			// check and the inner Put's check; wait and retry. Put has
			// not consumed the body in that case.
			err = perr
		}
		if !errors.Is(err, ErrBufferFull) {
			return Object{}, err
		}
		now := time.Now()
		if !waited {
			logx.Logf(slog.LevelInfo, "upload backpressure: buffer full; waiting for worker to drain (%v)", err)
			waited = true
			lastLog = now
		} else if now.Sub(lastLog) >= 30*time.Second {
			logx.Logf(slog.LevelInfo, "upload backpressure: still waiting for cache space (%v)", err)
			lastLog = now
		}
		t := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			if !t.Stop() {
				<-t.C
			}
			return Object{}, ctx.Err()
		case <-t.C:
		}
	}
}

// ---------------- local directory backend ----------------

type FileCache struct {
	root      string
	workspace string
	maxPct    int
}

func (c *FileCache) Kind() string     { return "file" }
func (c *FileCache) Describe() string { return c.root }
func (c *FileCache) Workspace() string {
	if c.workspace != "" {
		return c.workspace
	}
	return c.root
}

func (c *FileCache) CheckWritable() error {
	if c.root == "" {
		return fmt.Errorf("cache directory is not configured")
	}
	if err := os.MkdirAll(c.root, 0o755); err != nil {
		return err
	}
	return BufferFull(c.root, c.maxPct)
}

func (c *FileCache) Put(_ context.Context, hint string, r io.Reader) (Object, error) {
	if err := c.CheckWritable(); err != nil {
		return Object{}, err
	}
	if hint == "" {
		hint = "obj-"
	}
	return c.writeFile(hint+"*", "", r)
}

func (c *FileCache) PutKey(_ context.Context, key string, r io.Reader) (Object, error) {
	if err := c.CheckWritable(); err != nil {
		return Object{}, err
	}
	rel := filepath.Clean(filepath.FromSlash(strings.TrimLeft(key, "/")))
	if rel == "." || rel == "" || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return Object{}, fmt.Errorf("invalid cache key %q", key)
	}
	dst := filepath.Join(c.root, rel)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return Object{}, err
	}
	return c.writeFile(".tmp-*", dst, r)
}

func (c *FileCache) writeFile(tempPattern, finalPath string, r io.Reader) (Object, error) {
	out, err := os.CreateTemp(c.root, tempPattern)
	if err != nil {
		return Object{}, err
	}
	path := out.Name()
	if err := out.Chmod(0o644); err != nil {
		out.Close()
		_ = logx.RemoveScratchLogged(path, "failed cache chmod")
		return Object{}, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = logx.RemoveScratchLogged(path, "failed cache write")
		}
	}()
	sh, mh := sha256.New(), md5.New()
	size, err := io.Copy(io.MultiWriter(out, sh, mh), r)
	if err != nil {
		out.Close()
		return Object{}, err
	}
	if err := out.Close(); err != nil {
		return Object{}, err
	}
	if finalPath != "" {
		if err := os.Rename(path, finalPath); err != nil {
			return Object{}, err
		}
		path = finalPath
	}
	ok = true
	return Object{
		Locator: path,
		Size:    size,
		SHA256:  hex.EncodeToString(sh.Sum(nil)),
		MD5:     hex.EncodeToString(mh.Sum(nil)),
	}, nil
}

func (c *FileCache) Get(_ context.Context, locator string) (io.ReadCloser, error) {
	return os.Open(locator)
}

func (c *FileCache) OpenSeeker(_ context.Context, locator string) (io.ReadSeekCloser, error) {
	return os.Open(locator)
}

func (c *FileCache) Stat(_ context.Context, locator string) (Info, error) {
	fi, err := os.Stat(locator)
	if err != nil {
		if os.IsNotExist(err) {
			return Info{}, nil
		}
		return Info{}, err
	}
	return Info{Exists: true, Size: fi.Size()}, nil
}

func (c *FileCache) Delete(_ context.Context, locator string) error {
	if locator == "" {
		return nil
	}
	if err := os.Remove(locator); err != nil && !os.IsNotExist(err) {
		return err
	}
	c.pruneEmptyDirs(filepath.Dir(locator))
	return nil
}

// pruneEmptyDirs removes empty subdirectories created by PutKey inside
// c.root without ever removing c.root itself.
func (c *FileCache) pruneEmptyDirs(dir string) {
	if c.root == "" {
		return
	}
	root := filepath.Clean(c.root)
	for {
		dir = filepath.Clean(dir)
		if dir == root || dir == "." || dir == string(filepath.Separator) {
			return
		}
		rel, err := filepath.Rel(root, dir)
		if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
			return
		}
		if err := os.Remove(dir); err != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

func (c *FileCache) LocalPath(_ context.Context, locator string) (string, func(), error) {
	if locator == "" {
		return "", func() {}, fmt.Errorf("empty cache locator")
	}
	return locator, func() {}, nil
}

func (c *FileCache) Usage() (int64, int64, bool) {
	total, used, err := BufferUsage(c.root)
	if err != nil {
		return 0, 0, false
	}
	return total, used, true
}

// ---------------- S3-compatible backend ----------------

type S3Cache struct {
	client    *minio.Client
	bucket    string
	prefix    string
	region    string
	endpoint  string
	workspace string

	bucketMu sync.Mutex
	bucketOK bool
}

func newS3Cache(opts Options) (Cache, error) {
	host, secure, err := ParseS3Endpoint(opts.S3Endpoint)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.S3Bucket) == "" {
		return nil, fmt.Errorf("TAPEBERG_CACHE_S3_BUCKET is required for cache=s3")
	}
	lookup := minio.BucketLookupAuto
	if opts.S3PathStyle {
		lookup = minio.BucketLookupPath
	}
	client, err := minio.New(host, &minio.Options{
		Creds:        credentials.NewStaticV4(opts.S3Key, opts.S3Secret, ""),
		Secure:       secure,
		Region:       opts.S3Region,
		BucketLookup: lookup,
		MaxRetries:   3,
	})
	if err != nil {
		return nil, err
	}
	prefix := strings.Trim(strings.TrimSpace(opts.S3Prefix), "/")
	if prefix != "" {
		prefix += "/"
	}
	workspace := opts.BufferDir
	if workspace == "" {
		workspace = filepath.Join(os.TempDir(), "tapeberg-cache")
	}
	return &S3Cache{
		client:    client,
		bucket:    opts.S3Bucket,
		prefix:    prefix,
		region:    opts.S3Region,
		endpoint:  opts.S3Endpoint,
		workspace: workspace,
	}, nil
}

func ParseS3Endpoint(raw string) (host string, secure bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false, fmt.Errorf("TAPEBERG_CACHE_S3_ENDPOINT is required for cache=s3")
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("cache S3 endpoint: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", false, fmt.Errorf("cache S3 endpoint scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return "", false, fmt.Errorf("cache S3 endpoint has no host")
	}
	if u.Path != "" && u.Path != "/" {
		return "", false, fmt.Errorf("cache S3 endpoint must not include a path")
	}
	if u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return "", false, fmt.Errorf("cache S3 endpoint must be a bare scheme://host[:port]")
	}
	return u.Host, u.Scheme == "https", nil
}

func (c *S3Cache) Kind() string { return "s3" }
func (c *S3Cache) Describe() string {
	return "s3://" + c.bucket + "/" + c.prefix
}
func (c *S3Cache) Workspace() string { return c.workspace }

func (c *S3Cache) ensureBucket(ctx context.Context) error {
	c.bucketMu.Lock()
	defer c.bucketMu.Unlock()
	if c.bucketOK {
		return nil
	}
	ok, err := c.client.BucketExists(ctx, c.bucket)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cache bucket %q does not exist", c.bucket)
	}
	c.bucketOK = true
	return nil
}

func (c *S3Cache) CheckWritable() error {
	return c.ensureBucket(context.Background())
}

func (c *S3Cache) keyFor(hint string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	if hint == "" {
		hint = "obj-"
	}
	return c.prefix + hint + hex.EncodeToString(raw[:])
}

func s3Locator(bucket, key string) string {
	return (&url.URL{Scheme: "s3", Host: bucket, Path: "/" + key}).String()
}

// ParseS3Locator extracts bucket and key from an s3://bucket/key URI.
func ParseS3Locator(locator string) (bucket, key string, err error) {
	u, err := url.Parse(locator)
	if err != nil {
		return "", "", err
	}
	if u.Scheme != "s3" || u.Host == "" || strings.TrimPrefix(u.Path, "/") == "" {
		return "", "", fmt.Errorf("invalid S3 cache locator %q", locator)
	}
	return u.Host, strings.TrimPrefix(u.Path, "/"), nil
}

func (c *S3Cache) Put(ctx context.Context, hint string, r io.Reader) (Object, error) {
	return c.putObject(ctx, c.keyFor(hint), r)
}

func (c *S3Cache) PutKey(ctx context.Context, key string, r io.Reader) (Object, error) {
	clean := strings.TrimLeft(strings.TrimSpace(key), "/")
	if clean == "" || strings.Contains(clean, "..") {
		return Object{}, fmt.Errorf("invalid S3 cache key %q", key)
	}
	return c.putObject(ctx, c.prefix+clean, r)
}

func (c *S3Cache) putObject(ctx context.Context, key string, r io.Reader) (Object, error) {
	if err := c.ensureBucket(ctx); err != nil {
		return Object{}, err
	}
	sh, mh := sha256.New(), md5.New()
	cw := &countWriter{}
	body := io.TeeReader(r, io.MultiWriter(sh, mh, cw))
	_, err := c.client.PutObject(ctx, c.bucket, key, body, -1, minio.PutObjectOptions{PartSize: 16 << 20})
	if err != nil {
		return Object{}, err
	}
	return Object{
		Locator: s3Locator(c.bucket, key),
		Size:    cw.n,
		SHA256:  hex.EncodeToString(sh.Sum(nil)),
		MD5:     hex.EncodeToString(mh.Sum(nil)),
	}, nil
}

type countWriter struct{ n int64 }

func (w *countWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

func (c *S3Cache) Get(ctx context.Context, locator string) (io.ReadCloser, error) {
	bucket, key, err := ParseS3Locator(locator)
	if err != nil {
		return nil, err
	}
	return c.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
}

func (c *S3Cache) OpenSeeker(ctx context.Context, locator string) (io.ReadSeekCloser, error) {
	bucket, key, err := ParseS3Locator(locator)
	if err != nil {
		return nil, err
	}
	return c.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
}

func (c *S3Cache) Stat(ctx context.Context, locator string) (Info, error) {
	bucket, key, err := ParseS3Locator(locator)
	if err != nil {
		return Info{}, err
	}
	info, err := c.client.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
	if err != nil {
		if isS3NotFound(err) {
			return Info{}, nil
		}
		return Info{}, err
	}
	return Info{Exists: true, Size: info.Size}, nil
}

func (c *S3Cache) Delete(ctx context.Context, locator string) error {
	if locator == "" {
		return nil
	}
	bucket, key, err := ParseS3Locator(locator)
	if err != nil {
		return err
	}
	if err := c.client.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{}); err != nil {
		if isS3NotFound(err) {
			return nil
		}
		return err
	}
	return nil
}

func (c *S3Cache) LocalPath(ctx context.Context, locator string) (string, func(), error) {
	if err := os.MkdirAll(c.workspace, 0o755); err != nil {
		return "", func() {}, err
	}
	rc, err := c.Get(ctx, locator)
	if err != nil {
		return "", func() {}, err
	}
	defer rc.Close()
	f, err := os.CreateTemp(c.workspace, "s3-cache-*")
	if err != nil {
		return "", func() {}, err
	}
	path := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = logx.RemoveScratchLogged(path, "failed S3 cache staging")
		}
	}()
	if _, err := io.Copy(f, rc); err != nil {
		f.Close()
		return "", func() {}, err
	}
	if err := f.Close(); err != nil {
		return "", func() {}, err
	}
	ok = true
	return path, func() { _ = logx.RemoveScratchLogged(path, "S3 cache local copy") }, nil
}

func (c *S3Cache) Usage() (int64, int64, bool) { return 0, 0, false }

func isS3NotFound(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.Code == "NoSuchBucket" || resp.StatusCode == 404
}

// IsTransient reports whether a cache operation error is likely
// recoverable on retry (e.g. external S3 endpoint temporarily
// unreachable or returning 5xx/429) rather than a missing object or
// permanent bad locator.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrNotExist) || isS3NotFound(err) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	resp := minio.ToErrorResponse(err)
	return resp.StatusCode >= 500 || resp.StatusCode == 429 || resp.StatusCode == 408
}
