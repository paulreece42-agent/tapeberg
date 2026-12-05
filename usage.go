// Usage accounting for external billing.
//
// Request counters live in the S3 process's memory, keyed by
// (hour, user, bucket, category), and flush to the catalog in batches
// every billing_flush_seconds (default 300). A graceful shutdown flushes
// immediately; SIGKILL can lose the current interval. Worker-side
// archive/restore counters use the same rollup table and are written in
// the state-transition transaction, so they cannot drift from catalog
// state.
package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

const defaultBillingFlushSeconds = 300

// usageDelta is one set of additive counters. Zero fields are fine:
// the flush upserts the whole delta, so a category can carry only the
// counters that make sense for it.
type usageDelta struct {
	BytesReceived     int64
	BytesSent         int64
	BytesRestored     int64
	BytesArchived     int64
	RestoreRequests   int64
	RestoreSuccessful int64
	RestoreFailed     int64
	Ops               int64
	SuccessfulOps     int64
}

func (d *usageDelta) add(o usageDelta) {
	d.BytesReceived += o.BytesReceived
	d.BytesSent += o.BytesSent
	d.BytesRestored += o.BytesRestored
	d.BytesArchived += o.BytesArchived
	d.RestoreRequests += o.RestoreRequests
	d.RestoreSuccessful += o.RestoreSuccessful
	d.RestoreFailed += o.RestoreFailed
	d.Ops += o.Ops
	d.SuccessfulOps += o.SuccessfulOps
}

type usageKey struct {
	Hour     time.Time
	User     string
	Bucket   string
	Category string
}

// usageStore is the S3 process's memory buffer. It never writes per
// request; flush batches one upsert per dirty key per interval.
type usageStore struct {
	db         *sql.DB
	flushEvery time.Duration
	now        func() time.Time

	mu      sync.Mutex
	pending map[usageKey]usageDelta

	stop      chan struct{}
	done      chan struct{}
	started   bool
	closeOnce sync.Once
	closeErr  error
}

func newUsageStore(db *sql.DB, flushEvery time.Duration) *usageStore {
	return &usageStore{
		db:         db,
		flushEvery: flushEvery,
		now:        time.Now,
		pending:    make(map[usageKey]usageDelta),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
}

func (s *usageStore) start() {
	if s.started {
		return
	}
	s.started = true
	go s.loop()
}

func (s *usageStore) loop() {
	ticker := time.NewTicker(s.flushEvery)
	defer ticker.Stop()
	defer close(s.done)
	for {
		select {
		case <-ticker.C:
			if err := s.flush(); err != nil {
				logf(slog.LevelError, "usage: flush failed: %v", err)
			}
		case <-s.stop:
			return
		}
	}
}

// Close stops the flush loop and writes the remaining buffer. Call it
// from the S3 server's graceful-shutdown path.
func (s *usageStore) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if !s.started {
			s.closeErr = s.flush()
			return
		}
		close(s.stop)
		<-s.done
		s.closeErr = s.flush()
	})
	return s.closeErr
}

func (s *usageStore) record(user, bucket, category string, d usageDelta) {
	if s == nil {
		return
	}
	k := usageKey{Hour: s.now().UTC().Truncate(time.Hour), User: user, Bucket: bucket, Category: category}
	s.mu.Lock()
	cur := s.pending[k]
	cur.add(d)
	s.pending[k] = cur
	s.mu.Unlock()
}

// flush swaps the pending map out under the lock, writes it in one
// transaction, and merges it back on failure so a catalog blip does not
// silently discard usage.
func (s *usageStore) flush() error {
	if s == nil || s.db == nil {
		return nil
	}
	s.mu.Lock()
	if len(s.pending) == 0 {
		s.mu.Unlock()
		return nil
	}
	batch := s.pending
	s.pending = make(map[usageKey]usageDelta)
	s.mu.Unlock()

	keys := make([]usageKey, 0, len(batch))
	for k := range batch {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if !a.Hour.Equal(b.Hour) {
			return a.Hour.Before(b.Hour)
		}
		if a.User != b.User {
			return a.User < b.User
		}
		if a.Bucket != b.Bucket {
			return a.Bucket < b.Bucket
		}
		return a.Category < b.Category
	})

	err := withTx(s.db, func(tx *sql.Tx) error {
		for _, k := range keys {
			if err := recordUsage(tx, k, batch[k]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s.mu.Lock()
		for k, d := range batch {
			cur := s.pending[k]
			cur.add(d)
			s.pending[k] = cur
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

// recordUsage upserts one rollup delta. It is used by the S3 flusher and
// by worker-side archive/restore accounting.
func recordUsage(q dbi, k usageKey, d usageDelta) error {
	_, err := q.Exec(`
		INSERT INTO usage_rollup (
			bucket_hour, user_uid, bucket, category,
			bytes_received, bytes_sent, bytes_restored, bytes_archived,
			restore_requests, restore_successful, restore_failed,
			ops, successful_ops)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT (bucket_hour, user_uid, bucket, category) DO UPDATE SET
			bytes_received     = usage_rollup.bytes_received + EXCLUDED.bytes_received,
			bytes_sent         = usage_rollup.bytes_sent + EXCLUDED.bytes_sent,
			bytes_restored     = usage_rollup.bytes_restored + EXCLUDED.bytes_restored,
			bytes_archived     = usage_rollup.bytes_archived + EXCLUDED.bytes_archived,
			restore_requests   = usage_rollup.restore_requests + EXCLUDED.restore_requests,
			restore_successful = usage_rollup.restore_successful + EXCLUDED.restore_successful,
			restore_failed     = usage_rollup.restore_failed + EXCLUDED.restore_failed,
			ops               = usage_rollup.ops + EXCLUDED.ops,
			successful_ops     = usage_rollup.successful_ops + EXCLUDED.successful_ops`,
		k.Hour, k.User, k.Bucket, k.Category,
		d.BytesReceived, d.BytesSent, d.BytesRestored, d.BytesArchived,
		d.RestoreRequests, d.RestoreSuccessful, d.RestoreFailed,
		d.Ops, d.SuccessfulOps)
	return err
}

// recordArchiveRequestUsage records the logical bytes of the object or
// part that just transitioned to archived. It runs in the same
// transaction as the archive_requests state change.
func recordArchiveRequestUsage(q dbi, hour time.Time, reqID int64) error {
	hour = hour.UTC().Truncate(time.Hour)
	_, err := q.Exec(`
		INSERT INTO usage_rollup (
			bucket_hour, user_uid, bucket, category,
			bytes_received, bytes_sent, bytes_restored, bytes_archived,
			restore_requests, restore_successful, restore_failed,
			ops, successful_ops)
		SELECT $1, COALESCE(NULLIF(o.owner_uid, ''), u.user_id, 'system'), b.name, 'archive',
		       0, 0, 0, COALESCE(op.size_bytes, o.size_bytes), 0, 0, 0, 0, 0
		FROM archive_requests r
		JOIN objects o ON o.id = r.object_id
		JOIN buckets b ON b.id = o.bucket_id
		LEFT JOIN s3_users u ON u.id = o.owner_id
		LEFT JOIN object_parts op
		  ON op.object_id = r.object_id AND op.part_number = r.part_number
		WHERE r.id = $2
		ON CONFLICT (bucket_hour, user_uid, bucket, category) DO UPDATE SET
			bytes_received     = usage_rollup.bytes_received + EXCLUDED.bytes_received,
			bytes_sent         = usage_rollup.bytes_sent + EXCLUDED.bytes_sent,
			bytes_restored     = usage_rollup.bytes_restored + EXCLUDED.bytes_restored,
			bytes_archived     = usage_rollup.bytes_archived + EXCLUDED.bytes_archived,
			restore_requests   = usage_rollup.restore_requests + EXCLUDED.restore_requests,
			restore_successful = usage_rollup.restore_successful + EXCLUDED.restore_successful,
			restore_failed     = usage_rollup.restore_failed + EXCLUDED.restore_failed,
			ops               = usage_rollup.ops + EXCLUDED.ops,
			successful_ops     = usage_rollup.successful_ops + EXCLUDED.successful_ops`,
		hour, reqID)
	return err
}

func recordRestoreUsage(q dbi, hour time.Time, reqID int64, d usageDelta) error {
	hour = hour.UTC().Truncate(time.Hour)
	_, err := q.Exec(`
		INSERT INTO usage_rollup (
			bucket_hour, user_uid, bucket, category,
			bytes_received, bytes_sent, bytes_restored, bytes_archived,
			restore_requests, restore_successful, restore_failed,
			ops, successful_ops)
		SELECT $1, COALESCE(NULLIF(o.owner_uid, ''), u.user_id, 'system'), b.name, 'restore_obj',
		       $3,$4,$5,$6,$7,$8,$9,$10,$11
		FROM retrieve_requests r
		JOIN objects o ON o.id = r.object_id
		JOIN buckets b ON b.id = o.bucket_id
		LEFT JOIN s3_users u ON u.id = o.owner_id
		WHERE r.id = $2
		ON CONFLICT (bucket_hour, user_uid, bucket, category) DO UPDATE SET
			bytes_received     = usage_rollup.bytes_received + EXCLUDED.bytes_received,
			bytes_sent         = usage_rollup.bytes_sent + EXCLUDED.bytes_sent,
			bytes_restored     = usage_rollup.bytes_restored + EXCLUDED.bytes_restored,
			bytes_archived     = usage_rollup.bytes_archived + EXCLUDED.bytes_archived,
			restore_requests   = usage_rollup.restore_requests + EXCLUDED.restore_requests,
			restore_successful = usage_rollup.restore_successful + EXCLUDED.restore_successful,
			restore_failed     = usage_rollup.restore_failed + EXCLUDED.restore_failed,
			ops               = usage_rollup.ops + EXCLUDED.ops,
			successful_ops     = usage_rollup.successful_ops + EXCLUDED.successful_ops`,
		hour, reqID,
		d.BytesReceived, d.BytesSent, d.BytesRestored, d.BytesArchived,
		d.RestoreRequests, d.RestoreSuccessful, d.RestoreFailed,
		d.Ops, d.SuccessfulOps)
	return err
}

// usageResponseWriter captures the status and actual response-body
// bytes. It intentionally does not implement io.ReaderFrom: io.Copy
// from ServeContent then goes through Write, which is what we count.
type usageResponseWriter struct {
	http.ResponseWriter
	status          int
	bytes           int64
	bytesReceived   int64
	restoreAccepted bool
	wroteHeader     bool
}

func (w *usageResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *usageResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func noteUsageBytesReceived(w http.ResponseWriter, n int64) {
	if u, ok := w.(*usageResponseWriter); ok {
		u.bytesReceived += n
	}
}

func noteUsageRestoreAccepted(w http.ResponseWriter) {
	if u, ok := w.(*usageResponseWriter); ok {
		u.restoreAccepted = true
	}
}

func usagePrincipal(u AuthUser) string {
	if u.UserID != "" {
		return u.UserID
	}
	// Failed authentication has no principal. Keep it visible rather
	// than dropping it or attributing it to a real user.
	return "unknown"
}

func usageCategoryFor(method, bucket, key string, q url.Values) string {
	if bucket == "" {
		if method == http.MethodGet {
			return "list_buckets"
		}
		return "other"
	}
	if key == "" {
		switch method {
		case http.MethodPut:
			return "create_bucket"
		case http.MethodHead:
			return "head_bucket"
		case http.MethodGet:
			if q.Has("location") {
				return "get_bucket_location"
			}
			return "list_bucket"
		case http.MethodDelete:
			return "delete_bucket"
		default:
			return "bucket_other"
		}
	}
	switch {
	case method == http.MethodPost && q.Has("uploads"):
		return "multipart_create"
	case method == http.MethodPut && q.Has("uploadId") && q.Has("partNumber"):
		return "multipart_upload"
	case method == http.MethodGet && q.Has("uploadId"):
		return "multipart_list"
	case method == http.MethodPost && q.Has("uploadId"):
		return "multipart_complete"
	case method == http.MethodDelete && q.Has("uploadId"):
		return "multipart_abort"
	case method == http.MethodDelete:
		return "delete_obj"
	case method == http.MethodPut && !q.Has("tagging"):
		return "put_obj"
	case method == http.MethodGet:
		return "get_obj"
	case method == http.MethodHead:
		return "head_obj"
	case method == http.MethodPost && q.Has("restore"):
		return "restore_obj"
	default:
		return "object_other"
	}
}

func (s *s3srv) accountRequest(r *http.Request, u AuthUser, bucket, key string, w *usageResponseWriter) {
	if s.usage == nil {
		return
	}
	d := usageDelta{Ops: 1}
	if w.status < 400 {
		d.SuccessfulOps = 1
		d.BytesSent = w.bytes
		d.BytesReceived = w.bytesReceived
		if w.restoreAccepted {
			d.RestoreRequests = 1
		}
	}
	s.usage.record(usagePrincipal(u), bucket, usageCategoryFor(r.Method, bucket, key, r.URL.Query()), d)
}

// ---------------- CLI: usage show / trim ----------------

type usageOptions struct {
	uid         string
	bucket      string
	start       time.Time
	end         time.Time
	showEntries bool
	showSummary bool
}

func parseBoolText(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	}
	return false, fmt.Errorf("expected true or false, got %q", s)
}

func parseUsageOptions(args []string, show bool) (usageOptions, error) {
	opts := usageOptions{
		start:       time.Unix(0, 0).UTC(),
		end:         time.Now().UTC().Truncate(time.Hour).Add(time.Hour),
		showEntries: true,
		showSummary: true,
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, val, hasVal := strings.Cut(a, "=")
		value := func() (string, error) {
			if hasVal {
				return val, nil
			}
			if i+1 >= len(args) {
				return "", fmt.Errorf("%s needs a value", name)
			}
			i++
			return args[i], nil
		}
		switch name {
		case "--uid":
			v, err := value()
			if err != nil {
				return opts, err
			}
			opts.uid = v
		case "--bucket":
			v, err := value()
			if err != nil {
				return opts, err
			}
			opts.bucket = v
		case "--start-date":
			v, err := value()
			if err != nil {
				return opts, err
			}
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				return opts, fmt.Errorf("invalid --start-date %q (want RFC3339): %w", v, err)
			}
			opts.start = t.UTC()
		case "--end-date":
			v, err := value()
			if err != nil {
				return opts, err
			}
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				return opts, fmt.Errorf("invalid --end-date %q (want RFC3339): %w", v, err)
			}
			opts.end = t.UTC()
		case "--show-entries", "--show-summary":
			if !show {
				return opts, fmt.Errorf("%s is only valid for usage show", name)
			}
			b := true
			if !hasVal && i+1 < len(args) && (args[i+1] == "true" || args[i+1] == "false") {
				i++
				val, hasVal = args[i], true
			}
			if hasVal {
				var err error
				b, err = parseBoolText(val)
				if err != nil {
					return opts, fmt.Errorf("%s: %w", name, err)
				}
			}
			if name == "--show-entries" {
				opts.showEntries = b
			} else {
				opts.showSummary = b
			}
		default:
			return opts, fmt.Errorf("unknown flag %q", a)
		}
	}
	if !opts.end.After(opts.start) {
		return opts, errors.New("end date must be after start date")
	}
	return opts, nil
}

type usageCounters struct {
	BytesReceived     int64 `json:"bytes_received"`
	BytesSent         int64 `json:"bytes_sent"`
	BytesRestored     int64 `json:"bytes_restored"`
	BytesArchived     int64 `json:"bytes_archived"`
	RestoreRequests   int64 `json:"restore_requests"`
	RestoreSuccessful int64 `json:"restore_successful"`
	RestoreFailed     int64 `json:"restore_failed"`
	Ops               int64 `json:"ops"`
	SuccessfulOps     int64 `json:"successful_ops"`
}

func (c *usageCounters) add(o usageCounters) {
	c.BytesReceived += o.BytesReceived
	c.BytesSent += o.BytesSent
	c.BytesRestored += o.BytesRestored
	c.BytesArchived += o.BytesArchived
	c.RestoreRequests += o.RestoreRequests
	c.RestoreSuccessful += o.RestoreSuccessful
	c.RestoreFailed += o.RestoreFailed
	c.Ops += o.Ops
	c.SuccessfulOps += o.SuccessfulOps
}

type usageCategoryOut struct {
	Category string `json:"category"`
	usageCounters
}

type usageEntry struct {
	User       string             `json:"user"`
	Bucket     string             `json:"bucket"`
	Time       time.Time          `json:"time"`
	Epoch      int64              `json:"epoch"`
	Categories []usageCategoryOut `json:"categories"`
}

type usageTotals struct {
	usageCounters
	StorageBytes     int64   `json:"storage_bytes"`
	StorageByteHours float64 `json:"storage_byte_hours"`
	ObjectCount      int64   `json:"object_count"`
}

type usageBucketSummary struct {
	User   string `json:"user"`
	Bucket string `json:"bucket"`
	usageCounters
	StorageBytes     int64   `json:"storage_bytes"`
	StorageByteHours float64 `json:"storage_byte_hours"`
	ObjectCount      int64   `json:"object_count"`
}

type usageSummary struct {
	Total   usageTotals          `json:"total"`
	Buckets []usageBucketSummary `json:"buckets"`
}

type usageReport struct {
	Entries *[]usageEntry `json:"entries,omitempty"`
	Summary *usageSummary `json:"summary,omitempty"`
}

type usageEntryKey struct {
	user, bucket string
	hour         time.Time
}

type usageBucketKey struct {
	user, bucket string
}

func loadUsageReport(db *sql.DB, opts usageOptions) (*usageReport, error) {
	startHour := opts.start.UTC().Truncate(time.Hour)
	end := opts.end.UTC()
	rows, err := db.Query(`
		SELECT bucket_hour, user_uid, bucket, category,
		       bytes_received, bytes_sent, bytes_restored, bytes_archived,
		       restore_requests, restore_successful, restore_failed,
		       ops, successful_ops
		FROM usage_rollup
		WHERE ($1 = '' OR user_uid = $1)
		  AND ($2 = '' OR bucket = $2)
		  AND bucket_hour >= $3
		  AND bucket_hour < $4
		ORDER BY user_uid, bucket, bucket_hour, category`,
		opts.uid, opts.bucket, startHour, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries := make([]usageEntry, 0)
	entryIdx := make(map[usageEntryKey]int)
	bucketCounters := make(map[usageBucketKey]usageCounters)
	for rows.Next() {
		var (
			hour   time.Time
			user   string
			bucket string
			cat    string
			c      usageCounters
		)
		if err := rows.Scan(&hour, &user, &bucket, &cat,
			&c.BytesReceived, &c.BytesSent, &c.BytesRestored, &c.BytesArchived,
			&c.RestoreRequests, &c.RestoreSuccessful, &c.RestoreFailed,
			&c.Ops, &c.SuccessfulOps); err != nil {
			return nil, err
		}
		hour = hour.UTC()
		ek := usageEntryKey{user: user, bucket: bucket, hour: hour}
		i, ok := entryIdx[ek]
		if !ok {
			i = len(entries)
			entryIdx[ek] = i
			entries = append(entries, usageEntry{
				User: user, Bucket: bucket, Time: hour, Epoch: hour.Unix(),
				Categories: make([]usageCategoryOut, 0),
			})
		}
		entries[i].Categories = append(entries[i].Categories, usageCategoryOut{Category: cat, usageCounters: c})
		bk := usageBucketKey{user: user, bucket: bucket}
		tot := bucketCounters[bk]
		tot.add(c)
		bucketCounters[bk] = tot
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.User != b.User {
			return a.User < b.User
		}
		if a.Bucket != b.Bucket {
			return a.Bucket < b.Bucket
		}
		return a.Time.Before(b.Time)
	})

	report := &usageReport{}
	if opts.showEntries {
		report.Entries = &entries
	}
	if opts.showSummary {
		summary, err := loadUsageSummary(db, opts, bucketCounters)
		if err != nil {
			return nil, err
		}
		report.Summary = summary
	}
	return report, nil
}

// loadUsageSummary combines the counter totals with storage state. The
// storage_bytes/object_count values are as of the end of the selected
// range (clamped to now so a future end does not project storage);
// storage_byte_hours integrates the objects' live intervals over
// [start, end), so it is a real byte-hour number rather than a snapshot.
func loadUsageSummary(db *sql.DB, opts usageOptions, bucketCounters map[usageBucketKey]usageCounters) (*usageSummary, error) {
	storage := make(map[usageBucketKey]usageBucketSummary)
	storageStart, storageEnd := opts.start.UTC(), opts.end.UTC()
	if now := time.Now().UTC(); storageEnd.After(now) {
		storageEnd = now
	}
	if storageStart.After(storageEnd) {
		storageStart = storageEnd
	}
	rows, err := db.Query(`
		SELECT uid, bucket,
		       COALESCE(SUM(CASE WHEN created_at < $3::timestamptz
		                         AND (deleted_at IS NULL OR deleted_at > $3::timestamptz)
		                    THEN size_bytes ELSE 0 END), 0) AS storage_bytes,
		       COUNT(*) FILTER (WHERE created_at < $3::timestamptz
		                         AND (deleted_at IS NULL OR deleted_at > $3::timestamptz)) AS object_count,
		       COALESCE(SUM(size_bytes * EXTRACT(EPOCH FROM (
		           LEAST(COALESCE(deleted_at, $2::timestamptz), $2::timestamptz)
		           - GREATEST(created_at, $1::timestamptz)
		       )) / 3600.0), 0) AS storage_byte_hours
		FROM (
			SELECT b.name AS bucket,
			       COALESCE(NULLIF(o.owner_uid, ''), u.user_id, 'system') AS uid,
			       o.size_bytes, o.created_at, o.deleted_at
			FROM objects o
			JOIN buckets b ON b.id = o.bucket_id
			LEFT JOIN s3_users u ON u.id = o.owner_id
			WHERE o.upload_id IS NULL
		) s
		WHERE created_at < $2::timestamptz
		  AND (deleted_at IS NULL OR deleted_at > $1::timestamptz)
		  AND ($4 = '' OR uid = $4)
		  AND ($5 = '' OR bucket = $5)
		GROUP BY uid, bucket`,
		storageStart, storageEnd, storageEnd, opts.uid, opts.bucket)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			user, bucket string
			s            usageBucketSummary
		)
		if err := rows.Scan(&user, &bucket, &s.StorageBytes, &s.ObjectCount, &s.StorageByteHours); err != nil {
			return nil, err
		}
		s.User, s.Bucket = user, bucket
		s.StorageByteHours = math.Round(s.StorageByteHours*1e6) / 1e6
		storage[usageBucketKey{user: user, bucket: bucket}] = s
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	keys := make(map[usageBucketKey]bool, len(bucketCounters)+len(storage))
	for k := range bucketCounters {
		keys[k] = true
	}
	for k := range storage {
		keys[k] = true
	}
	buckets := make([]usageBucketSummary, 0, len(keys))
	var total usageTotals
	for k := range keys {
		s := storage[k]
		s.User, s.Bucket = k.user, k.bucket
		s.usageCounters = bucketCounters[k]
		buckets = append(buckets, s)
	}
	sort.Slice(buckets, func(i, j int) bool {
		if buckets[i].User != buckets[j].User {
			return buckets[i].User < buckets[j].User
		}
		return buckets[i].Bucket < buckets[j].Bucket
	})
	for _, b := range buckets {
		total.add(b.usageCounters)
		total.StorageBytes += b.StorageBytes
		total.StorageByteHours += b.StorageByteHours
		total.ObjectCount += b.ObjectCount
	}
	total.StorageByteHours = math.Round(total.StorageByteHours*1e6) / 1e6
	return &usageSummary{Total: total, Buckets: buckets}, nil
}

func cmdUsage(cfg Config, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: tapeberg usage show [--uid U] [--bucket B] [--start-date T] [--end-date T] [--show-entries=true] [--show-summary=true] | trim [--uid U] [--bucket B] [--start-date T] [--end-date T]")
	}
	switch args[0] {
	case "show":
		opts, err := parseUsageOptions(args[1:], true)
		if err != nil {
			return err
		}
		db, err := openDB(cfg.DBURL)
		if err != nil {
			return err
		}
		defer db.Close()
		report, err := loadUsageReport(db, opts)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	case "trim":
		opts, err := parseUsageOptions(args[1:], false)
		if err != nil {
			return err
		}
		db, err := openDB(cfg.DBURL)
		if err != nil {
			return err
		}
		defer db.Close()
		res, err := db.Exec(`
			DELETE FROM usage_rollup
			WHERE ($1 = '' OR user_uid = $1)
			  AND ($2 = '' OR bucket = $2)
			  AND bucket_hour >= $3
			  AND bucket_hour < $4`,
			opts.uid, opts.bucket, opts.start.UTC().Truncate(time.Hour), opts.end.UTC())
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		fmt.Printf("removed %d usage rollup row(s)\n", n)
		return nil
	case "help", "-h", "--help":
		fmt.Println("usage: tapeberg usage show [--uid U] [--bucket B] [--start-date T] [--end-date T] [--show-entries=true] [--show-summary=true]")
		fmt.Println("       tapeberg usage trim [--uid U] [--bucket B] [--start-date T] [--end-date T]")
		return nil
	default:
		return fmt.Errorf("unknown usage subcommand %q (have: show trim)", args[0])
	}
}
