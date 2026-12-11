// Usage accounting for external billing.
//
// Request counters live in the S3 process's memory, keyed by
// (hour, user, bucket, category), and flush to the catalog in batches
// every billing_flush_seconds (default 300). A graceful shutdown flushes
// immediately; SIGKILL can lose the current interval. Worker-side
// archive/restore counters use the same rollup table and are written in
// the state-transition transaction, so they cannot drift from catalog
// state.
package catalog

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/paulreece42/tapeberg/internal/config"
	"github.com/paulreece42/tapeberg/internal/logx"
)

// UsageCounters holds additive usage rollup metrics (both for in-memory
// deltas and JSON report output).
type UsageCounters struct {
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

func (c *UsageCounters) Add(o UsageCounters) {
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

type UsageKey struct {
	Hour     time.Time
	User     string
	Bucket   string
	Category string
}

// UsageStore is the S3 process's memory buffer. It never writes per
// request; Flush batches one upsert per dirty key per interval.
type UsageStore struct {
	db         *sql.DB
	flushEvery time.Duration
	now        func() time.Time

	mu      sync.Mutex
	pending map[UsageKey]UsageCounters

	stop      chan struct{}
	done      chan struct{}
	started   bool
	closeOnce sync.Once
	closeErr  error
}

func NewUsageStore(db *sql.DB, flushEvery time.Duration) *UsageStore {
	return &UsageStore{
		db:         db,
		flushEvery: flushEvery,
		now:        time.Now,
		pending:    make(map[UsageKey]UsageCounters),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
}

func (s *UsageStore) Start() {
	if s.started {
		return
	}
	s.started = true
	go s.loop()
}

func (s *UsageStore) loop() {
	ticker := time.NewTicker(s.flushEvery)
	defer ticker.Stop()
	defer close(s.done)
	for {
		select {
		case <-ticker.C:
			if err := s.Flush(); err != nil {
				logx.Logf(slog.LevelError, "usage: flush failed: %v", err)
			}
		case <-s.stop:
			return
		}
	}
}

// Close stops the flush loop and writes the remaining buffer.
func (s *UsageStore) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if !s.started {
			s.closeErr = s.Flush()
			return
		}
		close(s.stop)
		<-s.done
		s.closeErr = s.Flush()
	})
	return s.closeErr
}

func (s *UsageStore) Record(user, bucket, category string, d UsageCounters) {
	if s == nil {
		return
	}
	k := UsageKey{Hour: s.now().UTC().Truncate(time.Hour), User: user, Bucket: bucket, Category: category}
	s.mu.Lock()
	cur := s.pending[k]
	cur.Add(d)
	s.pending[k] = cur
	s.mu.Unlock()
}

func (s *UsageStore) Flush() error {
	if s == nil || s.db == nil {
		return nil
	}
	s.mu.Lock()
	if len(s.pending) == 0 {
		s.mu.Unlock()
		return nil
	}
	batch := s.pending
	s.pending = make(map[UsageKey]UsageCounters)
	s.mu.Unlock()

	keys := make([]UsageKey, 0, len(batch))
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

	err := WithTx(s.db, func(tx *sql.Tx) error {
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
			cur.Add(d)
			s.pending[k] = cur
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

const (
	usageRollupCols = `
		bucket_hour, user_uid, bucket, category,
		bytes_received, bytes_sent, bytes_restored, bytes_archived,
		restore_requests, restore_successful, restore_failed,
		ops, successful_ops`
	usageRollupUpsert = `
		ON CONFLICT (bucket_hour, user_uid, bucket, category) DO UPDATE SET
			bytes_received     = usage_rollup.bytes_received + EXCLUDED.bytes_received,
			bytes_sent         = usage_rollup.bytes_sent + EXCLUDED.bytes_sent,
			bytes_restored     = usage_rollup.bytes_restored + EXCLUDED.bytes_restored,
			bytes_archived     = usage_rollup.bytes_archived + EXCLUDED.bytes_archived,
			restore_requests   = usage_rollup.restore_requests + EXCLUDED.restore_requests,
			restore_successful = usage_rollup.restore_successful + EXCLUDED.restore_successful,
			restore_failed     = usage_rollup.restore_failed + EXCLUDED.restore_failed,
			ops                = usage_rollup.ops + EXCLUDED.ops,
			successful_ops     = usage_rollup.successful_ops + EXCLUDED.successful_ops`
)

func recordUsage(q DBI, k UsageKey, d UsageCounters) error {
	_, err := q.Exec(`INSERT INTO usage_rollup (`+usageRollupCols+`)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`+usageRollupUpsert,
		k.Hour, k.User, k.Bucket, k.Category,
		d.BytesReceived, d.BytesSent, d.BytesRestored, d.BytesArchived,
		d.RestoreRequests, d.RestoreSuccessful, d.RestoreFailed,
		d.Ops, d.SuccessfulOps)
	return err
}

func RecordArchiveRequestUsage(q DBI, hour time.Time, reqID int64) error {
	hour = hour.UTC().Truncate(time.Hour)
	_, err := q.Exec(`INSERT INTO usage_rollup (`+usageRollupCols+`)
		SELECT $1, COALESCE(NULLIF(o.owner_uid, ''), u.user_id, 'system'), b.name, 'archive',
		       0, 0, 0, COALESCE(op.size_bytes, o.size_bytes), 0, 0, 0, 0, 0
		FROM archive_requests r
		JOIN objects o ON o.id = r.object_id
		JOIN buckets b ON b.id = o.bucket_id
		LEFT JOIN s3_users u ON u.id = o.owner_id
		LEFT JOIN object_parts op
		  ON op.object_id = r.object_id AND op.part_number = r.part_number
		WHERE r.id = $2`+usageRollupUpsert,
		hour, reqID)
	return err
}

func RecordRestoreUsage(q DBI, hour time.Time, reqID int64, d UsageCounters) error {
	hour = hour.UTC().Truncate(time.Hour)
	_, err := q.Exec(`INSERT INTO usage_rollup (`+usageRollupCols+`)
		SELECT $1, COALESCE(NULLIF(o.owner_uid, ''), u.user_id, 'system'), b.name, 'restore_obj',
		       $3,$4,$5,$6,$7,$8,$9,$10,$11
		FROM retrieve_requests r
		JOIN objects o ON o.id = r.object_id
		JOIN buckets b ON b.id = o.bucket_id
		LEFT JOIN s3_users u ON u.id = o.owner_id
		WHERE r.id = $2`+usageRollupUpsert,
		hour, reqID,
		d.BytesReceived, d.BytesSent, d.BytesRestored, d.BytesArchived,
		d.RestoreRequests, d.RestoreSuccessful, d.RestoreFailed,
		d.Ops, d.SuccessfulOps)
	return err
}

func UsagePrincipal(u AuthUser) string {
	if u.UserID != "" {
		return u.UserID
	}
	return "unknown"
}

type UsageOptions struct {
	UID         string
	Bucket      string
	Start       time.Time
	End         time.Time
	ShowEntries bool
	ShowSummary bool
}

func ParseUsageOptions(args []string, show bool) (UsageOptions, error) {
	opts := UsageOptions{
		Start:       time.Unix(0, 0).UTC(),
		End:         time.Now().UTC().Truncate(time.Hour).Add(time.Hour),
		ShowEntries: true,
		ShowSummary: true,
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
			opts.UID = v
		case "--bucket":
			v, err := value()
			if err != nil {
				return opts, err
			}
			opts.Bucket = v
		case "--start-date", "--end-date":
			v, err := value()
			if err != nil {
				return opts, err
			}
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				return opts, fmt.Errorf("invalid %s %q (want RFC3339): %w", name, v, err)
			}
			if name == "--start-date" {
				opts.Start = t.UTC()
			} else {
				opts.End = t.UTC()
			}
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
				b, err = config.ParseBoolText(val)
				if err != nil {
					return opts, fmt.Errorf("%s: %w", name, err)
				}
			}
			if name == "--show-entries" {
				opts.ShowEntries = b
			} else {
				opts.ShowSummary = b
			}
		default:
			return opts, fmt.Errorf("unknown flag %q", a)
		}
	}
	if !opts.End.After(opts.Start) {
		return opts, errors.New("end date must be after start date")
	}
	return opts, nil
}

type UsageCategoryOut struct {
	Category string `json:"category"`
	UsageCounters
}

type UsageEntry struct {
	User       string             `json:"user"`
	Bucket     string             `json:"bucket"`
	Time       time.Time          `json:"time"`
	Epoch      int64              `json:"epoch"`
	Categories []UsageCategoryOut `json:"categories"`
}

type UsageTotals struct {
	UsageCounters
	StorageBytes     int64   `json:"storage_bytes"`
	StorageByteHours float64 `json:"storage_byte_hours"`
	ObjectCount      int64   `json:"object_count"`
}

type UsageBucketSummary struct {
	User   string `json:"user"`
	Bucket string `json:"bucket"`
	UsageCounters
	StorageBytes     int64   `json:"storage_bytes"`
	StorageByteHours float64 `json:"storage_byte_hours"`
	ObjectCount      int64   `json:"object_count"`
}

type UsageSummary struct {
	Total   UsageTotals          `json:"total"`
	Buckets []UsageBucketSummary `json:"buckets"`
}

type UsageReport struct {
	Entries *[]UsageEntry `json:"entries,omitempty"`
	Summary *UsageSummary `json:"summary,omitempty"`
}

type usageEntryKey struct {
	user, bucket string
	hour         time.Time
}

type usageBucketKey struct {
	user, bucket string
}

func LoadUsageReport(db *sql.DB, opts UsageOptions) (*UsageReport, error) {
	startHour := opts.Start.UTC().Truncate(time.Hour)
	end := opts.End.UTC()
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
		opts.UID, opts.Bucket, startHour, end)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries := make([]UsageEntry, 0)
	entryIdx := make(map[usageEntryKey]int)
	bucketCounters := make(map[usageBucketKey]UsageCounters)
	for rows.Next() {
		var (
			hour   time.Time
			user   string
			bucket string
			cat    string
			c      UsageCounters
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
			entries = append(entries, UsageEntry{
				User: user, Bucket: bucket, Time: hour, Epoch: hour.Unix(),
				Categories: make([]UsageCategoryOut, 0),
			})
		}
		entries[i].Categories = append(entries[i].Categories, UsageCategoryOut{Category: cat, UsageCounters: c})
		bk := usageBucketKey{user: user, bucket: bucket}
		tot := bucketCounters[bk]
		tot.Add(c)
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

	report := &UsageReport{}
	if opts.ShowEntries {
		report.Entries = &entries
	}
	if opts.ShowSummary {
		summary, err := loadUsageSummary(db, opts, bucketCounters)
		if err != nil {
			return nil, err
		}
		report.Summary = summary
	}
	return report, nil
}

func loadUsageSummary(db *sql.DB, opts UsageOptions, bucketCounters map[usageBucketKey]UsageCounters) (*UsageSummary, error) {
	storage := make(map[usageBucketKey]UsageBucketSummary)
	storageStart, storageEnd := opts.Start.UTC(), opts.End.UTC()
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
		storageStart, storageEnd, storageEnd, opts.UID, opts.Bucket)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			user, bucket string
			s            UsageBucketSummary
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
	buckets := make([]UsageBucketSummary, 0, len(keys))
	var total UsageTotals
	for k := range keys {
		s := storage[k]
		s.User, s.Bucket = k.user, k.bucket
		s.UsageCounters = bucketCounters[k]
		buckets = append(buckets, s)
	}
	sort.Slice(buckets, func(i, j int) bool {
		if buckets[i].User != buckets[j].User {
			return buckets[i].User < buckets[j].User
		}
		return buckets[i].Bucket < buckets[j].Bucket
	})
	for _, b := range buckets {
		total.Add(b.UsageCounters)
		total.StorageBytes += b.StorageBytes
		total.StorageByteHours += b.StorageByteHours
		total.ObjectCount += b.ObjectCount
	}
	total.StorageByteHours = math.Round(total.StorageByteHours*1e6) / 1e6
	return &UsageSummary{Total: total, Buckets: buckets}, nil
}

func TrimUsage(db *sql.DB, opts UsageOptions) (int64, error) {
	res, err := db.Exec(`
		DELETE FROM usage_rollup
		WHERE ($1 = '' OR user_uid = $1)
		  AND ($2 = '' OR bucket = $2)
		  AND bucket_hour >= $3
		  AND bucket_hour < $4`,
		opts.UID, opts.Bucket, opts.Start.UTC().Truncate(time.Hour), opts.End.UTC())
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}
