# Usage accounting for billing

`tapeberg usage show` exposes hourly, per-user/per-bucket counters in
an RGW-style JSON shape. Tapeberg records raw usage; pricing, minimum
storage durations, free tiers, and invoices belong in the billing
system that consumes this report.

## Enablement and durability

Billing is **enabled by default**. Disable it on busy nodes with
`billing = false` in the conf file (or `TAPEBERG_BILLING=false`). The
S3 endpoint and worker then skip all accounting writes; existing
rollups remain readable, and `usage show` / `usage trim` still work.

The S3 endpoint aggregates request counters in memory and flushes one
batch per dirty `(hour, user, bucket, category)` key. It does **not**
write per request or per byte-counted chunk. `billing_flush_seconds`
controls the interval (default **300 seconds**); a graceful shutdown
flushes immediately, so a normal service restart loses nothing. SIGKILL
can lose the current interval.

Worker-side archive/restore counters are written in the same
transaction as the queue state transition. `billing = false` skips
those writes too.

## CLI

```sh
tapeberg usage show [--uid alice] [--bucket photos] \
  [--start-date 2026-12-01T00:00:00Z] [--end-date 2026-12-08T00:00:00Z] \
  [--show-entries=true] [--show-summary=true]

tapeberg usage trim [--uid alice] [--bucket photos] \
  [--start-date ...] [--end-date ...]
```

Times are UTC RFC3339. `--uid` and `--bucket` are optional filters; an
omitted filter means all users/buckets. `--start-date` is inclusive,
`--end-date` exclusive. Hourly buckets are selected by their start
time, so an unaligned end can include the bucket containing it.
Without a range, `show` covers all existing rollups and `trim` removes
all of them.

`trim` deletes rollup rows only. Storage metrics are derived from the
catalog's object lifetimes, not from the rollups, so trimming usage
does not change `storage_bytes` or `storage_byte_hours`.

## JSON shape

```json
{
  "entries": [
    {
      "user": "alice",
      "bucket": "photos",
      "time": "2026-12-04T00:00:00Z",
      "epoch": 1796352000,
      "categories": [
        {
          "category": "put_obj",
          "bytes_received": 1048576,
          "bytes_sent": 0,
          "bytes_restored": 0,
          "bytes_archived": 0,
          "restore_requests": 0,
          "restore_successful": 0,
          "restore_failed": 0,
          "ops": 3,
          "successful_ops": 3
        },
        {
          "category": "restore_obj",
          "bytes_received": 0,
          "bytes_sent": 0,
          "bytes_restored": 1048576,
          "bytes_archived": 0,
          "restore_requests": 1,
          "restore_successful": 1,
          "restore_failed": 0,
          "ops": 1,
          "successful_ops": 1
        }
      ]
    }
  ],
  "summary": {
    "total": {
      "bytes_received": 1048576,
      "bytes_sent": 0,
      "bytes_restored": 1048576,
      "bytes_archived": 1048576,
      "restore_requests": 1,
      "restore_successful": 1,
      "restore_failed": 0,
      "ops": 4,
      "successful_ops": 4,
      "storage_bytes": 1048576,
      "storage_byte_hours": 12.5,
      "object_count": 1
    },
    "buckets": [
      {
        "user": "alice",
        "bucket": "photos",
        "bytes_received": 1048576,
        "bytes_sent": 0,
        "bytes_restored": 1048576,
        "bytes_archived": 1048576,
        "restore_requests": 1,
        "restore_successful": 1,
        "restore_failed": 0,
        "ops": 4,
        "successful_ops": 4,
        "storage_bytes": 1048576,
        "storage_byte_hours": 12.5,
        "object_count": 1
      }
    ]
  }
}
```

`summary.total` is the sum of the returned entries' counters. The
`buckets` array adds the same totals per user/bucket, plus storage
metrics. `storage_bytes` and `object_count` are as of the end of the
selected range (clamped to now, so a future end does not project
storage); `storage_byte_hours` integrates object lifetimes over the
range, so it is suitable for deriving GB-month rather than just
reading the current catalog size.

### Counters

- `bytes_received`: object/part payload bytes received from clients on
  successful operations.
- `bytes_sent`: response-body bytes actually served to clients,
  including range responses and restored-object reads. Error responses
  are not billed.
- `bytes_restored`: logical object/part bytes read from tape or EC and
  restored into the buffer by a successful restore. One restore can be
  downloaded many times, or never; those GETs affect `bytes_sent`, not
  `bytes_restored`.
- `bytes_archived`: logical object/part bytes written to tape.
- `restore_requests`: accepted RestoreObject calls (HTTP 202).
- `restore_successful` / `restore_failed`: worker restore outcomes.
- `ops` / `successful_ops`: all requests, and the subset with a
  non-error status. Failed requests count in `ops` but not
  `successful_ops` and do not add billable bytes.

### Categories

`put_obj`, `get_obj`, `head_obj`, `delete_obj`, `restore_obj`,
`list_bucket`, `create_bucket`, `head_bucket`,
`get_bucket_location`, `delete_bucket`, `list_buckets`,
`multipart_create`, `multipart_upload`, `multipart_complete`,
`multipart_abort`, `multipart_list`, `object_other`, `bucket_other`,
and `other`. The worker records archive bytes in `archive` and restore
bytes/outcomes in `restore_obj`.

### Principals

DB-backed users are reported by uid. Requests without one are still
attributed: `static` for the legacy env key, `anonymous` for unsigned
dev mode, `system` for CLI/admin traffic, and `unknown` for failed
authentication. New objects and buckets snapshot their owner uid
(`owner_uid`), so removing a user does not erase historical usage.

## Retention

Rollups are hourly and additive, so they are small, but they are not
pruned automatically. Delete an old range with `usage trim`, for
example after the billing system has imported it:

```sh
tapeberg usage trim --start-date 2026-01-01T00:00:00Z --end-date 2026-02-01T00:00:00Z
```

Only the selected range is removed; other users/buckets and later
hours are untouched.
