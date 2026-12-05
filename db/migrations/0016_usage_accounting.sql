-- Per-user/per-bucket usage accounting (issue #97).
--
-- owner_uid snapshots the principal at write time so historical usage
-- stays attributable after a user is renamed or removed; owner_id 0
-- (CLI/static/anonymous) is recorded as the concrete principal by the
-- application, with 'system' as the legacy/fallback value.
ALTER TABLE buckets ADD COLUMN owner_uid text;
UPDATE buckets b
   SET owner_uid = COALESCE((SELECT u.user_id FROM s3_users u WHERE u.id = b.owner_id), 'system')
 WHERE owner_uid IS NULL;
ALTER TABLE buckets ALTER COLUMN owner_uid SET DEFAULT 'system';
ALTER TABLE buckets ALTER COLUMN owner_uid SET NOT NULL;

ALTER TABLE objects ADD COLUMN owner_uid text;
UPDATE objects o
   SET owner_uid = COALESCE((SELECT u.user_id FROM s3_users u WHERE u.id = o.owner_id), 'system')
 WHERE owner_uid IS NULL;
ALTER TABLE objects ALTER COLUMN owner_uid SET DEFAULT 'system';
ALTER TABLE objects ALTER COLUMN owner_uid SET NOT NULL;

-- Hourly additive rollups. The S3 process aggregates request counters
-- in memory and flushes one upsert per dirty key per interval; worker
-- archive/restore counters are written in their state-transition
-- transaction. No raw per-request rows are kept.
CREATE TABLE usage_rollup (
    bucket_hour        timestamp with time zone NOT NULL,
    user_uid           text NOT NULL,
    bucket             text NOT NULL,
    category           text NOT NULL,
    bytes_received     bigint DEFAULT 0 NOT NULL,
    bytes_sent         bigint DEFAULT 0 NOT NULL,
    bytes_restored     bigint DEFAULT 0 NOT NULL,
    bytes_archived     bigint DEFAULT 0 NOT NULL,
    restore_requests   bigint DEFAULT 0 NOT NULL,
    restore_successful bigint DEFAULT 0 NOT NULL,
    restore_failed     bigint DEFAULT 0 NOT NULL,
    ops                bigint DEFAULT 0 NOT NULL,
    successful_ops     bigint DEFAULT 0 NOT NULL,
    PRIMARY KEY (bucket_hour, user_uid, bucket, category)
);

CREATE INDEX usage_rollup_user_bucket_hour_idx
    ON usage_rollup USING btree (user_uid, bucket, bucket_hour);
CREATE INDEX usage_rollup_hour_idx
    ON usage_rollup USING btree (bucket_hour);