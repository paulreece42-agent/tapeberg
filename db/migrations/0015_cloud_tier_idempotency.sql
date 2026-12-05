-- 0015_cloud_tier_idempotency.sql
--
-- Issue #92: RGW cloud-tier retries need idempotent PUT semantics.
-- A re-PUT of identical bytes must succeed, and a multipart upload that
-- races or retries over an existing transitioned object must not be
-- blocked by the live-key unique index. Cloud-tier uploads therefore
-- carry the caller's logical key in upload_key while their object row
-- uses a temporary key until completion. Existing rows keep the same
-- logical key; normal uploads set upload_key = key.
ALTER TABLE objects ADD COLUMN upload_key text;
UPDATE objects SET upload_key = key WHERE upload_key IS NULL;
CREATE INDEX objects_upload_key_idx ON objects(bucket_id, upload_key)
    WHERE upload_id IS NOT NULL AND deleted_at IS NULL;
