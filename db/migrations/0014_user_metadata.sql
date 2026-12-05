-- 0014_user_metadata.sql
--
-- Issue #91: S3 user metadata (x-amz-meta-*) was dropped on PUT and
-- never returned on HEAD/GET. Ceph RGW cloud-tier relies on these
-- headers: it writes rgwx-source-mtime/etag/key/version markers on the
-- transitioned object and HEADs them later to decide whether a retry
-- needs to re-PUT. Store the map as jsonb on the object row; multipart
-- uploads write it on the placeholder at CreateMultipartUpload and the
-- completion UPDATE preserves it. Existing rows get an empty map.
ALTER TABLE objects ADD COLUMN user_metadata jsonb NOT NULL DEFAULT '{}'::jsonb;
