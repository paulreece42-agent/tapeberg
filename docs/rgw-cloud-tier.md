# Ceph RGW lifecycle cloud tier → tapeberg

**Status: tested end-to-end** on Ceph development build `023110b`
(`vampire`, `c023110b001d9dd70493b026d8b5375f5f4b2e21`) against tapeberg
`34fab8e42f754755a97fde73ebcc5143ad654520` (which includes #91-#94),
on 2026-12-05. Lifecycle transition, forced lost-response retry,
multipart, abort/retry, restore, RGW restart, and the durability gate
all passed. It is not a supported production configuration; use the
operational gates below.

## What this integration does

Ceph RGW can transition objects to a remote S3-compatible service as the
last step of a bucket lifecycle policy. RGW calls this a *cloud tier*.
For a tape backend, use the `cloud-s3-glacier` tier type:

- `cloud-s3` assumes an always-online remote and restores by reading it
  directly. A GLACIER object in tapeberg refuses GET with
  `InvalidObjectState`, so this model does not fit.
- `cloud-s3-glacier` tells RGW to send `RestoreObject` to the remote,
  poll until the object is readable, then download it. That matches
  tapeberg's Glacier contract.

The transition is **unidirectional**. RGW keeps a metadata stub (when
`retain_head_object=true`) and restores a temporary copy into a local
storage class on demand; it does not move the object back automatically.

```
archive:  RGW lifecycle ──PUT/multipart──> tapeberg buffer ──worker──> tape (GLACIER)
restore:  client ──RestoreObject──> RGW ──RestoreObject──> tapeberg
                                  RGW <──poll HEAD / GET── tapeberg
```

## Ceph side

### Requirements

- A Ceph release with `cloud-s3-glacier` and cloud restore. Check the
  docs for your release; these features are newer than basic cloud
  transition.
- Lifecycle threads enabled on at least one RGW in the zone.
- A dedicated tapeberg user for the tier credentials. Pre-create a
  lower-case target bucket owned by that user; RGW's default
  `target_path` can contain uppercase letters, which is not a valid
  bucket name.
- `retain_head_object=true` (required for RGW-driven restore).
- `glacier_restore_days` within tapeberg's accepted range (1-30).
- `glacier_restore_tier_type=NoTier` to avoid retrieval-tier semantics;
  tapeberg ignores `GlacierJobParameters.Tier`, so Standard/Expedited
  are also harmless.
- The cloud storage class must be the **last** transition in the
  lifecycle rule.

### Tier configuration sketch

Placeholders only — do not put real credentials in this file.

```sh
radosgw-admin zonegroup placement add --rgw-zonegroup default \
  --placement-id default-placement --storage-class TAPE \
  --tier-type=cloud-s3-glacier

radosgw-admin zonegroup placement modify --rgw-zonegroup default \
  --placement-id default-placement --storage-class TAPE \
  --tier-config=endpoint=https://tapeberg.example:7333,\
access_key=...,secret=...,host_style=path,target_path=rgw-tape,\
target_storage_class=Glacier,retain_head_object=true,\
restore_storage_class=STANDARD,glacier_restore_days=2,\
glacier_restore_tier_type=NoTier
```

For a single-zone, non-multisite RGW, restart the RGW daemons after
changing the zonegroup/zone. For multisite, commit the period:

```sh
radosgw-admin period update --commit
```

Then add a lifecycle rule whose final transition uses `TAPE`:

```xml
<LifecycleConfiguration>
  <Rule>
    ...
    <Transition>
      <StorageClass>TAPE</StorageClass>
    </Transition>
  </Rule>
</LifecycleConfiguration>
```

## Compatibility matrix (tested)

| Area | Result |
|---|---|
| Path-style S3, SigV4, bucket create/head | Validated |
| Single PUT | Validated; metadata and idempotency fixes in place (#91, #92) |
| Multipart upload | Validated with a 40 MiB object (2 parts), including abort/retry |
| `RestoreObject` 202 with empty body | Validated |
| `RestoreAlreadyInProgress` error body | RGW treats it as success |
| `x-amz-restore` polling on HEAD | Validated, including after an RGW restart |
| GLACIER GET returning 403 `InvalidObjectState` | Matches the glacier-tier model |
| User metadata (`x-amz-meta-*`) | Validated: source markers and user metadata survive PUT/multipart and HEAD/GET (#91) |
| Duplicate/retried PUT | Validated: a dropped cloud-tier response was retried by RGW; one object, existing ETag returned; normal clients keep 409 (#92) |
| Single-part GLACIER HEAD `Content-Length` | Validated on every GLACIER HEAD path (#93) |
| Durability at PUT acknowledgment | Validated gate: `verify` is pending before the worker and safe after; restored objects remain safe (#94) |

## PoC results

Tested on 2026-12-05 with a scratch vstart RGW
(`c023110b001d9dd70493b026d8b5375f5f4b2e21`, `vampire`) and a scratch
tapeberg catalog/buffer/VTL pool at
`34fab8e42f754755a97fde73ebcc5143ad654520`. No production data.

- **Single-part lifecycle + restore:** a real bucket rule transitioned
  `poc/hello.txt` to TAPE. tapeberg held it as STANDARD with
  `x-amz-meta-poc: keepme` and the `rgwx-source-*` markers until a
  worker pass, then GLACIER. `tapeberg verify` exited 1 before the
  worker (`pending`, 0/1 parts) and 0 after (`safe`, 1/1). RGW
  `RestoreObject` returned 202 with an empty body; HEAD showed
  `ongoing-request="true"`, then `ongoing-request="false"` with an
  expiry. RGW served the original bytes, ETag, and user metadata.
- **Multipart object:** a 40 MiB object transitioned as two parts and
  archived to TB0001L5. Verify showed `parts_required=2,
  parts_placed=0` before the worker and `2/2`, `safe`, after. RGW
  restore returned both parts; sha256
  `c31fd4cf69de8d90a481e60c52b5a3ca249066a49d3cbfa7f57726a87bae0a0c`
  matched the source. The served ETag is tapeberg's multipart ETag
  (`f22eb2dc055a72db63e16bc4a67b5b23-2`); the source MD5 is preserved
  in `rgwx-source-etag`, so compare bytes/sha256, not ETag equality.
- **Forced lost-response retry:** a scratch proxy forwarded the
  cloud-tier PUT, read the upstream 200, then dropped the response.
  RGW retried: it HEADed the remote object, re-PUT the same bytes,
  and tapeberg returned the existing ETag. Exactly one
  `poc/retry.txt` object existed, with metadata; verify was safe after
  the worker.
- **Multipart abort/retry:** a cloud-tier upload was aborted with 204,
  re-initiated under the same logical key, and completed with 200.
  After the worker, verify was safe and CLI restore/get returned the
  original bytes.
- **RGW restart during restore:** RGW was restarted while a restore
  was pending in tapeberg. On this Ceph build, HEAD still showed
  `ongoing-request="true"` after the restart; the worker completed the
  restore, RGW reported `ongoing-request="false"`, and the 20 MiB
  object's sha256
  `23b935837447daf3a92772cc44602d93ef96f747a1c9142aab559e10d993a3a7`
  matched the source.
- **Durability gate:** `tapeberg verify rgw-tape poc/ --json` finished
  with `objects=5, safe=5, unsafe=0, durable=true`. Restored objects
  appear as STANDARD but remain safe because their tape placements are
  intact.

## Known gaps and fixes

### 1. User metadata (#91 — fixed)

RGW writes `x-amz-meta-rgwx-source-mtime`, `-source-etag`,
`-source-key`, `-source-version-id`, and `-versioned-epoch` on
transitioned objects. Its `is_already_tiered` check HEADs the remote
object and compares the source-mtime marker. Tapeberg now persists
these headers on PUT and CreateMultipartUpload and returns them on
HEAD/GET, so the source markers survive the transition.

### 2. No-overwrite PUT breaks retry idempotency (#92 — fixed for cloud tier)

A PUT to an existing key returns `409 OperationAborted`. RGW assumes
normal S3 PUT idempotency and only retries 500/503 as transient. A lost
response after a successful PUT, or two zones transitioning the same
object, used to fail the lifecycle action. RGW-marked cloud-tier
requests now stage and compare size + sha256: identical bytes return
the existing ETag, different bytes keep the 409. Normal, unmarked
client PUTs keep v0 no-overwrite behavior.

### 3. Single-part GLACIER HEAD omits Content-Length (#93 — fixed)

The multipart GLACIER HEAD path already set `Content-Length`; the
single-part path did not, and Go's `net/http` does not add it for a
body-less HEAD. RGW reads `CONTENT_LENGTH` for size accounting in some
paths. HEAD now sets it on every GLACIER path.

### 4. PUT acknowledgment is not tape durability (#94 — validated)

Tapeberg returns 200 after buffering. RGW may delete its source after
that acknowledgment, while the worker archives asynchronously. A
buffer-disk loss or worker outage in that window can lose the only
copy. The S3 PUT deliberately stays non-blocking; the handoff is an
operator gate instead:

```sh
tapeberg verify <bucket> [prefix] [--json] [--all]
```

- Exit status is 0 only when every matching object has a complete tape
  placement, and nonzero while any is pending, incomplete, or still
  uploading. A script can gate RGW lifecycle source deletion on it.
- `safe` means a single-part object has a `tape_files` placement and a
  multipart object has one for every part. Restored objects remain
  safe: restore adds a temporary disk copy, it does not remove tape.
- `pending` is the normal just-PUT state; `incomplete` means some
  placement exists (or the class is GLACIER) but coverage is missing;
  `uploading` means the multipart upload has not completed.
- `--json` emits the full report (`durable`, counts, and per-object
  `state`, `storage_class`, `parts_required`, `parts_placed`). The
  human form prints unsafe objects; `--all` includes safe ones.
- A prefix with no matching objects is reported as 0 objects. Treat
  that as an operator error if you expected data there.

## Test matrix (completed)

The 2026-12-05 run covered the full matrix against the scratch RGW and
VTL-backed tapeberg catalog:

1. Small single-part transition; remote bytes, ETag, metadata, and HEAD.
2. Forced lost-response retry through a proxy; RGW retried and the
   duplicate PUT was idempotent (#91, #92).
3. A 40 MiB object above `multipart_sync_threshold`; parts, complete,
   abort, and re-initiation.
4. RGW `RestoreObject` -> poll `HeadObject` -> GET; byte/sha256 compare
   and ETag/mtime/metadata checks (#91, #93).
5. RGW restart while a restore was in progress; state persisted on
   `023110b` and the restore completed after the worker pass.
6. Real bucket lifecycle rules with the cloud class last; source
   deletion is gated on `tapeberg verify` exiting 0 (#94).
7. Ceph version and tapeberg commit recorded above, with synthetic
   bucket/key names in the captured results.

## Part sizing and tape metadata at scale

Tapeberg stores one S3 multipart part as one staged file, one
`tape_files` row, and one physical tape file with its own filemark.
RGW's cloud transition defaults to small parts (`multipart_min_part_size`
defaults to 5 MiB), so a terabyte-tiered at 5 MiB parts becomes ~200,000
physical tape files. The Postgres rows are the cheap part; the real cost
is on tape: one filemark per part (real capacity overhead), one `mt`
positioning per part on verify, and N repositions when RGW restores an
N-part object. EOD positioning also scans filemarks sequentially, so
tapes with very high file counts write and drain slower.

There is no hard ceiling on files per tape to hit first: `tape_files.
physical_file` is a bigint and neither the st driver nor tapeberg
enforces a file-count cap. The limit is economic, not a cliff.

### Set part sizes in the tier config (do this first)

The cloud tier accepts the same multipart knobs as `cloud-s3`, per
storage class (values are bytes; sizes below are examples):

```sh
radosgw-admin zonegroup placement modify --rgw-zonegroup default \
  --placement-id default-placement --storage-class TAPE \
  --tier-config=multipart_sync_threshold=1073741824,\
multipart_min_part_size=1073741824,...
```

- `multipart_sync_threshold`: objects at least this size transition via
  multipart upload.
- `multipart_min_part_size`: smallest part RGW will send; raise it to
  1 GiB (or up to 5 GiB) so tiered objects arrive as few big parts.

Tapeberg is already sized for this: `TAPEBERG_PART_MAX_BYTES` defaults
to 5 GiB (the S3 part-size maximum), and `TAPEBERG_TAPE_FLUSH_FILES`
(default 200) batches tape syncs regardless of part count. This one
config change moves ~200k files/TB to ~1000-2000 files/TB and needs no
tapeberg code.

### Coalescing parts in tapeberg (not implemented)

If non-RGW clients can force tiny parts onto the same buckets, the
fallback is tapeberg-side coalescing. The sketch, in preference order:

1. **Worker-side merge at archive time** (preferred): group adjacent
   parts of one object and write them as one tape file of up to 5 GiB.
   Touches the shared write path (`tape.WriteBatch`), per-part
   `archive_requests` grouping, and a schema change — `tape_files` has
   no intra-file offset column, so either placements are renumbered
   (losing per-part hash history) or offsets are added (manual psql
   migration). Verify and restore both learn "one tape file spans parts
   N..M".
2. **Merge at `CompleteUpload`**: parts are staged on disk then, so it
   is simple concatenation — but it is synchronous in the S3 request
   (the lifecycle transition waits out a full re-read/re-write) and has
   the same schema consequences.
3. **Repack-time coalescing**: rides on the Repack 2.0 design (#134,
   not implemented) and only fixes tapes when repack actually runs.

Treat this as its own milestone, not a bolt-on; the tier config above
captures most of the win for zero risk.

## Operational notes

- Lifecycle runs once a day by default (`rgw_lifecycle_work_time`);
  "transition" is not immediate.
- `tapeberg verify <bucket> [prefix]` is the handoff gate. Do not let
  lifecycle delete source data until it exits 0; a PUT 200 only means
  the object reached the buffer.
- Multipart transitions can change the served ETag because part
  boundaries differ. The source ETag is preserved in
  `x-amz-meta-rgwx-source-etag`; compare restored bytes/sha256, not
  ETag equality.
- Restores are asynchronous and can take minutes or longer on tape.
  Prefer explicit `RestoreObject` over read-through for tape-backed
  objects; `rgw_read_through_timeout_ms` defaults to 10 seconds.
- `retain_head_object=true` keeps metadata in RGW, not the data. It does
  not make the transition durable on tapeberg.
- RGW's cloud tier is not a generic archive protocol. Its retry,
  idempotency, and restore-polling behavior is the compatibility
  contract; passing S3 smoke tests is not sufficient.

## References

- Ceph: [Cloud Transition](https://docs.ceph.com/en/latest/radosgw/cloud-transition/)
- Ceph: [Cloud Restore](https://docs.ceph.com/en/latest/radosgw/cloud-restore/)
- Ceph: [Pool Placement and Storage Classes](https://docs.ceph.com/en/latest/radosgw/placement/)
- RGW implementation: [rgw_lc_tier.cc](https://github.com/ceph/ceph/blob/main/src/rgw/driver/rados/rgw_lc_tier.cc)
- Tracking: #91, #92, #93, #94, #95
