# Ceph RGW lifecycle cloud tier → tapeberg

**Status: PoC validated for lifecycle transition and RGW-driven restore**
on a Ceph development build (`023110b`, `vampire`) against tapeberg
`e49eb1a`. The #91-#94 fixes are merged; #95 tracks the remaining
retry/restart tests and the final compatibility matrix. It is not a
supported production configuration until #95 completes.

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

## Compatibility assessment

| Area | Assessment |
|---|---|
| Path-style S3, SigV4, bucket create/head | Validated |
| Single PUT | Validated; metadata and idempotency gaps below |
| Multipart upload | Validated with a 40 MiB object (2 parts) |
| `RestoreObject` 202 with empty body | Validated |
| `RestoreAlreadyInProgress` error body | RGW treats it as success |
| `x-amz-restore` polling on HEAD | Validated |
| GLACIER GET returning 403 `InvalidObjectState` | Matches the glacier-tier model |
| User metadata (`x-amz-meta-*`) | Fixed: persisted on PUT/multipart and returned on HEAD/GET (#91) |
| Duplicate/retried PUT | Fixed for RGW-marked cloud-tier requests; normal buckets keep 409 (#92) |
| Single-part GLACIER HEAD `Content-Length` | Fixed: set on every GLACIER HEAD path (#93) |
| Durability at PUT acknowledgment | Handoff defined: PUT stays buffered; gate source deletion on `tapeberg verify` (#94) |

## PoC results

Tested with a scratch vstart RGW and a scratch tapeberg
catalog/buffer/VTL pool. No production data.

- **Single-part object:** a real bucket lifecycle rule transitioned it
  to the cloud tier. RGW showed a `TAPE` stub; tapeberg held the object
  as STANDARD until a worker pass, then GLACIER. RGW `RestoreObject`
  returned 202, HEAD showed `ongoing-request="true"`, and after the
  tapeberg restore completed RGW served the original bytes with
  `ongoing-request="false"` and an expiry.
- **Multipart object:** a 40 MiB object transitioned as two parts (32
  MiB + 8 MiB), archived to tape, restored through RGW, and matched by
  sha256. The ETag changed from the source MD5 to tapeberg's
  multipart ETag (`...-2`), a fidelity consequence of the metadata gap
  (#91).
- **Gaps:** the original PoC reproduced #91-#94. The metadata,
  idempotent PUT, and HEAD fixes are merged; #94 adds the
  `tapeberg verify` durability gate. Forced lost-response retry, RGW
  restart during an in-progress restore, and lifecycle source-deletion
  gating remain for #95.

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

### 4. PUT acknowledgment is not tape durability (#94 — handoff defined)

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

## PoC plan

Use a scratch RGW (vstart on the Ceph build host) and a scratch
tapeberg catalog/buffer. No production data (#95).

1. Small single-part transition; verify remote bytes, ETag, and HEAD.
2. Force a retry (drop the response or restart RGW) to expose the
   duplicate-PUT and metadata idempotency behavior (#91, #92).
3. Object above `multipart_sync_threshold`; verify parts and complete;
   exercise abort/retry.
4. RGW `RestoreObject` -> poll `HeadObject` -> GET; byte-compare and
   check ETag/mtime/metadata (#91, #93).
5. Restart RGW while a restore is in progress; restore-state persistence
   is version-dependent.
6. A real bucket lifecycle rule with the cloud class last; only allow
   source deletion after the durability check (#94).
7. Record the Ceph version and tapeberg commit, with synthetic names in
   logs and reports.

## Operational notes

- Lifecycle runs once a day by default (`rgw_lifecycle_work_time`);
  "transition" is not immediate.
- `tapeberg verify <bucket> [prefix]` is the handoff gate. Do not let
  lifecycle delete source data until it exits 0; a PUT 200 only means
  the object reached the buffer.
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
