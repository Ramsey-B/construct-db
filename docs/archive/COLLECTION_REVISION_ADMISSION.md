> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Collection revision admission and unchanged-payload suppression

Date: 2026-09-19

Implemented in the isolated distributed candidate, `tests/fileplane`. This follows
[collection storage](COLLECTION_RAW_STORAGE.md) and [automatic profiling](AUTOMATIC_COLLECTION_PROFILING.md).
It does not change the public `/v1` API, add another database product, or establish
50-TB readiness.

## Write semantics

Fresh collection domains now have an authoritative current-head index keyed by a
fixed-width hash of the unambiguous `(tenant, collection, record ID)` encoding.
Full identity is retained and checked; a key-hash collision fails closed. The index
stores logical revision, payload revision, content hash/length and deletion state.
It never stores the JSON body. Routing/placement stays separate from record identity.

The internal mutation protocol requires a positive caller-supplied integer revision.
It does not infer revision order from provider JSON, timestamps, UUIDs or etags.
Admission uses at most 64 requested keys per indexed lookup/update batch, subject
to the existing 4,096-mutation/four-MiB operation limit. There is no collection scan
or object-store read to decide whether a payload is unchanged.

| Incoming mutation | Outcome |
| --- | --- |
| Revision below current head | Reject, even when body matches |
| Same revision, different body or deletion state | Reject |
| Same revision and same state/body | State-idempotent metadata-only acknowledgment |
| Higher revision, identical body | Advance logical revision; retain payload revision |
| Higher revision, changed body | Replace the complete live payload |
| Higher revision, deleting a live record | Delete analytical rows and retain a tombstone |
| Higher revision, already deleted or never present | Metadata-only tombstone update |
| Resurrection at or below tombstone revision | Reject |

Content equivalence uses SHA-256 plus byte length, with the normal cryptographic
collision-resistance assumption. It is **byte equivalence**, not semantic JSON
normalization: whitespace, key order or numeric-spelling differences remain changes.
Volatile fields in an API response can therefore still cause genuine replacements.
The system does not silently discard them to improve deduplication statistics.

The whole batch is admitted before file preparation; stale/conflicting members
reject the batch. Repeated keys within one request still require increasing
revisions and coalesce to the last mutation. The immutable operation digest binds
the original full request, including intermediate mutations and physical bases.

## Atomicity and recovery

Admission persists only bounded decisions: key hash, observed revision, payload
revision and whether physical work is required. A domain-wide logical generation
binds those decisions. The existing domain publication lock serializes authoritative
head changes. The actual catalog-commit trigger now checks that generation as well
as operation, epoch, metadata base and route version.

This extra fence matters: an unchanged-payload write leaves the Iceberg metadata
base untouched. Without a logical-generation check, an older already-prepared
writer could commit after it and overwrite a newer acknowledged revision.

For physical changes, the existing two-stage receipt protocol remains. Publication
updates the snapshot pair, current heads, logical generation, operation receipt and
affected-slice profile queue in one PostgreSQL transaction. Failed head CAS rolls
all those publication changes back; already committed but unpublished file stages
remain subject to the established reconciliation protocol.

For an entirely unchanged/deleted batch, publication is PostgreSQL-only. It creates
no file intents, data/delete files, Iceberg snapshots or profile work. The raw and
reserved derivative tables remain at the same metadata locations. Mixed batches
write only physically changed keys; unchanged tenants/slices are not reprofiled.

`WriteCollection` coordinates admission, exact stage recovery and publication.
`RecoverCollectionWrite` returns the immutable operation acknowledgment and original
source pair, rather than substituting current state. Reusing an operation ID with
different input is rejected. A completed operation can be acknowledged after an
owner change without applying it again.

The coordinator does not blindly retry a prepared stage with no receipt under the
same owner. Fence the previous owner with `Claim`, reconcile the exact receipt, and
then continue under the new epoch. It does not silently rebase an old admitted
operation after an intervening write; a fresh request/operation is required.
This is internal optimistic admission, not an implemented public `If-Match` API
or a high-throughput front-door write scheduler.

## Logical versus payload revisions

An identical document at logical revisions 1, 2 and 3 can have one payload at
payload revision 1. The raw table's historical `revision` column now explicitly
means **payload revision**; it must not be exposed as the latest logical revision.
Caller JSON fields named `revision` are unrelated and remain untouched.

`CollectionRecord.PayloadRevision` names this distinction in the internal Go
interface. Ordinary table pins return no logical-revision claim.
`PinCollectionRecord` captures one authoritative logical head atomically with the
snapshot pair and routing version. Its corresponding record read returns both
payload revision and the captured `LogicalRevision`, verifies the payload's hash,
length and revision, and refuses use of that record-bound pin for another key.

The head copied into a record pin is bounded metadata, not the body. It is deleted
when the pin is released. This preserves historical logical reads without keeping
an infinite version chain in the current-head table. The existing eight-pin limit
per domain remains a qualification bound. Record-bound analytical pins require
a published snapshot pair; a never-populated domain's absence/tombstone state can
be read through the head lookup, but its empty-view API is not implemented yet.

## Measured evidence

`testdata/measurements/fileplane-admission-final.json` passes nine check groups:
no-rewrite duplicate handling, the actual stale-generation catalog fence, revision
conflicts and scoped/idempotent receipts, publication rollback, mixed batches across
a split, tombstone/resurrection/history semantics, real process exit after a
metadata-only commit, takeover after one physical stage committed, and an independent
metadata-index component measurement. The small live update sequence retains three
current-head rows for its three identities; revisions do not add head-history rows.

The **separate temporary-table component** copies the head-index schema and loads
synthetic metadata, not JSON records or file-plane writes:

| Metadata rows | Heap + indexes + relation overhead | Bytes/row | One-key buffers | 64-key buffers |
| --- | ---: | ---: | ---: | ---: |
| 1,000 | 417,792 B | 417.8 | 3 | 29 |
| 10,000 | 3,629,056 B | 362.9 | 4 | 222 |
| 100,000 | 35,889,152 B | 358.9 | 4 | 222 |

Buffer counts combine local hits and reads from `EXPLAIN (ANALYZE, BUFFERS)`.
The 1,000-row batch used a sequential scan, filtering 936 rows; larger batches and
all one-key probes used index scans. Do not describe every small lookup as an
index scan or infer constant work for arbitrary table sizes from three points.
Temporary-table storage is not durable WAL/replica/update throughput qualification.

At this fixture's measured footprint, one billion head entries alone would imply
roughly **359 GB decimal** before operational headroom, WAL, replicas, receipts,
tombstones and longer real identities. This is arithmetic, not a capacity forecast.
Record count and identity width matter independently of total raw-data TB.

The initial admission report is also retained. Automatic profile-worker and raw
collection regressions are recorded separately in
`fileplane-admission-profiles-regression.json` and
`fileplane-admission-collections-regression.json`. The legacy atomic split,
rollback, crash-recovery and retention-pin checks also pass in
`fileplane-admission-split-regression.json`.

The final admission test completes in 2.63 seconds. Root tests/static checks and
nested file-plane unit/race/static checks pass. Engine lifetime peaks remain
89.24%, 84.14% and 87.16%, below the unchanged 95% gate without engine restarts.
These tiny-fixture durations are not throughput or concurrency SLOs.

## Remaining scale and product gates

- Fresh domains opt into authority at creation. Existing populated candidate
  domains without an authority index are refused, not interpreted as empty.
  A verified index bootstrap/migration remains necessary before adopting them.
- Current heads have one row per known identity, including tombstones. Arbitrary
  tombstone expiry would permit stale resurrection; retirement needs an explicit
  safe replay/revision floor. Tombstone cardinality under key churn is unqualified.
- Admission decisions and operation receipts still accumulate. Bounded idempotency
  retention, replay-after-expiry semantics, SQL vacuum/bloat and journal retirement
  are required. Avoiding duplicate payloads is not a claim of finite total storage.
- Changed payloads still require compaction, snapshot retention and physical object
  GC. This work does not reclaim historical object-store bytes.
- Shared-domain publication remains serialized. Measure fixed-arrival throughput,
  competing writers, admission aborts, recovery backlog and metadata-only hot-key
  traffic. Authority/catalog sharding and placement remain unqualified; the small
  lookup test does not establish billions-of-keys or thousands-of-users capacity.
- Generic projections, catalog aggregation and the distributed natural-language
  join/aggregate path remain open. Logical revision metadata must not be confused
  with caller JSON fields by that planner.

Next product slice: bounded catalog aggregation/retrieval feeding the first generic
validated LLM relational query, while separately qualifying authority growth and
finite history. No model calls or end-to-end NL accuracy result are credited here.

## Reproduce

Use the isolated local cluster and an unused report path:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-admission -disposable -output testdata/measurements/admission-new-run.json
```

The existing resource identity and 95% lifetime engine-memory gate remain unchanged.
