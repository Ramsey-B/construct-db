> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Physical-domain growth: cutover safety and remaining implementation

Status: ownership-pinned reads, retired-owner write fencing and the
[bounded copy/catch-up worker](DOMAIN_MIGRATION_WORKER.md) are implemented in
`tests/fileplane`. [Verified activation](DOMAIN_ACTIVATION.md) now implements the
atomic switch and optional autonomous profiling/activation. **Split selection and
production capacity are not implemented/qualified.**
The earlier cutover fixture uses a small, quiescent copy and test-only activation.
The new worker fixture covers concurrent source changes and a real publication
crash/restart; its activation extension exercises the real cutover. Neither
establishes production capacity. The un-compacted growth probe already reaches
file-budget refusal at 512 records. [Automatic target packing](MIGRATION_PACKING.md)
now passes raw copy/read growth through 4,096 records.
[Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) additionally
passes complete catalogs, activation and exact cross-child queries at that rung.
Ongoing ingestion maintenance, profile scan efficiency/freshness and retained
history remain scale gates.

## Why this step matters

Independent Iceberg domains isolate native metadata growth, but eventually a hot
domain needs to move records into fresh tables. Two existing behaviors made that
unsafe:

- Execution required the current ownership map to equal the prepared map. A
  cutover would invalidate otherwise valid historical snapshot pins.
- Removing a domain from membership made admission treat it as a legacy,
  unenrolled domain. Cached clients could resume writing to the retired owner.

Both are now addressed without another service, model call, payload mirror or
increase to query/manifest budgets.

## Implemented invariants

1. Every enrollment creates an immutable domain claim. Bootstrap backfills claims
   for existing active memberships, then adds a membership-to-claim foreign key.
   A domain without current matching membership cannot accept collection writes
   through Go admission or the PostgreSQL head-publication trigger. Domains never
   enrolled in a query space retain their existing behavior. Claims cannot be
   updated or deleted through ordinary SQL writes.
2. Preparation first acquires local snapshot/directory/coverage pins. It then
   takes shared locks on the participating domains in namespace order and the query-space row,
   rechecks the complete current ownership map, and atomically persists one
   ownership binding plus the exact local snapshot vector. No object reads,
   metadata inventory or engine query occurs inside this final transaction.
   Lock acquisition and source insertion use bounded SQL batches, not one round
   trip per domain; readers do not take mutually exclusive all-domain locks.
3. A cutover between local pinning and final binding causes preparation to fail.
   Missing any local pin rolls back the whole binding. Already acquired pins are
   released on preparation failure; no surviving subset becomes an answer.
4. Execution checks the durable ownership binding, its full source vector and
   every local directory/coverage pin. It does **not** resolve records against
   current placement. Historical queries therefore continue to hydrate raw bytes
   from the original owner while fresh queries use the new owners.
5. Deleting a local pin cascades its source-binding row; an incomplete vector
   refuses before entering the engine. Release removes the ownership binding only
   after all source bindings are gone. Internal unique IDs preserve retry-safe
   cleanup when callers reuse request labels.

Ownership digests identify immutable maps for pinned queries. This is still a
**pinned source vector, not a globally atomic multi-domain snapshot**. The compiled
plan remains process-local: durable ownership verification is not a durable query
resumption/job API. Pins require explicit release; there is no unsafe TTL expiry
and no new automatic leaked-pin reclamation.

## Implementation sequence and remaining gates

Keep PostgreSQL as the migration authority, object storage/Iceberg as the data
plane, Go as the controller, and Trino as the execution engine. Do not add a new
queue, search service or graph database merely to implement placement changes.

1. **Reserve and isolate targets — implemented for fresh projected domains.** Create two fresh domains covering exactly the
   parent's range, with compatible collections and projection definitions. Record
   durable migration identity/state. Targets must be invisible to query routing
   and reject ordinary writes; grant only the exact fenced migration operation
   permission to publish. Do not expose a general-purpose map-replacement API.
2. **Track changes before copying — implemented.** Under the source publication lock, start
   transactional, coalesced dirty-key tracking. Include replacements, deletes,
   absent-record tombstones and unchanged-body logical revision advances. Keep
   payloads in object storage, not a PostgreSQL copy log. A write committed before
   tracking starts must be covered by the initial copy; one after must be covered
   by copy or catch-up.
3. **Copy in bounded batches — implemented with a head-hash cursor.** Pin source data and authoritative logical revisions;
   checkpoint cursor progress. Preserve tenant/collection/opaque identity,
   logical revisions, exact raw bytes and tombstones. Validate input-file,
   metadata, output-byte and target-publication budgets before work. Avoid one
   full-table rescan per record or one tiny Iceberg publication per copied record.
   Per-batch consistent source pins plus transactional change tracking cover
   mutations behind the copy cursor. No whole-dataset identity/body map is kept
   in Go memory. File-oriented growth/throughput qualification remains required.
4. **Recover and catch up — implemented for the qualified recovery paths.** Persist exact operation/base/source bindings before
   issuing target writes. On restart, use epoch fencing and existing receipts to
   resolve unknown outcomes; never guess success or rebase an uncertain write.
   Acknowledge a dirty key only for the exact copied revision, preserving newer
   changes. Background processing resumes without a manual trigger.
5. **Activate atomically — implemented in the bounded candidate.** Lock affected domains in namespace order, then the
   space row (the same order used by ownership binding). Require complete initial
   coverage, no remaining dirty keys or unresolved writes, valid child authority
   and projection coverage, and query-ready catalog evidence. Fence the parent's
   writer epoch, replace its membership with the two children and publish the new
   digest in one short transaction. Expensive scans cannot occur under these
   locks. If writes outrun catch-up, report lag/backpressure instead of activating
   a partial copy or blocking ingestion for an unbounded period.
6. **Retain and reclaim safely.** Keep parent snapshots and routes while any old
   reader references them. Do not immediately drop the old tables, erase claims
   or expire pins by age. Object reclamation needs separate proven reachability.
7. **Automate selection after correctness.** Trigger before measured native
   metadata/file-count/planning-latency ceilings, with cooldowns, concurrency and
   IO budgets. Byte size alone is not a sufficient growth signal. Demonstrate
   that copy/catch-up throughput exceeds an admitted mutation rate and that
   repeated migrations do not make retained metadata/pins grow without bound.

The existing 64-domain registry and bounded synchronous executor remain caps.
Physical migration is necessary but insufficient: hierarchical/paged source
discovery and durable, costed broad-query jobs still need implementation. Global
joins and aggregates must preserve exact semantics across waves, not sum local
join answers. No 50-TB or thousands-of-users claim follows from this change.

## Qualification

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-ownership -disposable -output testdata/measurements/new-ownership-run.json
```

The fixture includes a prepared parent query, an interrupted prepare across the
cutover, an actual two-child cross-domain join, byte-identical historical raw
results after cutover, and a post-cutover delete visible only to fresh queries.
It rejects Go and database writes to the old owner, claim erasure, altered source
bindings, missing ownership/source pins, and partial binding when the last source
disappears. Cleanup must leave no local or ownership pins behind.

Verified on the final batched/shared-lock implementation:

- Eight live cutover checks pass in
  [fileplane-ownership-batched.json](../../testdata/measurements/fileplane-ownership-batched.json).
- Seven federation checks pass in
  [fileplane-ownership-batched-federated.json](../../testdata/measurements/fileplane-ownership-batched-federated.json).
- Nine write/admission/recovery checks pass in
  [fileplane-ownership-admission-regression.json](../../testdata/measurements/fileplane-ownership-admission-regression.json).
- Thirteen projected-query checks pass in
  [fileplane-ownership-projected-regression.json](../../testdata/measurements/fileplane-ownership-projected-regression.json).

Root tests/vet and nested race tests/vet pass. No engines were restarted, no
models were called and no scan/memory limits were raised. The unrestarted engine
lifetime peak remains 91.71%, below the unchanged 95% gate. These short correctness
checks are not sustained concurrency or capacity measurements. Only obsolete,
rebuildable runner cache was reclaimed; earlier reports and stored data remain.

For the online worker, additionally require concurrent replacements/inserts/
deletes during copy, keys behind the cursor, logical-only revisions, process death
at each checkpoint/publication boundary, uncertain target commit recovery,
multiple workers, exhausted budgets, non-ready child catalogs, repeated splits,
and ingestion/query load with retained historical pins. These tests are **not**
covered by the quiescent cutover fixture. The separate
[worker qualification](DOMAIN_MIGRATION_WORKER.md) now covers concurrent changes,
behind-cursor keys, logical-only revisions, raw-commit process death, receipt
recovery, worker exclusion and bounded replay refusal. The
[activation extension](DOMAIN_ACTIVATION.md) adds concurrent-write fencing,
historical pins, a second autonomous split, and a measured small-file growth
blocker. [Automatic packing](MIGRATION_PACKING.md) addresses that bounded file
growth case; larger combined-load/capacity and catalog-readiness tests remain.
