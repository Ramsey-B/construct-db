# File-based ingestion / catalog-fence experiment

**Frozen reference experiment, not the active product backend.** Retain its tests
and callable commands until the [retirement gates](../../ROADMAP.md#code-retirement)
pass. Do not resume feature work based on the historical “latest/next” notes below.
See [current status](../../STATUS.md).

This is a **separate qualification module**, not the production writer or an
LLM/inference port. It implements the first correctness/recovery slice of the
[write-plane reassessment](../../docs/archive/DISTRIBUTED_WRITE_PLANE_REASSESSMENT.md).

Latest profiling repair: [resumable collection pages](../../docs/archive/PAGED_COLLECTION_PROFILING.md)
remove the native worker's 32-collections-per-slice refusal. The unchanged
1,030-populated-collection discovery/exact-query rung and paged crash/mutation
safety tests pass. Run the latter with `FILEPLANE_PROFILE_COLLECTION_PAGES=1` and
`-test.run '^TestComposeProfileCollectionPages$'`. Physical file/query admission
limits remain unchanged; this is not production-scale qualification.

Latest product slice: [collection-aware raw storage](../../docs/archive/COLLECTION_RAW_STORAGE.md)
adds `fileplane-collections`. Arbitrary raw JSON, tenant/collection/record equality,
pinned retrieval, collection-scoped profiling and online split compatibility pass
small exact tests. A 4,096-empty-collection ladder retains two shared tables and two
initial tenant routes. No public API, generic projection, durable profile scheduler
or production capacity is implied by that storage test.

The [automatic profiling follow-up](../../docs/archive/AUTOMATIC_COLLECTION_PROFILING.md) adds
`fileplane-profile-jobs` and an optional Compose `profiler` worker. Publication,
replacement/delete, maintenance and splits automatically schedule bounded work.
Durable pins/generations protect recovery and reject stale summaries. Unknown
remote submission remains fail-closed; this is not a complete LLM/catalog port.

[Profile aggregation](../../docs/archive/COLLECTION_PROFILE_AGGREGATION.md) adds private leaf
checkpoints to the automatic profiler and tests merging 16 persisted split children.
The codec/merge operator also has a 4,096-leaf Go component fixture. The
[durable catalog](../../docs/archive/DURABLE_COLLECTION_CATALOG.md) adds `fileplane-catalog`,
automatic parent scheduling, bounded split migration and view-bound field-card
retrieval. These are Go candidate methods, not public HTTP endpoints or LLM parity.
The same mode now tests sparse split membership, stale absence-proof rejection,
delete/recreate incarnation fencing and automatic empty checkpoint reclamation.
Temporary metadata-only tables measure indexed read/update work with 1K/10K/100K
unrelated collections and extra nodes within the selected collection. This does
not simulate their raw data, WAL durability or concurrent query throughput.

[Generic relational queries](../../docs/archive/COLLECTION_RELATIONAL_QUERY.md) adds
`fileplane-relational` and the opt-in `fileplane-relational-model` mode. The latter
uses only allowlisted `.env` model settings through `compose.model.yaml`. The
compiler accepts field IDs and declared relationships, never model-authored SQL;
the same exact count/raw-result oracles cover IT and commerce. Its current
bounded raw-scan executor is not the large-scale projection implementation.

[Selected string projections](../../docs/archive/COLLECTION_STRING_PROJECTIONS.md) add
`fileplane-relational-projected` and `fileplane-projected-growth`. Fresh projected
domains now publish exact completeness counters with their mutations and bind
coverage evidence to durable reader pins, removing repeated coverage data scans.
The relational mode includes rollback/retry, overflow and generation-fence tests;
the populated mode audits counters against actual rows after concurrent mutations
and verifies terminal evidence cleanup. Older unenrolled domains retain scan
validation. Complete-proof queries now use conservative pinned string bounds to
prune whole slices and share one bounded manifest planning pass. Selected slices
retain every equality-delete file. Run the populated mode with
`FILEPLANE_PROJECTED_PRUNING=1` for disjoint ranges crossing the old full-inventory
byte budget, or without it for the same-element negative control. Reports compare
native unpruned execution where it fits the unchanged budget; do not conflate
admission savings with additional native-engine pruning. These are still bounded
candidate methods, not a 50-TB qualification
or a public collection query API.

Run the growth controls serially against the existing qualification containers
(build the qualification image first; neither command restarts the engines):

```sh
FILEPLANE_PROJECTED_PRUNING=1 go run ./cmd/distributed-qualify \
  -mode fileplane-projected-growth -disposable \
  -output testdata/measurements/pruning-positive-local.json
go run ./cmd/distributed-qualify -mode fileplane-projected-growth -disposable \
  -output testdata/measurements/pruning-negative-local.json
```

Run these commands from the repository root. Use fresh output names to preserve
earlier evidence. The positive profile deliberately uses wide selected strings;
the default is the independent same-element negative control, not an A/B timing
comparison of identical datasets. See the projection document for preserved
profiling/disk failures and the remaining wide-document profiling gate.

[Checkpointed profiling](../../docs/archive/BOUNDED_PROFILE_PAGING.md) now extends
`fileplane-profile-jobs` with byte-bounded SQL pages, restart-safe cursor/sketch
checkpoints and oversized-record refusal. The original wide-record shape is
tested without shrinking its payload. Job/file/client budgets stay unchanged;
larger individual records, repeated-scan cost and the 16-slice query ceiling
remain explicit limits.

[Collection membership directories](../../docs/archive/COLLECTION_QUERY_DIRECTORY.md) extend
`fileplane-relational-projected` with two online splits, 31 populated tenant
routes, bounded exact catalog traversal, pinned membership and new-match/delete
checks. The tenant-wide 16-route rejection is removed for sparse selected scopes;
the union is still limited to 16 after the subsequent
[value-range branch pruning](../../docs/archive/COLLECTION_VALUE_RANGE_DIRECTORY.md). The
same mode now populates the queried collection in all 31 routes and verifies
selective counts, negative/positive joins and broad-query refusal. Broad distributed
execution and hot-domain native manifest growth remain open architecture work.

`fileplane-federated` now qualifies [physical query spaces](../../docs/archive/PHYSICAL_QUERY_SPACES.md):
four-domain engine-side semi-joins, counts, opaque-ID owner routing, raw hydration,
historical source vectors, missing/incomplete-source refusal and retry-safe pin
cleanup. An unrelated domain grows through 32 snapshots with unchanged selected
manifest work and zero observed unrelated reads. Automatic physical-domain
splitting and broad multi-wave execution are not implemented by this bounded unit.

`fileplane-ownership` qualifies [ownership-pinned cutover safety](../../docs/archive/PHYSICAL_DOMAIN_GROWTH.md):
old parent queries survive a test-only two-child activation, fresh queries join
across children, and removed-parent writes fail. Missing/changed bindings refuse
before engine entry. This is not an online migration or automatic split worker.

`fileplane-migration` qualifies the [bounded copy/catch-up worker](../../docs/archive/DOMAIN_MIGRATION_WORKER.md):
concurrent source changes, exact raw/revision/tombstone copying, real raw-commit
process death and receipt recovery, automatic background catch-up, worker
exclusion, budget refusal and protected source pins. The Compose `migration`
profile runs `/migration-worker` for an enrolled `FILEPLANE_MIGRATION` job.
The default worker keeps children private. `FILEPLANE_MIGRATION_ACTIVATE=1`
enables [verified autonomous activation](../../docs/archive/DOMAIN_ACTIVATION.md).
`fileplane-activation` exercises concurrent-write fencing, old/new query pins and
repeated cutover; `fileplane-migration-growth` exercises automatic target packing.
The original growth probe reached read refusal at 512 records.
[Automatic packing](../../docs/archive/MIGRATION_PACKING.md) now keeps raw reads admitted through
4,096 records and qualifies recovery after native rewrite process death.
[Incremental snapshot profiling](../../docs/archive/INCREMENTAL_PROFILE_STREAMS.md) now passes
complete catalogs, activation and cross-child join/count queries at that rung.
Production capacity and sustained catalog freshness remain unqualified.

`fileplane-profile-load` measures [profiling scan cost and mixed-load freshness](../../docs/archive/PROFILE_LOAD_MEASUREMENTS.md).
It reports unassisted active-ingestion refusal separately from two one-minute,
autonomously maintained ingest/profile/query phases. A passing diagnostic does not
certify production capacity or acceptable fresh-query availability.

`fileplane-profile-units` qualifies the [native file-unit and maintenance implementation](../../docs/archive/NATIVE_PROFILE_MAINTENANCE.md):
durable per-file/delete evidence, actual process-death recovery, late-field
replacement/deletion, current projection-contract admission and active-ingestion
compaction recovery. Automatic workers use native units for new attempts and
finish legacy SQL checkpoints under their original contract. The load mode now
uses enrolled autonomous maintenance, with no fixture rebuild calls.

`fileplane-ingest-growth` qualifies [automatic active-partition growth](../../docs/archive/AUTONOMOUS_PARTITION_GROWTH.md):
row-pressure splits, real process death during rewrite/adoption, continued ordinary
ingestion and pinned/current queries. `fileplane-profile-units` additionally checks
that compaction carries complete evidence and rekeys a single output-file cache
with zero profiling data reads and exercises byte-pressure splitting of wide JSON.
The mixed-load probe reports automatic splits under repeated-compaction pressure,
including missed write slots and current-catalog freshness. Additive `left_count` queries may use up to four
sequential work units under one pin; non-additive queries retain their limits.

The [catalog-freshness follow-up](../../docs/archive/CATALOG_FRESHNESS_SCHEDULING.md) adds
blocked-dependency yielding and same-turn terminal profiling. Native-unit checks
also force a maintenance/admission lock-wait race and verify that no turn reads
more than one changed physical unit. The catalog regression retains explicit
incomplete coverage for duplicate-key JSON. Mixed-load reports separate profile
and catalog pending observations; each write/retry has a fifteen-second test
deadline so stalls are reported instead of consuming the whole run.

The [independent freshness probe](../../docs/archive/INDEPENDENT_FRESHNESS_AND_IDLE_QUEUES.md)
samples every 100 ms separately from the writer, reports per-revision observation
lag and profiler-stage wall time, and distinguishes unobserved revisions from
zero-latency publication. `freshness_sampler` replaces the biased writer-loop
readiness fields; its version documents split-queue inclusion. The unit suite
also holds a writer lock to verify that empty queues do not enter claim
transactions, then verifies automatic discovery of newly committed work.
The drain helper reads all queues, including catalog splits, in one snapshot.

The [pinned-plan follow-up](../../docs/archive/PINNED_PROFILE_PLANNING.md) adds worker-local
source-bound planning reuse. `fileplane-profile-units` verifies same-attempt hits
and superseding-write misses with exact schema/count oracles. Load reports expose
`plan_cache_hit` counts and bounded `write_traces` with stage wall time and explicit
backpressure/admission retry counts. Timers are nested, not additive CPU costs.
The same suite verifies immediate bounded continuation of a reserved maintenance
job and retention of its pin/backpressure after an injected pre-rewrite failure.

[Optimistic slice repair](../../docs/archive/OPTIMISTIC_SLICE_REPAIR.md) adds deterministic
compaction and split interleavings to `fileplane-profile-units`. Unrelated
replacement/deletion publishes during private staging; a changed source forces
one exclusive retry with atomic abandonment/pin exchange. The suite checks
transactional same-slice refusal, unresolved/pending work protection, stale-token
rejection and exact current/historical results. This does not qualify sustained
busy-domain throughput or remove the exclusive fallback.

[Revision admission](../../docs/archive/COLLECTION_REVISION_ADMISSION.md) adds `fileplane-admission`:
current-head revision checks, unchanged-payload suppression, atomic logical/file
publication, record-bound historical revisions and receipt/takeover recovery.
The temporary 1K/10K/100K head-index cost ladder is separate from ingestion tests.
Fresh collection domains enroll automatically; populated old domains need migration.

The [growing-table workload](../../docs/archive/DISTRIBUTED_FILEPLANE_SOAK.md) adds explicit
`fileplane-smoke` / `fileplane-soak` host-runner modes, exact concurrent readers,
bounded admission and engine/writer memory evidence. It also documents the
unresolved Trino `$manifests` null-summary compatibility issue found by the smoke
test; successful business queries do not imply every metadata API works.

The [identical-data layout comparison](../../docs/archive/DISTRIBUTED_FILEPLANE_LAYOUT.md)
adds `fileplane-layout`: a retained soak source versus a fresh append-only
baseline, full raw/array equality, alternating read rounds and unchanged resource
gates. This is not online compaction or a production rebuild implementation.

The [partitioned maintenance probe](../../docs/archive/DISTRIBUTED_FILEPLANE_MAINTENANCE.md)
adds `fileplane-maintenance`. Actual target-file compaction and pinned-reader
correctness pass, but metadata preparation fails the bounded-work gate as
unrelated partitions grow. The host runner now exits nonzero for
`bounded_prepare_gate_passed: false`, even when the inner correctness tests pass.

The [native-maintenance follow-up](../../docs/archive/DISTRIBUTED_NATIVE_MAINTENANCE.md) adds
`fileplane-native-maintenance`: Trino partition compaction with implicit manifest
merging disabled passes the 1/16/128 growth gate using 11 metadata requests and
three selected Parquet reads per case, with exact raw/array and old-snapshot
checks. It observes actual local S3 traffic. Metadata-byte growth and fenced
online integration are not solved; no production catalog guard is weakened.

The [fenced-adoption follow-up](../../docs/archive/DISTRIBUTED_MAINTENANCE_ADOPTION.md) adds
`fileplane-maintenance-adoption`. Native SQL writes private aliases; Go atomically
adopts both metadata pointers and publishes their snapshot pair through the
unchanged guard. Stale-owner/base, rollback, concurrent replacement/deletion,
late-private-write and committed-child/recovery-process tests pass. Metadata
lifecycle and sustained-load tests are still required before automatic work.

The [logical lifecycle follow-up](../../docs/archive/DISTRIBUTED_FILEPLANE_LIFECYCLE.md) adds
`fileplane-lifecycle`: registered reader pins, open-intent protections,
generation-fenced snapshot expiration, operation-bound recovery, and non-purging
retirement of completed aliases. The guard now also rejects closed operations.
Twenty cycles pass with four snapshots per table and bounded current metadata
JSON, but the 40-cycle extension fails at cycle 34 on array-manifest growth.
Physical objects and SQL ledgers still accumulate; this is not sustainable-load
or autonomous-maintenance qualification.

The [bounded partition rebuild](../../docs/archive/DISTRIBUTED_PARTITION_REBUILD.md) repairs
that dangling-delete growth using the existing native SQL engine and private
aliases. `fileplane-partition-rebuild` qualifies exactness/pruning at 1/16/128
unrelated partitions, interrupted staging, empty restoration and oversized-work
rejection. `FILEPLANE_LIFECYCLE_REBUILD=1` enables adaptive repair inside the
lifecycle test; leaving it unset preserves the old baseline. These are isolated
tests, not a production scheduler or physical garbage collector.

The [mixed-maintenance workload](../../docs/archive/DISTRIBUTED_MIXED_MAINTENANCE.md) adds
`fileplane-mixed-smoke` and `fileplane-mixed-soak`: fixed-arrival bounded admission,
two pinned exact readers, and automatic rebuild/retention on the domain's
serialized writer path. It reports queue, freshness, query, metadata, connection,
and memory evidence without adding services or raising resource limits.

The [routed-writer foundation](../../docs/archive/DISTRIBUTED_ROUTED_FILEPLANE.md) adds
`fileplane-routed`: separate logical identity and physical slices, version-bound
route intents checked at the actual catalog commit, slice-local replacement/
deletion/rebuild, exact null-aware array checks and unchanged unrelated data.
`fileplane-split` adds atomic raw/array/routing publication, root/nested splits,
historical selective reader pins, process-death receipt recovery, stale-writer
rejection, explicit empty-stage no-op proofs, and exact post-split writes/joins.
It retains the selected-input limits; automatic split admission and sustained
growth qualification are not yet implemented. See the linked document for
receipt recovery and remaining scale gates.

## What changed

`fileplane-profile` qualifies the new [bounded collection profiler](../../docs/archive/COLLECTION_PROFILING.md)
against pinned raw slices and replacement/deletion, then separately measures
constant retained state through a million generated records. The file writer still
has tenant-wide identity and fixture-only projection: this is not a collection API
port or million-record storage load. The reusable profiler is in `internal/jsonprofile`.

Go constructs byte/operation/array-bounded batches and uses pinned Apache
Iceberg Go v0.6.0 to write Parquet, equality deletes, manifests and table metadata.
The existing PostgreSQL JDBC catalog and MinIO bucket remain in use. Trino reads
the same tables. No new database, catalog service, queue or vector product is
introduced. The extra Compose service is an ephemeral Go test runner.

Each changed `(tenant, opaque record ID)` becomes an equality-delete key. The
delete snapshot precedes a new-data snapshot in **one catalog commit**, so new
rows survive while prior raw rows and all prior array ordinals disappear from
the new view. This release's public APIs produce two snapshots for a nonempty
replacement; a delete-only stage needs one. This is not yet a single-snapshot
RowDelta optimization. No old-record location lookup or old Parquet data scan
is used by this writer; old manifests/metadata can still be read and retained.

Original JSON strings are preserved exactly. The fixture projection is explicitly
typed, including decimal(30,2), ordinals and duplicate array elements. It is not
the generic schema inference compiler. Revision ordering within a batch is
checked; production source-sequence assignment/admission is not implemented here.

Inputs are capped at 4 MiB of body/identity bytes, 4,096 mutations and 65,536
projected elements. These are input/work limits, not a proven peak-memory bound.
File UUIDs are generated by the library; SHA-256 is calculated during writes and
read back before commit. Storage-enforced immutability, durable staging inventories
and garbage collection remain unqualified. Checksums cover staged files written
through the observed FileIO, not the catalog's separately written metadata JSON.

## Actual commit-time fence

`guard.sql` adds three small qualification tables and a trigger on the existing
`public.iceberg_tables`. It affects only namespaces registered in
`qualification.file_domains`; this experiment creates fresh `fp_<digits>` names.
Existing `dq_*` fixtures are not registered or replayed. Bootstrap is serialized
by the test runner; do not run competing bootstrap/migration jobs.

The catalog UPDATE transaction locks the domain row and checks:

- The connection's writer epoch equals the current domain epoch.
- Operation identity/digest match the prepared intent.
- The old metadata pointer equals the original prepared base.
- The domain has no other active raw/array operation.
- The logical operation/stage has not already committed.

The same transaction inserts a unique receipt containing the exact committed
metadata location. If the UPDATE or transaction fails, its receipt rolls back.
A takeover locks the same domain row and advances the epoch. **Only after this
fence completes** can an absent receipt support another attempt from the original
base. A changed base still requires replanning; it does not authorize blind replay.
The table also sets `commit.retry.num-retries=0`. The database base check remains
necessary: the library's retry implementation can otherwise refresh/rebase.

This is application coordination enforced at the real PostgreSQL commit boundary,
not a fork of the Iceberg format/library. It is not a security boundary against
a privileged role that can change the trigger, intents or connection context.
Production roles/migrations and other catalog implementations need their own
qualified integration. Maintenance on registered tables is deliberately blocked
unless it participates in the protocol; ordinary Trino writes are not a bypass.

One active operation per domain prevents two writers from committing raw and
arrays from different operations. Activation atomically swaps the two snapshot
IDs only after both receipts match the same plan, owner epoch and published base.
Readers must pin that registry pair; directly querying both latest table heads
does not provide cross-table atomic visibility.

Recovery uses an indexed operation/stage lookup followed by an immutable metadata
read. It requires the original plan; the test sends it to a fresh process. This
spike is not a persistent ingest queue, autonomous dispatcher or maintenance daemon.
Receipts/hashes bind operation identity, not proof of data equality. Independent
full-result oracles verify the fixture's data, multiplicity, decimals and joins.

## Evidence and limits

The [repeat result](../../testdata/measurements/fileplane-commit-fence-repeat.json)
passed all 12 live checks in 3.154 seconds. The seed has 132 operations, including
128 hash-distributed opaque IDs and strongly skewed tenants. The suite checks:

- Go-written Parquet/equality deletes read exactly by Trino, including a decimal
  larger than binary64's exact integer range, nulls and preserved raw JSON bytes.
- Full replacement, explicit delete, array shrink-to-one and shrink-to-empty,
  tenant collisions, duplicate elements, compound joins and aggregate counts.
- Old published pairs remain visible during partial commits; duplicate and
  out-of-order publication are rejected.
- A fault child exits after each real raw/array catalog commit but before the
  library caller receives its result. A fresh process recovers and activates
  without resubmitting those writes. This is fault injection at the catalog-call
  boundary, not a PostgreSQL wire-response-loss or engine-restart test.
- A takeover wins while the old writer is demonstrably waiting on a PostgreSQL
  lock inside the actual catalog UPDATE. The old write is rejected, leaves no
  receipt, and a newly fenced attempt safely completes.
- Concurrent commits from one base have exactly one winner; the loser cannot
  take the other array stage. Changed payloads and unguarded updates are rejected.

The [FileIO-observed repeat](../../testdata/measurements/fileplane-commit-fence-io-repeat.json)
also passed in 2.850 seconds. The observed writer FileIO distinguishes new-file
checksum readbacks from old Parquet reads; parent-process successful commits
assert no old data-file reads, including the later replacement/shrink-to-empty.
This does not bound manifest/metadata work or reader-side equality-delete cost.

Four published groups leave eight stage receipts and 14 current data/delete
files: raw 4 data + 4 equality-delete files; arrays 2 data + 4 equality-delete
files. These are tiny fixtures, not a meaningful throughput/file-size comparison
with the earlier 15-minute soak. There are no singleton receipt data files.
Retained snapshots, manifests, delete files and losing-writer staging objects
still grow: **finite history and maintenance have not been solved**.

`scale_qualified` remains false. This does not establish 50-TB capacity, sustained
ingest throughput, broad model accuracy, bounded read-side delete processing,
large metadata memory bounds, or thousands of concurrent queries. Root-module
tests and this module's unit/race/static checks are separate from live Compose
qualification; `go test ./...` at the repository root skips nested modules.

## Reproduce

Start/retain the existing isolated distributed stack first. Then:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --build --rm qualification
```

Each run creates new tables and prints one `EVIDENCE` JSON object. It does not
wipe old fixtures. Standalone unit checks use the nested module:

```sh
cd tests/fileplane
GOTOOLCHAIN=go1.26.8 go test -race ./...
GOTOOLCHAIN=go1.26.8 go vet ./...
```

The root Go 1.24 module/dependencies are unchanged. This module pins Iceberg Go
v0.6.0 (requires Go 1.25.5) and Go 1.26.8; the Compose image is digest-pinned.
The library's cloud FileIO has a substantial transitive dependency graph, isolated
here rather than added to production. The v0.6.0 SQL metadata-commit path resolves
FileIO from table properties, so Compose also supplies local fixture S3 settings
through SDK environment variables. Credentials are not table properties and no
user `.env` or model credentials are required.

The first attempted run stopped before ingestion because the VM disk was full.
Eight verified-unused images from older qualification runs were removed, freeing
about 2.8 GiB; those images can be rebuilt. No database/object volumes were deleted.
A subsequent S3 region-resolution failure was fixed with the above SDK settings;
neither failed run is counted as successful qualification. Resource caps of the
existing database and engines were not increased. The test runner has 2 CPUs /
3 GiB; this is not a controlled comparison with the earlier host-side writer.

## Next scale gates

1. Run a fixed-arrival growing-table workload with byte-bounded batches,
   random replacement keys, tenant skew and two/32-element arrays. Measure accepted
   bytes/s, fresh-data lag, read p95, current files/deletes, manifests, retained
   metadata and cgroup memory together. The new soak implements this first
   workload, not a matched A/B or a large-data qualification; see its result and
   comparison limits in the [soak notes](../../docs/archive/DISTRIBUTED_FILEPLANE_SOAK.md).
2. Qualify partitioning/domain concurrency and larger files without turning
   random keys into tiny fragments. A per-domain serialization point remains;
   file-based input does not remove catalog commit/metadata costs.
3. Prove compaction and expiration with pinned-reader/unresolved-operation
   protection. Equality deletes avoid write-side lookup but may move substantial
   work to reads. Bound that cost and abandoned staging/receipt retention before
   treating the path as sustainable.
4. Only after these gates, port generic projections, durable scheduling and LLM
   navigation/evaluation. Reassess the backend if this requires an unbounded key
   index, uncontrolled metadata growth or another custom storage engine.

Pinned implementation references: [SQL catalog](https://github.com/apache/iceberg-go/blob/v0.6.0/catalog/sql/sql.go),
[transaction/retry code](https://github.com/apache/iceberg-go/blob/v0.6.0/table/table.go),
[equality-delete writer](https://github.com/apache/iceberg-go/blob/v0.6.0/table/equality_delete_writer.go).
