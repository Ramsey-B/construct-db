> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Architecture reset: independent ingestion, publication, and query execution

**Current direction:** [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md) governs
native-engine qualification and the integrated semantic/scale milestone.
[Backend portability](BACKEND_PORTABILITY_PLAN.md) keeps self-hosting first-class
and Aurora an optional future alternative, without adding a second engine per
deployment. The file-plane decisions and results below are historical evidence.

**Earlier implementation plan:** [distributed JSON architecture](DISTRIBUTED_JSON_ARCHITECTURE_PLAN.md)
selects Go + PostgreSQL + S3-compatible storage + Trino/Iceberg as the next
candidate to qualify. Start with the minimal capability/publication spike and
the distributed scale/freshness kill test before the application port. Generic
unnormalized JSON, inferred schemas, exact arrays, complex aggregates/joins,
scoped metadata and autonomous optimization remain mandatory. This supersedes
the independent-DuckDB-worker backend direction below, not its retained evidence.
No production runtime or API has changed; no new backend is qualified yet.

**Current scale decision:** [limits and execution decision](SCALE_LIMITS_AND_DECISION.md)
records the matched v5 control and a 250k/1m/4m growth test. The control passes
10 QPS but fails 25; pruning fails the second 10-QPS phase. All completed answers
and integrity checks remain exact. The growth probe passes 30 exact comparisons,
but the fixed-output relationship query grows from 104 to 376 ms. Fixed routing,
serialized publication and single-node query execution are architectural gaps,
not solved by historical-file pruning. **Next qualify horizontal execution and
online shard growth, not another single-node layout micro-optimization.** Keep
the typed query/coverage contract and correctness oracles; do not introduce
distributed partial counts or discard exact array/relationship semantics.
Production cutover remains blocked. Earlier qualification history follows.

[Snapshot-bound generation pruning](SEGMENT_PRUNING_QUALIFICATION.md) now removes
historical cold-file amplification using a composite key on the existing
membership projection. The final diagnostic preserves 120 exact answers while
reducing file events from 115 to 67 (228 to 132 for independent groups). This is
not yet a capacity upgrade: one 10-QPS run rejects one request; its repeat passes
that rate with rebasing but fails at 25 QPS. All completed answers, publication
deadlines and full changed-record/key checks pass in those final runs. The matched
v5 capacity control and execution/queue-cost attribution are now recorded in the
scale decision above. Cleanup remains a private process-local barrier,
not a distributed production fence. Production cutover stays blocked.

[Segment-generation lifecycle qualification](SEGMENT_REBASE_QUALIFICATION.md)
now passes 15 native automatic generation switches, preserving reader views and
132 files belonging to seven untouched segments. Per-segment staging stays within
its physical input bound; commit/reopen retries and refusal/resumption when
readers pin too much history are tested. Its membership-query adapter now returns
95 exact native results across old/new views, including correlated arrays and
compound joins to immutable targets, with generation/head/definition checks.
This 80-record test uses opaque string identities and is separate from the
numeric-placement capacity workload. Dynamic segmentation, successful concurrent
capacity, target-side mutations, distributed reclamation and production ownership
fencing remain gates—not implied by this correctness pass.

[Append/index overlay qualification](APPEND_OVERLAY_QUALIFICATION.md) now keeps
the cold base unchanged and atomically publishes hot raw/typed/index versions,
retry receipts and a generation-bound manifest. Numeric shadowing and a generic
tuple-membership index now pass one complete load run; a fresh-fixture repeat
rejects five requests in the two-reader 25-QPS phase. The three-reader 25-QPS
phase passes twice (129–130-ms query p95) with unchanged resource limits. All
4,195 completed queries and 240 publications across those runs are exact/on time;
full payload, element, membership and recovery checks pass. The repeat's overall
gate remains failed. No new service or answer cache was added; the additional
base membership index occupies 14.1 MB for this million-parent fixture, on top
of the retained original index. Tail repeatability, directory/index storage and
larger/cold workloads still need qualification. Automatic hot
merges preserve history; integrated base rebasing, physical reclamation and
production ownership fencing are not yet implemented. Native commit/reopen retry and full merged-view
checks also pass; this is not process-death qualification. Production `/v1`
remains unchanged.

[Batch amortization qualification](BATCH_AND_DELTA_QUALIFICATION.md) now measures
64 / 256 / 1,024-record publications with fixed 64-record-per-second arrivals.
All 420 queries and changed payloads are exact, but all 42 original batches miss
the existing freshness budget. Larger batch targets are not adopted as the fix.
That led to the bounded hot delta over an immutable base tested above. Generation
switching and bounded reclamation remain implementation gates; the qualification
publisher is not approved production behavior.

[Fresh-update qualification](FRESH_PUBLICATION_QUALIFICATION.md) now continuously
changes new dispersed IDs rather than revisiting a small hot set. Shared typed
verification/old-value discovery saves one source pass, while full payload,
array-element and snapshot checks remain exact. Fixed-arrival capacity still
fails: source/index mutation and commit costs create publication backlogs.
Three readers do not remove that bottleneck. Production cutover stays blocked;
the next gate measures bounded batch amortization without silently extending
freshness deadlines, followed by a hot-delta/base-generation design test if
in-place scattered mutations cannot meet the required service curve.

[Common-value/compaction qualification](SKEW_COMPACTION_QUALIFICATION.md) extends
the rare-value tests to highly frequent values and fixed-arrival mixed load.
Integer placement identity is a coverage-fingerprinted candidate, admitted only
after validating one-to-one positive placements. It preserves external IDs and
array/relationship semantics. Automatic bounded merges are tested in the single
qualification writer's loop; this does not replace the production ownership and
maintenance fencing protocol. Failed capacity/connection outcomes are retained.
Connection reuse survives the completed test; three readers pass its short warm
25-QPS phase with scheduled 64-record changes per second and automatic maintenance
inside the same container limits. Fresh scattered updates still exceed the write
deadline, so the overall capacity gate remains failed. This distinction controls
the next work: bounded first-touch publication, not a production backend approval.

[Locator-backed selective publication](LOCATED_INDEX_PUBLICATION.md) now connects
placement lookup, raw/typed replacement and element-index maintenance in the
qualification harness. A lake-committed pending delta reconciles PostgreSQL locator
publication before the next write, including an already-committed/lost-ack case.
The 2,048-change scattered test passes independent query and full-record/element
checks. Production ownership/supervisor integration remains open; the new harness
does not supersede the existing fenced publisher with an unfenced production path.
Its [index-deletion route](LOCATED_INDEX_PUBLICATION.md#bucket-routing-follow-up)
now includes old anchor buckets derived before replacement, with transaction,
revision, definition, tenant and parent-set binding. Invalid proof cannot advance
index coverage; stale index coverage retains typed fallback. Within-bucket file
growth and genuinely broad requests remain separate scaling constraints.

The [within-bucket experiment](LOCATED_INDEX_PUBLICATION.md#within-bucket-range-layout-experiment)
now qualifies exact-old-value deletion predicates against genuinely multi-file
buckets. A selective deletion stays at one file as the bucket-only control grows
from 2 to 7 to 14 files across three data stages. This preserves search clustering;
the alternative location-range layout remains off by default because its selective
query fan-out grows from 1 to 16 files at one million parents. No extra service or
model-facing query language was added. Hot/common values, sorted compaction,
metadata fan-out and fixed-rate capacity are still unresolved scaling gates.

**2026-09-15:** the [record-locator qualification](RECORD_LOCATOR.md) implements
versioned ID-to-placement metadata in the existing PostgreSQL service. Stored
placement keys prune source files; virtual DuckLake row IDs did not. Snapshot
coverage refuses incomplete generations. This remains an isolated component,
not a production publisher/API port or a 50-TB approval; metadata sizing and
dispersed-read cost are explicitly measured rather than assumed negligible.

**Priority reset, 2026-09-10:** qualify large-data execution and model query accuracy
together before further deployment/credential work. [SCALE_ACCURACY.md](SCALE_ACCURACY.md)
records the executable columnar-layout/model experiment, its preserved failures and
remaining stop/go gates. It does not approve this backend at 50 TB or migrate `/v1`.
The semantic follow-up has zero typed-execution failures and one remaining model
failure in 23 cases (blocked, not executed), improved from five baseline failures.
All 20 supported questions answered exactly; narrow semantic guards plus bounded
repair caught the two prior structurally valid errors. Concurrent ingest/query
qualification now includes 300,000 relationship targets and 1,599,000 total records;
the linked report separates exactness, offered load and rejections. The two-reader
ramp rejected 556/1,000 requests at 50 offered QPS on its largest dataset, while all
completed reads were exact. This is a capacity limit requiring further work, not a
50-QPS qualification. This is not a production cutover or a general natural-language
accuracy guarantee.

[Fixed-data capacity diagnosis](SCALE_CAPACITY.md) now holds the largest fixture
constant across load and reader-count sweeps. It confirms CPU-heavy execution,
not memory exhaustion, and measures a leaner compound semi-join plus boolean-only
array-existence evaluation. On the fixed fixture, two-reader completed throughput
at 50 offered QPS improved from 22.92 to 32.68, still with rejections. This changes
the qualification compiler, not `/v1`; broad scan work and model generalization
remain unresolved production-scale constraints.
The optimized concurrent growth retest completed 627/1,000 at its largest 50-QPS
stage (baseline 444/1,000), with all answers exact and all writes successful, but
373 rejections still prevent a 50-QPS qualification. Broad scans must next be
reduced through selective, snapshot-correct physical access paths.

The [selective access-path qualification](SELECTIVE_ACCESS_PATHS.md) implements
that mechanism for eligible string-equality array predicates, without another
service. Each element retains parent identity; every query checks index coverage
in its read snapshot and otherwise falls back to typed execution. Atomic deltas
cover explicit replacements/deletes. One-million-record tests demonstrate file
pruning and exact compound joins, not arbitrary-JSON or 50-TB qualification.
The implementation remains in the architectural harness: production publication,
budgeted automatic selection/building and sustained mixed-load tests remain gates.

[Batched index maintenance](SELECTIVE_MIXED_LOAD.md) now qualifies multi-record
atomic deltas in the harness and measures concurrent reads/writes plus file growth.
It reduces repeated per-record maintenance work; it does not introduce autonomous
batching or a multi-index publication coordinator. Mixed-load correctness and
admission capacity remain separately reported, including failed qualification runs.

The [snapshot-routing follow-up](SELECTIVE_ROUTING.md) evaluates a combined
transaction-local epoch/coverage lookup. Measurements did not establish a clear
benefit, so the simpler two-statement route remains the default. The comparison
enforces equal completed write targets, adds stage timings and post-write raw/typed
checks, and removes redundant oracle-only reads from both paths. It does not
introduce a cross-snapshot coverage cache.

The [deployment-capability follow-up](DEPLOYMENT_CAPABILITIES.md) adds a separate
reader broker and restricted PostgreSQL/object roles. This is a qualified internal
service slice, not the `/v1` migration or unknown-native-operation recovery protocol.

The [reader-boundary follow-up](READER_PATH_ENFORCEMENT.md) routes point reads through
registered workers and restricts direct read APIs to reference-test builds. This is
library enforcement, not complete deployment/credential isolation or enabled GC.

The [completion-journal follow-up](MAINTENANCE_RECOVERY.md) adds optional automatic
recovery for confirmed-finished compactions and a bounded cleanup preview. It does
not solve unknown-operation fencing or enable physical reclamation.

Latest maintenance slice: [automatic small-file merging](AUTOMATIC_COMPACTION.md)
uses a durable authority-v3 gate because DuckLake cannot atomically combine a
compaction with the publication fence update. It preserves history, blocks takeover
on uncertain maintenance, and does not yet reclaim physical storage.

Date: 2026-09-09

Status: replacement architecture direction selected; backend qualification in
progress. The running `/v1` application still uses the original embedded store.
This document does **not** declare the application production-ready or 50-TB-ready.

Runtime follow-up: the [separate local qualification VM](LOCAL_QUALIFICATION_VM.md)
now passes native reductions and two consecutive full core/fault regressions.
This unblocks continued qualification there without replaying the shared Desktop
kernel failure. It does not complete the physical-layout/capacity or retention gates.

Latest gate result: [sustained independent writes and guarded queries](SUSTAINED_LOAD.md)
exposed a native DuckLake fatal error with sequential writes and no readers.
The pinned DuckDB 1.5.5/DuckLake bundle clears that reproducer and sustained runs
on candidate and final images, with explicit maintenance transactions and
artifact-version checks. Full core/fault regressions pass on the final image.
The [capacity follow-up](CAPACITY_QUALIFICATION.md) now passes the unchanged local
offered workload without rejection using bounded publication windows and reused
guarded readers. Broad capacity, physical layout and finite retention remain open
gates. Fatal/internal engine errors still stop publication.

The isolated [write/publication slice](WRITE_PUBLICATION_SLICE.md) now implements
PostgreSQL authority/outbox, replay-safe lake publication, storage-conflicting
publisher epochs, and a freshness barrier. The [publication supervisor](PUBLICATION_SUPERVISION.md)
adds durable multi-tenant dispatch, backoff, and standby ownership. Neither replaces
the HTTP API or completes retention, service deployment, global admission, inferred
catalog publication, or scale gates.

The [mixed-query qualification harness](ARCHITECTURE_QUERY_QUALIFICATION.md) adds
clock-driven query traffic, independent exact-answer checks, hot replacements and
deletes, and 1/2/4/8-reader profiles. This begins gate 3 instrumentation; its small
fixtures, closed-loop writes, and raw-JSON layout do not complete the capacity gate.

## Decision and priority

Stop extending the single-file, application-wide gated storage architecture as the
production foundation. Scheduler fairness alone is not the next scaling milestone.
Preserve that implementation as a correctness reference while qualifying its
replacement. Feature expansion, new discovery agents, and model tuning wait until
the storage/execution decision gates below pass.

Keep Go, opaque tenant/record identities, automatic schema inference, lossless JSON
semantics, scoped descriptions, constrained query plans, and the independent
correctness/evaluation fixtures. Change ownership and execution boundaries first.

The target has a transactional write authority, durable bounded publication queue,
transactional analytical snapshots on object storage, independent query workers,
and independent maintenance capacity. There must be no application-wide lock held
for a scan, remote object read, compaction, or model call.

## Why the existing design is being replaced

The current `Store` has one connection and one admission gate. Query execution holds
the gate through result collection. Maintenance is admitted only when no foreground
work is active or queued; whole-catalog reclamation closes the database under that
gate. Raw payload eviction still leaves per-record metadata in the local catalog.

The unpaused named-volume test demonstrated maintenance starvation. The subsequent
bursty test's artificial idle window is not a production fix. The problem is not
evidence of DuckDB's maximum query throughput: these are application-imposed
serialization and ownership restrictions. See [the validation report](NAMED_VOLUME_VALIDATION.md)
and [store initialization](../../internal/records/store.go), [execution](../../internal/records/query.go),
and [scheduler](../../internal/records/scheduler.go).

## Target responsibilities

```text
                       Go API / authenticated tenant authority
                           |                       |
                     bounded writes          validated plans
                           |                       |
                 PostgreSQL write authority    query admission
                 heads + retry + outbox              |
                           |                  independent workers
                  bounded batch publishers          |
                           |                        reads
                           v                         |
                 analytical snapshot catalog <------+
                           |
                  immutable Parquet objects
                           ^
                           |
                  maintenance worker pool
```

PostgreSQL is the proposed write/control store. In the first backend candidate it
also hosts DuckLake metadata in separate namespaces. Keeping these in one local
PostgreSQL service saves infrastructure, not resource isolation: production must
budget connections, CPU, I/O, WAL, vacuum, and storage for both, and permit separate
instances without changing API semantics.

DuckDB becomes private analytical execution state inside workers, not the shared
mutable system of record. A worker may use a bounded connection pool; workers do
not share a writable `.duckdb` file. Multiple workers increase independent-query
capacity, **not** the capacity of a single distributed scan or join.

The Go publisher and maintenance roles can use the same built image with different
commands. They need separate resource/admission budgets, not separate codebases.
No Kafka, vector database, graph database, or general-purpose job platform is
required for the first implementation. A transactional outbox is sufficient to
test the write-to-publication boundary; its capacity is an explicit limit.

## Backend selection: qualify, do not assume

| Candidate | Fit | Blocking questions / decision |
| --- | --- | --- |
| Existing gated DuckDB catalog | Useful correctness oracle | Rejected as the shared production storage architecture. |
| PostgreSQL + DuckLake + independent DuckDB workers | Retains Go/DuckDB SQL and Parquet; delegates analytical snapshots and file lifecycle | Previous candidate; retain as evidence/oracle. Does not supply distributed single-query execution; superseded as next-work direction by the distributed plan. |
| PostgreSQL + Iceberg + Trino | Distributed execution and an established multi-engine table boundary | Selected next qualification candidate in the distributed plan. Must establish snapshot consistency across tables, exact JSON semantics, write publication, and operational cost before the full port; not a drop-in switch or backend approval. |
| PostgreSQL + ClickHouse serving storage | Alternative for demanding interactive analytical serving | Must prove replacement/delete visibility, multi-table consistency, arbitrary JSON/number semantics, and storage economics. Do not assume background deduplication gives exact current-record answers. |

DuckLake documents PostgreSQL catalogs for multi-user remote access and transactions
with snapshot isolation. Those match the desired process boundary. However,
DuckLake does not enforce primary/unique keys and documents conflicts involving
updates/deletes and compaction. These constraints drive the qualification gates;
they are not problems to hide with unlimited retries.
[Catalog choice](https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database),
[transactions](https://ducklake.select/docs/stable/duckdb/advanced_features/transactions),
[unsupported features](https://ducklake.select/docs/stable/duckdb/unsupported_features),
[conflicts](https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution).

Trino's Iceberg connector provides an object-storage/table-catalog boundary with
snapshot and row-change facilities. Its precise transaction and type behavior must
be qualified against our API, not inferred from SQL syntax compatibility.
[Connector documentation](https://trino.io/docs/current/connector/iceberg.html).
ClickHouse ReplacingMergeTree deduplication happens during merges; correct reads
need the appropriate query-time resolution as well.
[Engine documentation](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replacingmergetree).

This is a bounded decision process: if the first candidate fails a mandatory gate,
record the failure and qualify the alternative. Do not accumulate all candidates
as permanent services or implement a custom distributed SQL executor.

## Write authority and publication contract

1. Authenticate the tenant, canonicalize and bound the request, then use a short
   PostgreSQL transaction to resolve identity/revision checks, replace/delete the
   head, record the original retry response, and append its publication event.
   The event includes canonical payload text and metadata, not a lossy JSON-to-float
   conversion. Commit acknowledgment requires durable WAL under the configured
   durability policy. Process durability and replicated host-loss durability are
   different deployment promises.
2. All records of an existing atomic tenant batch commit together. Lock conflicting
   identities in deterministic order. A tenant commit counter can order publication
   initially, but is a measurable hot-tenant bottleneck, not an unlimited-throughput
   design. PostgreSQL sequence allocation alone is not commit order: publishers
   must never skip an uncommitted lower sequence and advertise a false watermark.
3. A bounded publisher consumes whole committed batches in order per ownership
   domain. It publishes replacements/deletes, required query metadata, and a stable
   applied-batch marker in one analytical transaction. Microbatching amortizes file
   creation without splitting the visible contents of an atomic API batch.
4. Only after confirming that transaction committed does it advance the PostgreSQL
   published watermark and release eligible pending payloads. A crash between lake
   commit and outbox acknowledgment must replay as a no-op, not another replacement.
   There is no assumed atomic transaction spanning PostgreSQL and the lake.
5. Lost commit responses require reading the stable applied marker and validating
   its content hash before retrying. Marker retention and outbox replay retention
   must be coordinated; deleting the evidence while replay is possible is unsafe.

PostgreSQL has MVCC and durable synchronous commit facilities; this is the reason
to delegate transactional coordination to it, not a claim that arbitrary SQL
transactions never contend or that one node has unlimited capacity.
[MVCC](https://www.postgresql.org/docs/current/mvcc-intro.html),
[commit durability](https://www.postgresql.org/docs/current/wal-async-commit.html).

### Writer ownership is a hard gate

Primary-key enforcement belongs in the transactional authority. Do not send
uncoordinated key replacements from API replicas directly into a lake without
enforced uniqueness. Start with one publisher per ownership domain, not one for
the entire deployment. Readers do not acquire its lock.

Automatic failover requires proof that a stale publisher cannot commit after a
replacement owner starts. A PostgreSQL advisory lock or timed lease by itself does
not fence an already-running transaction against another backend. Before enabling
failover, qualify backend-enforced fencing or confirmed termination/exclusion of
the old process. On ambiguous ownership, stop publication for that domain and apply
bounded write backpressure; never guess. The new
[slice](WRITE_PUBLICATION_SLICE.md) tests a same-transaction lake fence row against
stale in-flight and future publishers. This is not primary failover/restore or
operational supervisor qualification.

## Consistency: do not silently weaken `/v1`

The existing application promises immediate current reads and atomic batches.
Moving to asynchronous publication must not silently change successful responses
into stale analytical answers.

The proposed replacement API must distinguish a durable **write token** from a
published **query snapshot**. A token records acknowledged changes; a snapshot
records a queryable consistent state. They are not interchangeable IDs.

- Point reads use committed head state plus its pending payload or a safely retained
  immutable object reference. Concurrent replacement and garbage collection must
  not invalidate an in-flight read's referenced object.
- Default new analytical requests capture the tenant's committed watermark at
  admission, wait for publication to include it, and then pin a snapshot. They may
  fail with a bounded freshness timeout; they must not quietly use older data.
- An explicit caller-selected published-snapshot mode may trade freshness for
  availability. It returns the actual watermark and snapshot; it is not a default
  contract change. Previously bound plans either use their retained snapshot or
  fail explicitly, never advance invisibly.
- A follow-up pins the same retained snapshot unless the caller requests refresh.
  Data, catalog evidence, projections, and relationship joins must reference a
  compatible snapshot. Query-time automatic schema discovery cannot mix old data
  with new statistics and claim exactness.
- Cross-shard queries need a server-owned snapshot vector and an explicit consistent
  cut/publication protocol. Reading independently latest shards is insufficient.

Version and document token/snapshot and timeout behavior before replacing `/v1`.
The first end-to-end milestone must retain existing guarantees or explicitly expose
a separate versioned contract. No live API behavior is changed by this document.

## Partitioning and finite state

Route tenants to bounded ownership domains with versioned routing. Keep a tenant's
atomic write batches in one transactional shard initially. Large tenants can have
multiple analytical data partitions while retaining one write authority; splitting
that authority is a separate transaction/routing design, not a transparent hash
change. Benchmark hot tenants explicitly. No automatic migration with unfenced
old writers or duplicate readers.

An ownership domain maps to a bounded analytical catalog/table set. Do not put all
tenants' mutations in one globally contended table, and do not create an unbounded
catalog for every tiny tenant. Qualify the mapping and its metadata overhead;
domain boundaries must be represented in snapshot and routing tokens.

Choose stable partition keys based on tenant/domain and record-identity buckets,
not just ingestion time: replacing an old object must not scan every historical
time partition. Measure file sizes, clustering, pruning, replacement amplification,
delete-file growth, and cross-partition joins. Avoid one physical table/partition
per arbitrary JSON shape or field and avoid a full-file rewrite for each PUT.

PostgreSQL retains bounded pending payloads and identity/current-pointer metadata,
not all raw history and per-record/per-field analytical profiles indefinitely.
Identity metadata still scales with live and tombstoned IDs: estimate bytes per ID
and index/WAL/replica amplification. At 50 TB, the record count and average record
size matter as much as bytes. Finite retry/history retention needs an explicit API
contract before expiry; old retry keys must not become fresh writes silently.

For example, **if** 50 decimal TB represents logical JSON averaging 5 decimal KB
per live record, that is 10 billion records. Even an assumed 200 bytes of identity
metadata per record is 2 TB before indexes, WAL, replicas, and tombstones. These
are illustrative assumptions, not measured row sizes. This is why putting all
heads in one PostgreSQL node is not the approved 50-TB design either. Measure real
identity-state size and shard/cost requirements at gate 3; a failed budget requires
changing the authority layout or backend before the full port. Compressed archive
bytes, retained history, and live-record bytes must be measured separately.

Admission checks pending bytes, age, disk headroom, and per-tenant quotas. When
publication falls behind, reject new excess writes before acknowledging them.
Track WAL, temporary space, replication lag, and vacuum backlog as well as logical
payload bytes. A transactional outbox cannot be an unbounded replacement for S3.

## Automatic structure without losing JSON meaning

Preserve canonical raw JSON as an authoritative representation and project useful
paths into typed columns/array structures incrementally. The input API still needs
only tenant ID, record ID, and raw JSON; vendor-specific schemas remain fixtures,
not required ingestion schemas.

Maintain explicit missing/null/type distinctions, exact numeric representations,
and array element ancestry. Numbers outside a projection's exact domain use a
lossless fallback or explicit unsupported operation, never silent rounding.
The [integration fixture](INTEGRATION_CROSS_REFERENCE_TESTS.md) now demonstrates
rounding through `json_each`/numeric extraction on the pinned engine, despite exact
raw storage. A [bounded selected-path fallback](EXACT_NUMBER_FALLBACK.md) now uses
lossless Go parsing, exact DECIMAL-domain checks, and complete array ancestry for
small resolved candidate sets. Broad-query projection coverage and planner route
enforcement remain pre-port gates; raw numeric extraction is still unqualified.
An independent EAV row for every leaf is not the default physical layout.

The [evidence-aware query-session slice](SMART_METADATA_AND_PROJECTIONS.md) adds
bounded sample profiling, non-executable relationship evidence, temporary typed
projections reused within a pinned reader transaction, and shared session budgets.
It does not write persistent lake projections or infer executable joins. Durable
coverage manifests, automatic workload-based promotion, physical scan/spill limits
and global admission remain pre-port gates.

Follow-up: [durable learning](DURABLE_PROJECTION_LEARNING.md) now implements the
bounded record-set subset of manifests and automatic promotion/retirement.
[Stable metadata selectors and cached catalogs](SELECTOR_CATALOG_REUSE.md) extend
this to bounded metadata-selected membership without re-reading covered raw JSON.
It reuses the fenced publisher and requires exact source revision/hash coverage.
The remaining gates concern broad scopes, actual physical resource bounds,
reader-safe history reclamation and production load, not merely cache persistence.

Typed `LIST<STRUCT<...>>` or children keyed by record revision and full element
ancestry must preserve same-element predicates and nested-array scope. Flattening
two array fields independently and joining their values is incorrect. Deduplicate
record IDs only when the requested operation is a record count, not an element
count. Arrays and compound relationships remain part of the backend qualification.

Inference, description retrieval, and learned projections run from published data
with bounded work and explicit coverage/version metadata. Optional optimization
cannot prevent flush/publication/retention progress. Approximate profiling can
guide discovery, but cannot justify unsafe pruning or an allegedly exact answer.

## Maintenance, recovery, and isolation

Use table-format transactions for file publication rather than extending our
`CURRENT`/`RETIRE` local-file swap into a homegrown distributed table format.
Maintenance works on bounded domains, with reserved CPU/I/O and commit opportunities.
Conflicting publication may retry with a budget or briefly yield that domain's
publisher; it must not stop unrelated tenants or active readers.

Retention needs reader leases or another tested safe retention protocol, maximum
snapshot/query age, orphan grace periods, and coordination with retry/recovery
evidence. Snapshot expiration and physical deletion are distinct operations.
DuckLake requires both; a successful merge call is not evidence of reclaimed bytes.

The [reader retention guard](READER_RETENTION_GUARD.md) now implements conservative
domain-wide admission/draining and confirmed child-process exit before releasing
durable protection. This is an opt-in prerequisite, not a snapshot watermark or
GC authorization. Unguarded readers, publisher/recovery coordination and durable
orphan termination evidence must be addressed before enabling physical deletion.

[Expiration](https://ducklake.select/docs/stable/duckdb/maintenance/expire_snapshots),
[maintenance](https://ducklake.select/docs/stable/duckdb/maintenance/recommended_maintenance).

Each query worker has bounded concurrency, memory, spill disk, scan budget, and
wall-clock admission. Interactive and expensive asynchronous work have separate
queues. Per-tenant fairness prevents a large tenant from filling all slots. Native
engine cancellation must be measured; a context timeout is not proof of immediate
resource release. LLM calls never own a database transaction or writer lock.

The [runtime resource follow-up](RUNTIME_RESOURCE_LIMITS.md) adds creation-time
native limits, explicit Go scheduler limits, Linux process counters and fault-phase
markers to the isolated qualification. Its disk-headroom gate catches exhausted
Docker storage before the write-heavy suite. Neither this gate nor those small
lifecycle measurements establish global admission or resolve the prior RCU stall.

The [typed guarded-query boundary](GUARDED_QUERY_WORKER.md) now supplies bounded
request/response handling over registered private readers. All batch operations
share a snapshot; results are withheld until confirmed successful exit/release.
It preserves exact array and non-executable relationship evidence, but remains
opt-in. A dedicated worker deployment, all-reader enforcement and pool/concurrency
qualification must precede public API migration and physical cleanup.

The [dedicated read-only worker follow-up](DEDICATED_READER.md) supplies that
executable and a bounded client, but the expanded concurrent regression reproduced
a LinuxKit RCU stall. A focused pass is insufficient: runtime recovery and an
isolated kernel/native-library/configuration investigation are now blocking gates.
No production migration or physical cleanup is authorized by these results.

The [host-supervised runtime isolation harness](RUNTIME_ISOLATION.md) now separates
process startup, native engine startup, extension loading and guarded execution,
with bounded evidence and cleanup. Only process-startup baselines are newly
qualified; a different disposable runtime is required for native investigation.
The documented exit criteria preserve the capacity, retention, correctness and
operational gates below rather than equating a diagnostic pass with scale.

Production release additionally requires authenticated tenant authorization,
least-privilege reader/writer/maintenance credentials, network/TLS configuration,
backup/restore drills covering PostgreSQL **and** objects, compatible restore
watermarks, replicated acknowledgment policy, rolling-version tests, and observable
failure/backlog states. Local Compose tests establish none of host-loss HA by
themselves. Query worker loss should lose a request, not acknowledged data.

## Implementation sequence and stop/go gates

1. **Process/snapshot qualification (this change):** independent reader processes,
   concurrent publication, retained snapshot, atomic multi-table visibility,
   actual maintenance commits, array correlation, exact decimal and raw text,
   reopen and rollback. This is a small component test, not API correctness or load.
2. **Write/publication vertical slice:** PostgreSQL authority and bounded outbox;
   unchanged/replacement/delete/retry/atomic batch semantics; fenced ownership;
   crash before/after both commits; durable visibility barrier; no model required.
3. **Physical-layout and capacity decision:** realistic varied JSON, cold object
   reads, update-heavy hot tenants, joins, wide schemas, large arrays. Measure
   worker counts 1/2/4/8, sustained ingestion, offered versus completed query rate,
   queue/rejection rates, p95/p99, publication lag, metadata and bytes rewritten.
   Include a workload exceeding one worker's cache/memory. Decide whether DuckDB
   workers suffice or qualify the distributed/serving alternative **before** the
   full executor/catalog port. Do not extrapolate from the component probe.
4. **Maintenance and recovery gate:** continuous offered load, no client idle
   window; bounded maintenance age and queue growth over several retention cycles;
   physical bytes stabilize after churn. Kill workers/publishers, fail object and
   catalog access, test stale ownership, snapshot expiry, corrupt/missing objects,
   restore into a fresh deployment, and verify independent exact-answer oracles.
5. **Port and cut over locally:** replace concrete `*records.Store` dependencies
   with narrow write-authority, catalog-snapshot, and executor boundaries driven by
   the proven slice. Port inference/projections and run the existing contract suite
   differentially. Keep the old engine only as an oracle during transition. Local
   test data may be rebuilt; no silent migration of unsupported state.
6. **Resume product work only after the above:** run model evaluations against the
   new validated backend. Repeatable small/medium tests are regression gates, not a
   50-TB production claim. Larger representative benchmarks and operational drills
   remain required before an actual deployment at that scale.

Before gate 3, put numeric workload/SLO assumptions in a checked-in benchmark
profile: users versus simultaneous queries, record sizes/counts, raw versus
compressed 50 TB, tenant skew, updates/sec, ingest bytes/sec, freshness, query scan
sizes, latency and cost budgets, retention, RPO/RTO. Sweep loads to failure rather
than pick an easy passing point. Neither product names nor extra processes are
evidence that those targets are met.

## Runnable first qualification

See [tests/architecture/README.md](../../tests/architecture/README.md). This uses a separate
Compose project, PostgreSQL catalog and MinIO bucket/volumes, plus a Go test image.
It does not modify the app's Compose stack, credentials, records, or API.

The test uses the repository's pinned Go driver and records actual engine and
extension versions. Current upstream documentation can describe newer behavior;
capabilities must be tested against the artifacts we actually deploy. Production
promotion requires freezing extension artifacts/image digests and running the full
qualification for each upgrade. No development result here is backend approval.
