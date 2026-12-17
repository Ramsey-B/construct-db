> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Distributed JSON query architecture: implementation and qualification plan

Next-work override (2026-09-24): [native-engine qualification](NATIVE_JSON_ENGINE_DECISION.md)
takes priority over further bespoke file-plane capacity tuning. Historical results
below remain valid; a small engine test does not authorize production cutover or
relax any product/accuracy gate.

Deployment policy (2026-10-01): [backend portability](BACKEND_PORTABILITY_PLAN.md)
keeps the self-hosted candidate primary and Aurora an optional future alternative.
It does not revive this historical file-plane implementation or select a hybrid
hot/cold write path; those decisions require separate evidence.

Date: 2026-09-15

Product contract update (2026-09-19): [collection-first delivery and scale gates](COLLECTION_QUERY_DELIVERY_PLAN.md)
now govern the next implementation slices. Collections are first-class for the
new candidate; identity includes collection ID. Build a narrow end-to-end semantic
path alongside scale qualification, without relaxing production cutover gates or
silently changing the existing `/v1` contract.

Implemented product slice: [collection-aware raw storage](COLLECTION_RAW_STORAGE.md)
now preserves arbitrary JSON under tenant/collection/record identity, including
replacement/delete, pinned retrieval, collection-scoped profiling and split
compatibility. A 4,096-empty-collection registry uses two shared tables and two
initial tenant routes. This is isolated correctness/placement evidence, not API
exposure, populated-data scale or LLM query parity. The subsequent
[automatic profiling worker](AUTOMATIC_COLLECTION_PROFILING.md) now implements
coalesced slice jobs, source pins, persisted summaries and stale-result fencing;
complete uncertain-query recovery remains open.

[Bounded profile aggregation](COLLECTION_PROFILE_AGGREGATION.md) now implements
private merge-state persistence and immutable 16-child parent rebuilding. The
[durable catalog](DURABLE_COLLECTION_CATALOG.md) now adds automatic parent work,
split migration and bounded selected-collection retrieval. Broad metadata discovery,
field-sharded inference, scale qualification and LLM query parity remain open.

Query execution update (2026-09-22): the [generic relational slice](COLLECTION_RELATIONAL_QUERY.md)
now connects bounded catalog context to validated plans and exact distributed
results. [Selected string projections](COLLECTION_STRING_PROJECTIONS.md) add a
fresh-domain column path with coverage refusal, atomic replacement/delete and
split/rebuild compatibility. Fresh-domain transactional completeness counters
and snapshot-pinned proofs remove repeated coverage data scans. Conservative
string-metric slice pruning now shares one bounded manifest planning pass;
overlapping ranges, same-slice growth and multi-domain admission remain scale
gates. The layout is
deliberately narrow; neither automatic projection rollout nor large-data query
qualification is complete. Cost tests must
include coverage and maintenance overhead: compressible raw data can be cheaper
than its projection. Current capacity evidence and the automatic native-memory
trimming experiment are tracked in [mixed-load qualification](DISTRIBUTED_MIXED_MAINTENANCE.md).

[Bounded profiling pages](BOUNDED_PROFILE_PAGING.md) now fix the observed
wide-response failure using resumable source-bound cursor/sketch checkpoints.
They preserve job admission caps and do not qualify scan efficiency for arbitrary
large slices. That follow-up also specifies the pruning-directory and cross-domain
execution work still needed to replace the 16-source-slice query ceiling.

The first [collection query directory](COLLECTION_QUERY_DIRECTORY.md) now reuses
exact catalog membership under the publication lock and persists bounded selected
slices in reader pins. A 31-populated-route fixture passes with unchanged
selected-scope directory work. This removes all-tenant route enumeration for that
path. [Private value-range branch pruning](COLLECTION_VALUE_RANGE_DIRECTORY.md)
now also passes selective queries with 31 populated queried-collection routes.
The 16-slice limit applies after catalog pruning; hot-domain manifest planning caps
and broad execution still require architectural work.

The subsequent [physical query-space implementation](PHYSICAL_QUERY_SPACES.md)
now executes correct cross-domain counts/semi-joins and raw hydration, with exact
disjoint ownership and independent native table metadata. Physical domains still
need automatic versioned splitting/migration, and the bounded synchronous query
unit needs a larger-job execution layer before massive-scale claims are justified.
The [domain-growth follow-up](PHYSICAL_DOMAIN_GROWTH.md) adds durable historical
ownership bindings and retired-owner write fencing. The
[copy/catch-up worker](DOMAIN_MIGRATION_WORKER.md) now qualifies concurrent source
changes and publication crash recovery. [Verified activation](DOMAIN_ACTIVATION.md)
now adds the atomic switch and opt-in autonomous profiling/activation. A live
growth probe hit the file budget at 512 records without compaction.
[Automatic packing](MIGRATION_PACKING.md) now passes raw copy/read growth through
4,096 records. [Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md)
now passes complete catalogs, activation and exact cross-child joins/counts at
that rung. Automatic physical subdivision, source ingestion maintenance,
reclamation and sustained copy/query/profiling throughput remain unfinished.

[Mixed-load profiling measurements](PROFILE_LOAD_MEASUREMENTS.md) now establish
an architectural blocker, not merely an untested scale claim: at 4,096 records
(435,051 raw bytes), a profile processes 64.5× the rows of one full scan. With one
fixed-schema replacement per second, 99/100 fresh queries refuse and no profile
finishes during the 60-second load phase; historical pinned answers remain exact.
Prioritize single-pass bounded source work, finer-grained evidence invalidation,
query-local current-coverage admission and autonomous active-ingestion headroom
control. The measurement's explicit rebuilds are fixture-only. Do not promote the
candidate or raise capacity claims on the strength of correct refusals.

The [native file-unit follow-up](NATIVE_PROFILE_MAINTENANCE.md) now implements
single-pass bounded data reads with resumable per-file/delete evidence, reuse of
unchanged units, projection-proof query admission independent of pending inferred
catalogs, and an autonomous active-ingestion rewrite controller with backpressure.
The live correctness run passes seven recovery/exactness groups. The repeated
load probe measures 1× baseline data-row amplification and 70/71 successful fresh
queries at one replacement per second, with autonomous maintenance and no fixture
rebuilds. Inference remains mostly pending during that churn: compaction still
invalidates file evidence and causes repeated scans. Preserve evidence through
proven content-preserving rewrites or stable logical profiling units next.
Physical-unit growth, broad queries, large-schema coverage and massive-scale
throughput remain separate gates; no production promotion is implied.

[Automatic growth and evidence-preserving compaction](AUTONOMOUS_PARTITION_GROWTH.md)
now transfer complete profile evidence atomically through validated ingestion
rewrites, seed single-output-file caches without rereading JSON, and select durable
hash-prefix splits under row/byte and repeated-compaction pressure. Split recovery shares the existing
statement journal and owner fencing; children retain the original physical work
limits. Growth testing also exposed the synchronous 32-file query ceiling.
Selected-column additive counts now execute disjoint route batches under one pin;
related/distinct counts and general joins retain their original limits. This is
bounded partition growth, not automatic physical-domain placement or an unbounded
distributed query coordinator.
Local qualification reaches 12,288 records with exact current/historical results
and recovery after real process death. Mixed-load pressure splitting reduces
profiling scans but does not resolve continuous-update catalog freshness or
qualify production ingestion throughput. Those remain explicit gates, alongside
larger-scope joins/aggregates; no LLM accuracy conclusion follows from these tests.

[Catalog scheduling and admission fencing](CATALOG_FRESHNESS_SCHEDULING.md) now
yield blocked catalog steps to the profiler and recheck maintenance dependencies
after acquiring the domain lock, preventing a pre-lock statement snapshot from
missing an in-flight admission. Native cached evidence also preserves explicit
incompleteness consistently with the paged profiler. These are candidate
correctness/freshness changes, not removal of the remaining physical/query limits.

[Independent revision freshness and idle queues](INDEPENDENT_FRESHNESS_AND_IDLE_QUEUES.md)
replace writer-blocked observations with bounded independent sampling and expose
stage wall-time costs. Indexed scheduling hints now avoid empty claim transactions;
positive work still uses the original authoritative fences. The qualification
readiness check also uses one snapshot across profiling, catalog and maintenance.
This reduces a measured source of overhead; huge-data throughput remains unproven.

[Pinned profiling plans](PINNED_PROFILE_PLANNING.md) now reuse already-admitted
metadata/task plans between turns of the same durable pinned attempt. One entry
per worker is bounded and invalidated by changed source/generation/reader/route;
it is not reusable query evidence or permission to bypass delete coverage checks.
Per-write stage measurements separate ordinary publication from retry delays.
Automatic maintenance can continue one reserved job immediately under its existing
deadline/fences. Repeated local runs reduce inventory/planning work to about two
seconds per high-rate phase, but tail latency remains dominated by write
backpressure. Domain-wide maintenance/write exclusion is the next architecture
gate; cache/scheduling improvements do not remove it or prove massive-scale capacity.

[Optimistic slice repair](OPTIMISTIC_SLICE_REPAIR.md) now removes domain-wide
exclusion during the first private staging attempt. Admission protects the
selected slice under the domain lock. Publication either fences the unchanged
source or atomically abandons terminal private work and reserves one exclusive
retry against the latest source. This preserves concurrent writes but is only a
partial mitigation: busy domains can still pay for a second rewrite and a pause.
Qualify a maintained bounded reconciliation primitive before claiming the
maintenance/write architecture bottleneck is resolved.

[Revision admission](COLLECTION_REVISION_ADMISSION.md) now binds collection writes
to authoritative metadata heads. Unchanged payloads advance logical revisions
without new files or profile work; stale prepared writers are fenced even when
Iceberg bases are unchanged. A separate 100,000-head metadata probe reports storage
and lookup work, not massive-scale authority throughput or completed LLM querying.

Status: phase-0 implementation started; implementation and backend qualification
are **not complete**. The [isolated two-worker capability slice](../../tests/distributed/README.md)
passes small exact join/aggregate, array, replacement/delete and pinned-view
checks. Normal three-table publication measured 1,342 and 1,543 ms, missing the
one-second diagnostic. The [recovery follow-up](DISTRIBUTED_PUBLICATION_RECOVERY.md)
now qualifies known-query response-loss recovery and cooperative old-epoch
publication refusal, including real process interruption during a running query.
Exact attempt discovery also recovers committed lost-ID submissions while the
coordinator retains their history. The [atomic receipt slice](DISTRIBUTED_ATOMIC_RECEIPTS.md)
now recovers restricted raw and array-projection commits after engine restart/history
loss. A two-table view activates only after matching source/definition-bound
receipts and changed-parent checks; full-data oracles remain independent tests.
General uncertain-outcome failover, inferred multi-table coverage, retention and
scale remain unqualified.
Measurements still include one-second misses. Production
endpoints/data are unchanged; this is not a production or 50-TB readiness claim.

The [fixed-key growth qualification](DISTRIBUTED_PRUNING_QUALIFICATION.md) now
measures 4,096–65,536 unrelated array elements, repeated mutations, compaction,
sorting and 4/64-bucket layouts. Explicit target-key predicates remove a wasteful
whole-target MERGE scan, but **fixed bucket counts still produce growing selective
read/validation work**. Neither sorting nor compaction fixed that in these samples.
The completed comparison passed 767 checks; it is not a massive-scale pass.

The [bounded routing qualification](DISTRIBUTED_ROUTING_QUALIFICATION.md) now
implements immutable directory roots, indexed key-path lookup, bounded leaf
copy-on-write, atomic two-leaf raw/array publication and a budget-triggered split.
The same point/candidate work stayed fixed across 1/4/16 physical shards and
100,000 unrelated directory entries. One 2,050-parent candidate split into
1,048/1,002-parent children with exact oracle agreement and retained old reads.

A subsequent repeated run **exhausted the coordinator Java heap**. Its failed
report is retained. Reduced query-history retention is now deployed; three fresh
routing runs passed 966 SQL checks on one uninterrupted coordinator at unchanged
CPU/memory limits. Query retention settled to 50 entries. This is a short-repeat
mitigation result, not root-cause proof or sustained/concurrent capacity evidence;
heap pressure is still significant.

The [native scan follow-up](DISTRIBUTED_NATIVE_SCAN_QUALIFICATION.md) now qualifies
identity partitions inside logical Iceberg tables instead of a SQL table per
slice. Across 1/16/128 real partitions (262,145 parents), broad aggregates and
joins remain at 3/4/5 stages with no per-slice UNION; point reads scan one file
and one manifest. Repeated runs passed after correcting a JSON intermediate-array
precision bug caught by an independent exact-decimal expectation. A controlled
partition split and atomic raw/array/routing publication also pass. The final
85-check run includes wrong-account and missing/null/empty-array regressions;
129 receipt/recovery checks also passed after the projection correction.

Prefer that native partition boundary for the next candidate, but do not combine
its guarantees with the old table-per-leaf path without integration. Next gates:
**shared-table batched publication/commit throughput**, much larger manifest-list
and mixed-load tests, and durable recovery/finite history. Independent publishers
cannot safely share tables merely because they own different slices. Sustained
heap/concurrency/freshness and the generic inference/LLM port remain unqualified.

## 1. Decision and non-negotiable outcome

The [shared-table publication follow-up](DISTRIBUTED_COHORT_PUBLICATION_QUALIFICATION.md)
now exercises bounded concurrent acceptance, a serialized table-pair publisher
and pinned reads during partial commits. Exact grouped key predicates improved
observed 128-record service p95 from 4.125 to 1.501 seconds without readers and
6.719 to 2.813 seconds with readers. This is short-run evidence, not a controlled
capacity estimate. The optimized overload case still refused 11/16 requests and
had 10.613-second publication-lag p95. This motivated the bounded group-commit
follow-up below; do not hide the write bottleneck with a larger queue or unsafe
parallel publishers. Recovery/retention, sustained load
and the generic LLM port remain open. Production `/v1` is unchanged.

The [group-commit follow-up](DISTRIBUTED_GROUP_COMMIT_QUALIFICATION.md) now persists
bounded contiguous request groups, retains originating revisions when coalescing,
and activates one verified vector and group watermark atomically. In the initial
48-request comparison, grouping improved observed throughput from 52.26 to 90.69
record operations/s and accepted 12 rather than 8 requests at unchanged queue and
engine limits. It still refused 36/48 requests; this is not a scale qualification.
The repeat passed 659 SQL checks, including a four-request partial-commit barrier;
the paired longer-burst throughput was 50.17 versus 90.89 operations/s and lag
p95 was 10.330 versus 5.912 seconds. All accepted work drained in both runs.
Next isolate native commit/validation costs and test byte-bounded work/fan-out,
grouped recovery and finite-history steady state before the API/LLM port.

The [cost/growth follow-up](DISTRIBUTED_COHORT_CAPACITY_QUALIFICATION.md) now halves
physical verification input through exact single-pass multiset comparison and
tests larger byte-bounded inputs and heavier arrays. Corrected race-enabled
comparisons improved observed 128-record throughput from about 90–101 to
102–116 operations/s; 512-record requests reached 181–207 but had roughly
9–11-second publication lag. Packed raw input improved a planning sample but
not end-to-end throughput. These are diagnostic results, not an intrinsic engine
ceiling or a massive-scale pass. Redundant driver-side JSON validation has also
been removed; normal-build capacity must be measured separately from race runs.

The subsequent normal-build capacity run **failed when worker 1 was OOM-killed**
under its unchanged 1,536-MiB cap. Earlier cases reached about 216–222 operations/s
with readers, but those are partial measurements from a failed run. The failed
group remains fenced after its raw commit; four accepted requests are pending.
The surviving worker was also near its container memory cap despite a 768-MiB
heap limit. Whole-process memory attribution/bounds, steady-state load and safe
native grouped recovery now take priority over further throughput tuning.

The [memory follow-up](DISTRIBUTED_MEMORY_QUALIFICATION.md) attributes a substantial
part of idle retention to class metadata and tests a bounded compiled-expression
cache at the original resource limits. Capacity runs now automatically collect
cgroup lifetime peaks, OOM/limit-hit events and JVM process identity, and fail
the measurement when evidence is missing or peak headroom falls below 5%.
This is an acceptance gate, not production memory admission or grouped recovery.
With a 640-MiB heap and 256-MiB metaspace budget, three uninterrupted local runs
passed 2,249 SQL checks and the memory gate, with no OOM/limit-hit events and all
new queues drained. Worst peak headroom was about 8.7%; peaks still rose between
runs, so long-term steady state remains unqualified. The old failed view remains
readable, but its four pending writes are still fenced. Next priorities are
history-independent native grouped recovery and sustained-load/maintenance
qualification, not treating this mitigation as a 50-TB capacity result.

The [native grouped recovery follow-up](DISTRIBUTED_GROUP_RECOVERY_AND_SOAK.md)
now qualifies receipt-bound raw/array commits after total response and query-history
loss, including fresh-process activation and refusal of absent/wrong receipts.
It does not solve automatic replay of an unproven write. The
[write-plane reassessment](DISTRIBUTED_WRITE_PLANE_REASSESSMENT.md) keeps the
Go/PostgreSQL/object-store/distributed-SQL split, but treats literal-heavy
microbatch MERGE ingestion as a reference path. The next architectural experiment
must use bounded file-based inputs and prove expected-base fencing at the real
catalog commit boundary, before a broad production API/inference port.
The 15-minute receipt-bearing soak passed exactness and memory gates but refused
32 of 226 requests; five-minute-window publication-lag p95 grew from 12.87 to
28.13 seconds. Current data/delete files reached 1,643 for about 2.9 MB. The
write-boundary experiment is now the priority, not further microbatch tuning.

The [first file-based writer slice](../../tests/fileplane/README.md) now passes the
local interoperability/correctness and catalog-fencing gates, including recovery
after committed-child death and safe retry of a fenced uncommitted attempt.
Its pinned Iceberg Go dependency/toolchain live in an isolated test module.
The [file-plane growing-table run](DISTRIBUTED_FILEPLANE_SOAK.md) now publishes
all 226 offered requests over 15 minutes, with 721-ms publication-lag p95, 632
passing concurrent exact checks and passing full final raw/array and memory gates.
It is not a controlled A/B with the SQL writer. Read p95 grows from 2.44 to 7.51
seconds as data and files accumulate; 920 current files hold only about 7.1 MB.
The [identical-logical-data comparison](DISTRIBUTED_FILEPLANE_LAYOUT.md) now passes:
query p95 improves from 8.05 to 2.30 seconds for the fresh bulk layout, with exact
raw/array equality and unchanged resource limits. The accumulated layout has
avoidable cost, though file count, delete history and clustering change together.
Bounded online delete/metadata maintenance is the next gate, not adopting the
offline copier as production compaction. Trino's manifest-metadata API also has an unresolved null-summary
compatibility issue. This is not a production writer or a 50-TB qualification.

The [partitioned maintenance probe](DISTRIBUTED_FILEPLANE_MAINTENANCE.md) identifies
a concrete stop gate: the actual compaction worker reads only three selected
Parquet files, but preparing the same two-data/one-delete rewrite grows from
16 to 61 to 397 metadata opens with 1/16/128 unrelated partitions. Exact old/new
snapshots pass; the 32-open preparation budget correctly rejects larger cases
without a catalog change. Do not port this rewrite path unchanged or build a
production scheduler around it. A manifest-scoped preparation implementation,
including metadata-byte bounds and commit fencing, is now the critical path.

The [native-maintenance follow-up](DISTRIBUTED_NATIVE_MAINTENANCE.md) now passes
the same local growth/correctness gate through the existing Trino/Iceberg rewrite
implementation with implicit manifest merging disabled: 11 metadata requests
and three selected Parquet reads at every tested size. Native defaults still hit
142 metadata requests at 128 unrelated partitions. Use the scoped native primitive
as the integration candidate, not an Iceberg Go fork or another service. Metadata
byte growth, commit fencing/coherent publication and sustained mixed-load
maintenance remain required; this is not yet production online maintenance.

The [fenced-adoption slice](DISTRIBUTED_MAINTENANCE_ADOPTION.md) now passes local
integration tests: native output is prepared in private aliases, then both table
pointers, commit receipts and the published snapshot pair change atomically
through the unchanged catalog guard. Stale owners/bases, partial-transaction
failure, concurrent replacement/deletion, late private writes and committed-child
death are covered. This is still in the isolated module. Bounded history,
private-alias lifecycle and repeated mixed-load maintenance cycles are now the
next critical scale gate, before enabling autonomous scheduling.

The [logical lifecycle slice](DISTRIBUTED_FILEPLANE_LIFECYCLE.md) now bounds
snapshot history through 20 exact replacement/compaction/expiration cycles and
retires completed staging aliases without purging shared files. Independent
reader/unknown-outcome roots, a reader-arrival race and operation-bound retention
recovery are covered. Extending to 40 cycles exposes growing array manifests:
the unchanged 12-manifest budget fails at cycle 34. Address that bounded
maintenance gap, physical reachability reclamation and SQL ledger retention
before sustained-load/autonomous-loop qualification. No massive-scale or LLM
accuracy claim follows from the passing 20-cycle correctness test.

The [bounded partition-rebuild follow-up](DISTRIBUTED_PARTITION_REBUILD.md) now
addresses that specific growth path: dangling equality deletes are removed by a
native private-alias partition clear/restore, then atomically adopted. The
100-cycle repair passes with at most five current manifests; 1/16/128 unrelated
partitions have constant measured object-request counts and zero unrelated
manifest-entry reads. Empty-partition, partial-stage and oversized-admission
checks pass. This requires bounded physical maintenance units, not arbitrarily
large tenant rewrites. Metadata-byte growth, physical reachability reclamation,
durable-ledger lifecycle and realistic mixed-load qualification remain gates.

The [mixed-maintenance workload](DISTRIBUTED_MIXED_MAINTENANCE.md) now combines
fixed-arrival ingestion, two pinned exact readers, and automatic serialized
rebuild/retention. A five-minute run completed all 9,728 mutations, 954 queries,
and 38 maintenance cycles with no refusal or remaining queue. Current metadata
plateaued, but the overall run **failed the existing coordinator memory-headroom
gate** (96.6% lifetime peak, already breached at its first sample). Preserve that
failure. An idle diagnostic subsequently reclaimed about 180 MiB of freed native
memory. Setting `MALLOC_ARENA_MAX=2` now passes two five-minute repeats plus a
twice-rate short run without intervening restart/GC/trim: 21,504 mutations,
1,803 exact queries and 84 maintenance cycles, coordinator peak unchanged at
87.0% after warm-up, and zero refusals. The same process/cgroup identities and
resource limits are verified across reports. This mitigates the observed local
headroom blocker, not all possible native growth or long-lived production load.
Physical-partition splitting under sustained mixed load still needs qualification;
finite object/ledger history and generic inference/LLM qualification remain open.

The [routed file-plane foundation](DISTRIBUTED_ROUTED_FILEPLANE.md) now separates
physical slices from tenant/record identity in that same Go writer and bounded
rebuild path. Two exact runs preserve 34 unrelated data files and two necessary
delete files; actual commits reject stale routing versions. A null-versus-empty
array projection bug exposed by the independent oracle is fixed. Native cleanup
also retires obsolete delete references in unrelated slices, so metadata growth
with many dangling deletes remains a required test. Atomic raw/array/directory
split publication and versioned selective reader pins are now implemented in this
writer path. Local tests pass root and nested splits, transactional rollback,
process-death receipt recovery, stale writers, post-split replacement/deletion,
exact aggregates/joins, retained old readers and empty physical stages. The latter
use validated no-op metadata candidates with unchanged snapshots. No new service
was added. Next wire budget-driven split admission into the maintenance strand
and qualify hot-slice growth and directory/native-metadata work under load.
These small fixtures are not an autonomous-splitting or massive-scale pass.

Qualify **Go + PostgreSQL + S3-compatible storage + Trino/Iceberg** as the
replacement architecture. Replace the DuckLake/DuckDB production candidate's
execution/table-management boundary; keep the existing implementation as a small
correctness reference. Do not run both analytical backends permanently or build
a distributed SQL engine inside the Go application.

The product remains a system that accepts huge amounts of varied, unnormalized
JSON, automatically develops useful structure and semantic metadata, and lets an
LLM ask complex, exact questions without reading or embedding the entire dataset.

Required capabilities:

- New-candidate input requires tenant ID, collection ID, caller-owned opaque record
  ID and JSON, not a supplied schema. Optional descriptions improve discovery.
  Vendor-specific adapters are test fixtures, not requirements for acceptance.
- Complete replacement, explicit deletion, duplicate-ingest suppression where
  content is unchanged, revision checks, retry safety and finite history.
  Do not rename replacement semantics to a partial-merge "upsert" operation.
- Schema inference and evolution across heterogeneous documents, nested arrays,
  missing/null distinctions, mixed types and exact numeric values.
- Complex filtering, aggregates, grouped aggregates and multi-source joins,
  including compound relationships and large-to-large joins within one tenant.
- Automatic, budgeted metadata discovery and physical optimization. Neither
  routine optimization nor ingestion requires manual trigger scripts.
- Bounded model context; server-validated plans; exact execution and provenance.
  Ambiguity, missing coverage, unsupported semantics and exceeded budgets are
  explicit outcomes, not successful but incomplete answers.
- Horizontal ingestion and query capacity, online ownership growth, controlled
  retention and measurable cost. Many small tenants do not substitute for one
  truly large tenant in the qualification.

There is no promise that every arbitrary JSON shape is immediately understood,
or that every arbitrary exact query has constant cost. Unknown schema/meaning
must not prevent lossless ingestion; readiness for particular query operations
is a separately measured capability.

## 2. Why this change, and what evidence carries forward

[The scale audit](SCALE_LIMITS_AND_DECISION.md) identifies fixed segment routing,
base-row and receipt bounds, serialized publication, and single-node execution.
Generation pruning removes historical-file reads but has not qualified capacity.
Thirty exact growth checks reach four million parents; the fixed-output related
query still grows from 104 to 376 ms. These are reasons to change execution
boundaries, not proof of an engine's universal size limit.

Preserve the existing raw/typed/array oracles, negative cases, failure reports,
schema evidence, descriptions, relationship contracts and model question sets.
Existing tests count as reference evidence only: they must run against the new
backend before they count as its qualification.

Trino distributes query stages across workers. Iceberg provides the table format
for the object-storage boundary; it is not another running service.
[Trino execution model](https://trino.io/docs/current/overview/concepts.html)

## 3. Components and ownership

| Component | Responsibility | Boundary to preserve |
| --- | --- | --- |
| Go API and query service | Existing input contract, tenant/scope authority, lossless JSON, planning, validation, admission, result shaping | The LLM cannot choose tenants, physical tables, credentials or arbitrary SQL. |
| Go publication workers | Consume durable batches; infer/project changed records; apply replacements/deletes; reconcile retries; publish ready views | Parallel across ownership domains; deterministic order within a domain; no deployment-wide publisher. |
| Go maintenance/learning workers | Compact, update statistics, build/drop derived access paths, expire safe history, discover metadata | Autonomous, bounded resource queues; never share a global lock with reads. |
| PostgreSQL | Record revision/current-pointer authority, bounded pending changes/retries, routing, semantic metadata, published-view registry; separate Iceberg catalog namespace | No permanent mirror of all raw history; per-record metadata and catalog commit load are measured scale costs. |
| S3-compatible storage | Compressed raw data, Parquet tables, staging and optional exchange spill | Immutable object lifecycle tied to committed references and live reader protection. |
| Trino coordinator and workers | Distributed scans, joins, grouping, sorting and execution statistics | Coordinator schedules; workers exchange data. Go does not combine arbitrary local answers. |

All Go roles may share one binary/image with different subcommands. An optional
model endpoint remains outside the storage-critical path. Its absence must not
block ingest, discovery without models, or caller-authored structured queries.

Initial local services: one PostgreSQL, existing S3-compatible service, one Trino
coordinator, configurable workers, and the Go roles. Use the Iceberg JDBC catalog
in PostgreSQL initially; the upstream catalog requires metadata initialization
and warns about version compatibility. Pin and test the exact catalog schema.
It does **not** support Trino materialized-view management: managed projections
and summaries below are ordinary versioned tables maintained by our workers.
[JDBC catalog requirements](https://trino.io/docs/current/object-storage/metastores.html#jdbc-catalog)

No Kafka, Spark, separate search/vector/graph database, REST catalog server or
second analytical serving store in this first candidate. A demonstrated blocking
requirement may justify a replacement/addition through a recorded decision, not
an automatic accumulation of products.

## 4. Data representation and inferred structure

Keep three logical representations, with explicit derivation and coverage:

1. **Canonical raw record:** tenant, record ID, revision, delete state, content
   hash, collection ID, optional source scope and original JSON bytes. Preserve
   whitespace and exact number tokens in the new collection API; derived structures
   do not overwrite raw documents.
   Large archived bodies live in compressed object batches, not one permanent
   PostgreSQL payload or tiny bucket object per revision.
2. **Queryable projection:** stable field IDs, typed values and presence/type
   information for useful paths. Retain raw data for unprojected fields. Use
   compatible schema cohorts with bounded table counts, not a table per document
   shape/field or one infinitely wide sparse table.
3. **Derived structures:** array membership/element tables, relationship-key
   projections and exact summaries justified by actual query workload. Each has
   a definition version, source coverage, readiness state and maintenance cost.

Projection rules:

- A path becoming numeric in some documents must not cast existing strings or
  silently erase unsupported values. Track missing, null, type and usable value
  separately; infer type unions and publish capability changes explicitly.
- Use lossless Go parsing and tested exact SQL numeric domains. Do not route
  arbitrary integers/decimals through float64. Out-of-domain aggregate arithmetic
  must have a proven exact implementation or return a capability error; a small
  Go fallback is not a solution for unbounded full-dataset queries.
- Preserve element identity, full nested-array ancestry, order and multiplicity
  where the operation needs them. Deduplicated membership projections may serve
  existence tests only with a semantic proof; they cannot implement element counts
  or sums that need duplicates. Avoid Cartesian flattening of independent arrays.
- Field names, paths and record IDs are opaque values, not SQL identifiers or
  expressions supplied by users/models. Server-owned identifiers and bound values
  are compiler responsibilities.
- Backfills run against a pinned source view, then catch up committed deltas and
  verify completeness before readiness publication. A sampled schema profile is
  evidence for discovery, never proof that a projection covers every record.
- Ordinary row changes and schema/partition evolution are available through the
  connector, but their exact mappings must pass our tests; use Iceberg v2 for the
  initial candidate, not experimental v3 features.
  [Connector capabilities](https://trino.io/docs/current/connector/iceberg.html)

## 5. Write, publication and read contracts

### 5.1 Durable ingestion

Keep the existing authority semantics where they apply: short PostgreSQL
transactions atomically accept a record batch, update heads/revisions, store its
retry response and enqueue its publication event. Validate the whole atomic
batch before acknowledgment. Exact unchanged content/metadata must not create
unlimited new analytical versions merely because it was observed again.

Pending bytes, oldest age, WAL/disk headroom, tenant quotas and retry retention
are bounded. For larger bodies, stage durable compressed objects before committing
their references; unreferenced staging objects need grace-period cleanup. A write
must not acknowledge an object upload that can disappear before publication or
a point read. The small initial test may use bounded inline pending bodies.

New-candidate identity is `(tenant_id, collection_id, record_id)`; the legacy
tenant-wide API requires an explicit migration, not reinterpretation. Never parse
integration details out of caller IDs. Internal routing uses a versioned directory and a sufficiently
wide hash/range, with collision-safe full identity checks. It must not inherit
the first-hash-byte routing scheme.

The fixed-key growth experiment made this a near-term qualification requirement,
not deferred operational tuning. The routing fixture now exercises a directory-
selected physical slice whose data/file budget does not grow when unrelated
slices are added. It covers raw/array data, absence/deletion, full identity checks
and an atomic split; it is not yet a generic supervised ingestion implementation.
Measure lookup/planning metadata, not just rows after filters; a selective data
scan that enumerates all manifests/tables is still an unbounded access path.
Splits must publish the routing epoch and complete snapshot view together and
refuse stale-route writes. Preserve atomic batches across physical slices within
an ownership domain; physical partitioning does not itself authorize changing
the transaction contract. General joins/aggregates must still reach every required
slice through the distributed backend and retain exact oracle coverage.

Do not ship the fixture's table-union SQL generator as the massive-scale planner.
Increasing shard count must not create an unbounded SQL string/stage graph or
enumerate all fragments for selective questions. Broad scans need a backend-
supported, bounded-description scan interface over the relevant fragments. The
native partition experiment now demonstrates that interface at 128 partitions.
It does not prove constant metadata work: the snapshot's manifest list still
grows. Prefer partitions within a bounded set of logical cohort tables over a
table per slice, subject to the shared-table publication and metadata gates.

For shared tables, a published descriptor must pin the routing root and one
coherent table-snapshot vector. Leaf routes select partition IDs, not arbitrary
per-leaf snapshots that one global scan cannot represent. Serialize/batch cohort
publication initially: otherwise a snapshot may incorporate another publisher's
unvalidated changes. Measure this commit authority as a potential throughput cap;
do not assume per-slice parallel ownership removes the table-level bottleneck.

Do not map every new ownership domain to another SQL table and silently restore
the unbounded UNION problem. Logical cohort boundaries, write authorities and
physical slices are separate decisions. If serialized/batched shared-table
publication cannot meet measured ingest demand, qualify a stronger commit
protocol or revise the boundary before porting the production API.

### 5.2 Parallel ownership and atomic batches

Start qualification with a single commit authority per ownership domain and
multiple domains. The domain, not the whole tenant/deployment, is the scalable
unit. Distinguish ownership domains, Iceberg tables/partitions, and Trino execution
splits; they are not interchangeable concepts.

Keep existing atomic batches inside one transaction domain initially. Before
splitting a tenant's write authority, implement explicit cross-domain batch
coordination or a separately versioned contract that rejects unsupported batches
**before any member is acknowledged**. The accepted current contract must not
silently become a collection of independent writes. This is a mandatory large-
tenant migration gate, not hidden behind a different hash function.

Avoid global counters/locks on every write. Capture commit-ordered prefixes per
domain; PostgreSQL sequence allocation alone is not commit order. Measure hot-key,
hot-domain, catalog and table-level commit contention separately.

### 5.3 Publication state machine

Proposed logical state transitions:

```text
durably accepted batch
  -> prepared job (input prefix, hash, owner epoch, definitions)
  -> table commits confirmed and reconciled
  -> complete raw/projection/relationship coverage verified
  -> published-view pointer atomically advanced in PostgreSQL
  -> pending data eligible for bounded retirement
```

Initial writer route: Go submits bounded, set-based Trino DML for staged batches,
using revision-aware replacement/delete logic and deduplicated source inputs.
Do not issue a SQL commit per record, or manipulate Iceberg metadata files by hand.
Select the concrete staging format/client in phase 0 and pin its dependencies.

Iceberg commits are table-scoped; do not port the old DuckLake multi-table
transaction assumptions. Queries read only explicitly published snapshots, never
whatever happens to be the latest version of each table. Build a view descriptor
containing immutable table identities/snapshot IDs, schema/projection definitions,
coverage and source commit prefixes. Publish that descriptor only when all parts
represent an allowed consistent cut. Keeping a vector of unrelated snapshots is
not sufficient to prove that cut.

For the first protocol, a candidate view includes only contiguous committed
prefixes per domain. Every projection must cover exactly those source prefixes;
declared cross-domain batch groups are included all-or-none, and any declared
commit dependencies must also be included. Store these checks with the prepared
view, then compare-and-swap its parent view/routing epoch to activate it. A routing
or dependency mismatch requires rebuilding the candidate, not taking unrelated
latest snapshots. This is a defined application publication view, not a claim of
automatic serializable transactions across PostgreSQL instances. Stronger atomic
batch requirements must be implemented and tested before multi-instance cutover.

Persist deterministic job IDs/hashes, input revisions, Trino query IDs, and
confirmed output snapshots. Each table step needs demonstrable replay safety and
commit attribution; guessing a job's snapshot with `MAX(snapshot_id)` is forbidden.
When acknowledgment is lost, reconcile the committed effect before replay.
Prevent an older replacement or deletion from overwriting a newer revision.
Later jobs must not absorb unverified partial commits into a published view.

**Stale-writer safety is unresolved until tested for this backend.** A PostgreSQL
lease cannot fence a Trino/Iceberg write already in flight. Phase 0 must establish
backend-enforced exclusion or confirmed quiescence plus reconciliation before
handoff. Initially stop publication on ambiguous ownership; do not automatically
activate a replacement publisher. The old DuckLake fence-row test is not proof
for Iceberg, and revision comparisons alone do not solve multi-table publication.

### 5.4 Query freshness and snapshot retention

- Distinguish durable write tokens from queryable published-view tokens.
- Default fresh queries capture the required committed prefixes, wait for a
  complete compatible publication, then pin that view. A timeout is an explicit
  freshness failure, not permission to return older data as current.
- Explicit historical/published-view queries may choose a retained older view;
  responses disclose its identity and freshness. Follow-ups stay on the same view
  unless a refresh is requested. Existing `/v1` invalidation behavior is not
  silently changed to this new wire behavior.
- Pin every referenced table snapshot and semantic definition for query lifetime.
  Trino supports reads by snapshot ID; qualify schema changes and multi-table
  joins using that facility.
  [Snapshot reads](https://trino.io/docs/current/connector/iceberg.html#time-travel-queries)
- Admission must register the reader before reclamation can race with snapshot
  selection. Use durable cross-process leases and a safe GC protocol; a lease
  timeout alone does not prove a query stopped. Coordinate cancellation, terminal
  state and retention grace. Under uncertainty, delay deletion and backpressure
  writes rather than delete live data or accumulate history without limit.

## 6. Distributed query and LLM boundary

Introduce a backend-independent typed logical plan with a versioned capability
matrix. Reuse current validation where correct, but do not claim the existing
DSL already represents every required SQL feature. Add IR operations and their
independent goldens before exposing them to the planner.

Required target semantics, delivered in phase 2:

| Family | Required qualification |
| --- | --- |
| Predicates | Boolean combinations, missing/null/type checks, exact comparisons, supported ranges, scoped string/version/date interpretations without guessed coercion |
| Arrays | Same-element correlation, independent existential groups, nested ancestry, empty/missing/null arrays, duplicate-preserving element operations |
| Joins | Inner/left/semi/anti, multi-hop, compound keys, duplicate targets, many-to-many cardinality and unmatched records; mutations on both sides |
| Aggregation | Record/element/relationship count domains, exact distinct, group-by, filtered aggregates, sum/min/max/average with explicit numeric/null/overflow semantics, HAVING, aggregate-after-join |
| Composition | Subqueries and aggregate-then-join; ordered results/top-k with deterministic ties; window operations added through explicit capability tests, not unvalidated SQL escape hatches |
| Follow-ups | Snapshot-bound relational/result handles; do not send millions of matching IDs into model context |

Do not sum local `COUNT(DISTINCT)` values or average local averages blindly.
The distributed engine owns global relational execution, and tests must verify
the actual generated plan preserves multiplicity and count domains. Relationship
joins are not authorized simply because two observed values happen to match.

Retain provider-neutral planning, scoped field cards, descriptions, relationship
evidence and bounded context. Include relevant capability/coverage information;
models never supply physical placement or privileged execution settings. A query
service compiles the validated IR into tenant-restricted, snapshot-bound SQL,
submits it to Trino, enforces deadlines/budgets and returns typed bounded results
with provenance. No direct model SQL execution.

Keep user descriptions at tenant-wide, subset and field scopes, with revisioned
resolution and explicit conflicts. Preserve optional declared compound
relationships, namespace constraints and join multiplicity. Automated discovery
records evidence/confidence and distinguishes suggestions from admitted semantic
meaning. Common strings/booleans alone do not imply entity identity; legitimate
low-cardinality lookup relationships need scoped evidence or declarations.
Optional exploration agents may propose annotations; they cannot redefine
semantics or publish a new access path without validation and policy approval.

This plan does not change model providers/prompts or select a new paid model.
Backend execution accuracy and natural-language interpretation accuracy remain
separate acceptance metrics.

## 7. Automatic optimization and bounded cost

Use the existing Go worker/supervisor pattern with durable jobs in PostgreSQL.
Run it autonomously; no manual optimization command is required in normal use.

Record query fingerprints and actual costs: selected fields, predicates, joins,
scan bytes/files, shuffle bytes, CPU-seconds, memory/spill, queue delay and result
size. Maintain tenant/domain budgets and a bounded candidate queue. Build a
projection, sorting layout, relationship-key table or exact summary only when
expected workload benefit justifies storage, build and ongoing update costs.

Candidates progress through proposed/building/verifying/ready/retiring states.
Readiness requires complete source/definition coverage at a published view.
Replacement/delete, schema drift and relationship changes update or invalidate
that coverage. Failed optimization leaves the validated baseline path available
when it fits budget; it must not change the answer. Use cooldowns and rollback
to avoid repeatedly rebuilding from a few anomalous queries.

Use ordinary managed Iceberg tables for summaries under the initial JDBC catalog.
Do not assume built-in incremental materialized-view maintenance. Also do not
derive a complete change stream from the connector's `table_changes` function:
it documents restrictions with delete files. Consume the authoritative outbox
and retained source snapshots instead.
[Change-function limitation](https://trino.io/docs/current/connector/iceberg.html#limitations)

Separate interactive queries, expensive analytical jobs, publication and
maintenance through admission/resource groups; measure shared CPU/I/O contention.
Large exact queries may need an explicit asynchronous job path, not silent
approximation. Trino resource groups and optional task retry support are building
blocks to qualify, not proof of end-to-end fairness or write idempotency.
[Resource groups](https://trino.io/docs/current/admin/resource-groups.html),
[fault-tolerant execution](https://trino.io/docs/current/admin/fault-tolerant-execution.html)

## 8. Finite state, splitting and recovery

Separate current live data, retained history, pending updates, retired-but-pinned
files and orphan staging in every storage report. Compact current data and delete
files under budgets; expire snapshots only when no published/replay/reader
reference requires them. The user issues deletions: add no source-disappearance
or integration deletion-detection subsystem.

Specify retry-token validity and tombstone retention before deleting their
evidence. Expired retry tokens must not silently execute as fresh writes. Safe
collection needs replay and resurrection rules; do not retain every receipt or
tombstone forever. Include raw batches, derived tables, metadata, WAL and replicas
in amplification/cost estimates.

Online domain split/move must: pin a routing epoch; copy a validated view; catch
up ordered changes; verify exact contents/coverage; fence old writers; atomically
activate new ownership; retain old reader views until safe retirement. Queries
deduplicate by proven ownership, not best-effort retries across old/new routes.
Partition evolution alone is not this write-authority migration protocol.

Multiple domains in one PostgreSQL instance are only a first local prototype.
Measure bytes/indexes per live ID, WAL/commit rate and metadata contention, and
qualify placement across PostgreSQL instances before claiming massive write scale.
No single tenant-global counter, manifest scan or catalog table should be assumed
unbounded. Hierarchical immutable view descriptors should resolve only relevant
domains while proving complete requested scope; broad queries may still need
broad metadata and compute.

## 9. Local implementation seams and API compatibility

Planned paths below are deliverables, **not files already implemented**:

| Area | Planned change |
| --- | --- |
| `tests/distributed/compose.yaml` | Isolated PostgreSQL namespaces, S3 prefixes, coordinator, 1/2/4 workers and Go qualification service; no AWS dependency |
| `tests/distributed/` | Go generators/oracles, capability/fault/scale tests, version/resource manifests and bounded host runner |
| `internal/queryplan/` | Extract/version backend-neutral IR, semantic checks and capability negotiation from existing compiler seams |
| `internal/execution/trino/` | SQL compilation, client/session settings, execution statistics, cancellation and bounded result decoding |
| `internal/publication/` | Prepared jobs, per-table reconciliation, view registry and retention integration; adapt useful `internal/authority` code without importing its lake-transaction assumptions |
| Existing `internal/api`, `internal/planner`, `internal/records` | Keep request/semantic behavior; introduce tested interfaces before switching any runtime path |
| `testdata/measurements/` | Immutable reports identifying engine/catalog/client versions, image digests, schema, seed, resources and failures |

Configuration overrides cover object endpoint/bucket, image versions, worker
count/resources, model provider/endpoint and test profiles. Local defaults must
not call AWS or paid models. Use the isolated `colima-json-qualification` context
for local Docker work; the known problematic default VM is not a test target.
Check host/VM memory and disk before launch. Pin compatible image/client versions
in phase 0 instead of inventing versions in this plan. JDBC initialization is a
versioned migration, never ad-hoc mutation of catalog tables during normal writes.

Preserve these existing HTTP operations while the replacement is isolated:

- `PUT /v1/records`, `POST /v1/records/batch`: complete replacement / atomic batch.
- `POST /v1/records/delete`, `POST /v1/records/delete-batch`: caller-directed deletion.
- `POST /v1/records/get`: exact current point read, including accepted pending data.
- `POST /v1/catalog/fields/search` and existing scope/description operations.
- `POST /v1/queries/plan`, `/validate`, `/execute`: existing validated boundary.
- `GET /v1/storage/status`: existing diagnostics, with versioned extensions later.

Document new publication status, explicit snapshot mode and optional query-job
submit/status/cancel contracts before implementation. Expose them in a separately
versioned candidate API where existing behavior cannot be preserved. Do not add
an import endpoint: migration scripts can use the write API as requested.

## 10. Sequenced delivery and stop/go gates

All phases below are planned. Prefer early capability/scale failure to a full
application rewrite around an unsuitable backend. Stop a failed gate, preserve
its report, and diagnose it; do not change deadlines, fixtures or completeness
requirements until the original test passes or a contract change is explicit.

### Phase 0 — smallest backend viability spike (first implementation task)

Build isolated Compose and a Go runner. Use two small heterogeneous sources and
their array projections. Prove exact reads, compound distributed join, grouped
aggregate, replacement/delete, explicit snapshot reads and compatible schema
change. Verify the pinned versions, JDBC bootstrap, S3 connectivity and Go client
without depending on a model.

Exercise one accepted batch through raw plus derived tables, lost write response,
partial multi-table commit, replay and stale-writer interruption. Establish commit
attribution and the publication/retention protocol. Benchmark one-second fresh
publication immediately. No production port if this boundary is unsound.

Exit: runnable, repeatable capability report and explicit list of unsupported
operations; zero incorrect successful answers; a verified recovery protocol.
If ownership exclusion or snapshot attribution cannot be proved with the selected
writer route, stop and revise that route before proceeding.

### Phase 1 — architecture kill test before broad feature port

Use one large logical tenant split across physical data, not just independent
tenants. Reuse million-parent fixtures, then grow beyond the last four-million
stage as local resources permit. Force matching join keys onto different data
partitions; inspect execution statistics to prove multiple workers participate.
Run large-to-large joins, common predicates, independent arrays and exact grouped
aggregates while both join inputs change.

Run 1/2/4 workers at fixed total worker CPU/RAM to expose distribution overhead,
then at fixed resources per worker to measure real scale-out. Account for the
coordinator, Go, PostgreSQL and storage resources separately. A larger Trino
deployment is not a same-resource victory over the old four-CPU/two-GiB probe.

Carry forward the fixed-arrival 10/10/25-QPS, 64-record-per-second publication
test: two-second arrival deadline, one-second query p95 and publication deadline,
zero wrong answers/errors/rejections/late writes for acceptance. Repeat accepted
profiles three times on fresh fixtures; keep failures. If a different profile is
needed, report it separately rather than retroactively passing this gate.

Predeclared scale-out target for sufficiently large parallelizable workloads:
four workers at fixed resources per worker achieve at least twice one-worker
accepted throughput at the same query/freshness gates in three repetitions.
This is an engineering acceptance target, not a prediction or product SLO.
Also report CPU-seconds/answer, scanned/shuffled bytes and cost efficiency; more
resources buying more throughput does not automatically make each query cheaper.

Run separate curves for fixed matching sets with increasing unrelated data,
fixed selectivity, target cardinality, schema/field cardinality, file/catalog
count, skew and tenant count. Keep cold/restart versus warmed results distinct.
Record resource exhaustion as a limit of that profile, not proof of a universal
dataset maximum. Local Compose cannot establish multi-host network scaling.

Exit: evidence of exact distributed execution, scalable accepted throughput,
work/selectivity curves and acceptable update/maintenance cost. If freshness or
interactive serving remains unsuitable, record a backend decision before adding
a hot serving tier or proceeding with the application port.

### Phase 2 — generic JSON and semantic feature parity

The collection-first delivery plan's bounded profiler and narrow semantic vertical
slice may proceed alongside phase-1 scale experiments. Full API migration/cutover
still requires all architecture gates; a small end-to-end pass does not waive them.

Implement the target IR/compiler matrix and automatic cohort/projection inference.
Replay all existing exact-number, arrays, scoped descriptions, compound keys and
negative coverage tests. Add heterogeneous and evolving fixtures from the user's
integration domains (Intune, Entra, Okta, CrowdStrike, Defender, AWS and GCP), plus
unrelated commerce, finance-like exact decimal and operational event domains.
Use synthetic API-shaped data; pin reference versions when generating fixtures.

Make mismatched schemas, unsupported numeric domains, missing projection coverage,
fan-out duplicates, ambiguous relationship roles and malicious strings explicit
test cases. Compare small random datasets with an independent lossless Go oracle,
not just two SQL engines that might share the same semantic mistake.

Exit: feature/capability matrix shows what runs exactly and what must abstain;
all required supported families pass against the candidate backend. No vendor-
specific hardcoded relationship path can count as generic support.

### Phase 3 — parallel publication, resharding and steady-state survival

Implement autonomous dispatch/recovery, bounded retry state, physical reclamation,
durable reader protection, writer handoff and online split/move. Test all crash
boundaries in section 5, coordinator/worker interruption, orphan staging, long
readers, disk pressure and target-key mutations. Cross-domain atomic batch
behavior must pass before a tenant's write authority is split.

Run at least an hour of mixed traffic and beyond ten maintenance/retention cycles,
including restart and repeated resharding. Accepted backlog age/bytes and obsolete
storage must stabilize within configured bounds. Compare pre/post full record and
projection contents; counts alone cannot detect all corruption.

Exit: exactness plus bounded lag/storage and recoverable failures; measured
identity/catalog overhead and tested placement across authority domains. An
hour-long local test is a milestone, not long-term/host-loss production proof.

### Phase 4 — autonomous learning and end-to-end question evaluation

Enable the bounded optimization loop and relationship/description discovery.
Verify automatic build, catch-up, readiness, invalidation, rollback and retirement
without manual triggers. Measure real workload benefit and update amplification.

Run existing and new question suites against the new backend: multi-hop joins,
aggregate-after-join, anti-joins, independent/correlated arrays, compound IDs,
follow-ups, unseen field names/domains and changing schema. Include held-out
fixtures and repeated trials. Measure correct answered questions, wrong answered
questions, appropriate abstentions, over-abstention, model tokens and database
cost separately. Syntactically valid plans are not correct interpretations.
Any wrong successful answer in the mandatory regression corpus blocks cutover;
100% abstention is not success. All deterministic mandatory supported questions
must execute, and the accepted model-suite answer coverage must not regress
against the frozen baseline. Record model/version changes separately.

### Phase 5 — shadow integration and controlled cutover

Adapt interfaces into the Go API only after earlier gates pass. Replay writes
through the candidate, run shadow queries at matched source revisions, and verify
raw/projection/results and recovery. Do not compare independently changing latest
views and call differences query errors. Migrate with existing write endpoints;
keep authoritative replay data and a documented rollback boundary.

Expose explicit freshness/snapshot semantics with compatibility tests. Selectively
enable the candidate only after coverage and retention are verified. Keep the old
backend as a test oracle, not a permanently dual-written dependency. Rollback is
permitted only if the rollback target has caught up or writes are safely paused
and replayed; changing an environment variable alone is not safe rollback.

Exit: all mandatory scale, correctness, recovery, freshness and feature gates
pass; deployment limits and remaining risks are explicit. No 50-TB claim without
representative data/metadata, multi-host measurements and an end-to-end cost model.

## 11. Priority and document precedence

Start with phases 0 and 1. Do not spend the next iterations polishing the old
segment layout, adding new models, or building a wide application port before
the early architecture gates. Identity metadata growth, multi-table publication,
writer exclusion and freshness are first-class stop conditions.

This plan supersedes the independent-DuckDB-worker direction as the next backend
to qualify in [PRODUCTION_ARCHITECTURE.md](PRODUCTION_ARCHITECTURE.md) and the
next-work sections of [SCALE_LIMITS_AND_DECISION.md](SCALE_LIMITS_AND_DECISION.md).
Their historical results remain intact. Preserve the broader product requirements
in [LLM_NATIVE_JSON_QUERY_PLAN.md](LLM_NATIVE_JSON_QUERY_PLAN.md),
[PLANNER_CONTRACT.md](PLANNER_CONTRACT.md),
[LLM_TEST_SUITE.md](LLM_TEST_SUITE.md), and
[RELATIONSHIP_DECLARATIONS_AND_AGENTS.md](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md).

Upstream references were checked on 2026-09-15. They document available mechanisms,
not qualification of our application. All proposed phases, paths, protocols and
thresholds above are project design/acceptance decisions unless explicitly cited
as upstream capabilities.
