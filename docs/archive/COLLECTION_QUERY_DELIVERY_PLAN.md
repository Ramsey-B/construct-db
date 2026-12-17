> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Collection-first JSON querying: delivery contract and scale gates

**Next-work authority (2026-09-25): [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md).**
Engine correctness, one integrated product path, then horizontal scaling replace
the incremental-tuning sequence below. Historical consistency requirements are
being separated from mandatory single-statement correctness; existing APIs are
not changed by this qualification plan.

Latest integration: [maintained structure and semantic admission](NATIVE_MAINTAINED_METADATA.md)
automatically maintain bounded schema shards and validate consulted native types
at execution, allowing value-only writes during planning. A separate structured
review precedes accepted answers. Local tests pass; live-model improvement and
tag/storage/query economics remain unqualified. Current statistical metadata,
catalog lifecycle and distributed capacity are still required before cutover.

Previous integration: [the scoped native pipeline](NATIVE_PIPELINE_QUALIFICATION.md)
now runs authority writes through inferred schemas and validated proposals to
exact native results, with a qualified narrow scalar-column strategy. The local
provider is scripted; the separate first approved hosted run passed 6/10 cases,
with two incorrectly accepted empty answers. Semantic reliability remains open. Incremental
metadata, value-update-compatible admission, and array/join physical execution
are required before broad scale qualification or public API cutover.

Native write gate update: [per-record authority/recovery](NATIVE_RECORD_AUTHORITY.md)
now passes competing writers, lost responses, real process death, stale lease/label
replay and autonomous Compose recovery. This is single-record correctness, not
bulk write capacity. [The native query compiler](NATIVE_QUERY_CONTRACT.md) now
enforces a documented typed-filter/array/compound-join/count/integer-sum subset,
with exact raw output and current-statement coverage. The integrated metadata/LLM/native
query path and type-preserving columnar execution remain next; native and control-plane scale-out
must still be measured together before production promotion.

Scaling update (2026-09-25): [bounded collection profiling](PAGED_COLLECTION_PROFILING.md)
implements resumable per-collection evidence pages with snapshot completion,
replacement/delete/restart fencing and explicit absence proofs. The unchanged
1,030-populated-collection acceptance test now passes profiling, discovery and
exact scripted execution, without increasing query caps or adding a service.
Original failures remain retained. [Native conjunction qualification](CONJUNCTION_DISCOVERY_SCALING.md)
at 100,000 synthetic cards remains a separate metadata-only result. Next gates:
sustained wide-schema mutation plus concurrent querying, physical work admission,
metadata write/retirement costs, and reserved semantic accuracy variants. Neither
result establishes production-scale readiness; public API integration remains open.

Accuracy gate update (2026-09-25): the [populated-catalog challenge](DISCOVERY_PRESSURE_EVALUATION.md)
repair now passes 12/12 supported executions and 12/12 safe negative outcomes at
6/38/134 populated collections with the same model and unchanged expected answers.
The original 1/12 score and three wrong-output-entity plans remain recorded.
The isolated candidate adds exact required-field checks, bounded schema comparison,
and collection-bound output intent; no new service or API integration. Next gates:
reserved semantic variants, common-field posting saturation, and concurrent-write
coverage. These development results do not establish production-scale readiness.

Architecture priority (2026-09-24): [qualify a native replacement data plane](NATIVE_JSON_ENGINE_DECISION.md).
The collection/query contract below remains unchanged. Native replacement must
pass raw fidelity, coverage, array/join, revision-authority and historical-pin gates
before API integration; an isolated engine pass is not product completion.

Answer-quality priority: [schema-pressure evaluation](SCHEMA_PRESSURE_ACCURACY.md)
now exposes and fixes global top-k fields crowding out caller-scoped fields.
The first live ladder has nine exact supported answers and two negative-case
failures. Next: bounded authorized collection/relationship discovery and hard
semantic negatives, then executor integration. Small scoped-context results do
not qualify retrieval work or accuracy across an arbitrarily large catalog.

[Indexed structural discovery](INDEXED_COLLECTION_DISCOVERY.md) now adds bounded
collection-candidate lookup and automatic schema-term maintenance using existing
PostgreSQL. Whole-tenant metadata freshness currently gates discovery; removing
that availability barrier and integrating authorized model-driven probes remain
required before claiming scalable unscoped natural-language querying.

[Published views and bounded discovery planning](PUBLISHED_DISCOVERY_PLANNING.md)
now remove that barrier for discovery/draft planning, preserve versions across
value-only updates and admit execution only after an atomic version/coverage
check. Six deterministic discovery-to-query cases pass. A revised four-call live
run passed IT discovery-to-exact-results but failed commerce discovery (one of two
cases). Failures are retained. Bounded index-grounded refinement now passes local
replays of both commerce probe failures; grounding work stays bounded in the
100,000-entry metadata ladder. The subsequent live grounded-feedback run passed
both development cases in five calls, including commerce refinement from observed
index terms. Next: untuned cross-domain accuracy/negative cases against growing,
populated catalogs, then concurrent-change and scalable-executor qualification.
Automatic relationship inference and sustained exact-query availability remain open.

Date: 2026-09-22

This is the product-facing companion to [the distributed architecture plan](DISTRIBUTED_JSON_ARCHITECTURE_PLAN.md).
It supersedes optional collection identity for the **new candidate**, not the
existing `/v1` wire/storage contract. Neither production migration nor 50-TB
readiness is implied by an isolated qualification test.

Implementation update: [bounded collection profiling](COLLECTION_PROFILING.md) now
provides the Go identity/profiling contracts, live pinned-slice mutation tests and
constant-retained-state qualification through one million generated records.
[Collection-aware raw storage](COLLECTION_RAW_STORAGE.md) now adds scoped writes,
replacement/deletion, pinned exact retrieval and online split compatibility in the
isolated file plane. [Automatic durable profiling](AUTOMATIC_COLLECTION_PROFILING.md)
now coalesces publication-triggered slice jobs, persists generation-bound summaries,
and tests process recovery and split invalidation. Unknown remote submission still
fails closed. [Collection revision admission](COLLECTION_REVISION_ADMISSION.md)
now rejects stale/conflicting writes, suppresses unchanged payload rewrites and
preserves pinned logical revisions. Collection API exposure, finite authority
history and the full general-purpose query/API integration remain unfinished.
[Mergeable profile evidence](COLLECTION_PROFILE_AGGREGATION.md) adds private leaf
checkpoints and a bounded 16-child aggregation operator. The subsequent
[durable catalog](DURABLE_COLLECTION_CATALOG.md) adds automatic parent scheduling,
generation-fenced split migration and bounded, view-bound field-card retrieval.
Sparse splits now skip proven-empty collection/child pairs; automatic pruning
reclaims empty non-root checkpoints with delete/recreate fencing. The 18-collection
split fixture dropped from 470 to 38 retained nodes. Indexed metadata growth
experiments are component evidence, not populated-data capacity qualification.
Broad ranked discovery, field-sharded inference and query/API integration remain open.

[The first generic relational slice](COLLECTION_RELATIONAL_QUERY.md) now executes
string equality, same-element array predicates, record counts and related-record
semi-joins against the distributed raw store. Six IT/commerce cases and three
negative model cases pass with the configured model. This is a small development
evaluation with an 8-MiB raw-scan ceiling, not a projection-backed scale pass or
held-out accuracy claim. [Selected string projections](COLLECTION_STRING_PROJECTIONS.md)
now add an opt-in fresh-domain path: atomic raw/selected publication, same-element
filters, exact record counts and semi-joins without raw JSON parsing, coverage
refusal, and rebuild/split compatibility. Definitions are immutable and explicitly
enrolled in this slice. Two-phase raw retrieval now resolves selected IDs against
pinned routing, rather than admitting all tenant raw files. A populated growth
probe reaches 8,192 background records across 16 slices with exact concurrent
pinned reads during replacement/deletion; it is not a large-data qualification.
Fresh projected domains now also maintain exact completeness counters during
publication and capture them in reader pins, eliminating repeated coverage data
scans. Independent root-row audits check rollback/retry, no-op, replacement,
deletion and projection-budget failure; historical evidence remains snapshot-bound.
Automatic field selection/backfill, richer typed layouts, larger populated domains
and sustained combined collection/model-path load remain gates; the eight-pin
domain limit remains unchanged.

Capacity update: the original no-restart fixed-schema repeat in
[mixed-load qualification](DISTRIBUTED_MIXED_MAINTENANCE.md) failed coordinator
memory headroom at 98.1% despite exact results and zero refused writes. A native
allocator diagnostic recovered about 138 MiB without changing Java heap use.
The new automatic-trimming profile passes three five-minute runs, including a
quiet warmed repeat, with load-run coordinator lifetime peak at 87.1% and unchanged
resource/gate limits. The quiet repeat records 241-ms publication-lag p95 and
1,019 exact queries. A host-compilation-confounded latency run and post-run
diagnostic peak of 88.25% are separately preserved. Longer combined workloads
remain required. Neither these short passes,
the nine model cases nor metadata index bounds qualify production scale.

## Product contract

Users create collections, write arbitrary JSON with opaque record IDs, retrieve
the original JSON, replace/delete records, and query authorized collections using
natural language. No vendor adapter or user-authored schema is required.

New-candidate record identity is `(tenant_id, collection_id, record_id)`. Collections
are first-class scope and lifecycle boundaries; names may change without changing
their stable IDs. Record IDs may repeat across collections and tenants. Never
infer collection/account identity by parsing record IDs. Physical slices, tables
and ownership domains are implementation details, not collections. Do not create
one table per field, shape, collection, or slice without measured justification.

Replacement replaces the complete document; it is not a partial merge. An
unchanged replacement must not generate indefinite duplicate analytical data.
Explicit deletion, revision checks, bounded idempotency and lossless retrieval
remain required. Raw bytes should be preserved in the new collection API; typed
projections and inferred interpretations never overwrite the supplied document.
Pack raw records in compressed object files with an addressable current-record
index; neither a permanent PostgreSQL payload mirror nor tiny objects per revision
is the intended massive-scale layout. Measure locator/index bytes per live record.

Migration must explicitly map old tenant-wide records into collections and detect
conflicts. Do not silently reinterpret existing IDs, scopes, pinned plans or retry
keys. The legacy API remains unchanged until a versioned migration passes tests.

## Inferred catalog

Maintain collection-scoped structural paths with stable field identities, full
array ancestry, observed type unions, document presence, occurrence/null counts,
format evidence, distinct-value estimates and bounded representative examples.
Format recognition is an observation, not an instruction to coerce values or an
assertion of business meaning. Keep exact numbers out of float64 conversion.

Samples are optional, policy-controlled and off in the initial profiler. Private
sketch hashes are not anonymized samples and must not be supplied to models.
Model-facing field cards expose bounded evidence, coverage and freshness, not
entire raw datasets or unlimited schema catalogs. Start with lexical field and
description retrieval; embeddings of small metadata are optional.

Each profile is tied to a collection, definition version and immutable source
slice/view. Rebuild only affected bounded slices after replacement/deletion;
replace their summaries rather than adding obsolete values forever. Mergeable
summaries may use a bounded-fanout hierarchy. Do not pretend ordinary distinct
sketches support exact subtraction. A collection-wide re-scan on every write or
catalog lookup is not an acceptable implementation.

Bound record bytes, parser work/depth, field/path count, scalar hashing, sketch
entries, samples, output bytes and concurrent jobs. Field/path growth is an
independent scale axis. When profiling exceeds its budget, lossless storage must
still succeed; publish explicit incomplete evidence and schedule/refuse unsupported
query preparation. Missing fields in incomplete evidence are not proof of absence.

## Relationship discovery and execution

Use type/format-compatible field shortlists, compact value-set evidence and bounded
exact checks. Do not compare every pair of fields or persist every scalar occurrence
in a global field/value index. Typed projections and array-element relations serve
queries; lightweight sketches serve candidate discovery.

Score directional containment, target uniqueness, source repetition, match count,
namespace/account constraints, missing coverage, contradictions and drift. Do not
use symmetric overlap or high cardinality on both sides as a universal rule.
Low-cardinality lookups can be legitimate; shared booleans/statuses alone do not
identify entities. A score is not a calibrated probability or a foreign-key proof.

Store observed, suggested, declared and execution-admitted relationships separately.
Executable definitions name source/target scopes, typed component pairs, role,
join direction, multiplicity, null/normalization policy and version. Transformed
keys require deterministic allowlisted/versioned transformations and independent
tests; prose such as “construct a CPE” alone cannot execute. Product identity does
not supply missing evidence that a product is installed on a particular device.

Optional background model exploration runs autonomously once enabled, within
durable call/token/scan budgets. It can propose descriptions and relationships.
Policy may auto-publish tested low-risk annotations; arbitrary semantic claims
cannot become executable merely because an agent is confident. Preserve user
authorship, explicit conflicts, evidence provenance and invalidation on drift.

## Query/result contract

Question → bounded catalog retrieval → typed logical plan → server validation →
snapshot-bound distributed execution → structured JSON results.

SQL is internal. The server owns tenant/collection scope, physical placement,
execution limits and supported operators. The LLM never synthesizes result rows.
Record-selection queries return original matching documents, with optional related
documents in explicitly named roles. Aggregates return typed result objects.
Specify record versus element versus relationship counts; avoid accidental join
fanout. Same-element array conditions must retain ordinal ancestry.

Responses carry snapshot/catalog versions, freshness, complete/partial status,
result shape and continuation or asynchronous-job handles. Never label a truncated
page as the complete result. Follow-ups keep server-side relational/result handles,
not millions of record IDs in model context. Plan validation cannot prove natural-
language intent; held-out question accuracy is a separate mandatory metric.

Planned versioned API families (not implemented endpoints): collection CRUD;
collection-scoped record POST/PUT/GET/DELETE and bounded batches; paginated schema/
field cards; scoped descriptions and relationship declarations/proposals; query
submission/status/results/cancellation/follow-up. Publish OpenAPI only as each
contract is implemented; do not advertise design-only routes as usable `/v1` APIs.

## Delivery sequence: functionality and scale together

The next projection milestone is **automatic, cost-aware activation**, not adding
more storage engines. The fresh-domain selected-string path establishes correctness,
but users must not need to author these definitions in the eventual product.
Use bounded query/field counters to propose candidates, compare measured raw and
projected cost (including coverage checks, writes and maintenance), then backfill
bounded pinned slices. Activate a version only with complete source-bound coverage;
concurrent mutations must be caught up or invalidate that activation. Preserve old
definitions for pinned readers and retire them under the existing lifecycle fence.
Incomplete/unsupported fields must remain explicit refusals, not cheaper wrong
answers. Compression and array fanout are independent cost axes: the September 22
tests include a compressible negative case where projections cost more.

Run populated growth and concurrent collection/profile/projected-query workloads
before relaxing the present slice/file/reader caps. Raising those constants or
calling a metadata-only million-record probe a data-scale result is not a scale
solution. The passing quiet warmed memory repeat complements, but does not replace, those
gates or the planned hour-long mixed run.

The first populated projection ladder (512 / 2,048 / 8,192 background records)
keeps selected raw retrieval at one 1,810-byte file while tenant raw files grow
from 618,021 to 9,114,536 bytes. It deliberately puts unrelated records in other
slices; this proves routing-based pruning, not arbitrary point-read performance.
The same-element array trap, duplicate matches and cross-tenant collision have
independent answer oracles. Three concurrent readers across six mutation rounds
remain exact, with bounded rebuilds **between** rounds and profiling settled before
preparation. This is not continuous fresh-catalog availability under sustained load.

The remaining measured scan slope is explicit: selected-file bytes grow from
about 75 KB to 422 KB. The transactional completeness follow-up removes the
separate full coverage scan for fresh enrolled domains; the 8,192-record
left-record fixture drops from 846,460 to 423,964 engine-reported processed bytes
including raw retrieval. This is not a wire-byte or general cost guarantee.
Counters are updated atomically with mutations, survive split/rebuild, and are
copied into bounded reader pins; they are not a cached boolean or sampling.
Older domains keep scan validation until a source-bound migration exists.
The first physical pruning implementation now uses pinned Iceberg string bounds
to exclude whole slices and inventories manifests once per query. It requires
complete publication proofs and retains all data and equality deletes in selected
slices; independent field bounds never establish array-element correlation.
The growth suite includes both disjoint ranges crossing the old full-inventory
byte limit and a same-element negative control that must retain all left slices.
See [projection qualification](COLLECTION_STRING_PROJECTIONS.md) for actual
evidence and unchanged budgets. Native Trino pruning is measured separately,
not credited twice. Prioritize same-slice/overlapping-range growth and bounded
multi-domain planning/admission before presenting this as cheap massive-scale
querying. Broad exact aggregates can inherently require distributed scans and
must expose their cost.

The wider pruning fixture exposed an intermittent response-byte refusal. The
[bounded profiling follow-up](BOUNDED_PROFILE_PAGING.md) now implements pinned,
byte-bounded reads with atomic cursor/sketch checkpoints and explicit oversized-
record refusal. Actual wide records pass process-restart and full-stream evidence
comparisons without increasing the client limit. Paging may still reread files;
scan efficiency and larger individual records remain separate gates. The same
document specifies the remaining source-bound pruning and distributed execution
work. The first [collection-membership directory](COLLECTION_QUERY_DIRECTORY.md)
now reuses exact catalog trees and pins bounded selected slices with their source.
Queries pass with 31 populated tenant routes and unchanged selected-scope directory
work. This removes the all-tenant enumeration rejection for sparse selected
collections. [Private value-range branch pruning](COLLECTION_VALUE_RANGE_DIRECTORY.md)
now admits selective queries when the queried collection itself occupies 31 routes,
before applying the unchanged 16-admitted-slice limit. Native metadata growth
within hot domains and broad distributed execution remain unfinished scale work.

The first [physical query-space executor](PHYSICAL_QUERY_SPACES.md) now implements
cross-domain semi-joins and counts with disjoint ownership, pinned source vectors
and origin-bound raw hydration. Four independent physical domains return correct
cross-boundary results, and unrelated-domain metadata growth is isolated. This
is a bounded synchronous unit (64 fresh domains maximum), not automatic domain
growth or a durable broad-query scheduler. Those are the next architectural gates;
do not treat within-table route splitting as a fix for global table manifests.
The [physical-domain growth sequence](PHYSICAL_DOMAIN_GROWTH.md) now implements
ownership-bound historical queries and retired-owner write refusal. A
[bounded, restartable copy/catch-up worker](DOMAIN_MIGRATION_WORKER.md) is also implemented.
[Verified activation](DOMAIN_ACTIVATION.md) adds the atomic cutover and optional
autonomous controller. The actual file-growth ladder hits per-slice read refusal
at 512 records without compaction. [Automatic packing](MIGRATION_PACKING.md) now
passes raw copy/read growth through 4,096 records with crash recovery.
[Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) now passes
complete catalogs beyond the former 1,024-record cutoff, activation and exact
cross-child joins/counts at 4,096 records. The subsequent
[profiling load probe](PROFILE_LOAD_MEASUREMENTS.md) confirms unacceptable repeated
work and freshness at that size: 64.5× row-scan amplification and 99/100 fresh
refusals during one fixed-schema replacement per second. All returned answers
remain exact, but that is not sufficient availability. Next implement single-pass
bounded scans, finer-grained evidence replacement, query-local current-coverage
admission and autonomous active-ingestion maintenance, then repeat the probe
without fixture rebuilds. Retained native metadata growth, physical-domain growth
and broad-query execution remain independent unfinished scale work.

Implementation follow-up: [native profiling and maintenance](NATIVE_PROFILE_MAINTENANCE.md)
now supplies the file-unit reader/cache, disjoint evidence replacement, current
projection-contract admission and automatic active-ingestion packing. Its live
correctness suite covers actual profile-worker death, deletes, late fields,
projection drift and maintenance recovery. The updated load probe removes its
manual rebuild calls and passes: 1× baseline data-row scans, 70/71 fresh exact
queries at one update per second, and 22 automatic rebuilds across both phases.
Current-query admission no longer requires ready inference for the declared
projection subset; new-field discovery still lags and compaction still forces
reprofiling. Evidence-preserving compaction/stable profiling units, automatic
slice growth and broad-query execution are the next scale gates. This remains
the isolated distributed candidate, not a promoted production backend or a new
natural-language accuracy qualification.

The [next implementation](AUTONOMOUS_PARTITION_GROWTH.md) preserves complete
profiles through compaction and automatically splits growing active partitions.
It also batches additive selected-column counts without summing join-distinct
results or relaxing per-work-unit file/total query byte limits. Local growth to
12,288 records passes crash recovery, exact pinned/current counts, selected joins
and raw-byte checks. Rewrite-pressure splitting reduces repeated profiling work;
catalog freshness under continuous updates and write latency remain problems.
These results do not promote the candidate to production. Remaining
work includes physical-domain placement, larger-scope joins/aggregates, long-run
retention, schema evolution and held-out natural-language accuracy.

The [catalog-scheduling follow-up](CATALOG_FRESHNESS_SCHEDULING.md) stops repeated
dependency polling from delaying profiling, preserves typed incomplete native
evidence, and rechecks pending admissions in a fresh statement after acquiring
the maintenance domain lock. Deterministic lock-wait and catalog correctness
regressions cover these changes; sustained mixed-load freshness remains a
separately measured gate, not an inference from passing unit tests.
Same-turn terminal profiling preserves the one-physical-unit-per-turn bound.
Historical mixed runs retained exact answers but missed write slots; their
writer-loop readiness fractions were biased by write latency. The
[independent measurement follow-up](INDEPENDENT_FRESHNESS_AND_IDLE_QUEUES.md)
now tracks acknowledged revisions separately and attributes profiler wall time.
It identifies substantial idle claim/catalog overhead and adds indexed queue
probes while preserving authoritative locks and publication fences. The next
gate remains repeated sustained throughput/freshness qualification, followed by
more independent keys/domains and concurrent queries, not relaxed budgets.

The [pinned-plan follow-up](PINNED_PROFILE_PLANNING.md) implements a one-entry,
worker-local cache bound to the durable reader, generation, routing and immutable
sources. Its live regression supersedes unfinished work and verifies replanning
and exact removal of old schema evidence. Bounded write-stage traces attribute
tail latency without changing admission, retry, or publication semantics.
An automatic maintenance turn may also continue one newly reserved job without
waiting for another profiling turn. It uses the same fenced steps and deadline;
injected failure still retains the reservation, pin and write backpressure.

[Optimistic slice repair](OPTIMISTIC_SLICE_REPAIR.md) narrows the initial
reservation to the selected slice, rechecks it inside write admission, and lets
unrelated writes publish during private staging. A stale candidate is never
adopted: terminal work is retired and retried once on the latest pair under an
exclusive fence. This bounds retry amplification but still leaves domain pauses
under contention. A durable final drain rejects new admissions without stranding
already-admitted writers. Bounded concurrent file-set reconciliation remains unfinished;
do not equate optimistic staging with non-blocking maintenance or scale readiness.

1. **Bounded generic profiling.** Implement a storage-independent Go profiler and
   collection/record identity contracts; qualify heterogeneous roots, arrays,
   missing/null/type drift, formats, exact numeric hashing and cardinality growth.
   Bind profiles to actual immutable file-plane views and test rebuilding after
   replacement/deletion. No generic collection write API is implied by this step.
2. **Collection write/read integration.** Add first-class collection identity to
   the distributed raw writer, authority, routing, equality deletes and retrieval.
   Replace the fixture-only projection with generic safe acceptance. Prove identical
   caller IDs remain isolated across collections; arbitrary JSON is retrievable
   despite incomplete inference. Persist source-bound profile jobs/summaries with
   crash-safe invalidation and bounded-fanout aggregation. Keep table counts bounded.
3. **One end-to-end relational query.** Generic field cards, one evidenced/declared
   equality relationship, same-element predicates and exact record-returning
   semi-join plus aggregate. Run natural-language planning through a validated
   compiler against the distributed backend. Include IT and unrelated commerce
   fixtures using the same code, mutations on both sides and ambiguous negatives.
4. **Broader semantics and autonomous discovery.** Tuple/transformed relationships,
   multi-hop/anti-joins, aggregate-after-join, scoped descriptions, policy-driven
   proposals, follow-ups and schema drift. Grow held-out semantic evaluations.

Storage work continues where it removes a measured blocker to these milestones:
automatic split admission before selected-input limits, shared-table commit
throughput, bounded metadata planning, physical reclamation and finite SQL history.
It does not replace the end-to-end acceptance path. No generic feature port or
scale result is credited to a backend on which it has not actually run.

## Required scale evidence

For each step, report correctness and work/cost separately. Grow live records,
distinct values, array fanout, field/collection counts, relationship candidates,
files/manifests, update rate and concurrent readers independently. Repeat fixed-
answer queries while unrelated data grows. Approximate profiling is allowed;
approximate answers require an explicit query contract, never silent substitution.

Track model tokens, catalog bytes read/returned, candidate comparisons, profile
retained state and rebuild work, scan/shuffle bytes, index/metadata/raw amplification,
CPU, RSS/cgroup memory, publication lag, backlog, refusal rate and database size.
Cheap model planning does not imply cheap broad database computation.

Retain the existing fixed-arrival and 1/2/4-worker architecture acceptance targets.
Run the product vertical slice at small scale before full cutover qualification;
do not defer all semantics until every infrastructure problem is solved. Neither
a small semantic pass nor a bounded-memory sketch is a 50-TB capacity pass. Failure
reports stay preserved, and changing limits produces a separately labeled profile.
