> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# JSON Storage

**Current priority: [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md).** Pause
incremental file-plane tuning. Qualify the replacement engine's correctness,
connect one complete metadata/LLM/query path, then test horizontal scaling.
The component results below are retained evidence, not proof of that combined goal.

Deployment plan: [self-hosted first, optional Aurora backend](BACKEND_PORTABILITY_PLAN.md).
Keep the shared Go metadata/planning layer independent of the execution backend.
Aurora is a possible future opt-in adapter, not required infrastructure or
implemented support. Self-hosted correctness and scale remain the current priority.

Latest implementation: [scoped description discovery](NATIVE_DESCRIPTION_DISCOVERY.md)
connects optional collection/field notes to the native candidate's bounded planning
path. It supports lookup through human terms without sending the complete catalog
or raw data to a model. Revision checks suppress answers when documentation changes
mid-query, including temporary added/deleted candidates. An index-plan regression
found and repaired a tenant-wide posting scan. The final race-enabled run passes
26 described queries including 20 concurrent replacements; context stays at most
869 bytes across 100→1,000 notes. Original array/join cases remain exact.
This remains description-assisted
lexical navigation, not general semantic accuracy or sustained capacity qualification.

Earlier: [bounded collection discovery](NATIVE_COLLECTION_DISCOVERY.md)
adds opt-in `AskDiscovered` to the candidate native pipeline. Exact indexed field
or collection-name hints select a complete bounded candidate set; missing,
ambiguous, broad or incomplete evidence refuses instead of choosing a top-k subset.
Existing intent/compiler checks still decide answers, and a post-query discovery
recheck suppresses results if new candidates appear. No raw scan or new service.
The final 100→1,000-collection/64→512-entity test passes twelve exact aggregate,
array, compound-join and raw-output cases, plus refusal/drift controls. Context
stays bounded and actual execution plans use index seeks. This is exact-name
structural navigation, not semantic/hosted-model qualification.

Capacity checkpoint: [added-compute capacity repair](NATIVE_COMPUTE_CAPACITY.md) eliminates
the previous sustained backlog in the controlled local workload. With VM CPUs
4→8 and BE quotas 1→2, identical three-minute traffic finishes in 180.189 s
instead of 225.140 s, with cutoff backlog 4–5 instead of 642. The six-minute
four-publisher/three-ingress arm passes: 5,760 writes, 2,880 exact queries and
eight expansions, with every raw/revision check intact. Queue/memory/admission
budgets are unchanged. Tail peak equals its 16-write limit; two-publisher longer
arms fail that stricter gate, and four lanes worsen whole-window p95. **This is a
bounded local pass, not production or LLM-scale qualification.** Next: growing
row/collection cardinality through the complete metadata/planner/native-query path.

Earlier: [bounded parallel publication](NATIVE_PARALLEL_PUBLICATION.md) removes the
single-publisher serialization with key-affine lanes sharing the existing queue,
byte and admission limits. Ordering, cancellation, shutdown and native crash/replay
controls pass. Two publishers improve completion from 275.8 to 234.7 s; four are
worse than two. With two publishers and only the frontend CPU quota doubled,
completion reaches 225.1 s, cutoff write backlog falls 1,084→642 and write p95
92.2→46.5 s. All 2,880 writes, 1,440 exact queries and eight expansions pass.
**Capacity is improved, not solved:** backlog still grows. Keep batching opt-in;
next test actual added VM/backend compute at fixed admission, not more publisher
lanes on the same hardware. Production scale and general LLM accuracy are unqualified.

Earlier: [batch admission ownership](NATIVE_BATCH_RESERVATION.md) closes the race
where recovery fragmented foreground batches. Crash, cancellation, takeover and
exact-data controls pass. In the unchanged higher-rate test, recovery loads fall
to zero and native loads from 1,448 to 365. **Capacity is not fixed:** completion
is 275.8 s versus 258.9 s before, with 1,084 writes outstanding at the cutoff.
The now-isolated single publisher spends 258.4 s in instrumented serial stages.
The parallel-publication follow-up above tests that constraint; batching remains
opt-in and production scale remains unqualified.

Earlier: [fixed-arrival reads and writes](NATIVE_FIXED_MIXED_RATE.md) compares
three-minute workloads on fresh fixtures with batching on/off. All four runs pass
exact query/raw/revision checks. At 8 writes + 8 queries/s, migration backlog
clears during arrivals. At 16 writes + 8 queries/s, both paths accumulate roughly
1,000 outstanding writes; batching cuts native calls but does **not** fix capacity.
The next target identified then was batch fragmentation: recovery can claim individual
records during batch admission, before the foreground claims the group. Keep
batching opt-in; that interleaving is now covered by the reservation follow-up.
Production scale and general LLM accuracy remain unqualified.

Earlier: [bounded publication/visibility batching](NATIVE_BATCH_PUBLICATION.md)
adds opt-in automatic foreground coalescing and automatic multi-record recovery,
with independent exact per-record acknowledgments. Crash, partial-publication,
token/lease, raw-byte and queue-bound controls pass. In a fresh matched-write pair,
native loads fall from 720 to 253 and visibility queries from 1,440 to 506, with
all 720 writes/eight expansions and exact oracles passing. Completion time is
95.0 s batched versus 93.3 s unbatched: **no write-throughput gain is established**.
Batching remains opt-in; this is not production-scale or LLM-accuracy qualification.

Earlier: [matched scheduled-write CPU comparison](NATIVE_SCHEDULED_RATE_CPU.md).
With unchanged memory/admission budgets, doubling backend CPU quotas reduces the
same 720-write/eight-expansion workload from 132.4 to 102.9 seconds. Both runs pass
exact scalar/array/join and complete raw/revision checks. Scheduled-to-ack p95 falls
from 43.4 to 20.4 seconds, but both accumulate backlog at eight offered writes per
second. Added compute helps; linear scaling, sustained capacity and general LLM
accuracy remain unqualified. The harness now refuses a completion pass unless all
offered writes finish. No new service or production limit change was introduced.

Earlier: [post-cleanup cutover](NATIVE_POST_CLEANUP_CUTOVER.md) fixes a reproduced
scheduling gap: after exact catch-up commits, the worker makes one bounded,
non-blocking cutover recheck in a fresh transaction. The previously failing
64 MiB diagnostic completes all eight expansions and final exact-data checks.
The final 512.3 MiB/sixteen-writer pressure gate also passes: eight expansions,
1,653 writes, 2,070 exact queries and complete paged raw/revision verification,
within the unchanged deadline. Lock-race, crash/replay and quarantine controls
pass. Earlier interrupted and memory-failed runs remain documented. No memory,
proof, deadline or slot limit was raised. Resource-growth and production latency
remain unqualified; copying write p95 is still about 3.8–3.9 seconds.

Earlier: [stage-level cost attribution](NATIVE_STAGE_COSTS.md) identifies native
loads and exact verification/copy operations as larger costs than Go preparation
in a bounded 64 MiB concurrent diagnostic. Removed duplicate canonicalization;
its isolated benchmark improves about 41%, not overall database throughput.
Exact checks remain intact. **Production scale remains unqualified**; bounded
backlog and cutover service must be repaired before publication/visibility
batching can count as a capacity improvement. The post-change diagnostic checks
more writes but **fails convergence**, despite an initial passing baseline.

Earlier: [protected background work and catch-up yielding](NATIVE_PROTECTED_MAINTENANCE.md)
fix two scheduling gaps: foreground callers cannot consume reserved recovery/copy
slots, and a busy catch-up collection yields to other ready collections. Targeted
crash/queue tests, race regressions and exact smoke load pass. **The full pressure
gate still fails**, including a separate non-race run. No sustained-capacity fix is
claimed. Next: stage-level write/copy/proof cost attribution and controlled arrival
rates before another concurrency increase; no new service was added.

Earlier pressure work: [bounded waiting lanes](NATIVE_FAIR_ADMISSION.md) reduce
retry contention without adding a service. The four-CPU/sixteen-writer gate passes
all eight expansions, 1,616 writes, 3,682 exact queries and final raw/revision
verification. Copying write p95 improves to 4.4–4.5 seconds, but the worst gap is
still 14.7 seconds. **Doubling VM/backend CPU and raising slots from four to six
fails the same five-minute convergence gate**, despite better foreground latency
and seven completed expansions. More accepted writes are not a scaling pass when
maintenance cannot finish. Next: isolate compute at a fixed budget and qualify
maintenance/recovery headroom under sustained writes. No production-scale or new
LLM-accuracy claim is made. Earlier [shared admission](NATIVE_SUBMISSION_ADMISSION.md)
results remain preserved.

Earlier capacity finding: [512.3-MiB multi-collection expansion](NATIVE_MULTISCOPE_EXPANSION.md)
exposes native serialization memory pressure and delayed cutover scheduling. The
first run failed; fixes now prioritize fenced jobs and bound sampled copy bytes
and native result batches. The same-resource repeat passes eight expansions,
1,179 writes and 3,818 exact queries, with final raw verification. Worst sampled
fencing is still 4.162 seconds. The 16-writer pressure run fails its five-minute
completion budget while checked results remain exact; this motivated the shared
admission repair above rather than more tiny correctness fixtures.

Earlier concurrent-growth repair: [live changed-record catch-up](NATIVE_LIVE_CATCHUP.md)
keeps writes available while reducing the expansion backlog, with version-safe
cleanup and explicit final-drain budgets. The repeated exact-query/raw load sweep
reduces the high-churn write fence from 3.752 to 0.728 seconds on the same resource
limits. A brief final fence remains; this is a 32.1-MiB local qualification result,
not production capacity or new LLM accuracy evidence. No service was added.

Latest: [maintained metadata and semantic admission](NATIVE_MAINTAINED_METADATA.md)
replace per-question raw profiling with bounded, automatically maintained schema
shards. Statement-bound type compatibility permits value-only writes during
planning. Proposals now require grounded literals and a separate semantic review.
Local native/race tests pass; the original hosted result remains 6/10 and the
reviewed path has not been scored with a live model. Tag storage/scan overhead,
conservative schema history, current statistics and horizontal growth remain
unqualified. This is an integrated qualification adapter, not a public API cutover.

Latest native query work: [validated query contract](NATIVE_QUERY_CONTRACT.md)
adds typed filters, same-element arrays, compound joins, distinct counts/exact
integer sums, and original raw results. Coverage and output limits are enforced
in the same statement. All native regressions pass, including concurrent mutation.
This is a correctness scan baseline; metadata/LLM integration and economical
columnar execution at scale remain unqualified. No new service was added.

Latest native write work: [per-record authority and autonomous recovery](NATIVE_RECORD_AUTHORITY.md)
passes conflicting-writer, unchanged-write, lost-reply, process-death and stale-replay
tests using existing PostgreSQL plus Doris. The Compose worker recovers queued
writes without caller retries. This is a single-record correctness result, not
bulk-ingestion capacity or a completed metadata/LLM/backend integration.

Latest scaling repair: [bounded collection profiling](PAGED_COLLECTION_PROFILING.md)
removes the native profiler's 32-collections-per-slice refusal using durable pages,
not higher memory caps. The unchanged **1,030-populated-collection test now passes**
profiling, discovery and exact scripted count/related-record execution. Crash,
replacement/delete and missing-evidence checks pass; incomplete work is not
published as complete. [Native field-conjunction lookup](CONJUNCTION_DISCOVERY_SCALING.md)
also retains its separate 100,000-card metadata-only index result. This is an
isolated candidate, not 50-TB qualification or new live-model accuracy evidence.

Latest accuracy repair: [populated-catalog challenge](DISCOVERY_PRESSURE_EVALUATION.md#compared-fields-and-output-intent-repair)
now passes all 24 checks with the same model and frozen answers at 6/38/134
populated collections: 12/12 supported answers exact, 12/12 negative cases safely
refused, no wrong accepted plans. The original 1/12 supported score is preserved.
Required-field conjunction/exact leaf checks and explicit output-collection
binding address the observed failures without new services. This is an opt-in
isolated candidate, not the production API or general accuracy qualification.
Next: reserved natural-language/schema variants and sustained wide-schema
ingestion/query capacity. Native intersection handles selective exact-field combinations when
individual posting anchors are broad; timeouts and genuine ambiguity still refuse.

Latest: [published schema views and discovery-to-query planning](PUBLISHED_DISCOVERY_PLANNING.md).
Discovery can use last-good metadata during ingestion; exact execution still
requires current coverage and a matching version. Deterministic IT/commerce
queries pass. The earlier live test passed both IT and commerce discovery-to-exact
results in five calls, including commerce recovery using indexed-term feedback.
Earlier failures remain recorded; these repeated development cases do not prove
general reliability. Index-grounding work remains bounded in the separate
100,000-entry metadata ladder, not a massive-scale live-accuracy qualification.

Architecture priority (2026-09-24): [qualify a native mutable JSON engine](NATIVE_JSON_ENGINE_DECISION.md)
instead of extending bespoke table-pair publication/maintenance. The isolated
[Go/Docker experiment](../../tests/nativejson/README.md) leaves production APIs unchanged
and preserves the raw JSON, exact-query and historical-pin requirements.

Discovery scaling: [indexed structural collection search](INDEXED_COLLECTION_DISCOVERY.md)
now locates candidate schemas without enumerating the catalog. The metadata-only
100,000-collection test retains bounded selective lookup work; model-driven probe
selection, relationships and continuous-write discovery availability remain open.

Accuracy scaling: [schema-pressure tests and scoped-retrieval fix](SCHEMA_PRESSURE_ACCURACY.md).
Competing schemas no longer consume the explicitly scoped planner's field budget.
Nine selected live supported queries were exact; two negative cases still failed
the strict evaluation. Unscoped discovery and distributed integration remain open.

Product direction: [collection-first JSON querying and scale gates](COLLECTION_QUERY_DELIVERY_PLAN.md).
The target is original JSON in/out, inferred collection schemas and evidenced
relationships, with natural-language plans executed by the database. The complete
workflow is not yet ported to the distributed backend. Collection-scoped identity
now exists in its isolated raw writer; storage qualification alone is not completion
of that product.

Latest semantic work: [bounded collection profiling](COLLECTION_PROFILING.md).
The Go profiler infers nested paths, type/format evidence and approximate scalar
cardinality from raw JSON with explicit coverage. Real pinned-slice mutation tests
pass; a separate million-record stream retains constant field/sketch state. No new
service was added. [Collection-aware raw storage](COLLECTION_RAW_STORAGE.md) now
passes scoped write/read, replacement/delete, profile and split checks. Registering
4,096 collections keeps two shared tables and two initial tenant routes; this is
not populated-data capacity evidence. [Automatic durable profiling](AUTOMATIC_COLLECTION_PROFILING.md)
now runs from publication-triggered slice jobs with stale-result fencing and tested
process recovery. [Revision admission and duplicate suppression](COLLECTION_REVISION_ADMISSION.md)
now reject stale writes and advance unchanged documents without new files or profile
jobs. A separate 100,000-head metadata probe measures about 359 bytes/entry; this
is not ingestion capacity. Unknown-query recovery, finite authority history,
and full general-purpose query delivery remain open.
[Mergeable collection metadata](COLLECTION_PROFILE_AGGREGATION.md) now persists
private leaf sketches and tests bounded 16-child aggregation, preserving cardinality
overlap and array ancestry. The [durable catalog](DURABLE_COLLECTION_CATALOG.md)
now adds automatic parent scheduling, split/restart fencing and bounded field-card
retrieval. It is a Go candidate boundary, not a public API or scale-qualified planner.
Sparse split scheduling and safe empty-node pruning now reduce the 18-collection
fixture from 470 to 38 retained nodes; catalog index growth tests are metadata-only,
not a 50-TB or concurrent-user qualification. No additional service was added.

[Generic relational queries](COLLECTION_RELATIONAL_QUERY.md) now pass the first
distributed model-to-plan-to-result slice: exact string filters, same-element
arrays, counts and related original records across IT and commerce fixtures.
The configured model passes nine small development cases, including three
abstentions. The original path uses an explicitly capped raw scan. Fresh domains
can now use [selected string projections](COLLECTION_STRING_PROJECTIONS.md) for
counts and joins, with raw-byte retrieval, completeness refusal and split/rebuild
tests. Selected raw retrieval now prunes by pinned routing; the first 8,192-record
background growth probe keeps that retrieval at one fixed file and passes 18
concurrent pinned reads during replacement/deletion. Fresh-domain transactional
completeness evidence now removes repeated coverage scans. Pinned string-metric
pruning now excludes provably irrelevant slices with one bounded manifest pass;
overlapping ranges and broad queries can still scan growing data. Automatic
rollout, multi-domain planning and large-data qualification remain
unfinished; no general API, held-out accuracy or capacity claim is implied.

[Byte-bounded profiling](BOUNDED_PROFILE_PAGING.md) fixes the observed wide-response
failure with automatic, snapshot-pinned cursor/sketch checkpoints and process-
restart tests. It does not prove cheap large-scale profiling.
[Collection-membership directories](COLLECTION_QUERY_DIRECTORY.md) now admit a
small selected scope in a tenant with 31 populated routes without enumerating
all tenant routes. [Private value-range pruning](COLLECTION_VALUE_RANGE_DIRECTORY.md)
also admits selective counts and raw-record joins across a collection occupying
all 31 routes. The 16-slice limit now applies after this branch pruning; broad
queries and native metadata growth within a hot domain remain scale gates.

[Physical query spaces](PHYSICAL_QUERY_SPACES.md) now add disjoint record
ownership and real engine-side cross-domain counts/joins. A four-domain fixture
passes where every local join returns zero but the global join returns all four
correct raw records. Unrelated-domain growth leaves selected metadata work fixed.
Fresh ownership is still limited to 64 domains; automatic physical splitting,
large broad-query jobs and production capacity remain unqualified.
The [domain-growth follow-up](PHYSICAL_DOMAIN_GROWTH.md) now preserves historical
query ownership across cutovers and fences retired-owner writes. A
[bounded background copy/catch-up worker](DOMAIN_MIGRATION_WORKER.md) now recovers
interrupted publications and follows source changes. [Verified activation](DOMAIN_ACTIVATION.md)
adds an atomic switch and optional autonomous child profiling. The growth probe
found small-copy file amplification causing read refusal at 512 records.
[Automatic migration packing](MIGRATION_PACKING.md) now passes the raw copy/read
ladder through 4,096 records without increasing scan limits.
[Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) now also passes
complete catalogs, activation and exact cross-child joins/counts at that rung.
Sustained production capacity remains unqualified.

[Profiling load measurements](PROFILE_LOAD_MEASUREMENTS.md) add a repeatable
scan-cost ladder and mixed ingestion/profile/query probe. They distinguish
correct historical answers from availability of fresh, catalog-bound queries.
The probe confirms a profiling/freshness bottleneck at just 4,096 records:
64.5× row-scan amplification and 99/100 fresh refusals at one replacement per
second. The plan prioritizes bounded single-pass work, fine-grained invalidation
and current-coverage query admission. The
[native profiling/maintenance implementation](NATIVE_PROFILE_MAINTENANCE.md) now
adds those paths and autonomous ingestion packing. The repeated 4,096-record
probe reduces baseline data-row amplification to 1× and admits 70/71 exact fresh
queries at one replacement per second, with 22 automatic rebuilds across both
load phases and no fixture compaction. Inferred-catalog readiness still lags
under churn; this is bounded candidate work, not production qualification.

The [automatic-growth follow-up](AUTONOMOUS_PARTITION_GROWTH.md) now adds
evidence-preserving compaction, durable automatic partition splits, and bounded
additive-count batches. It remains the isolated candidate, not the public backend.
Growth/recovery testing reaches 12,288 records with exact pinned/current counts,
joins and raw bytes. Splitting repeatedly compacted partitions cuts mixed-load
profiling reads substantially, but sustained inferred-catalog freshness and
production throughput remain unqualified; see the measured comparison there.
The [catalog-scheduling follow-up](CATALOG_FRESHNESS_SCHEDULING.md) makes blocked
catalog work yield to profiling and fixes a maintenance/admission lock-wait race
uncovered during load testing. Incomplete JSON evidence remains explicitly
incomplete rather than silently becoming an exact-coverage claim.
Those historical writer-loop samples were biased by slow writes. The
[independent freshness follow-up](INDEPENDENT_FRESHNESS_AND_IDLE_QUEUES.md)
adds revision-level observations and stage timings, removes empty-queue claim
transactions, and fixes a test readiness-snapshot race. These changes are not a
production throughput/freshness qualification.

The [pinned-plan follow-up](PINNED_PROFILE_PLANNING.md) removes repeated inventory
and task planning within one immutable profiling attempt, with source/generation
binding and unchanged safety fences. Per-write stage traces now separate ordinary
publication cost from backpressure retries. A reserved maintenance job can now
continue in the same bounded turn; capacity still needs qualification.

[Slice-scoped repair staging](OPTIMISTIC_SLICE_REPAIR.md) now allows unrelated
writes during private maintenance work. A conflicting publication forces one
fresh exclusive retry; sustained contention and hot-slice pauses remain scale
gates. A durable drain fence prevents new admissions from starving a finished
repair while allowing admitted writers to finish. This is not fully non-blocking.

Current architecture work: [distributed JSON architecture plan](DISTRIBUTED_JSON_ARCHITECTURE_PLAN.md)
and its [first Trino/Iceberg qualification slice](../../tests/distributed/README.md).
Two-worker exact capability checks pass; small publication timings are mixed,
and sustained freshness is unqualified. Recovery/fencing and scale-out are not yet qualified. The
existing `/v1` backend is unchanged; the DuckLake work below remains reference
evidence, not qualification of this new candidate.

Latest write-path work: [atomic physical-slice splits](DISTRIBUTED_ROUTED_FILEPLANE.md).
Both table snapshots and the routing version now publish in one fenced transaction.
Root/nested splits, crash recovery, stale-writer rejection, historical selective
reads, empty stages, and post-split exact raw/array/aggregate/join checks pass.
Automatic split scheduling and bounded growth are now covered by the follow-up
above. Physical-domain placement and bounded native delete-metadata cleanup
remain open; these are local correctness results, not a scale pass.

Latest mixed-load work: [automatic maintenance with ingestion and pinned readers](DISTRIBUTED_MIXED_MAINTENANCE.md).
The September 22 baseline repeat kept answers correct but reached 98.1%
coordinator memory, above the unchanged 95% gate. A native-allocator diagnostic
recovered about 138 MiB. The new automatic-trimming profile passes three five-minute
runs, including a quiet warmed repeat: 29,184 mutations and 2,715 exact reads,
zero refused writes, and an 87.1% load-run coordinator lifetime peak. The quiet
repeat has 241-ms publication-lag p95. Resources and gates were not relaxed;
post-run diagnostic helpers reached 88.25%, recorded separately. Longer combined
load and populated-data qualification remain open. This is a short-repeat
mitigation, not production readiness. Failed reports are retained.

Earlier evidence: the coordinator headroom failure was traced in part to native allocator retention.
Bounding allocator arenas now passes two five-minute runs and a twice-rate short
run on uninterrupted engines: 21,504 mutations, 1,803 exact queries and 84
maintenance cycles, with no refused writes. Coordinator peak stayed at 87.0%
under the unchanged resource limits and 95% gate. Larger/longer qualification,
automatic splitting under load and finite storage history remain open; this is
not a production-scale claim. The earlier failed reports are preserved.

Earlier file-plane work: [bounded partition rebuilding](DISTRIBUTED_PARTITION_REBUILD.md).
The array-manifest growth exposed by the earlier lifecycle test was caused by
dangling equality deletes. A capped private-partition rewrite now passes 100 exact
cycles; a 1/16/128-partition growth repeat has constant object-request counts and
no unrelated manifest-entry reads. Metadata bytes still grow, and physical
reclamation and sustained-load qualification remain open. This is not a
production-scale or LLM-accuracy claim.

Latest: [native partition scan qualification](DISTRIBUTED_NATIVE_SCAN_QUALIFICATION.md)
replaces per-slice UNION expansion in the candidate workload. At 128 real
partitions and 262,145 parents, broad queries stay at 3–5 stages while point reads
scan one file. Exact decimal, join, replacement/delete and split checks pass.
Shared-table publication throughput and much larger metadata/load tests are next;
this is not a production or LLM-accuracy qualification.

Earlier fixed-bucket qualification: [fixed-key growth and MERGE target pruning](DISTRIBUTED_PRUNING_QUALIFICATION.md).
The compiler avoids an unnecessary whole-target scan; the comparison retains
exact data/array oracles through updates and compaction. Fixed buckets still
show growing selective read cost, motivating the routing and native-partition
follow-ups. Those fixed-bucket layouts are not the massive-scale candidate.

The [bounded routing follow-up](DISTRIBUTED_ROUTING_QUALIFICATION.md) now keeps
fixed-key scan/candidate work stable across 1/4/16 physical shards, uses indexed
directory traversal with 100,000 unrelated entries, and tests atomic publication
and an automatic budget-triggered split. Cross-shard joins remain exact in the
fixture. Broad-query planning at enormous shard counts and safe lifecycle/recovery
remain architecture gates; this is not yet a production backend port.
A later repeat exhausted the coordinator Java heap. The report is retained;
after query-history tuning, three fresh routing runs passed 966 SQL checks on one
uninterrupted coordinator at unchanged CPU/memory limits. Long-running/concurrent
capacity remains unqualified. Details are in the routing follow-up above.

The [distributed recovery follow-up](DISTRIBUTED_PUBLICATION_RECOVERY.md) adds
durable statement intent, real response-loss/process-kill tests, exact known-query
reconciliation and old-epoch publication rejection. Exact attempt discovery now
recovers committed writes with lost query IDs while history remains available.
Missing/ambiguous evidence stays blocked rather than replayed; production
failover and scale are still open.

The [atomic-receipt follow-up](DISTRIBUTED_ATOMIC_RECEIPTS.md) now tests recovery
after all Trino query history is lost: restricted raw and array MERGEs each commit
their receipt and data together. Source-bound changed-parent checks gate atomic
two-table view activation; independent full-table oracles remain. The fixture
includes 4,096 unrelated records. General coverage, freshness and scale remain open.

Latest deployment work: [credential-separated reader broker and component roles](DEPLOYMENT_CAPABILITIES.md).
The isolated API-side transport no longer needs lake credentials. Fresh-domain
grants separate ingestion, reader admission, native readers, publication, and
maintenance preview/drain. Unknown-operation recovery and physical cleanup remain open.

Latest reader work: [guarded point reads and default-build API enforcement](READER_PATH_ENFORCEMENT.md).
Normal replacement-backend read APIs now require supervised workers; direct
reference APIs are restricted to explicit test builds. Deployment credential
enforcement and unknown-operation recovery still block physical cleanup.

Latest maintenance work: [completed-handoff recovery and cleanup preview](MAINTENANCE_RECOVERY.md).
Configured supervisors recover known-finished merges automatically; the bounded
cleanup preview does not authorize deletion. All-reader enforcement and safe
recovery of unknown native operations remain prerequisites for physical cleanup.

Replacement-backend follow-up: [automatic small-file merging](AUTOMATIC_COMPACTION.md)
adds bounded supervisor-driven compaction and a durable maintenance ownership gate.
Authority namespaces now require an explicit v2-to-v3 migration; the running `/v1`
backend is unchanged. Physical deletion and finite retention remain disabled.

Local Go/DuckDB prototype for the [LLM query-layer plan](LLM_NATIVE_JSON_QUERY_PLAN.md).

**Architecture reset:** The shared embedded store is retained as a correctness
reference, not the production scaling foundation. The current priority is the
[replacement architecture and qualification gates](PRODUCTION_ARCHITECTURE.md).
An [isolated PostgreSQL/DuckLake Compose probe](../../tests/architecture/README.md) tests
independent snapshot readers and publication. The application described below
has **not** yet been migrated to that architecture.
The [durable write/publication slice](WRITE_PUBLICATION_SLICE.md) adds isolated
PostgreSQL outbox and fenced, replay-safe lake publication tests; it is not a new
HTTP deployment or a production-readiness claim.
The [publication supervisor](PUBLICATION_SUPERVISION.md) now adds durable tenant
discovery, fair batch dispatch, retry backoff, and standby takeover to that slice.
The [mixed-query qualification](ARCHITECTURE_QUERY_QUALIFICATION.md) now checks
array/compound-relationship answers under concurrent writes with 1/2/4/8 readers.
The [integration cross-reference pack](INTEGRATION_CROSS_REFERENCE_TESTS.md) adds
synthetic Okta, Entra, Intune, Defender, CrowdStrike, AWS, and GCP resource shapes
with multi-hop software questions and source/account/tenant ambiguity traps.
The [bounded exact-number fallback](EXACT_NUMBER_FALLBACK.md) preserves numeric
precision and array ancestry for small selected candidate sets in the new backend.
The [evidence-aware query session](SMART_METADATA_AND_PROJECTIONS.md) infers scoped
field cards, assesses proposed compound relationships, and automatically reuses
query-local typed projections under shared budgets. The opt-in
[durable projection learner](DURABLE_PROJECTION_LEARNING.md) now tracks stable
demand across sessions and automatically builds, reuses and retires bounded
record-set projections. [Metadata selectors and cached catalogs](SELECTOR_CATALOG_REUSE.md)
let bounded scopes follow source metadata and avoid raw profiling on covered warm
queries. Unbounded-scope optimization and planner integration remain
unfinished.

The [reader retention guard](READER_RETENTION_GUARD.md) adds durable admission and
draining, plus autonomous process kill/reap before releasing reader protection.
Overdue/orphan registrations stay blocking. Full reader-path enforcement, recovery
coordination and physical history cleanup remain unfinished.

The opt-in [guarded query worker](GUARDED_QUERY_WORKER.md) now executes bounded
typed batches in registered private processes, preserving snapshot/array/key
evidence and withholding results on failed exit or invalid/oversized output.
It does not yet enforce that route for every reader or migrate the public API.

The [dedicated reader follow-up](DEDICATED_READER.md) implements restricted worker
credentials and bounded cross-coordinator admission tests. The expanded concurrency
run reproduced a Docker/LinuxKit stall; full qualification is incomplete and the
runner now requires explicit acknowledgment on a disposable runtime before starting.

The [runtime isolation harness](RUNTIME_ISOLATION.md) adds a host-side watchdog and
separate process/engine/extension/guarded diagnostics. Process-only baselines pass;
native concurrency remains blocked on the current kernel, not production-qualified.

A [separate local qualification VM](LOCAL_QUALIFICATION_VM.md) now provides a
different Linux kernel without changing Docker Desktop. Native reductions pass,
and the full core/fault regression passed twice there. Production-scale
qualification is not complete.

The [open-loop guarded workload](SUSTAINED_LOAD.md) now offers writes and queries
independently and measures backlog, exact snapshot answers and resource/storage
growth. It is a small local qualification profile, not a 50-TB benchmark.
Its first sustained run found a native publication failure with sequential writes
alone. The pinned DuckDB 1.5.5/DuckLake upgrade clears that reproducer and both
candidate/final sustained runs; see the workload report for artifact identities and regression
results. The [capacity follow-up](CAPACITY_QUALIFICATION.md) now completes all offered
queries and writes in that local profile using bounded publication windows, scoped
metadata discovery and reusable guarded workers. Unbounded physical history and
larger-scale qualification remain open. This is not production approval.

[Native runtime limits](RUNTIME_RESOURCE_LIMITS.md) now apply at engine creation,
with explicit Go scheduler limits and measured lifecycle/fault-phase diagnostics.
The earlier monolithic runtime stall is still an open qualification issue.

The prototype implements complete replacements, atomic batches, content-change
detection, explicit deletes, durable revisions, and automatic JSON/Parquet
archival to MinIO. It now also discovers current field catalogs automatically
and executes validated structured queries over published Parquet plus pending
local records, including correlated array filters.

## Run locally

Docker and Docker Compose are the only required host tools. The first build
downloads the pinned Go/DuckDB dependencies and DuckDB's `httpfs` extension;
subsequent application startup loads the bundled extension.

```sh
docker compose up --build --wait
docker compose run --build --rm test
```

The API listens at `http://localhost:8081`; the MinIO console is at
`http://localhost:9001`. Local defaults are `json-query-local` / `change-me-local`.
Copy `.env.example` to `.env` to override ports, bucket, credentials, or flush
settings. Ports bind to loopback. Authentication is not implemented yet.

```sh
curl -s http://localhost:8081/readyz
curl -s -X PUT http://localhost:8081/v1/records \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","record_id":"device:1","data":{"name":"laptop","groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}}'

curl -s -X POST http://localhost:8081/v1/records/get \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","record_id":"device:1"}'

curl -s -X POST http://localhost:8081/v1/records/batch \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","idempotency_key":"migration-batch-1","records":[{"record_id":"device:2","data":{"name":"desktop"}},{"record_id":"policy:1","data":{"enabled":true}}]}'

curl -s -X POST http://localhost:8081/v1/records/delete \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","record_id":"device:1","expected_revision":1}'

curl -s http://localhost:8081/v1/storage/status
```

`docker compose stop` stops the services and retains both named volumes. The test
container uses temporary DuckDB files and a separate `<bucket>-tests` bucket.
It leaves small test archives there for inspection; it does not modify app records.

## Record semantics

The executable HTTP contract is documented in [api/openapi.yaml](../../api/openapi.yaml).
Only `tenant_id`, `record_id`, and `data` are required for a put. IDs are opaque
and are never interpreted as paths. Migration scripts use the same single/batch
endpoints; there is no server import subsystem.

- PUT creates or completely replaces a record. Missing data properties are removed.
- Arrays, scalars, and explicit JSON null are valid complete payloads.
- Object key order and equivalent exact decimal representations do not create a
  new revision. Array order/duplicates, null versus absence, and numeric types do.
- Equal data **and metadata** reuse the current revision. Metadata changes create
  a revision even if the payload hash is unchanged. Omitted metadata resets it
  to `{}`. `last_seen_at` and `source_observed_at` are current observation fields:
  refreshing them does not create a revision or snapshot. Omitted observation
  time clears it. Archived revisions retain the observation at content change.
- `expected_revision: 0` means no prior identity, including no tombstone. Positive
  values implement compare-and-replace. Without it, accepted arrival order wins.
- Idempotency keys are tenant scoped and cover the complete single/batch request.
  A replay returns its original result and does not overwrite newer data. Reusing
  a key for a different request returns 409. This milestone retains retry keys.
- Delete creates a tombstone even for an unknown ID. Repeated deletes create no
  additional revision. GET returns 404; a later PUT creates the next revision.
- A batch is all-or-nothing and rejects duplicate IDs. Delete batches use the same
  `records: [{"record_id": "..."}]` shape, without data/metadata fields.

Requests are bounded to 8 MiB, batches to 1000 records, payloads to 1 MiB, and
metadata to 16 KiB. JSON nesting and node counts are bounded. Duplicate object
keys, unpaired Unicode surrogates, and invalid UTF-8 are rejected. Numbers never round-trip through float64.
Returned JSON is canonicalized; original whitespace/key order is not preserved.

## Storage and recovery

Writes commit head, revision, tenant snapshot, and retry result in one DuckDB
transaction before acknowledgment. Reads immediately see those writes. The
application volume is the write-acknowledgment durability boundary; deleting it
loses the trusted catalog and can lose unarchived writes. After payload eviction,
both that volume and the archive bucket are required. Neither is independently
a complete recovery backup. A single Go process owns the DuckDB file.

The background worker runs automatically every `WRITE_FLUSH_MAX_AGE` (5 seconds
by default), taking up to `WRITE_FLUSH_MAX_ROWS` / `WRITE_FLUSH_MAX_BYTES` pending
revision rows per batch. It writes three objects under `batches/<random-id>`:

- `.jsonl.zst`: revision envelopes with canonical payload text in `data_json`
  and metadata text in `metadata_json`, preserving exact numeric tokens;
- `.parquet`: the same envelopes, with JSON payloads and Zstandard compression;
- `.manifest.json`: tenant, row count, and the two object locations; format
  version 2 declares `raw_payload_encoding: "json-string"`.

Version 1 raw JSON exports could round fractional numbers when serializing nested
JSON. Existing objects are retained; their Parquet `data`/`metadata` text and local
revision rows preserve the source tokens. New version 2 raw exports store those
tokens as strings to avoid the lossy serialization path.

One batch contains one tenant. The worker reserves batch membership durably,
writes deterministic retry locations, checks Parquet row counts, then publishes
the manifest and marks the batch complete. Failed work remains staged and is
retried after restart. No record ID or tenant string becomes a physical path.

Archival currently serializes with writes through the one DuckDB connection, so
an already-running flush can delay foreground requests. New background work now
defers to foreground traffic; flush limits still bound each admitted batch.
The interval schedules a flush attempt, not a guaranteed maximum
acknowledgment-to-archive latency.

### Automatic local-payload eviction

The same worker attempts eviction after each flush tick, including idle ticks and
restart backlog. `PAYLOAD_EVICTION_ENABLED` defaults to true in `parquet` mode and
false in `heads` mode; enabling it with `heads` is rejected. Set it to false to
pause future eviction, not to restore already-evicted copies. No extra service,
model call, cache, or manual-trigger endpoint is involved.

Each admitted pass selects one published batch, stages and verifies every revision
against committed hashes/metadata, then checks both Parquet and lossless `.jsonl.zst`
against that verified copy. Only after all checks pass does one transaction clear
live and historical local payload copies in `heads.data` and `revisions.data`.
SQL NULL is the durable nonresident marker; JSON null remains the distinct string
`"null"`. Unpublished/staged rows and tombstones stay local. Metadata, hashes,
profiles, numeric companions, size counters, identities, retry keys, and logical
versions are retained. Replacement creates a new resident revision; identical
ingestion does not rehydrate or create a duplicate. Deletes take effect immediately.

The transaction commits both residency changes or neither. Failed/oversized batches
keep their local copies and retry on later ticks; a rotating in-process cursor lets
other batches progress. That cursor and the last-error diagnostic reset on restart,
but residency does not. Startup rejects missing local payloads without published
pointers, and heads-only startup/mode switching rejects nonresident current records.
Published reads still fail closed if archives become unavailable/corrupt later.
Archives must remain immutable outside the application; verification is not a
guarantee against later bucket deletion or external modification. Legacy lossy raw
archives cannot pass this eviction verification and retain their local copies.

`GET /v1/storage/status` exposes `payload_residency`: resident/archived head and
revision counts, resident/archived revision payload bytes, and a process-local last
error. Archived means the local payload is absent, not merely that a file exists.
Counts include tombstones; byte totals count revision payloads only, excluding head
duplicates, metadata, profiles, physical compression, and bucket copies. They are
current-state diagnostics, not lifetime reclaimed bytes, and currently scan local
residency/size columns. Retention can decrease archived counts/bytes.

One input batch is capped at 256 MiB logical payload/metadata/envelope bytes, with
a 30-second worker deadline. Verification makes multiple archive passes; neither
limit is a hard physical-I/O, memory, or latency guarantee. Eviction removes logical
payload copies but does not promise immediate DuckDB file shrinkage or a fixed
local-disk budget. The logical admission limit below bounds counted payload growth,
and the physical watermark below adds free-space admission. An experimental
verified copy builder, periodic activation, and exact-target retirement are available
below. Completed maintenance history is pruned; broader metadata bounds and large-
scale workspace/latency measurements remain necessary scale work.

### Local payload backpressure

`LOCAL_PAYLOAD_MAX_BYTES` defaults to `268435456` (256 MiB) in the app/Compose;
`0` disables the limit, not accounting. Embedded Go callers opt in with
`OpenOptions.MaxResidentPayloadBytes`; its zero value remains unlimited.
The limit counts canonical UTF-8 bytes of resident nontombstone revision payloads
once, including superseded history and published copies awaiting eviction.
It excludes duplicate heads, metadata, profiles, numeric companions, tombstones,
retry keys, WAL, temporary files, and archive files. It is not a physical disk or
memory quota, nor a per-tenant quota.

Each changed record reserves its full new revision's payload bytes in the write
transaction. Replacing a record does not subtract its retained history. A write
that would exceed the limit returns HTTP `429 storage_backpressure` with a failing
batch `index` and `Retry-After: 5`. The entire batch rolls back, including earlier
items, catalog changes, snapshot changes, reservations, and any retry-key entry.
The retry header is guidance, not a promise that capacity will return in five
seconds; back off with jitter and retry the same request/key. A record or batch
larger than the entire limit requires a larger limit (or a smaller atomic batch).

Exact idempotent replays, unchanged ingestion, and deletes remain admitted at or
above the logical limit, subject to the separate physical watermark below.
Deletes add exempt tombstones; they do not immediately release
the old revision's payload capacity. Arbitrary tombstones, new retry keys on no-op
writes, and other metadata can therefore still grow. Reads are unaffected.
Missing or inconsistent counters fail new payload admission with
`503 payload_accounting_invalid` rather than treating usage as zero.

Publication alone does not return capacity. Verified eviction releases it in the
same transaction that clears payloads; retention releases only still-resident
contributions in the transaction that expires history. Retries and already-cold
history cannot double-release capacity. No manual resume is required: once space
in this logical budget is available, new writes are accepted. With eviction paused
or heads-only mode, current payloads remain counted indefinitely; raise the cap or
configure archival/eviction as appropriate. Failed archives never release capacity.

`GET /v1/storage/status` adds `payload_budget`: `enabled`, `limit_bytes`, `used_bytes`,
`remaining_bytes`, and `at_capacity`. Usage is a persistent singleton counter,
updated with writes/removals; per-request admission does not sum all records.
Unlike `payload_residency.resident_revision_bytes`, it excludes tombstones.
Remaining bytes clamp to zero when usage exceeds a newly lowered limit, and are
zero when disabled. `at_capacity=false` does not guarantee a particular batch fits.
Restart permits a lower cap than existing usage without deleting data; it blocks
additional payload growth until usage falls or configuration changes.

An atomic startup migration builds per-revision contributions and the singleton
counter from persisted sizes and residency, including already-cold databases.
This initial metadata scan/update can delay startup and consume WAL/temporary
space; it is not a bounded online migration. Normal restarts retain the counter
and validate contributions. Neither admission nor status verifies bucket health.

### Physical disk-space safeguard and measurements

`LOCAL_DISK_MIN_FREE_BYTES` defaults to `536870912` (512 MiB) in the app/Compose.
It is a minimum available-space watermark on the **catalog filesystem**, not a
reservation or quota. Zero disables the guard; embedded callers opt in with
`OpenOptions.DiskMinFreeBytes`. Linux and macOS are supported using native filesystem
statistics, with no extra service or dependency. An enabled guard requires a
file-backed catalog; unsupported platforms cannot enable it.

Startup checks available space before opening/replaying the database and running
migrations. While running, record and catalog mutations check before their first
write and again before commit. Below the watermark they return
`503 disk_pressure`; an unavailable filesystem measurement returns
`503 disk_space_unavailable`. Both include `Retry-After: 5` as a hint, not a promise.
Rejection before commit rolls back logical changes, including payload reservations
and idempotency entries, but does not guarantee filesystem allocations are undone.
Checks sample current availability, including at the exact threshold; they do not
predict the full physical cost of an admitted transaction or reserve bytes.

Unlike the logical payload cap, physical pressure blocks deletes, metadata writes,
and unchanged observations too: they still write tombstones/timestamps/WAL. Exact
record and catalog idempotent replays remain available because they return before
mutation checks. Reads and readiness are not rejected by the watermark. Optional
optimizer builds are deferred and read-side optimizer telemetry is skipped under
pressure; a completed query still returns its answer. Readiness alone does not mean
new writes are admissible—inspect storage status.

Flush, eviction, compaction, and retention remain runnable under pressure to permit
recovery, but they themselves need temporary/WAL/output space and can still fail.
The watermark does not guarantee recovery progress or prevent ENOSPC. After a
low-space restart, free space externally or deliberately lower the watermark to
allow startup; the service will not bypass its startup guard automatically.
The watermark itself introduces no purge/checkpoint policy or forced file shrink.
Existing retention remains the only archive-expiry policy; local generation
reclamation is a separate worker described below.

`GET /v1/storage/status` adds `disk`: filesystem available/total bytes, configured
minimum, guard enabled/below-minimum flags, database/WAL apparent file lengths,
and filesystem-reported allocated bytes. These are bounded native stat calls on
the catalog location and two files, not recursive directory scans. An absent WAL
is zero; unsupported/failed measurements are null with `sample_error`. An in-memory
catalog reports `applicable=false`. `below_minimum=false` with null availability is
unknown, not healthy; enabled mutation checks fail closed. Paths are not exposed.
Samples are not an atomic filesystem snapshot and allocated blocks are not a claim
about uniquely owned physical media or storage billing.

The guard does not measure MinIO/S3 capacity, Docker host backing-disk capacity,
other filesystems used for spill/exports, inode exhaustion, process memory, or peak
temporary usage. Other processes and admitted operations can consume the remaining
space between checks. Disk quotas, workspace reservation, bounded metadata growth,
and a crash-safe live reclamation/activation protocol remain separate work.

See [DISK_GROWTH.md](DISK_GROWTH.md) for the opt-in synthetic experiment, measured
database/WAL/archive sizes across eviction/checkpoints/retention/restart, and its
limits. The experiment confirmed that zero resident raw-payload bytes does not
mean a small or shrinking DuckDB file. Checkpoints are explicit experiment steps,
not a newly enabled application policy.

The follow-up [RECLAMATION_AND_STEADY_STATE.md](RECLAMATION_AND_STEADY_STATE.md)
documents twelve update/retention cycles and `records.RebuildCatalogCopy`, a bounded
offline, copy-only experiment that compares all persisted table data and schema.
It leaves the source untouched and never activates a candidate. Tests include
exact decimals, correlated arrays, replay, deletion, restart, and interruption.
Copying reduces physical allocation in these fixtures but preserves growing
maintenance bookkeeping; neither this result nor twelve cycles proves scale.

The app now uses [managed catalog generations](CATALOG_GENERATIONS.md): an exclusive
local owner lock and a durable selector are held/resolved even with rebuilding off.
`CATALOG_REBUILD_ON_START=true` opts into verified activation before HTTP/workers
start; its default is `false`. Missing/corrupt selectors or selected files fail
closed rather than reverting to a stale catalog. Journaled retirement now removes
the exact old generation after reopening the selected one; unknown/orphan files
remain protected, and four candidate entries block another copy attempt.

`CATALOG_RECLAMATION_ENABLED=true` and `CATALOG_RECLAMATION_INTERVAL=15m` enable the
periodic worker by default. It admits idle work through the existing store gate,
considers 16–256 MiB catalogs, requires at least 1 MiB and 20% savings, and persists
a one-hour attempt cooldown. Requests wait/cancel during the bounded swap; failed
recovery stops the service rather than reverting to stale data. No new service or
model call is involved. The startup rebuild flag remains a separate opt-in override.

Archive maintenance also prunes up to 16 eligible old completed jobs per pass,
keeping the latest 128 and preserving cumulative counters. Pending jobs, records,
tombstones, and exact retry responses are not expired. These are scoped controls,
not a guarantee of bounded total metadata or 50-TB readiness.
`CATALOG_PATH` is the logical identity; preserve its owner/selector sidecars and
selected generation when backing up/moving storage. The original file alone may
be retired/deleted after activation. See the linked operating and recovery constraints.

[Named-volume validation](NAMED_VOLUME_VALIDATION.md) now exercises the deployed
binary with concurrent writers/readers, automatic switching, crash/restarts and a
fresh container. Exact answers/retries survived the bursty fixture. Sustained
foreground saturation can starve background admission; the successful test includes
an explicit idle window and is not a production-scale or power-loss guarantee.

## Foreground admission and background scheduling

The existing Go process now uses one context-aware admission gate for the single
DuckDB connection. Record writes/reads, catalog search, query validation/execution,
storage status, and readiness checks enter a FIFO foreground queue. At most 128
requests may wait for the store; an additional caller receives `429 server_busy`.
Waiting callers can leave promptly on deadline (`503 timeout`) or cancellation
(`503 request_canceled` when a response can still be delivered), without waiting
for the active database operation to finish. A write canceled while still queued
does not execute later. Once a write has started, cancellation can race with commit;
use the existing idempotency contract when retrying an uncertain response.

Flush, compaction/cleanup, and optimizer passes never queue behind requests. A
busy store defers that tick, and the existing worker retries on its next scheduled
tick. Foreground waiters receive ownership before a new background pass can start.
Deferral is expected contention, not a storage failure, and does not emit an error
log on every tick. No new scheduler service, dependency, endpoint, or setting is
needed. Internal Go background methods return `ErrBackgroundDeferred` to callers
that manage their own scheduling.

An active optimizer pass gets a 50 ms grace period after a foreground request
queues. If a live waiter remains, its context is canceled cooperatively. Short
builds can finish without interruption; canceled waiters do not keep interrupting
useful work. The store remains exclusive until SQL has unwound and the connection
is safe to reuse. A canceled summary is not partially published; a successfully
committed summary remains valid. Any unfinished build is retried from durable
workload evidence. Already-active foreground requests are never preempted by peers.

Active flush and maintenance passes are **not** preempted mid-pass. Their existing
30-second worker deadlines and durable publication/cleanup rules still apply;
optimizer passes retain their five-second worker deadline. These are context
deadlines, not hard wall-clock completion guarantees: native cleanup and maintenance
status updates can outlast them. The earlier contention benchmark used duckdb-go
v2.5.6 and observed its 500 ms interrupt-loop cleanup cost. The current
v2.10505.0 driver also joins its cancellation goroutine before connection reuse;
the historical benchmark is not a measurement of the upgraded driver.
This milestone improves admission and priority; it does not provide instantaneous
native cancellation or concurrent database execution.

`GET /v1/storage/status` adds `scheduler`: active class at status-request arrival,
foreground queue length, admitted/canceled/rejected foreground counts, admitted
and deferred background counts, and optimizer interruption requests. These counters
are process-local and reset on restart; existing optimizer/maintenance evidence
remains durable. Interruption counts are requests to yield, not proof that a build
failed—completion can race with cancellation. Readiness/status requests participate
in admission too. The queue cap covers waiting store operations, not total HTTP
connections, request-body parsing memory, or tenant-level fairness.

Sustained foreground traffic can delay archival, retention, and indexing
indefinitely. Monitor pending revisions/jobs and scheduler deferrals; the local
volume keeps pending writes durable; cold records also require their archives. Admission quotas/reserved background
capacity, smaller interruptible archive stages, and stronger latency isolation
remain future work.

## Automatic compaction and retention

Maintenance is enabled by default and runs every 15 minutes in the existing Go
worker. It combines small published archive batches for one tenant and removes
expired superseded revisions. There is no manual-trigger endpoint or new service.
Configuration is in `.env.example`:

| Setting | Default | Meaning |
|---|---|---|
| `MAINTENANCE_ENABLED` | `true` | Set false to pause compaction and cleanup |
| `COMPACTION_INTERVAL` | `15m` | Schedule one bounded pass |
| `RECORD_HISTORY_RETENTION` | `720h` | Keep history for 30 days after supersession |
| `COMPACTION_MIN_BATCHES` | `4` | Minimum inputs for size-only compaction; at least 2 |
| `COMPACTION_MAX_INPUT_BATCHES` | `32` | Maximum whole input batches; at most 32 |
| `COMPACTION_MAX_INPUT_ROWS` | `10000` | Maximum input revision rows |
| `COMPACTION_MAX_INPUT_BYTES` | `67108864` | Configured logical input-byte limit; new jobs also cap at 256 MiB |

A revision's retention clock starts when a content-changing replacement or
explicit delete supersedes it. An old record replaced today retains its former
value for another retention window. Observation-only refreshes do not restart
that clock. Current revisions, including tombstones, are retained indefinitely;
unpublished revisions are never expired. `RECORD_HISTORY_RETENTION=0` permits
current-state-only history after safe archival/compaction, not synchronous erasure.
Existing volumes automatically backfill supersession times from adjacent revisions.

Each durable job freezes a bounded input set and retention decision. The worker:

1. Reads the selected published archives into a private temporary table and verifies
   all revisions against committed metadata, hashes, lengths, and identities.
   Writes new immutable raw/Parquet files for retained revisions from that verified copy.
2. Compares every exported column, including exact JSON text and duplicate-row
   multiplicity, against the verified input copy in both formats. Counts alone are insufficient.
3. Writes a version 3 manifest whose `replaces` lists the old batch IDs.
4. In one DuckDB transaction, publishes the replacement, reassigns retained rows,
   expires eligible local revisions, retires source batches, and records exact
   cleanup targets. Current heads, field catalogs, and logical snapshots are unchanged.
5. Deletes at most 32 recorded objects per pass and persists each acknowledgment.
   Failed cleanup resumes later; a missing local file is an idempotent success.

No source objects are deleted before successful publication. A pre-publication
failure leaves the old archives and local revisions available. Writes after a
staged job remain safe: membership is frozen, so a newer revision cannot be lost.
An interrupted cleanup never causes a published output to be rewritten. A bundle
with no retained rows retires its temporary empty output as well. Completed jobs,
batch provenance, deletion acknowledgments, and idempotency keys remain as metadata.

Deletion is restricted to generated batch IDs and the three known filenames under
the configured service-owned prefix. Cleanup never lists/globs a bucket or removes
caller-owned source files. It refuses active references, changed destination/policy
on an unfinished job, and versioned buckets. Complete a pending job with its original
prefix/retention policy before changing those settings; disabling maintenance pauses
it safely. The cleanup adapter supports local path-style S3 with static credentials,
not AWS session credentials or version-level lifecycle management. S3 versioning is
checked before cleanup because ordinary DELETE does not reclaim older object
versions. See [AWS DeleteObject semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html).

`GET /v1/storage/status` includes `maintenance`: pending/completed jobs, expired
revision count, expired logical payload/metadata bytes, acknowledged object deletes,
last attempt/success/error, and oversized batches seen by the last candidate scan.
`published_batches` now means active published archives, not all batches ever written.
An individually oversized source is skipped intact; raise the configured limits
to process it. Smaller sources also wait if a compactable bundle cannot fit.

Important limits: this compacts **archives**, not a Parquet base/delta query layout.
The local DuckDB catalog remains the authority for publication; listing bucket
manifests alone is not a recovery protocol. Bucket-only recovery, historical/pinned
snapshots, arbitrary-orphan/multipart cleanup, metadata TTLs, and immediate compliance
purge are not implemented. Maintenance holds the same store lock and has a 30-second
pass deadline, so large jobs or slow storage can delay foreground requests. Candidate
selection scans local revision metadata/payload lengths; rewrite limits are not a
hard bound on selection I/O or DuckDB memory.

Expired payloads and retired unversioned objects are permanently removed; recovery
requires an independent backup. `expired_payload_bytes` is logical data removed,
not measured compressed disk space reclaimed. DuckDB may reuse freed pages without
immediately shrinking its file. Current records and small bookkeeping tables still
consume space; this milestone does not promise a fixed total storage footprint.

## Scoped descriptions (deterministic catalog foundation)

You can now store descriptions for all data in a tenant, a named collection/cohort
subset, or a field inside that subset. Descriptions are optional and do not change
raw records or inferred schemas. The v3 planner uses bounded scoped text and
description-backed field retrieval; ordinary field-search BM25 remains unchanged.
It does not infer relationships, persist structured interpretations, or implement
description overrides.

For example, create a generic named subset and describe one of its fields:

```sh
curl -s -X PUT http://localhost:8081/v1/catalog/scopes/purchase-orders \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"tenant-123","expected_revision":0,"selector":{"collections":["orders"]}}'

curl -s -X PUT http://localhost:8081/v1/catalog/descriptions/purchaser \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"tenant-123","expected_revision":0,"description":{"scope_id":"purchase-orders","field":{"segments":[{"key":"customer_ref"}]},"text":"Identifies the purchaser, not the salesperson."}}'

curl -s -X POST http://localhost:8081/v1/catalog/descriptions/resolve \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"tenant-123","scope":{"collections":["orders"]}}'
```

Use `"tenant_wide":true` instead of `scope_id` for tenant-wide context; omit
`field` to describe the entire subset. Collections are caller-supplied
`metadata.collection` labels, so an `intune_devices` collection works exactly the
same way as `orders`. Field segments preserve literal keys and array boundaries:
`[{"key":"items"},{"array":true},{"key":"code"}]` targets each item code, while
`[{"key":"items.code"}]` targets that literal object key. `[]` targets the root.

| Endpoint | Behavior |
| --- | --- |
| `PUT /v1/catalog/scopes/{id}` | Create/fully replace a nonempty named selector |
| `GET /v1/catalog/scopes?tenant_id=...` | List active selectors |
| `DELETE /v1/catalog/scopes/{id}` | Delete an unused selector; active description dependencies return 409 |
| `PUT /v1/catalog/descriptions/{id}` | Create/fully replace scoped text |
| `GET /v1/catalog/descriptions?tenant_id=...` | List active descriptions |
| `DELETE /v1/catalog/descriptions/{id}` | Remove active text, retaining a revision tombstone |
| `POST /v1/catalog/descriptions/resolve` | Return applicable text, selectors, field bindings, counts, and overlap pairs |

All mutations, including DELETE, take JSON with `tenant_id`, required
`expected_revision` (0 for a new ID), and optional `idempotency_key`. Updates require
the current revision. Lists support `limit` (default 50, maximum 100), `after`, and
`catalog_version`; pass both returned `next_after` and version to continue. Any
record/catalog change invalidates old continuation versions. Only active entries
are listed. The local prototype trusts the caller's tenant ID; production
authentication and authenticated authorship remain required before external use.

Resolution uses exact collection/cohort/field summaries maintained in the record
write transaction, not identically named fields elsewhere. It reports
`matching_records`, `field_records`, and unresolved/partial
field bindings. `overlaps` flags co-applicable descriptions, **not** proven semantic
conflicts; it selects no winner. `all_current_records` is snapshot-relative, not
universal future scope. Field changes, metadata changes, and deletions are reflected
on the next resolution. Existing plans are conservatively invalidated when scoped
metadata changes through a suffix on `catalog_version`.

Prototype limits: 128 IDs per tenant per kind including tombstones, 4096 UTF-8 bytes
per description, 64 KiB per encoded catalog entry, 32 collections/cohorts per selector, and 1024 catalog idempotency
keys per tenant (no reclamation yet). Summary storage is bounded per tenant to 2048
collection/cohort cells, 65536 combined field-presence/array-cost entries, and 16 MiB
of encoded field/cost maps plus collection labels. Record count itself has no
10000-row limit on this summary path.
If a summary budget is exceeded, ingestion continues and that tenant uses the
original exact fallback, capped at 10000 profiles / 16 MiB profile text. Partial
summaries are never used. Overflow fallback is sticky; automatic re-enablement
after cardinality shrinks is not implemented yet. Results/list pages retain their
256-KiB cap, and oversized fallback scopes fail explicitly. Existing volumes get
an automatic restart-safe startup backfill; no import command or model call is
needed. See [ACCURACY_AND_SCALE.md](ACCURACY_AND_SCALE.md) for measurements, write
costs, migration limits, and remaining bottlenecks. The fallback preflight itself
is not a hard I/O bound. Payload-predicate
selectors, automatic admission/discovery, aliases, authenticated provenance, and
semantic overrides remain later work in [SCOPED_CATALOG_METADATA.md](SCOPED_CATALOG_METADATA.md).

When using `/v1/queries/plan`, descriptions must cover the entire declared request
scope. Relevant partial-scope descriptions require clarification; the planner never
silently narrows the dataset. Differing descriptions of the same field path also
cause conservative abstention. Up to 16 descriptions / 8 KiB and 32 bound field
seeds fit inside the existing planner context bounds. Descriptions are untrusted
context, not instructions or proof of complete data. Configured hosted providers
receive admitted text: do not store secrets in descriptions. See
[PLANNER_CONTRACT.md](PLANNER_CONTRACT.md) for admission limits and caveats.

Compound-key relationships and optional background agents that propose catalog
documentation are specified in [RELATIONSHIP_DECLARATIONS_AND_AGENTS.md](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md).
They remain future work; no agent runs automatically or writes descriptions today.

## Discover fields and query records

No schema or metadata is required. Each changed record is profiled in its write
transaction. Exact field/type counts subtract the old contribution and add the
new one. Deletes remove contributions. Existing volumes from the first milestone
are backfilled automatically in restartable pages at startup.

```sh
curl -s -X POST http://localhost:8081/v1/catalog/fields/search \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","query":"groups","limit":20}'

curl -s -X POST http://localhost:8081/v1/queries/execute \
  -H 'Content-Type: application/json' \
  -d '{"plan_version":1,"tenant_id":"demo","aggregate":{"op":"record_count"}}'
```

Field cards include opaque field IDs, escaped paths, array ancestors, observed
type counts, and inferred structural cohorts. Source/collection hints remain
optional. The initial cohort rule uses structural Jaccard similarity >=0.8,
ignores scalar type drift for matching, and preserves representative signatures.
It caps cohorts at 256 per tenant, profile paths at 2048 per record and 2048 bytes
per path, and catalog fields at 10000 per tenant. Budget overflow keeps the record and marks catalog
coverage incomplete; the fallback cohort is `unclassified`.

Catalog-wide `record_count` and `coverage_complete` now come from transactional
cohort totals, not a count over every record profile. The lookup reads at most
256 regular cohorts plus the unclassified bucket per tenant, independently of
description-summary overflow. Replacements/deletes update record and incomplete
profile contributions together. Existing volumes automatically backfill the new
completeness counter in restartable startup pages. API shapes, field ranking,
logical versions, and query semantics are unchanged. Query preflight now also uses
maintained cost summaries when complete; archive routing/budget scans remain.
Measurements and migration limits are in
[ACCURACY_AND_SCALE.md](ACCURACY_AND_SCALE.md).

These are structural groupings, not inferred business meanings. Dynamic-map
detection, cohort merge/split maintenance, descriptions, and aliases remain
future work. Search now uses bounded lexical/BM25 ranking over the current tenant's
path segments and observed type names. It never indexes record values or raw
payloads. For example, `"user principal name"` can retrieve `userPrincipalName` and
`"groups role"` can retrieve a role field with its array context.

Retrieval precedence is exact opaque field ID, case-insensitive canonical path,
case-insensitive literal leaf key, BM25 token matches, then substring-only fallback.
Within each tier, lexical score, record coverage, path, and field ID give stable
ordering. Tokens split punctuation, snake_case, camelCase, acronym and digit
boundaries, retaining whole alphanumeric runs too. Matching is lexical OR, not a
filter requiring every question word. No stemming, synonym expansion, business
meaning inference, embeddings, or model inference is performed. Scores are neither
confidence probabilities nor comparable across queries/tenants/catalog changes.

Responses include `retrieval_version: "lexical-bm25-v1"` and ordered `matches`
containing `field_id`, `kind`, and `score` for accepted primary hits. `fields` also
contains array ancestors and bounded sibling context; context cards are not extra
ranked hits. Empty queries browse by coverage with `kind: "browse"` and score zero.
`limit` caps primary hits (default 50, maximum 200), not added context. The full
response is bounded by 200 cards and 256 KiB. A child and its required array
ancestors are admitted together or omitted together. `has_more` signals truncated
hits/context; it is independent of `coverage_complete`, which describes profiling.

Ranking is recomputed in Go from the current, bounded catalog under the store
gate (at most 10000 tenant cards). There is no persistent search index, refresh
worker, schema migration, extra extension, or service. Replacements/deletes and
restart therefore cannot leave a stale search index. Repeated searches still pay
catalog loading/tokenization cost; caching or FTS is deferred until measurements
justify it. BM25 uses k1=1.2, b=.75 and positive smoothed IDF
`ln(1 + (N-df+.5)/(df+.5))`, one document per cohort-specific field card, with each
distinct query term counted once. The weighting follows the
[BM25 term-frequency/length-normalization model](https://nlp.stanford.edu/IR-book/html/htmledition/okapi-bm25-a-non-binary-model-1.html)
with this explicitly chosen positive IDF variant.

A field ID resolves to a logical JSON path; inference does **not** silently
restrict which records a query examines. Optional `scope.schema_cohort_ids`
and `scope.collections` explicitly restrict the dataset. When several sources
use the same path with different meanings, choose an explicit scope. Incompatible
value types never get coerced: the number `1` and string `"1"` remain distinct.

Use the returned IDs to construct a plan. For example, to count records with a
single group having both name Finance and role Admin:

```json
{
  "plan_version": 1,
  "tenant_id": "demo",
  "where": {
    "array_any": {
      "array_field_id": "<groups field_id from the catalog>",
      "where": {
        "and": [
          {"field_id": "<groups[*].name field_id>", "op": "eq", "value": "Finance"},
          {"field_id": "<groups[*].role field_id>", "op": "eq", "value": "Admin"}
        ]
      }
    }
  },
  "aggregate": {"op": "record_count"}
}
```

`POST /v1/queries/validate` takes this plan and returns a concrete snapshot and
catalog version under `plan`. Pass that `plan` object directly to
`POST /v1/queries/execute`. If a write changes the snapshot between these calls,
execution returns `409 stale_snapshot`. Historical snapshot execution is not yet
implemented. Validation and execution can also be combined by sending an unbound
plan directly to execute; both run under the store's serialization lock.

Supported operations:

- Boolean `and`, `or`, `not`; scalar `eq`, `ne`, `gt`, `gte`, `lt`, `lte`.
- `exists`, `missing`, `is_null`, `is_not_null`, and `array_is_empty`.
- `array_length_eq/ne/gt/gte/lt/lte` compare a root-scope array's length against a
  nonnegative integer fitting int64. Duplicates and null elements count; missing,
  null, and nonarray fields return false (including for `array_length_ne`).
- `array_any` and `array_none` over primitives or one array of objects. Use a
  single block for same-element conditions; separate blocks may match different
  elements. Unscoped child filters and nested quantifiers are rejected.
- `record_count` counts matching parents once. `element_count` requires an
  `array_field_id` and optional element `where`, counting duplicate elements.
- `group_records` groups parents by one root-scope scalar `group_field_id`.
  `group_array_elements` requires both `array_field_id` and `group_field_id` and
  groups matching elements, including duplicates. Its optional `where` applies
  to the same element as the group key. A plan-level `where` only selects parents;
  it does not implicitly filter the elements included in the aggregate.
- Omit `aggregate` for full record results ordered by record ID. Default 100 rows,
  maximum 1000; `truncated` reports a bounded result, not a complete export.

`array_none(P)` requires an actual array: it is true for an empty array and false
for missing/null arrays. `not(array_any(P))` also matches missing/null arrays.
`array_any(not P)` asks whether at least one element fails P. This distinction is
covered by golden tests. Null checks never substitute for missing checks.

### Grouped counts

For devices by OS, set `aggregate` to:

```json
{"op":"group_records","group_field_id":"<OS field_id>"}
```

For Finance memberships by role, use the IDs from one catalog array group:

```json
{
  "plan_version": 1,
  "tenant_id": "demo",
  "aggregate": {
    "op": "group_array_elements",
    "array_field_id": "<groups field_id>",
    "group_field_id": "<groups[*].role field_id>",
    "where": {
      "field_id": "<groups[*].name field_id>",
      "op": "eq",
      "value": "Finance"
    }
  },
  "limits": {"max_groups": 100, "max_array_elements": 100000}
}
```

The response contains `groups`, for example
`[{"key":{"type":"string","value":"Admin"},"count":2}]`. Group keys distinguish
numbers from strings and booleans. Missing uses `{"type":"missing"}`; explicit
null uses `{"type":"null","value":null}`. Empty result arrays are omitted.
Empty/missing/null/nonarray containers contribute no array elements, but an
existing element whose child key is absent contributes to the missing group.

Groups sort by count descending, then key type and canonical value text ascending
for deterministic ties (not numeric magnitude). The default maximum is 100 groups,
with an override up to 1000. Exceeding it fails with `429 budget_exceeded` rather
than returning a partial distribution. `max_rows` applies only to record results.
Validation checks types and input budgets; the actual group count and response
bytes are checked during execution. Multi-key grouping, distinct-parent counts
per array group, sums/averages, and nested-array grouping remain unsupported.

Grouping requires complete catalog coverage and a path with no object/array
values. This type check is conservatively tenant-wide even with a narrower scope.
Numeric keys use the exact canonical number companion, so equivalent values such
as `1` and `1.00` share a group without rounding adjacent decimals. Unlike numeric
range filters, grouping can also distinguish values outside DECIMAL(38,18).
Clients must preserve JSON number tokens rather than decode these keys via float64.

### Numeric filters and budgets

Numeric comparisons use exact DECIMAL(38,18), supporting at most 20 integer and
18 fractional digits. Plans reject paths containing numeric values outside this
range, or an incomplete catalog that cannot establish numeric safety. Storage
still preserves larger JSON numbers. This check is conservatively tenant-wide
for a path, even when a query narrows scope.

The profiler stores a sparse companion JSON tree of exact numeric text, retaining
array positions. Numeric filters read this companion before casting to DECIMAL;
they do not depend on JSON number extraction preserving fractional precision.
This derived data is rebuilt automatically from raw records and adds some local
storage overhead. Its bytes are included in input-cost estimates.

Numeric array scopes expand the payload and numeric companion side by side,
zipped by ordinal. Each element carries its own exact numeric subtree; predicates
no longer re-extract the whole companion array at every element index. Null
placeholders and completely absent companions preserve payload positions, and
nonarrays remain masked before expansion. This applies to `array_any`,
`array_none`, element counts, and element grouping on both read routes. Independent
quantifiers remain independent; predicates inside one quantifier still share one
element. String/boolean-only predicate scopes keep the existing expansion path.
There is no new persisted format, index, service, or migration.

Queries bind all values and paths as SQL parameters and expose no raw SQL.
Default estimated scan budget is 64 MiB (maximum request override 256 MiB), with
a 30-second request timeout and a 4 MiB serialized response budget. Estimates use stored payload
sizes plus envelope allowance; they are not measurements of disk bytes read.
Counts are exact; record responses separately report truncation and execution route.

Every array quantifier or element aggregate also consumes a conservative expansion
budget: lengths summed across the explicit tenant/collection/cohort scope, before
record or element filters. Repeated uses of an array count again. The default is
100000 elements, maximum override 1000000; over-budget plans fail before executing
the result query. `estimated_array_elements` reports this bound, not measured
execution work. Length-only filters do not unnest and do not consume this budget.

Current-record byte costs and root-scope array lengths are now maintained in the
same bounded collection/cohort summaries used for description resolution. This
avoids scanning every record profile or parsing raw JSON just to validate those
budgets. Costs update transactionally on replacement/delete, including metadata
scope changes. Array lengths include nulls and duplicates, count repeated accesses
again, and are summed before filters. Missing/non-string collection labels remain
distinct from a real empty-string label. Summary overflow uses the original exact
scans; any incomplete profile in scope also forces the raw array-length scan.
Incomplete metadata never becomes an assumed zero. In Parquet mode the fallback
reads verified archives plus the pending/staged overlay across the **full explicit
scope**, before record predicates or file pruning. It does not use local copies of
published payloads. It adds three conservative whole-file passes (staging,
verification, length scan) to the normal execution estimate, even for files later
pruned from the result query. `estimated_preflight_bytes` and
`preflight_parquet_files` report those additional archive costs and files; zero
values are omitted. The fallback's file set independently caps at 128. A plan can
therefore fail validation on missing/corrupt archives or budget/fanout limits even
when its final result would require no files. Complete cost summaries still avoid
this read. Heads mode retains its local reference fallback.

Existing volumes automatically
rebuild derived profile costs/summaries at startup, without changing snapshots or
requiring a command. This can delay readiness. These logical cost estimates are
not hard bounds on native memory or physical I/O; Parquet pointer/file-budget
preflights remain separate.
Nonarrays are masked before unnesting, so SQL evaluation order cannot accidentally
expand object properties. Preflight still reads JSON to measure lengths; these
limits do not establish a hard DuckDB peak-memory cap or physical-I/O bound.

## Planner boundary and evaluation

The plan-only endpoint and provider-neutral gate are now implemented; see
[PLANNER_CONTRACT.md](PLANNER_CONTRACT.md) for the proposal format, safety boundary,
limits, model setup, and local evaluation command. The default Compose app intentionally has
no provider and returns `503 planner_unavailable` from `/v1/queries/plan`.
Optional HTTP adapters now support local llama.cpp and hosted OpenAI without a
new Go dependency. The `llm` Compose profile adds only the local inference server;
you supply an existing GGUF file via `LLAMA_MODEL_PATH`. Select `PLANNER_PROVIDER`
and `PLANNER_MODEL` as documented in the contract. Hosted mode requires an explicit
remote-data opt-in and a fresh key in an ignored `.env` or environment. No weights,
credentials, embedding pipeline, or automatic hosted calls are bundled.

Injected providers see only bounded field context and may propose a structured
query or abstain. Tenant/scope/budgets stay caller-controlled, and the service binds
the retrieval snapshot before revalidation. Provider-selected fields must be in
the supplied context; shared paths with unresolved cohort meanings trigger an
abstention. Planning never executes answers or trains the optimizer. The scripted
harness tests paired array scopes and a wrong-plan negative control, not model
quality. The opt-in `planner-eval` service now tests the configured live model on
synthetic records. The first hosted run found semantic failures despite valid
plans; see [MODEL_EVALUATION.md](MODEL_EVALUATION.md) for results and the repeatable
command. Held-out evaluation, local GGUF inference, and `/ask` remain pending.

[LLM_TEST_SUITE.md](LLM_TEST_SUITE.md) describes the progressive suite: the original
12 generic cases, 26 data-driven cases inspired by Intune, Entra, CrowdStrike,
Okta, and AWS response shapes, and eight scoped-description cases across domains.
Reports label scenario families and difficulty tiers
and separate strict/normalized queries, exact counts, retrieval coverage, and
abstention. No vendor SDK or vendor-specific planner logic is added. Independent
holdout cases are reserved but not yet populated. Run the integration development
suite with:

```sh
docker compose --profile eval build planner-eval
docker compose --profile eval run --rm --no-deps -e PLANNER_EVAL_SUITE=integrations-v1 -e PLANNER_EVAL_REPEATS=1 planner-eval
```

## Verification and implementation status

### Parquet-backed current queries and point reads

`QUERY_READ_MODE=parquet` is the application default. Structured queries resolve
each current revision to its published Parquet file, then combine those rows with
unflushed/staged records from the durable local overlay. Joins use tenant, record,
revision, and exact filename; superseded rows and tombstones never become current
results. Historical-only, staged, and retired files are not selected. Compaction
changes physical pointers without changing the logical snapshot; each execution
resolves the current file set again.

`QUERY_READ_MODE=heads` explicitly selects the embedded-heads reference route for
comparisons on fully resident current data, including point lookup. It is rejected
after current payloads have been evicted. In `parquet` mode, point lookup
(`/v1/records/get`) reads published payloads from their exact current archive and
unflushed/staged payloads from heads. The mode is
operator configuration, not a query-plan property; callers cannot supply file
paths or SQL. `/v1/storage/status` reports `query_read_mode`.

Validation and execution report `execution_route`, `parquet_files`,
`overlay_records`, and `estimated_archive_bytes`. File selection uses the explicit
tenant/collection/cohort scope, then applies any available conservative summaries.
`parquet_files_considered` and `parquet_files_pruned` report that reduction. There
is a hard cap of 4096 candidate files and 128 files after pruning; exceeding either
requires narrower scope or compaction.
The scan estimate charges current/profile bytes plus **two whole-file logical
archive estimates**, including retained history: one integrity pass and one
result pass. `estimated_archive_bytes` is the single-pass archive estimate, not
compressed bytes or measured I/O. These conservative budgets can reject a query
that would fit in heads mode; retention can reduce the historical overhead.

Execution checks that every current row in retained candidate files appears exactly once,
with the committed revision snapshot, exact metadata, and matching payload hash
computed from the actual canonical JSON. Missing/unreadable archives return
`503 archive_unavailable`; mismatched/duplicated/missing rows return
`503 archive_mismatch`. There is no silent fallback to local payloads. Ordinary
validation checks catalog pointers/budgets without establishing archive availability;
array-cost fallback is an exception and verifies its required archives during validation.
The service lock prevents its own writes/compaction/cleanup from changing the
file set during a query. Objects must remain immutable and service-owned; this
does not protect against an external writer changing files between the two passes.
Proven-negative files are not opened or integrity-checked by that query; this is
not a global archive audit. Local catalog summaries are trusted derived data.

Point reads verify the returned payload's actual hash, stored hash, tenant/record/
revision identity, revision snapshot, exact metadata, non-deleted state, and exactly
one matching row. They return the same record envelope and observation timestamps
as heads mode; they do not expose archive paths. Required published archives never
silently fall back to heads, including after restart. A pending replacement shadows
the older archived revision immediately; deleted identities return `404` without
reading archives. The point route permits one archive with at most 256 MiB of
logical retained-revision bytes (including history), otherwise `429 budget_exceeded`;
configure smaller flush/compaction batches if needed. This is one verified payload
read, not a full-file audit or a physical I/O guarantee. Byte accounting now reads
the batch's persisted size summary, not every local revision. Missing/stale/invalid
size metadata returns `archive_mismatch`, never a zero estimate or raw-data fallback.
The service gate remains held through verification.

Canonical payload and metadata byte lengths are persisted with each revision.
Flush staging and compaction publication maintain per-batch totals transactionally;
retirement removes obsolete totals. Query preflight reads at most 128 selected
batch summaries; point lookup reads one. Whole-file budgets still include retained
history and the same per-record allowance, and structured queries still charge two
passes. Flush selection, maintenance sizing/expired-byte counters, and optimizer
byte admission use stored counts without reading JSON to measure its length.
The optimizer retains its payload-only allowance; metadata is not newly charged.
These are logical canonical bytes, not compressed Parquet sizes or observed I/O.
Existing volumes automatically backfill revision lengths in restartable 32-row
updates, then one batch summary per transaction before readiness. The initial
migration needs retained local payloads and can delay startup; paging is not a
hard bound on DuckDB scan work. No configuration or service is added.

This is a correctness-first JSON-in-Parquet route, not the optimized base/delta
layout or an out-of-core system. Current payloads, profiles, and retained revisions
still occupy the local DuckDB catalog; numeric comparisons use its exact numeric
companion, and incomplete/overflowed array-budget summaries still require local JSON.
Startup now configures the existing read mode and bucket credentials **before**
profile reconstruction. In Parquet mode, profiles, numeric companions, and array
costs rebuild from verified current archived records or pending/staged overlay data.
Each page has at most 32 records and is fetched/verified before its write transaction.
Missing/corrupt required data stops startup; earlier pages can remain committed and
the next startup resumes pending work. Published records inherit the point-read
256-MiB per-file logical limit. This initial implementation can reopen the same
file for multiple records and may make rebuilds expensive; it is not an online or
50-TB recovery design. Logical snapshot/catalog versions do not change, and raw
payloads are not copied back into heads. No new environment settings are required.
Embedded Go callers can use `OpenWithOptions(ctx, path, OpenOptions{...})` to configure
routing/S3 before rebuilds; `Open(path)` remains the heads-mode compatibility wrapper.

Heads-reference queries and pending/staged records still require local payloads.
Legacy migration that creates missing revision byte counters still needs its raw
local source; those counters are initialized before eviction becomes eligible.
Compaction and optimizer builds now read published archives; their integrity checks
still use retained revision metadata, not local revision payload JSON. The new
archive-backed routes now support the automatic logical eviction described above. Typed projections,
broader predicate-aware pruning, bounded local storage, and stronger workload isolation
remain future work. Archives are now queried, but simply moving JSON into Parquet
does not make selective queries faster.

### Automatic workload-driven file summaries

The existing Go worker now learns which supported fields are queried repeatedly
and builds small per-file membership or exact numeric min/max summaries automatically. No model training,
extra service, manual trigger, new endpoint, or archive rewrite is involved.

| Setting | Default | Meaning |
|---|---|---|
| `OPTIMIZER_ENABLED` | `true` | Enable tracking, automatic builds, and pruning; false pauses all three |
| `OPTIMIZER_INTERVAL` | `30s` | Schedule at most one field/file build per tick |
| `OPTIMIZER_MIN_QUERIES` | `3` | Successful executions using a supported field/summary kind; range 1–1000 |
| `OPTIMIZER_MIN_AGE` | `1m` | Minimum age of that field's evidence; range 0–24h |

Only fully successful executions contribute evidence, once per field/summary kind per query.
Validation calls and failed executions do not train it. Tracking stores the tenant,
logical path (or array/child path pair), bounded hit count, timestamps, and a typed hash of the last comparison
literal—not raw queries or results. Hashing is not anonymization of guessable
values. Telemetry persistence is best effort and can lose an observation without
failing an otherwise completed read. Evidence survives restart, resets after 24
hours of inactivity, and inactive entries are removed on the next enabled pass.
Numeric bounds themselves persist exact minimum/maximum values in the local
catalog, not hashes; they are not exposed in API field cards. Membership and numeric
descriptors for the same path consume separate tracking slots; all supported
numeric operators share one numeric descriptor.

String/boolean `eq` on root-scope fields (including nested object keys) or inside
one positive `array_any` can prove a file irrelevant. Numeric `eq`, `ne`, `gt`,
`gte`, `lt`, and `lte` support the same scopes using exact min/max bounds.
Primitive arrays and arrays
of objects are supported, including complete payloads that are themselves arrays.
An `and` is impossible if one child is impossible; an `or` is impossible only if
every child is. Negation, `array_none`, null/missing predicates, and
element-aggregate filters are not pruning proofs. Nested array quantifiers remain
unsupported by the query DSL. A cold field remains queryable.

Numeric comparisons retain the executor's exact DECIMAL(38,18) domain and catalog
validation requirements. Bounds use exact JSON numbers and rational comparisons,
never floating point. Nonnumeric values do not match numeric predicates; numeric
`ne` is not logical `not`. A singleton bound equal to the query value can exclude
numeric `ne`; mixed numeric values stay candidates. Unsafe historical numbers or
ambiguous object-key traversal through an array make the entire summary incomplete,
not approximately rounded. Numeric summaries store two bounds regardless of the
number of distinct values.

Array summaries contain values across the whole file, not element pairings. If
Finance is absent everywhere, no element can satisfy Finance AND Admin. If both
values are present, the file stays—even if Finance and Admin appear only in
different elements or different records. The exact executor alone decides
same-element matching and counts. `array_none` and `not(array_any(...))` cannot use
this absence rule; they still distinguish empty, missing, and null containers.
Nonarrays are masked before expansion, never treated as arrays of object properties.

Each summary scans **all retained revisions in one published file**, not just
current heads, respecting the executor's JSON-pointer semantics. Membership retains up to 128
distinct typed value hashes. Membership overflow is explicitly incomplete, never a truncated
set that can prove absence. Summaries bind tenant, field path, batch ID, destination,
row count, and format version. Version 1 root summaries remain usable; version 2
array membership summaries have separately hashed array/child descriptors, so literal keys
such as `a/b[*]` cannot collide with array traversal. Versions 3 and 4 add root and
array numeric bounds with separate descriptors; existing versions remain usable.
Publication is atomic after source row-count
verification; cancellation/crash cannot publish half a set. Unknown, incomplete,
malformed, incompatible, or missing summaries keep the file. Hash collisions can
only retain extra candidates. Exact archive/result checks still apply afterward.

New replacement revisions stay in the local overlay or an unknown new file, so an
old negative summary cannot hide them. Deletes follow current-head pointers.
Compaction creates new file IDs which initially have no summaries; the automatic
worker discards retired entries and builds replacements. Index changes do not
change logical snapshots. Disabling the optimizer provides an unpruned comparison
and immediate rollback without deleting records, summaries, or archives.

Hard admission limits are 16 tracked paths per tenant / 128 globally and 64 stored
field/file summaries per tenant / 256 globally. Each build accepts at most 10000
revision rows and 8 MiB of logical payload/envelope estimate, with a five-second
worker deadline. Array summary builds also cap expansion at 100000 elements across
all retained file revisions, before element filters. Membership uses a length
preflight before unnesting; numeric builds decode JSON with exact number tokens
and stop accumulating bounds once array lengths exceed the cap. An over-limit
file gets an unusable/incomplete marker instead;
this does not change the separate query-execution expansion budget. Oversized
byte/row files are skipped. Complete/incomplete markers count toward
the summary cap; there is no unbounded retry/build loop for high-cardinality data.
At capacity, new candidates wait until inactive/retired entries are cleaned up.
Candidate selection and local preflights still inspect catalog data; these limits
are not physical-I/O or peak-memory guarantees. Optimizer work shares the store
gate and now yields cooperatively after the foreground grace period described
above; native cancellation/cleanup can still delay a query.

All four optimizer formats (scalar/array membership and exact numeric bounds) now
build from verified published archives, including historical rows and tombstones.
Compaction uses the same input path. The worker selects exact catalog-owned paths,
materializes a private temporary copy, then verifies every row's identity, revision
snapshot, hash, metadata, timestamps, deletion flag, and persisted byte lengths.
Live payload hashes are recomputed; tombstones must have their committed empty hash
and canonical `null` payload. Missing, duplicate, unexpected, or altered rows fail
the entire pass. Missing archives never fall back to local payload copies, even in
`QUERY_READ_MODE=heads`. Errors are visible in the existing worker status fields;
no pruning summary or replacement archive becomes authoritative after failure.

Only the verified copy feeds subsequent field/array scans and compaction exports,
so changing a source file after verification cannot change that pass's output.
Temporary rows are dropped after success/failure/cancellation and recreated on retry;
interrupted cleanup may retain one temporary table until a later replacement or
connection close. Nothing new is durably cached. Whole input staging is capped at
256 MiB logical payload/metadata/envelope bytes, independently of existing optimizer
and compaction budgets. New compaction bundles use the smaller of the configured
byte limit and this cap. An already-staged legacy job above the cap fails closed
without rewriting its frozen membership and requires operator recovery. The cap
does not guarantee native memory or physical I/O; staging adds archive reads and
temporary storage, and may make small local workloads slower. This worker input
path also supports eviction; it requires no additional service or model call.

`GET /v1/storage/status` includes `optimizer`: enabled state, tracked fields,
stored/complete summary counts, `array_summaries` (versions 2/4),
`numeric_summaries` (versions 3/4), cumulative successful observations, files
considered/pruned, and the last worker/telemetry error. Complete counts may include
retired entries until the next cleanup pass. Array/numeric counts include incomplete
markers and overlap for numeric arrays. This is a bounded statistics optimizer,
not the plan's full cost-based rewrite controller: per-field benefit scoring,
automatic benchmark gates, typed projections, sorting, and correlated element indexes are later
work. Frequency permits a small summary build; an actual absence proof is required
before any file is skipped (numeric bounds can also prove a comparison impossible).

### Tests and repeatable microbenchmarks

Catalog retrieval has a small integration-shaped lexical evaluation and a
repeatable in-memory ranking/context benchmark:

```sh
docker compose run --rm test go test ./internal/records -run TestFieldRetrievalEvaluation -v -count=1
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkCatalogRetrieval -benchtime=5x -count=1
```

The 18-question fixture selected the expected primary field first for 18/18
questions versus 4/18 with the previous substring matcher. This is a constructed
regression fixture, not a held-out natural-language planner accuracy result; it
does not establish the plan's 95% planner gate. Unknown synonyms still fail.
One five-iteration M1 Max run measured about 0.32/2.58/21.56 ms for 100/1000/10000
short field cards, returning 20 primary cards in roughly 9.4 KiB. At 10000 cards,
Go allocation volume was about 24 MB per call. This benchmark includes uncached
tokenization, ranking, and context assembly but excludes database catalog loading,
HTTP transport, and final response serialization from the timer. It is not a
worst-case path-length or concurrent-throughput benchmark. Tests separately cover
tenant isolation, mutation/restart freshness, deterministic ties, type searches,
escaping, no value leakage, cancellation, byte limits, and intact ancestry.

The Go suite exercises full replacement, canonical deduplication, null/scalar
payloads, tenant isolation, atomic rollback, concurrency conflicts, retry replay,
process-exit/WAL recovery, failed-flush restart, byte/row-bounded batches, HTTP
validation, and nested-array fidelity after Parquet export. Compose also runs
the S3 round-trip test against MinIO.

Grouped-query tests cover typed keys, exact decimals, huge numbers, same-element
filters, independent parent filters, input/group/response limits, and group queries
after process restart. A fixed-seed integration-style fixture compares grouped SQL
answers with independent Go counts after replacements, duplicate puts, deletes,
and resurrection. These are correctness fixtures, not large-scale benchmarks.

With Go 1.24+ and a C/C++ toolchain installed, `go test ./...` runs deterministic
tests directly; the MinIO test skips unless `TEST_S3_*` variables are provided.

Parquet/reference golden tests compare arrays, grouping, decimals, scopes, counts,
and record results before/after flush, replacements, deletes, compaction, and
resurrection. Fault tests cover missing/corrupt/duplicated archive rows, invalid
pointers, staged overlay, historical scan budgets, file fanout, and HTTP errors.
Compose additionally exercises MinIO and application restart on the Parquet route.

```sh
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkQueryReadRoutes -benchtime=3x -count=1
```

The benchmark checks a same-element array count on 128 records in eight files.
One local M1 Max run (three iterations, warm process) measured about 4.69 ms/query
for heads and 24.22 ms/query for Parquet with integrity checks; both returned 32.
That tiny fixture establishes a repeatable baseline, not a scale result or a
speedup. Reported allocations cover Go, not native DuckDB memory; estimated bytes
are logical accounting, not disk measurements. Run larger workloads before
choosing a physical optimization.

For the workload-indexed route:

```sh
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkSelectiveFilePruning -benchtime=5x -count=1
```

One M1 Max run (five iterations) on 1024 records, 32 clustered files, and a
platform equality plus a same-element array condition produced:

| Route | ms/query | Parquet files selected | Logical scan estimate |
|---|---:|---:|---:|
| Local heads | 17.17 | 0 | 8,504,640 B |
| Unindexed Parquet | 49.32 | 32 | 25,509,824 B |
| Indexed Parquet, including telemetry | 40.17 | 1 | 9,036,176 B |

All returned the independently expected count of 8. The indexed query skipped 31
files and reduced the logical estimate by about 65%; its short-run latency was
about 19% lower than unindexed Parquet, but still slower than local heads. Summary
construction is outside the timed query loop and adds bounded background work.
This deliberately clustered fixture does not predict wins on mixed/high-cardinality
files, cold fields, or 50 TB workloads. No physical network/disk
byte measurement is implied. Lifecycle tests cover retained history, replacements,
deletes, grouping, all-files-pruned results, cold/overflow summaries, tenant isolation,
pause, cancellation, and restart; Compose proves timer-driven builds against MinIO.

The array-only extension has a separate benchmark with no parent scalar filter:

```sh
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkArrayFilePruning -benchtime=5x -count=1
```

On the same-sized deliberately clustered fixture (1024 records / 32 files), one
five-iteration M1 Max run measured 15.91 ms for heads, 58.15 ms for unindexed
Parquet, and 38.73 ms for indexed Parquet. All returned the expected count of 8;
the indexed route selected one file and reduced its logical scan estimate from
25,503,872 B to 9,034,192 B. This is about 33% lower query latency than unindexed
Parquet in that short run, not a general speedup promise. Array summary construction
is outside the timed loop; Go allocation counts exclude native DuckDB memory.
Independent fixtures cover split-element false matches, primitive type distinctions,
empty/null/missing/nonarray containers, literal escaped keys, positive/negative
Boolean compositions, history retention, root-array payloads, expansion/cardinality
overflow, format compatibility, and restart. Compose exercises automatic array
summary promotion from HTTP query traffic against MinIO, without a manual trigger.

Exact numeric range pruning has its own benchmark:

```sh
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkNumericFilePruning -benchtime=5x -count=1
```

On 1024 records in 32 deliberately clustered files, a root numeric range plus a
same-element string-array condition returned the independently expected count of
8. One five-iteration M1 Max run measured 21.42 ms for heads, 69.47 ms for unindexed
Parquet, and 44.39 ms for indexed Parquet. Numeric bounds alone skipped 31 files;
logical scan estimates fell from 25,557,972 B to 9,060,428 B. That is about 36% lower
latency and 65% lower estimated bytes in this short run, not a production or 50 TB
claim. Summary construction is outside the query loop; Go allocations exclude
native memory. Tests cover adjacent 18-place decimals, integers above 2^53, all
six comparison operators, mixed types, malformed bounds, unsafe retained history,
array correlation, expansion limits, replacements, deletion, retention, and restart.
Compose checks timer-driven numeric promotion and persistence against MinIO.

File bounds reduce candidate files, not per-element execution cost. A separate
benchmark measures the new zipped numeric-array executor without file pruning:

```sh
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkNumericArrayExecution -benchtime=3x -count=1
```

The fixture uses one array of objects, two exact numeric comparisons (adjacent
18-place decimals and integers above 2^53), and a same-element string comparison.
Exactly one quarter of elements match. On one M1 Max, three measured iterations
before and after the compiler change produced these full-query timings:

| Elements | Heads before → after | Parquet before → after |
|---|---:|---:|
| 100 | 6.86 → 6.48 ms | 20.86 → 18.54 ms |
| 1,000 | 52.82 → 13.53 ms | 66.95 → 25.87 ms |
| 10,000 | 4,411.99 → 84.40 ms | 4,444.59 → 99.36 ms |

The 10,000-element case was about 52× faster for heads and 45× for Parquet in this
short local run; these are not general throughput, memory, or 50 TB guarantees.
The Parquet fixture reads a local archive, not MinIO. Ingestion/export are outside
the timer; catalog preparation and Parquet integrity checks are inside. Go
allocations exclude native DuckDB memory. Arrays still consume memory and CPU,
and multiple scopes still charge repeated expansions against existing limits.
Regression tests execute 20,000 mixed-object elements and 120,000 primitive
elements, enforce pre-filter budgets, and check sparse/absent companions, multiple
scopes, negation, grouping, escaped keys, and tenant isolation. Compose also checks
exact numeric array correlation on MinIO after process restart.

The scheduler has a separate synthetic contention benchmark:

```sh
docker compose run --rm test go test ./internal/records -run '^$' -bench BenchmarkForegroundDuringBackground -benchtime=5x -count=1
```

It issues a real record lookup behind a deliberately long DuckDB CPU query with
a 250 ms background deadline. One five-iteration M1 Max run measured about 758 ms
with nonpreemptible work and 558 ms with cooperative yielding. This includes the
observed roughly 500 ms driver cancellation cleanup, not just queue wait; it is
not a JSON-throughput benchmark or a general latency claim. Separate deterministic
tests cover FIFO handoff, a full 128-waiter queue, deadline/cancellation removal,
grant-versus-cancel races, abandoned waiters, unmodified canceled queued writes,
native connection reuse, and successful optimizer retry after interruption.

The record and initial deterministic-query milestones are implemented. These
planned capabilities are still pending:

- richer cohort inference, dynamic maps, aliases, and distribution sketches;
- multi-key grouping, broader aggregates, nested array operations, and pagination;
- optimized base/delta layouts, typed/VARIANT shredding, broader indexes and cost-based rewrites;
- metadata TTLs, historical/pinned snapshots, and bucket-only disaster recovery;
- reliable natural-language semantics, held-out/local-model evaluation, semantic aliases, and `/ask`;
- history, purge, and exports.

Current GET and structured queries default to published
JSON-in-Parquet plus the local overlay. Superseded payload history expires through automatic archive
compaction; current revisions, tombstones, and retry keys remain retained. Do not
interpret this milestone as a 50 TB deployment. The plan describes subsequent phases.
