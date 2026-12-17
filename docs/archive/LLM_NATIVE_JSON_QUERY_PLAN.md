> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Local Go LLM-Native JSON Query Layer: Feasibility and Test Plan

**Product contract update:** [collection-first delivery](COLLECTION_QUERY_DELIVERY_PLAN.md)
defines first-class collections and collection-scoped record IDs for the new
distributed candidate, raw JSON results, inferred schemas/relationships and paired
semantic/scale milestones. Older optional-collection and tenant-wide ID contracts
below describe the legacy implementation, not an implicit migration.

**Current implementation authority:** [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md)
and its [product milestone](PRODUCT_MILESTONE.md) supersede the historical backend
directions below. [Backend portability](BACKEND_PORTABILITY_PLAN.md) preserves
self-hosting and allows a future Aurora adapter only after cost, correctness and
scale qualification. No AWS-only product or immediate cloud integration is planned.

**Earlier implementation plan:** [distributed JSON architecture](DISTRIBUTED_JSON_ARCHITECTURE_PLAN.md)
defines the Trino/Iceberg replacement candidate, publication and snapshot
contracts, Go integration seams, API compatibility, and six staged acceptance
gates. Start with backend viability and distributed scale/freshness tests. The
user still supplies varied raw JSON without schemas; automatic structure,
complex aggregates/joins, scoped descriptions and autonomous learning remain
requirements. This is a plan, not implemented feature parity or production approval.

**Current scale gate:** [scale limits and execution decision](SCALE_LIMITS_AND_DECISION.md)
identifies fixed routing/row/receipt bounds, serialized publication, and absent
distributed execution. The matched pruning control does not demonstrate a
capacity improvement. Growth tests preserve all 30 exact answers through four
million parents, but even a fixed-output relationship query becomes more costly.
The next step is a bounded horizontal-execution/resharding qualification with
exact compound joins, array semantics, mutations on both sides and complete
snapshot coverage. Do not spend another tuning iteration treating single-node
performance as proof of massive scale. Bounded LLM context and database compute
cost are separate goals; no broad exact query is promised constant cost.

**Previous integration gate:** [generation-pruning qualification](SEGMENT_PRUNING_QUALIFICATION.md)
uses a transaction-validated composite routing key to skip historical cold files.
The final matched diagnostic returns 120 exact answers and reduces current file
events from 115 to 67 (228 to 132 for independent groups). Concurrent acceptance
is not repeatable: one 10-QPS run rejects one request; the repeat passes 10 QPS
with 12 rebases but fails at 25 QPS (258/750 exact, 492 rejected). All writes,
changed-image/tuple/key checks, old views and recovery pass. Production cutover
stays blocked. Earlier v4 capacity passes remain historical evidence, not v5
acceptance; these are execution tests, not LLM accuracy or 50-TB readiness.

**Lifecycle progress:** [bounded segment-generation qualification](SEGMENT_REBASE_QUALIFICATION.md)
now passes native automatic rebasing, old-view preservation, admission when
readers pin history, and commit/reopen retries. It completes 15 generation
switches while retaining all 132 files of seven untouched segments. The membership
compiler now also produces 95 exact native query results across old/new views,
including correlated arrays and compound joins to immutable targets. This is an
80-record correctness test using opaque string IDs, not the million-record
numeric-placement workload or an LLM accuracy evaluation. Successful concurrent
capacity, target-side mutations, dynamic segment splitting, and distributed
reclamation safety remain required; logical retirement alone does not bound storage.

**Current read-capacity result:** [the native overlay test](APPEND_OVERLAY_QUALIFICATION.md)
adds a generic tuple-membership index with a structural count-uniqueness proof.
One complete load run passes; its repeat rejects five requests in the two-reader
25-QPS phase. Three readers at 25 QPS pass twice, with 129–130-ms query p95 and
no rejections. Across both runs, all 4,195 completed queries are exact and all
240 publications meet the deadline. Resource limits and workloads are unchanged;
the repeat's overall gate remains failed. Added base membership storage is
14.1 MB for this million-parent fixture; no new service or answer cache is used.
Next gates are tail repeatability, integrated segment rebasing/reclamation and
larger/cold heterogeneous workloads—not production cutover or 50-TB readiness.

**Batching decision:** [the service curve and overlay follow-up](BATCH_AND_DELTA_QUALIFICATION.md)
show that larger publications amortize file reads but still miss freshness,
including fill time. No deadline or production API semantics were relaxed.
The resulting bounded base-plus-delta publisher and hot-file merging are now
qualified above; the separate segment-generation protocol now passes its native
lifecycle test, but integration and physical reclamation remain outstanding.

**Fresh-update gate:** [fresh publication qualification](FRESH_PUBLICATION_QUALIFICATION.md)
now replaces the 512-ID hot set with 7,680 distinct scattered records. Shared
typed verification/old-value discovery removes one source scan without weakening
identity or coverage checks. Completed answers and final payload/array sets are
exact, but fixed-arrival capacity still fails, including with three readers.
Do not infer 50-TB readiness from the older hot-set pass. Next qualify publication
batch amortization and bounded file work; preserve freshness/atomicity and block
production cutover if the current mutation layout cannot meet those gates.

**Common-value follow-up:** [skew and compaction qualification](SKEW_COMPACTION_QUALIFICATION.md)
now exercises a value matching 800,000 of one million parents, with compound
relationships, replacements/deletes, old snapshots and fixed query/write arrivals.
The initial 10-QPS control failed capacity. An opt-in integer-identity/layout
candidate reduces hashing and small-update file work, with explicit placement
validation; it is not a production cutover or a passing 50-TB capacity claim.
The completed follow-up has 7,680 changes and 2,059 exact completed load queries.
A third reader passes the short warm 25-QPS phase within the same 4-CPU/2-GiB cap,
but fresh scattered updates still miss the publication deadline and the overall
gate remains failed. The fresh-update follow-up above now measures that distinction.

**Locator/publication integration:** [the expanded selective test](LOCATED_INDEX_PUBLICATION.md)
now applies 2,048 changes across 512 scattered IDs, completes 788 exact reads in
its concurrent phase and verifies complete raw/typed/array-element results. Pending
locator deltas recover on the next write after injected commit-boundary failures.
This is qualification-publisher integration, not `/v1` or fixed-rate capacity;
that baseline deleted old entries without a bucket predicate. The
[bucket-routing follow-up](LOCATED_INDEX_PUBLICATION.md#bucket-routing-follow-up)
now binds old-value bucket discovery to the same transaction and exact parent set,
skips proven-empty arrays and refuses stale routing. It prunes unrelated buckets;
it does not eliminate genuinely scattered fan-out or bound growth inside a bucket.

**Within-bucket follow-up:** [the measured layout comparison](LOCATED_INDEX_PUBLICATION.md#within-bucket-range-layout-experiment)
adds exact-old-value predicates to index deletion, retaining the query-optimized
layout. At 125k/500k/1M parents, the tested deletion reads 1 file instead of 2/7/14.
All 48 deterministic array/compound-relationship queries remain exact. Location-
range partitioning was tested but rejected as the default: it adds selective-query
fan-out and storage. No new model calls, `/v1` cutover or 50-TB capacity approval
is implied. Next scale gates concern common-value/skewed data, compaction that
preserves clustering, bounded metadata planning and sustained mixed workload.

**2026-09-15 follow-up:** [snapshot-bound record location](RECORD_LOCATOR.md)
implements versioned PostgreSQL ID-to-placement lookup and qualifies real lake
file pruning, replacements/deletes and incomplete-publication refusal. It adds no
service and does not change the logical LLM query language. Publisher integration,
metadata cost at billions of records and broad-query/model accuracy remain gates.

**Current priority (2026-09-10): scale and accurate model-driven queries together.**
The [core feasibility experiment](SCALE_ACCURACY.md) compares raw JSON with inferred,
persisted columns through approximately one million records and executes constrained
model plans against an independent oracle. This supersedes the ordering of the
deployment/credential follow-ups below. Those remain historical evidence, not the
next milestone. The experiment is not the `/v1` port or a 50-TB qualification.
Follow-up measured result: all 48 deterministic typed queries remain exact; model
outcomes improved from 18/23 to 22/23 with runtime semantic checks and one bounded
validation-only repair. All 20 supported questions answered exactly; one unsupported
identity question remained invalid and was blocked. The accuracy gate remains failed.
An independent concurrent experiment passed 600 reads at 10 queries/sec while
growing to 1,599,000 total records, including 300,000 relationship targets, with
replacements/deletes. The rate ramp completed 1,144 reads exactly, but rejected
556/1,000 requests at 50 offered QPS on the largest dataset. That is a measured
capacity limit, not a passing 50-QPS throughput result. Next: fixed-size load sweeps,
per-query work reduction, and unseen-schema/result-set accuracy; see linked evidence.
These are mechanism experiments, not production API capacity or arbitrary-JSON
accuracy guarantees. Broader semantic/generalization and scale gates remain central.

[Fixed-data capacity follow-up](SCALE_CAPACITY.md): controlled reader/load sweeps
identify CPU-heavy array scans and avoidable correlated-join work. An explicit
compound semi-join plus boolean-only array existence improves execution without
changing the accepted plan language or adding services. Two-reader fixed-data
completed throughput improved from 22.92 to 32.68 QPS under a 50-QPS offer, still
rejecting excess work. Correctness and throughput rejections remain separate gates;
constant-factor improvements are not a 50-TB architectural qualification.
The selected compiler's concurrent growth retest completed 1,327 exact answers;
at the largest 50-QPS stage it completed 627/1,000 (previously 444/1,000), still
rejecting 373. The next scale requirement is selective, snapshot-correct pruning
or materialization that reduces scan work as data grows, not more reader-count tuning.

[Selective access-path follow-up](SELECTIVE_ACCESS_PATHS.md) now implements a
tenant-partitioned array-element index in the qualification stack. Snapshot-bound
coverage, atomic replacement/delete maintenance, and typed fallback preserve exact
array and compound-relationship semantics. At one million source records, eligible
single-anchor queries read one index file instead of 50 parent files. The linked
report separates load measurements, storage costs and correctness checks. This is
not autonomous index selection, production `/v1` integration, or a 50-TB claim;
broad queries still scan and prior broad-workload capacity failures remain valid.

[Mixed-write follow-up](SELECTIVE_MIXED_LOAD.md) adds bounded batch maintenance
for the element index, publishing one revision per batch. Concurrent tests exercise
replacements, explicit deletes/recreation, duplicate array elements and compound
joins against revision-specific independent oracles. Publication/file amplification
improves in the initial comparison, but mixed read capacity still rejects work;
this is not a production cutover or a passing sustained-throughput claim.

[Snapshot-routing follow-up](SELECTIVE_ROUTING.md) now tests one-statement
epoch/coverage validation against the two-statement route in an ABBA mixed-load
comparison. Both paths must meet the same completed write target. Stage timings
separate metadata work from execution and queueing, without caching coverage or
changing the logical query contract. Production integration and broader accuracy
remain separate gates.

The final routing/parent-filter qualification completed 5,997/6,000 mixed reads
exactly and all 7,680 scheduled record changes, with three read rejections. Parent
filtering reduced the measured 64-ID extraction from 50 source files to 32;
metadata consolidation was not selected because benefit was inconclusive. The
remaining large-data update gate is snapshot-correct targeted parent location,
not extrapolating these short warm phases to 50 TB. See the linked preserved
failures, integrity-check correction and final measurements.

Deployment follow-up: [component capability roles and the internal reader broker](DEPLOYMENT_CAPABILITIES.md)
separate API ingestion credentials from lake access and preserve guarded remote
point/analytical reads. Publisher and non-destructive compaction retain one fenced
owner; maintenance has no destructive capability. Unknown-operation recovery and
physical retention remain unfinished, and `/v1` is unchanged.

Reader follow-up: [guarded point reads and default-build entry-point enforcement](READER_PATH_ENFORCEMENT.md)
close direct library reader routes. Reference tests opt into a separate build;
dedicated workers cannot use that build. Deployment credential boundaries,
unknown-operation recovery, and physical deletion remain unfinished.

Recovery follow-up: [known-completed maintenance can now recover automatically](MAINTENANCE_RECOVERY.md).
Cleanup has a bounded read-only preview; unknown native outcomes and unguarded read
paths still block deletion. Finite physical retention remains unfinished.

Maintenance follow-up: [automatic bounded merging and its ownership gate](AUTOMATIC_COMPACTION.md)
is the next implementation slice. It introduces authority schema v3 with an explicit
offline migration. Snapshot expiration, physical reclamation, and audited recovery
remain production gates; merging alone does not bound storage growth.

**Status:** Architecture reset; production storage/execution qualification takes priority over feature expansion.  
**Updated:** 2026-09-10

## Current priority: replace the shared embedded-store architecture

[PRODUCTION_ARCHITECTURE.md](PRODUCTION_ARCHITECTURE.md) supersedes this document's
original production-scaling sequence and recommendations to keep extending the
single-process catalog. It defines independent write authority, publication,
snapshot readers, and maintenance; backend selection has explicit stop/go gates.
The first candidate is PostgreSQL plus DuckLake/independent DuckDB workers, not an
approved 50-TB backend. Distributed execution is a pre-port decision gate when
required by the workload, not a promise that worker replication solves broad joins.

The running app remains the original prototype. Existing progress and measurements
below are historical implementation evidence, not completion of the replacement.
Scheduler fairness alone is no longer the next production architecture milestone.

The [write/publication slice](WRITE_PUBLICATION_SLICE.md) now implements the first
transactional authority/outbox and lake publication mechanisms, including replay,
publisher fencing and bounded freshness waiting. It remains an isolated Go backend
under qualification. [Automatic publication supervision](PUBLICATION_SUPERVISION.md)
now discovers tenants, schedules them fairly, persists retries, and coordinates
standby owners. `/v1`, inferred metadata publication, retention, global admission
and service deployment have not been migrated. Continue the architecture gates
before feature or model work.

The [query accuracy / mixed-load gate](ARCHITECTURE_QUERY_QUALIFICATION.md) documents
how catalog navigation, descriptions, relationship evidence and validated plans
survive the backend change. Its new Go-oracle tests exercise exact array filters,
compound joins, and snapshot-consistent follow-ups during publication; model-driven
planning and inferred catalog publication still require their own qualification.

The [integration cross-reference pack](INTEGRATION_CROSS_REFERENCE_TESTS.md) now
provides multi-provider raw-response fixtures and fifteen explicit question/answer
contracts. It distinguishes exact source-scoped joins from candidate identity
links, ambiguous people/hosts, incomplete inventory, and conflicting observations.
These are backend golden tests; planner abstention and autonomous discovery still
require model evaluation after the catalog port.

The [bounded exact-number fallback](EXACT_NUMBER_FALLBACK.md) now addresses the
fixture's precision failure for small resolved candidate sets without adding a
service or persistent universal index. It preserves array ancestry, enforces an
exact decimal domain, and rejects incomplete execution. Selective projection
coverage, whole-query budgets, and planner routing are still required before a
general new-backend query API; raw numeric extraction remains unsafe.

[Evidence-aware query sessions](SMART_METADATA_AND_PROJECTIONS.md) now add automatic
sample field inference, scoped/non-executable relationship assessments, query-local
selective typed projection reuse, and cumulative budgets across query steps. This
is the bounded reader-side slice, not durable adaptive projection promotion. The
linked plan separates observed, suggested, declared and execution-validated metadata
and specifies autonomous promotion/retraction safeguards for the persistent port.

The opt-in [durable projection learner](DURABLE_PROJECTION_LEARNING.md) now persists
bounded demand for stable record-set/path scopes, automatically builds typed lake
artifacts through the fenced publisher, validates exact revision coverage across
query sessions, falls back on stale coverage and retires idle artifacts. Repeated
use does not validate relationship hypotheses. [Stable metadata selectors and
cached inferred catalogs](SELECTOR_CATALOG_REUSE.md) now extend this to bounded
metadata-selected sets: covered warm queries validate identity/revision/hash
membership without loading raw payloads. Unbounded incremental scopes, physical
history reclamation, cost/SLO qualification and planner deployment remain open
gates. Physical deletion stays disabled until reader-safe retention is implemented.

The [reader retention guard](READER_RETENTION_GUARD.md) now adds durable reader
registration before process launch, restart-persistent drain admission, and
automatic termination/reaping before release. Expired orphan registrations remain
blocking. This is the first retention prerequisite, not enabled file reclamation;
full reader-path enforcement and publisher/recovery protection remain required.

The [guarded query worker](GUARDED_QUERY_WORKER.md) now carries bounded typed query
batches through that registered process boundary. It preserves catalog/snapshot
evidence, exact array-number matches, and non-executable compound-key assessments;
failed or oversized worker output cannot become a partial answer. It remains an
opt-in internal interface, not a completed reader/API migration or worker-pool
capacity qualification. Physical cleanup remains disabled.

The [dedicated reader](DEDICATED_READER.md) now validates committed admission before
opening its read-only lake and supplies a bounded fixed-configuration client. A
focused 1/2/4-worker test passed, but the expanded regression reproduced a LinuxKit
RCU stall during concurrent readers and could not confirm container termination.
Runtime recovery and isolated failure investigation now precede further load or
reader migration. This is not completed concurrency or all-reader qualification.

The [runtime isolation harness](RUNTIME_ISOLATION.md) now provides a host-side
watchdog, bounded evidence and layered diagnostic modes without new services.
Process-only baselines pass; native qualification requires a different disposable
runtime. Its production exit criteria retain the exactness, sustained capacity,
finite retention and recovery gates; no 50-TB readiness is claimed.

That [separate local VM](LOCAL_QUALIFICATION_VM.md) is now installed and has passed
native reductions plus two consecutive full core/fault regressions. Use its explicit
Docker context for further qualification; the original Desktop stall is unresolved.

The subsequent [open-loop sustained test](SUSTAINED_LOAD.md) exposed a native engine
error, also reproduced by a bounded write-only churn test. The DuckDB 1.5.5/DuckLake
upgrade clears the reduction and candidate/final sustained runs with exact completed-query
answers and a drained accepted backlog. Explicit maintenance transactions preserve
the concurrent-reader maintenance regression. Final-image evidence and artifact
checks are in that report. Capacity/latency, finite retention and upgrade/recovery
qualification are still required before API migration. The subsequent
[capacity implementation](CAPACITY_QUALIFICATION.md) eliminates rejection in the
fixed local workload through automatic publication windows, schema-scoped metadata
attachment and bounded reader reuse. It preserves fresh query snapshots and adds
pool lifecycle/fault tests; it is not a 50-TB capacity result.

## Implementation progress

The first record-lifecycle milestone is implemented; see [README.md](LEGACY_API_README.md)
for runnable Compose commands and [api/openapi.yaml](../../api/openapi.yaml) for the
implemented API contract. It includes complete single/batch replacements, atomic
revision and idempotency handling, explicit single/batch deletion, current-record
lookup, local WAL durability, and automatic raw JSON/Parquet archival to MinIO.

The next milestone now includes automatic bounded structural cohorts, exact
current field/type counts maintained transactionally on replacements/deletes,
catalog search with array-group expansion, and parameterized structured queries
for record/element counts, bounded record results, scalar predicates, and
correlated array quantifiers. Existing local volumes backfill profiles on startup.
See the README and OpenAPI for the implemented subset and explicit limits.

The executor also supports single-key record grouping, explicit array-element
grouping, and array-length predicates. Group keys preserve scalar types and exact
canonical numeric tokens, with distinct missing/null buckets. Group count,
serialized-response bytes, and conservative pre-filter array expansion have
independent limits. A fixed-seed integration-style fixture checks grouped answers
against independent Go ground truth through replacement/deletion/resurrection.
Multi-key grouping, other aggregates, nested array scopes, and scale benchmarks
remain later work; this is not a claim that Phase 0's large datasets are complete.

The first Phase 3 step now adds lexical/BM25 field discovery in the existing Go
application. Exact ID/path/key matches precede token scoring and substring fallback;
case/acronym/digit-aware tokens cover canonical path segments and observed types,
never payload values. Responses distinguish ranked primary matches from structural
array context, with whole-ancestry admission under 200-card/256-KiB caps. Ranking
is tenant-local, deterministic, and recomputed from current cards, requiring no
new service, DuckDB extension, refresh process, or migration. This deliberately
uses a small Go scorer instead of an FTS index for the bounded 10000-card catalog.
The README documents the scoring variant and an 18-question regression fixture
(18/18 primary top-1 versus 4/18 for substring matching), plus a catalog-only
benchmark at 100/1000/10000 cards. Neither establishes held-out planner accuracy.
Descriptions/aliases, comprehensive semantic ambiguity handling, and the Phase 3
evaluation gate remain pending; lexical matches do not imply semantic certainty.

The provider-neutral constrained planner boundary and scripted evaluation harness
are also implemented; see [PLANNER_CONTRACT.md](PLANNER_CONTRACT.md). `/v1/queries/plan`
can accept an explicitly injected provider's proposal, restrict its field references
to bounded context, bind caller-owned authority and a concrete snapshot, and apply
the executor validator without executing an answer. Unresolved cross-cohort path
meanings trigger conservative abstention. Context/output/admission bounds,
cancellation, provider-error sanitization, and wrong-array-scope evaluation controls
are tested. The default Compose application has no provider and returns
`planner_unavailable`. Optional llama.cpp and OpenAI HTTP adapters are now wired
through environment configuration, with schema-constrained proposals, bounded
responses, no retries/redirects, credential isolation, and explicit remote opt-in.
The optional `llm` Compose profile uses a digest-pinned CPU server and a read-only
operator-supplied GGUF file; it downloads no weights. HTTP stub tests and image
CLI/profile checks pass. The configured OpenAI model has now completed a 24-call
development evaluation and a separate six-call diagnostic run; see
[MODEL_EVALUATION.md](MODEL_EVALUATION.md). A dedicated opt-in Compose service runs
temporary synthetic fixtures, checks golden queries/counts before inference, and
records separate correctness, abstention, latency, usage, and provenance measures.
The baseline got 15/18 supported answers correct and safely abstained on 5/6
unsupported/ambiguous attempts. Same-element and element-count errors and an
incorrect interpretation of an undefined "secure" predicate show that the Phase 3
gate is not met. The prompt/model were not tuned during these runs. Local GGUF
inference and independently held-out integration evaluation remain untested.
No embeddings or additional Go dependencies were introduced.
This is boundary/harness completion, not completion of natural-language planning,
semantic ambiguity detection, held-out evaluation, or the Phase 3 accuracy gate.

A progressive, data-driven integration evaluation suite is now implemented; see
[LLM_TEST_SUITE.md](LLM_TEST_SUITE.md). It retains the 12 vendor-neutral cases and
adds 26 development questions over synthetic Intune/Entra/CrowdStrike/Okta/AWS
resource shapes. Metadata records source references, scenario family, tier, and
split. Golden paths are resolved against the inferred catalog, with no new vendor
logic in the planner. Narrow query normalization is scored separately from strict
shape and exact counts; it only reorders Boolean operands or unwraps one-child
Boolean nodes. The first integration run passed 19/26 checks: 17/21 supported
counts, 4/5 safe abstentions, and 2/5 exact abstention reasons. The provider prompt
and model are unchanged. Holdout split selection is implemented but an independent
holdout is not populated; this does not establish improvement or the Phase 3 gate.
The live runner now has an explicit maximum-call budget before inference.

The next complex-query target is documented in
[COMPLEX_QUERY_SCENARIOS.md](COMPLEX_QUERY_SCENARIOS.md): generic relationships,
distinct entity selection, and follow-up result sets over arbitrary JSON. IT
inventory is one example alongside commerce and logistics, not a built-in domain
schema. This is a planned capability, not implemented join/session support or a
completed evaluation. It prioritizes provenance-backed relationships, exact
cross-domain set tests, and server-owned result references before comparing
stronger models on the complete workflow.

[SCOPED_CATALOG_METADATA.md](SCOPED_CATALOG_METADATA.md) now specifies optional
tenant-wide, subset, and field-level descriptions, automatic value-based
relationship discovery, common-value handling, and separate structural/semantic
evidence. It defines conflict resolution, lifecycle, proposed catalog APIs, and
cross-domain acceptance requirements. Scoped-description storage and deterministic
resolution are now implemented: named collection/cohort scopes, tenant/subset/field
text, complete replacement/deletion, revision checks, bounded idempotency, paginated
lists, and snapshot-bound profile evidence/overlap reporting. Metadata mutations
advance the catalog version and invalidate old plans without rewriting records.
The README/OpenAPI document prototype limits. The v3 planner admits bounded
descriptions covering the declared request scope, seeds their bound fields into
retrieval, preserves array ancestry, and treats text as untrusted contextual claims.
It conservatively abstains on relevant partial scopes, competing field definitions,
missing bindings, or description-budget overflow. Ordinary BM25 search remains
unchanged. Persistent structured interpretation, overrides, authenticated authorship,
and automatic relationship discovery/admission remain future work.

[RELATIONSHIP_DECLARATIONS_AND_AGENTS.md](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md)
keeps relationship keys extensible as ordered tuples, with user-declared compound
mappings before automatic tuple search. Optional background exploration is planned
as a budgeted read/propose worker with agent provenance and separate publication
policy, not unrestricted access or automatic rewriting of user descriptions.

The new `descriptions-v1` development suite has eight cases. Its first v2 live run
passed 4/8 checks (seven actual provider calls; one deterministic abstention).
The unchanged generic fixture run passed 7/12. Field retrieval worked, but result
domain and numeric precision failures remain; see [MODEL_EVALUATION.md](MODEL_EVALUATION.md).
These are measured limitations, not completion of the natural-language quality gate.

V3 adds server-enforced count-versus-records and exact numeric-mention guards,
with explicit abstention reasons and separate accepted-mismatch/coverage metrics.
These are narrow safeguards, not a general intent verifier. Description resolution
now stops its preflight aggregate at 10,001 matching profiles and rejects oversized
scopes without returning partial evidence. A repeatable resolver microbenchmark and
the next correctness/scale gates are documented in
[ACCURACY_AND_SCALE.md](ACCURACY_AND_SCALE.md). Large-scale catalog summaries,
held-out evaluation, and automated relationship/agent publication remain gated.

The description-summary milestone is now implemented: collection/cohort cells
carry exact per-record field presence and truncated-profile counts, updated in the
same transaction as replacements/deletes. Existing volumes backfill automatically
in restartable pages. Metadata cardinality/byte limits select the original bounded
exact resolver rather than block ingestion or expose partial summaries. Sparse
fields, same-array-element presence, nulls, collection changes, failed batches, and
restart are checked against profiles and an independent raw-JSON presence oracle.
The resolver microbenchmark now succeeds at 100000 records for a small shared
schema. This did not remove the separate catalog/validator record scans, hot-head
payload copy, or single-store contention; see [ACCURACY_AND_SCALE.md](ACCURACY_AND_SCALE.md).

The next catalog-total milestone now removes the catalog's per-record count scan:
existing cohort record counts are paired with a new truncated-profile counter,
maintained in the same write transaction and read from at most 257 cohort rows per
tenant. Existing volumes automatically backfill that counter before legacy profile
reconstruction or request admission. Migration checkpoints and deltas commit
together; query/snapshot semantics and the planner/model are unchanged. Tests
cover raw mutation expectations, profile-count differentials, late profiling limits,
idempotent retries, rollback, multi-page legacy/resumed migration, and independence
from description-summary overflow.

The query-cost milestone now reuses bounded collection/cohort summaries for exact
current/profile byte estimates and root-scope array expansion totals. The same write
transaction subtracts old contributions and adds replacements; repeated quantifiers
are charged repeatedly, before filters. Overflow retains the original exact scans,
and incomplete profiles force raw array-length preflight. Legacy volumes rebuild
derived costs automatically before readiness; snapshots and public plan shapes stay
unchanged. Differential tests compare both paths through mutations, metadata scope
changes, rollback, empty/missing/nonarray values, truncation, and restart.

Point lookup now follows the existing operator read mode: published payloads come
from a single verified Parquet archive in `parquet` mode, while pending/staged rows
use the durable overlay. Verification checks actual canonical bytes and committed
identity, hash, metadata, revision snapshot, non-deleted state, and uniqueness.
Missing/corrupt published rows fail explicitly, never silently fall back. One-file
point reads cap logical retained-revision input at 256 MiB; smaller flush/compaction
batches may be required. Heads mode remains the reference route. No new service,
model, dependency, endpoint, or configuration variable is introduced.

Persisted byte accounting is now implemented. Revisions carry canonical payload
and metadata lengths; flush staging and compaction pointer publication atomically
maintain bound per-batch totals, and retirement removes obsolete totals. Query and
point-read archive budgets read these summaries rather than scanning revision JSON.
Flush, maintenance, and optimizer byte admission also use stored counts, preserving
their existing budget formulas. Missing/stale/invalid read summaries fail explicitly.
Startup automatically backfills legacy lengths and batches in restartable work;
this still requires retained payloads during initial migration. Tests compare
against raw-byte scans, exercise publication rollback/restart, and prove archive
reads work without local revision JSON columns. No new dependency or setting.

Archive-backed background work is now implemented. Compaction and all four optimizer
summary formats read a private, verified copy of selected published archives rather
than local revision payloads. Verification covers all rows, including history and
tombstones; hashes, metadata, identity, timestamps, lengths, and multiplicity must
match committed revision metadata. Compaction validates both output formats against
this copy before its existing atomic publication/retirement transaction. Missing or
corrupt inputs fail without local fallback or publishing an unsafe pruning summary.
Temporary staging has a 256 MiB logical input cap; new maintenance bundles respect
it, while oversized already-staged legacy jobs remain frozen and require recovery.
Tests prove all summary formats, compaction, pruning, and point reads work after
dropping the local revision payload column in a disposable fixture. Metadata remains
local and trusted; transient tables do not establish an out-of-core memory bound.

Cold-aware profile reconstruction and array-cost fallback are now implemented.
The app configures read mode and object access before startup rebuilds; Parquet
mode obtains published payloads through verified point reads and pending/staged
payloads from the overlay. At most 32 records are fetched and verified before each
profile write transaction; failed pages resume on restart without version changes.
Repeated per-record file opens remain a startup performance limitation.
Array fallback stages/verifies the unpruned explicit scope independently of result
pruning. It preserves repeated-array and pre-filter cardinality rules, charges three
extra whole-file passes, and reports `estimated_preflight_bytes` and
`preflight_parquet_files`. Missing/corrupt archives and oversized scopes fail during
validation; complete summaries still avoid fallback reads. No new services/settings.

Automatic logical payload eviction is now implemented in the existing worker.
After verifying both published archive formats, one transaction clears revision
and matching head copies using SQL NULL as the durable nonresident marker (distinct
from JSON null). Pending/staged payloads and tombstones remain local. No new service
or manual trigger is introduced. `PAYLOAD_EVICTION_ENABLED` defaults on in parquet
mode and off in heads mode; false pauses removal without rehydration. Heads-only
startup/mode switching rejects cold current records. Failed verification or a
rolled-back transaction preserves copies; replacement/delete remain immediate.
Status exposes current residency counts and logical revision payload bytes.
Legacy byte counters initialize before eviction; source data is still required
when migrating missing counters. The pass cap is one batch / 256 MiB logical input,
not physical I/O or disk reclamation. Both catalog and archives remain required.
Logical resident-payload admission is now implemented: app default
`LOCAL_PAYLOAD_MAX_BYTES=268435456` counts resident nontombstone revision bytes,
including history and published copies awaiting eviction. One durable counter
reserves capacity with writes and releases it with verified eviction/retention.
Over-budget atomic writes return `429 storage_backpressure`; no partial records,
snapshots, profiles, or retry entries commit. Deletes, unchanged ingest, and exact
replays remain available. Restart preserves usage; lowering the cap does not
delete existing records. Status reports `payload_budget`; zero disables the cap.
This excludes duplicate heads, metadata/profiles, tombstones, WAL, and temp files;
it is not a physical disk quota. A separate native catalog-filesystem watermark
is now implemented: `LOCAL_DISK_MIN_FREE_BYTES=536870912` by default. Startup and
foreground record/catalog mutations fail closed below it or on measurement failure;
exact replays and reads remain available. Mutation checks occur before writes and
before commit. Physical pressure also blocks deletes/no-op observations, unlike
the logical payload cap. Optional optimizer work pauses; recovery workers remain
runnable but still need headroom. Status reports filesystem availability plus
database/WAL file lengths and allocated blocks. This is not a reservation, and does
not monitor remote bucket capacity or prevent every out-of-space failure.
The opt-in [DISK_GROWTH.md](DISK_GROWTH.md) experiment measures eviction, retention,
checkpoints, restart, and repeated replacements. Raw eviction reaches zero logical
residency but does not establish physical file reclamation. The follow-up
[twelve-cycle experiment](RECLAMATION_AND_STEADY_STATE.md) adds a bounded offline
copy-only builder that verifies all persisted table rows and schema, then tests
reopening and exact queries. It never activates or deletes a catalog. These fixtures
show fluctuating file sizes and smaller fresh copies, but retained maintenance
bookkeeping still grows. Periodic autonomous generation activation, bounded
metadata retention, and larger steady-state/peak-space tests remain required.
The [managed-generation layer](CATALOG_GENERATIONS.md) now provides exclusive local
ownership and a durable active selector. Optional `CATALOG_REBUILD_ON_START` activates
a verified/reopened copy before requests/workers start; default false. Startup never
falls back to a stale generation when the selector/target is missing or damaged.
Process-exit tests cover both sides of selection and new-generation WAL recovery.
The startup layer is extended by [automatic generation maintenance](CATALOG_GENERATIONS.md), which
now gates all store work during periodic swaps, reopens exactly the committed
selection on every recovery path, and deletes only journaled retired/declined local
generations. The default worker checks every 15 minutes, considers 16–256 MiB
catalogs, requires 1 MiB and 20% savings, and persists a one-hour attempt cooldown.
Unknown/unjournaled candidates remain protected. Archive maintenance prunes up to
16 fully acknowledged old jobs per pass outside a global 128-completed-job window,
preserving cumulative totals, live references and exact retry responses. Physical
power-loss/named-volume testing, hard workspace bounds, orphan recovery, latency
soaks, and any retry-history expiry contract remain separate work.
The updated app has been deployed locally. [Named-volume validation](NAMED_VOLUME_VALIDATION.md)
adds three concurrent workload phases, exact answers/retries, automatic retirement,
process crash/restarts and fresh-container recovery. The first continuously busy
trial exposed background starvation; the successful bursty trial uses a documented
750-ms idle window. Bounded maintenance progress under sustained traffic is now an
explicit next scheduling requirement, not something these tests establish.
Archive pointer
selection, remaining preflight scans, and single-store contention also remain scale
work. See [ACCURACY_AND_SCALE.md](ACCURACY_AND_SCALE.md).

Automatic archive compaction and superseded-payload retention now run in the Go
worker, with bounded durable jobs, exact raw/Parquet validation, atomic catalog
publication, and resumable exact-object cleanup. The default history window is
30 days after supersession; current revisions/tombstones and retry metadata remain.
Both local archives and unversioned local S3 are supported. Status reports pending
jobs, errors, expired logical bytes, deleted objects, and oversized batches.

Structured queries now default to published JSON-in-Parquet plus a durable local
overlay, resolving exact current revision/file pointers. The same golden plans
run against the embedded-heads reference route (`QUERY_READ_MODE=heads`) through
flush, replacement, deletion, retention, and restart. Missing or inconsistent
required archives fail explicitly; no silent local fallback is used. Estimates
charge two whole-file passes including retained history, and queries cap archive
fanout at 128 files. The README documents a small repeatable benchmark: the initial
verified Parquet route is slower on that tiny fixture, not a performance claim.

An initial autonomous statistics optimizer now tracks successful string/boolean
equality and numeric comparison workloads, builds bounded file summaries on a timer,
and conservatively prunes files. Positive `array_any` string/boolean equality now
uses separately versioned array membership summaries as well. Whole-file absence
can prove no matching element exists; presence never proves same-element correlation.
Exact numeric min/max summaries support `eq`/`ne`/`gt`/`gte`/`lt`/`lte` at root
scope and inside positive `array_any`, without floating-point conversion. Existing
DECIMAL(38,18) and catalog validation gates remain; unsafe retained historical
numbers or ambiguous paths make bounds incomplete. Negation and `array_none`
remain unknown pruning evidence.
Array builds cap expansion at 100000 elements; overflow is explicitly incomplete.
Existing root/array membership formats remain compatible with the new version-3/4
numeric formats, and all types build automatically and
survive restart. Summaries include all retained
file revisions and bind immutable batch identities; replacements and compaction
use new pointers/files. Inactivity cleanup, admission/build limits, pause, status,
and restart are implemented. The README contains the supported subset, limits,
and a selective 1024-record/32-file benchmark: 31 files skipped, about 65% lower
logical scan estimate, and a short-run latency improvement over unindexed Parquet.
Local heads remain faster in that fixture. This is measured summary pruning, not
the full benefit-scored, replay-gated physical rewrite optimizer described below.
The separate array-only benchmark also skips 31 of 32 files, with identical counts
and a short-run latency reduction from about 58 ms to 39 ms on the documented local
fixture. It does not demonstrate nested-array indexing, element-pair indexes, or
large-scale performance; exact element matching remains in the query executor.
The numeric range benchmark similarly skips 31 of 32 clustered files, reducing
short-run latency from about 69 ms to 44 ms with identical results. Numeric bounds
have constant storage regardless of distinct-value count. File pruning does not
resolve per-element lookup costs. Compose tests automatic numeric
promotion from HTTP traffic and persisted bounds after restart.

Numeric array execution now zips payload elements with the existing lossless
numeric companion, replacing repeated whole-array extraction by ordinal. Exact
decimals, null/missing distinctions, duplicate elements, and same-element matching
are preserved across quantifiers, counts, grouping, and both query routes. No
storage migration or dependency was added. A separate three-iteration local
benchmark on 100/1000/10000-element arrays records the previous and new timings;
the 10000-element case fell from about 4.4 seconds to 84 ms for heads and 99 ms
for local Parquet. This is a bounded fixture, not a general scale or memory claim.
Tests execute 20000 mixed-object elements and 120000 primitive elements, preserve
pre-filter/repeated-scope budgets, and verify MinIO numeric correlation after
restart. Repeated scopes still expand separately and arrays still consume native
memory; hard workload isolation and nested array scopes remain future work.

Foreground admission now uses a cancellable FIFO queue, capped at 128 waiting
store requests. New flush/maintenance/optimizer passes defer while foreground work
is active or queued. An active optimizer yields cooperatively after a 50 ms grace
period if a request is still waiting; native cleanup completes before connection
reuse. Active archive passes are not preempted and keep their existing durable-job
rules and deadlines. Status exposes process-local admission/deferral counters.
Tests cover cancellation races, queued writes that never execute after cancellation,
bounded admission, native SQL recovery, and resumed indexing. The README documents
the synthetic contention benchmark and the pinned driver's roughly 500 ms observed
interruption cleanup. Reserved background capacity, tenant fairness, and hard latency
isolation are not implemented; continuous foreground load can starve maintenance.

Pending payloads, profiles, and retained revision metadata still reside in DuckDB;
verified published payload copies can now be evicted automatically. This is a
baseline archive query route, not the optimized base/delta layout, broader predicate
indexes, bounded local storage, or a demonstrated 50-TB implementation.
Richer profiling, model-driven queries, VARIANT shredding, metadata retention,
historical/pinned snapshots, and bucket-only recovery remain subsequent milestones.
The sections below remain the target design rather than a claim of full completion.

Implementation clarifications: field IDs are opaque strings; inferred cohorts
describe field context but do not implicitly restrict query rows. A caller uses
`scope.schema_cohort_ids` for that restriction. Validated queries bind a concrete
current snapshot and reject execution after a content-changing write. Numeric
filters require exact DECIMAL(38,18) range and complete catalog evidence; otherwise
they fail explicitly. `array_none` requires a real array, whereas `not array_any`
also matches missing/null arrays. Record and element counts have separate operators.

The implemented replacement contract treats optional metadata as part of the
versioned record: changing it creates a revision even if the payload hash is
unchanged, and omission clears it. Observation fields (`last_seen_at` and
`source_observed_at`) refresh on the current head without creating a payload
revision or snapshot. Archived revisions retain the observation at content change.
All batch items use one tenant-scoped idempotency key; duplicate IDs are rejected.

## Decision

The idea is sound if it is framed as a **model-readable semantic catalog and constrained query planner over a conventional analytical data layer**.

The sound parts are:

- describe repeated structure once instead of repeating JSON keys in model context;
- let the model discover relevant fields from a compact catalog;
- use deterministic code for filtering, counting, grouping, and joins;
- retain summaries at dataset, partition, and file/row-group levels so queries can progressively narrow their scope;
- use semantic operations only after deterministic retrieval has reduced the candidate set.

The idea is not sound if the first step is to invent a new storage format, send large pages of records to a model, or deploy a lakehouse stack before a local benchmark establishes a need. Most physical mechanisms in the proposal—columnar encoding, dictionaries, min/max statistics, Bloom filters, projection and predicate pushdown—are database features already available in open-source systems. The custom and potentially valuable part is the **cognitive index**: field meanings, aliases, coverage, examples, distributions, relationships, and a safe tool contract designed for model use.

This distinction matters. The initial product hypothesis is not “we can compress JSON better than Parquet.” It is:

> A small, versioned synopsis can help a model map natural-language questions to reliable executable plans without exposing the model to the full dataset.

That is testable locally.

## What we should prove

The prototype should answer five questions:

1. Can it discover useful structure in heterogeneous JSON without requiring a schema up front?
2. Does the synopsis improve field selection and query-plan accuracy over ordinary schema/sample context?
3. Can every accepted deterministic query return the exact answer from code, rather than an estimate from the model?
4. Do typed projections and existing Parquet metadata materially reduce work for selective queries?
5. Can it do those things with a small stack and a clear path to larger data?

It must also prove a practical mutable-record contract over immutable analytical files: callers can put complete record replacements and explicitly delete records, identical reingests do not create duplicate payload revisions, changed records become visible atomically, and ordinary queries see only the current non-deleted revision.

Token reduction is a useful secondary metric, not the primary claim. TOON-like/tabular rendering should be benchmarked against compact JSON and Markdown for the chosen model. It should not become a persisted format or required dependency unless it wins on both tokens and task accuracy.

## Minimal local architecture

```text
HTTP record writes -> Go application <-> MinIO bucket
                    |              |
                    |              +-- embedded DuckDB
                    |              |     catalog + executor
                    |              |
                    |              +-- autonomous optimizer loop
                    |              |
                    +<-------------+-- Parquet VARIANT data
                                   |
                                   +-- record write API
                                   +-- constrained query API
                                                |
                                          llama.cpp service
                                          (optional profile)
```

### Tools required for the prototype

| Component | Choice | Why |
|---|---|---|
| Local orchestration | Docker Compose | Reproducible startup, networking, health checks, volumes, and environment overrides |
| Application | Go standard library | Preferred implementation language; streaming traversal, API/CLI, fixtures, tests, and bounded concurrency |
| Catalog and exact executor | DuckDB through `duckdb-go/v2` | Official Go client through `database/sql`; one embedded process/file, Parquet/JSON support, analytical SQL, and approximate aggregates |
| Query storage | Parquet with Zstandard compression and `VARIANT` | Open columnar storage; `VARIANT` preserves heterogeneous nested values while selected paths can be shredded into typed columns |
| Local object storage | MinIO | Exercises the S3-compatible bucket boundary locally without AWS accounts or cloud charges |
| Local model, only for planner evaluation | `llama.cpp` server behind an adapter | Local inference and schema-constrained output without making the rest of the system model-specific |

The application has one direct non-standard Go dependency: the official DuckDB Go driver. It bundles native DuckDB libraries and uses CGo, but compilation happens in the application image rather than on the host. The Arrow integration is not required. A local model container and model weights are only needed when testing natural-language planning; model weights have their own licenses and must be reviewed independently of `llama.cpp`.

### Explicitly not required initially

- Iceberg—the prototype does not need snapshots across many writers or management of very large file sets.
- Trino or Spark—there is no distributed scan to schedule yet.
- Postgres—the catalog is local and single-writer.
- ClickHouse—the synopsis is nowhere near large enough to justify a service.
- A vector database—the field catalog should initially be small enough for lexical retrieval or brute-force vector scoring.
- Embeddings—start with paths, aliases, descriptions, and examples; add embeddings only if they improve a measured field-retrieval failure mode.
- A new wire or storage format—render model context at the API boundary.
- LOTUS or Palimpzest—their semantic-operator work supports the concept, but adding either framework would obscure the narrow hypothesis being tested.

## Local Docker Compose boundary

The prototype must be runnable without locally installed Go, DuckDB, MinIO, or `llama.cpp`. Docker and Docker Compose are the only host prerequisites.

Use these Compose services:

| Service | Lifetime | Responsibility |
|---|---|---|
| `app` | long-running or one-shot CLI | Go application with embedded DuckDB; ingest, profile, catalog, plan, execute, and run the autonomous layout optimizer |
| `minio` | long-running | S3-compatible source and derived-data buckets |
| `bucket-init` | exits successfully | Wait for MinIO, then idempotently create/configure the requested bucket |
| `llama` | optional `llm` profile | Local OpenAI-compatible planning endpoint using `llama.cpp` |
| `test` | exits successfully | Build and run Go unit/integration tests against isolated test volumes/buckets |

Do not add Postgres, Redis, a vector service, a queue, or a separate DuckDB container. DuckDB is a library linked into `app`; Go channels and bounded worker pools are enough for the first ingestion pipeline.

### Configuration

Commit safe defaults in `.env.example`; keep developer overrides in an ignored `.env`. At minimum expose:

```text
OBJECT_STORE_ENDPOINT=http://minio:9000
OBJECT_STORE_BUCKET=json-query
OBJECT_STORE_ACCESS_KEY=json-query-local
OBJECT_STORE_SECRET_KEY=change-me-local
OBJECT_STORE_USE_TLS=false

RAW_PREFIX=raw
QUERY_PREFIX=query
MANIFEST_PREFIX=manifests
CATALOG_PATH=/var/lib/json-query/catalog.duckdb

PLANNER_PROVIDER=disabled
PLANNER_BASE_URL=
PLANNER_MODEL=
PLANNER_ALLOW_REMOTE=false
PLANNER_MAX_OUTPUT_TOKENS=2048
PLANNER_REASONING_EFFORT=
PLANNER_REQUEST_TIMEOUT_SECONDS=
LLAMA_MODEL_PATH=./models/model.gguf
LLAMA_CTX_SIZE=8192
LLAMA_THREADS=4

APP_PORT=8081
MINIO_API_PORT=9000
MINIO_CONSOLE_PORT=9001
LLAMA_PORT=8082

ADAPTIVE_OPTIMIZER_ENABLED=true
ADAPTIVE_OPTIMIZER_INTERVAL=5m
ADAPTIVE_OPTIMIZER_LOOKBACK=24h
ADAPTIVE_OPTIMIZER_MIN_QUERY_COUNT=20
ADAPTIVE_OPTIMIZER_MIN_BENEFIT_RATIO=2.0
ADAPTIVE_OPTIMIZER_MAX_REWRITE_BYTES=1073741824
ADAPTIVE_OPTIMIZER_COOLDOWN=1h
ADAPTIVE_OPTIMIZER_MAX_CONCURRENT_JOBS=1

RECORD_HISTORY_RETENTION=720h
WRITE_FLUSH_MAX_ROWS=10000
WRITE_FLUSH_MAX_BYTES=67108864
WRITE_FLUSH_MAX_AGE=5s
PAYLOAD_EVICTION_ENABLED=true # parquet mode; false pauses eviction without rehydrating
LOCAL_PAYLOAD_MAX_BYTES=268435456 # logical resident revision bytes; 0 disables
LOCAL_DISK_MIN_FREE_BYTES=536870912 # catalog filesystem mutation watermark; 0 disables
COMPACTION_MAX_DELTA_FILES=32
COMPACTION_MAX_DELTA_BYTES=1073741824
COMPACTION_INTERVAL=15m
SCHEMA_COHORT_MAX_PER_TENANT=1000
SCHEMA_COHORT_MIN_SIMILARITY=0.80
```

Supply a single existing GGUF file with `LLAMA_MODEL_PATH`; Compose mounts it
read-only. Automatic downloads/model-cache management are deliberately excluded.
Never commit model weights. See [PLANNER_CONTRACT.md](PLANNER_CONTRACT.md) for
implemented model settings and the optional hosted alternative; other future
settings in this section are design targets, not necessarily active knobs.

Keep the default Compose file CPU-portable. Put NVIDIA/CUDA device reservations and the CUDA `llama.cpp` image in an optional `compose.gpu.yaml` override so macOS/CPU development does not inherit Linux GPU assumptions.

### Volumes and networks

- a named MinIO data volume holds raw fixtures and derived Parquet objects;
- an application volume holds `catalog.duckdb`, temporary spill files, and benchmark output;
- a read-only bind mount supplies the selected GGUF model file;
- only the Go API, MinIO console/API, and optional model API expose configurable host ports;
- service-to-service calls use Compose DNS names, never `localhost`;
- health checks gate bucket initialization, application startup, and LLM-dependent tests.

The first operational acceptance command should be:

```text
docker compose up --build --wait
docker compose run --rm test
```

Real-model evaluations run separately with the model profile because loading a
model should not block deterministic storage, query, and HTTP-adapter stub tests:

```text
docker compose --profile llm up --build --wait
```

This starts the configured model but does not run a held-out evaluation. The
current `test` service intentionally uses stub providers even with `llm` enabled.
The separate `planner-eval` service now runs a bounded live development fixture
using `planner.Evaluate`; see [PLANNER_CONTRACT.md](PLANNER_CONTRACT.md). Independently
labeled, held-out cases and local-model performance remain subsequent milestones.

## Storage design

### The hybrid answer to arbitrary JSON

There are three tempting extremes, and none is a good default:

- keeping only JSON text makes unknown fields available but makes many queries parse and scan large payloads;
- creating a physical column for every discovered path produces unstable, extremely wide schemas;
- converting every scalar leaf into an entity-attribute-value row multiplies row counts and makes multi-field predicates expensive record-ID joins.

Use four tiers instead:

1. **Raw truth:** unchanged source JSON, or an immutable locator and hash for it.
2. **Typed envelope:** tenant ID, caller-defined record ID, internal revision, ingest time, deletion state, optional caller metadata, and useful partition keys.
3. **Semi-structured column:** the complete parsed payload in Parquet `VARIANT`, so an unanticipated field remains queryable.
4. **Shredded hot paths:** stable or frequently queried paths materialized as typed Parquet subcolumns for projection and predicate pushdown.

The field catalog describes every observed canonical path, even if that path is not physically shredded. An LLM can therefore formulate a correct one-off query against a cold path. That query may be expensive once; query telemetry can then justify shredding that path in future versions. There is no general representation that makes every possible predicate over arbitrary data cheap without paying a corresponding indexing and storage cost.

### Preserve truth separately from optimization

The submitted JSON remains authoritative. The public identity is exactly `(tenant_id, record_id)`. `record_id` is an opaque caller-defined string and may already contain an integration, account, object type, and source-native ID; the storage layer must not parse it or require CrowdStrike-, Intune-, RunZero-, Entra-, Okta-, or other integration-specific concepts. It only enforces uniqueness within a tenant.

Optional metadata such as `source`, `collection`, `schema_hint`, or `source_observed_at` may improve filtering, governance, and partitioning, but it is not part of identity unless the caller includes it in `record_id`. Metadata must not be allowed to rename a record implicitly. The only required caller inputs remain `tenant_id`, `record_id`, and `data`.

Schema discovery is automatic and descriptive, never a write-time validation requirement. For every current record, the profiler derives a bounded structural signature from canonical paths, container boundaries, and observed value types while excluding detected dynamic-map keys. Within a tenant it assigns records to versioned **schema cohorts** by structural similarity; a sufficiently different document starts a new cohort instead of widening every existing field into one meaningless global schema. Cohort IDs are deterministic catalog identifiers, not model-generated labels.

The field catalog is scoped by `(tenant_id, schema_cohort_id, canonical_path)`. Search may fuse equivalent-looking cards across cohorts for compact model context, but the card must retain cohort coverage and type differences so a query cannot assume that `$.id` or `$.status` means the same thing in every document. Optional `source`, `collection`, and `schema_hint` values influence cohort labeling and retrieval ranking but never override observed structure.

Inference must tolerate wild variation without creating a cohort per record. Use minimum cohort sizes, similarity thresholds, stable merge/split hysteresis, maximum cohort/path budgets, and an `unclassified` fallback. Recompute cohort assignments asynchronously when enough evidence accumulates and publish them with a new catalog version; an already validated query remains bound to the prior catalog/snapshot. Evaluate inferred cohorts against optional source/collection labels when available, but do not require users to provide a schema.

The prototype creates one internal default dataset/catalog namespace per tenant. `dataset_id` and inferred cohort IDs are implementation/catalog concepts, not required write fields. Optional collections act as query scopes and labels; they do not prevent a tenant-wide query across heterogeneous records.

Use immutable record revisions over the object store while exposing ordinary mutable-record behavior. A **put** always supplies the complete replacement JSON value; it is not a merge, partial update, or JSON patch:

- a new `(tenant_id, record_id)` appends revision 1;
- a put whose canonical payload hash matches the current revision is `unchanged`; it updates compact observation metadata such as `last_seen_at` without writing another payload revision;
- a put whose payload changed appends a new immutable revision and atomically makes it current;
- an explicit delete appends a tombstone and removes the record from the current view;
- a repeated delete is idempotent;
- a later put after a tombstone creates a new revision and makes the record current again.

The system does not infer deletion from absence in a later integration run. The caller owns that decision and invokes the delete endpoint explicitly. Arrival order is last-write-wins unless the caller supplies `expected_revision`; a mismatch returns a conflict instead of overwriting a newer value. An optional idempotency key deduplicates retried HTTP requests.

Canonical hashing must preserve JSON distinctions that affect query meaning. Retain numbers without a `float64` round trip, distinguish missing from explicit `null`, sort object keys only for hashing, preserve array order and duplicates, and define a quarantine policy for malformed input and duplicate object keys. Keep an exact raw-body hash separately when byte-level provenance matters.

Ordinary deletion is logical and cheap. Compliance-oriented physical purge is a separate privileged operation because removing all historical copies from immutable Parquet and compressed raw segments requires rewriting files and catalog references. Purge can be implemented after the ordinary delete path is correct.

The query representation is derived and rebuildable inside the local MinIO bucket:

```text
json-query/
  raw/segments/tenant=<tenant-id>/date=<date>/<batch-id>.jsonl.zst
  revisions/tenant=<tenant-id>/date=<date>/part-*.parquet
  current/tenant=<tenant-id>/layout=<layout-version>/part-*.parquet
  manifests/tenant=<tenant-id>/<snapshot-id>.json

app-data volume/
  catalog.duckdb
  spill/
  benchmarks/
```

The first Parquet representation should include stable metadata columns and the complete heterogeneous payload. Selected paths are shredded inside the `VARIANT` column rather than mirrored into an unbounded collection of ad hoc columns:

```text
tenant_id          VARCHAR
record_id          VARCHAR
revision            BIGINT
snapshot_id         VARCHAR
ingested_at         TIMESTAMP
source_observed_at  TIMESTAMP (optional)
deleted             BOOLEAN
payload_hash        VARCHAR
metadata             VARIANT (optional, bounded)
payload              VARIANT (null on tombstones)
```

The revision log is the durable change history. The default query target is a logical current view containing only the latest non-deleted revision for each `(tenant_id, record_id)`. Do not rewrite a tenant's full current Parquet layout on every write. Represent it as:

```text
published compacted base
        + bounded revision delta files
        + tombstones
        = snapshot-consistent current view
```

The DuckDB catalog keeps the compact `record_heads` index used for change detection and point lookup. A published snapshot manifest binds queries to one base plus a fixed delta set. The executor resolves the newest revision per affected record and excludes tombstones; it never scans unrelated historical revisions. The background maintenance loop creates a new base when delta file count, delta bytes, or scheduled-retention thresholds are exceeded, validates it, atomically publishes its manifest, and then garbage-collects objects no longer reachable from a retained snapshot.

Canonical head hashes prevent identical replacements of the same record from being appended again. Unique HTTP submissions are packed into compressed raw segments and Parquet revision batches; never create one object-store object per record or payload hash. Existing caller-owned source objects remain outside this service and a migration script sends their derived records through the normal single or batch HTTP endpoints. Configurable history retention expires superseded revision rows and rewrites raw segments only when policy requires their removal. A tombstone may be collected only after every older base/delta that could resurrect the record is unreachable and the retention window has elapsed. `RECORD_HISTORY_RETENTION=0` may mean current-state-only after safe compaction; compliance purge remains a separate immediate-erasure workflow.

Retention policy independently covers raw HTTP segments, superseded record revisions, tombstones, published snapshots, query logs, and result/export objects. Start with environment defaults and allow future tenant or collection overrides without changing the write contract. A retained or explicitly pinned snapshot keeps every required manifest/object reachable; once history is expired, the API must return `snapshot_expired` rather than silently answering from current data. The background maintenance loop applies retention and reports eligible, retained, rewritten, and reclaimed bytes. Caller-owned source objects are never managed or deleted by this service.

The profiler produces an explicit shredding schema for eligible paths. Do not rely only on automatic inference from the first row group: late-arriving or rare fields may not appear there. Shredding eligibility should initially require a supported scalar type, sufficient coverage, low type-conflict rate, and either known business value or observed query frequency.

Querying an unshredded `VARIANT` path is correct but may require broader reads. Querying a shredded typed path can use Parquet projection and predicate pushdown. Partitioning and sorting add further pruning for appropriate fields. This contrast is a central benchmark and the basis for adaptive optimization.

Current DuckDB supports reading and writing Parquet `VARIANT`, nested field extraction, and explicit shredding. Pin DuckDB and `duckdb-go` versions together and keep the payload access interface replaceable; `VARIANT` is newer than ordinary Parquet primitives, so interoperability with any future non-DuckDB executor must be tested before relying on it.

### Go ingestion shape

Keep ingestion streaming and bounded:

```text
HTTP reader -> record decoder -> identity/hash check -> path walker/profiler -> bounded batch -> one DuckDB writer
                                      |                    |
                                      v                    v
                              catalog deltas        partitioned Parquet
```

- Accept single and batched HTTP puts with a required tenant ID, opaque record ID, and complete arbitrary JSON payload. Migration utilities are ordinary external API clients, not a server subsystem or alternate ingestion path.
- Accept JSONL and top-level JSON arrays through separate readers; do not assume one line always fits a default scanner buffer.
- Preserve numbers with `json.Number`/`UseNumber` during profiling so large integers are not silently converted through `float64`.
- Bound individual record size, nesting depth, new paths per record, batch bytes, worker count, and queued batches.
- Use a small worker pool for CPU parsing/profiling with backpressure. Serialize DuckDB writes through a controlled writer path and use its bulk Appender or set-based loads rather than row-by-row SQL.
- Flush immutable partitions and publish their catalog/snapshot metadata atomically. A crash may leave an unpublished temporary partition, never a partially visible snapshot.
- Serialize head updates for a record and publish a new snapshot only after its revision/tombstone is durable. A query binds to one published snapshot so it cannot see half of a batch.
- Make cancellation flow through `context.Context`; produce a quarantine manifest for malformed or over-budget records.

The standard library is adequate for the first correctness benchmark. A SIMD JSON parser or a separate Go Parquet writer is justified only if profiles show parsing or the DuckDB ingest boundary is the limiting resource.

### Durable write buffering and small-file control

Single-record writes must not create single-record JSON or Parquet objects. In the local prototype, the Go process uses the DuckDB-backed application volume as a durable write-ahead staging area:

1. validate and canonicalize the complete replacement;
2. compare its hash and optional expected revision with `record_heads`;
3. commit the accepted revision, head change, idempotency result, and catalog delta to the local DuckDB transaction/WAL;
4. make the revision visible through the current-query overlay and acknowledge the request;
5. let one background flusher pack staged revisions into bounded `.jsonl.zst` raw segments and Parquet delta files;
6. upload and verify immutable objects in MinIO, publish a manifest, then mark the staged rows flushed;
7. compact base/deltas and apply retention through the existing autonomous maintenance loop.

Flush on bounded row, byte, and maximum-age thresholds so low-volume tenants eventually become durable in MinIO without forcing a tiny object for each request. Mix small tenants in physical batches only when every row retains `tenant_id` and catalog/manifests cannot expose another tenant's files; otherwise use per-tenant batches and accept some small-file overhead. Point reads and queries merge the staged overlay with the published snapshot so acknowledged writes have read-after-write visibility.

The local durability promise depends on the named application volume until a batch reaches MinIO. Tests must kill the process at every transition and prove recovery without duplicate revisions or lost acknowledged writes. A production deployment that cannot accept this single-node durability boundary must either delay acknowledgment until the object-store segment is published or introduce a durable replicated log/table commit layer; that is a measured scaling change, not part of the Compose prototype.

### Shredding policy

A field is a candidate for physical shredding when it meets a transparent policy such as:

```text
eligible = supported_scalar_type
        && type_conflict_rate <= configured_limit
        && (declared_key || query_frequency >= threshold)
        && expected_pruning_or_projection_benefit >= threshold
```

Coverage alone should not decide this: a rare field may be business-critical, while a ubiquitous free-text field may gain little from typed shredding. Record the policy decision and reason in the catalog so a physical layout can be reproduced from a snapshot, layout version, and workload window.

### Autonomous workload optimizer

The application should continuously adapt without a manual trigger. This is deterministic workload optimization, not model training: the LLM does not change weights, choose storage mutations, or decide whether its own output was successful.

```text
validated successful queries
          |
          v
operation-specific telemetry
          |
   periodic evaluator goroutine
          |
          v
bounded optimization job
          |
          v
new isolated Parquet layout
          |
 correctness + replay benchmark
          |
          v
atomic manifest publication or rejection
```

Keep the evaluator and rewrite worker inside the single long-running Go `app` process. This avoids adding a scheduler and avoids multiple processes attempting to write the same DuckDB catalog. The loop starts with the application, uses an injected clock for tests, evaluates on a configurable interval with jitter, and runs at most one rewrite in the prototype.

Only validated, successfully executed plans contribute positive usage evidence. For each field and operator pattern, retain time-decayed measurements of:

- query count and last-used time;
- equality, range, group, projection, and text-operation frequency;
- observed selectivity;
- bytes/files/row groups examined;
- execution latency and whether a cold `VARIANT` path was used;
- fields used together in the same filter/group pattern;
- cache hits and layout version.

Promotion decisions must be operation-specific. Repeated projection may justify shredding; selective equality may justify shredding plus a Bloom filter; range predicates may benefit from shredding and sorting; repeated aggregates may be better served by a cached/materialized summary. Frequency alone is not sufficient.

Use a transparent score along these lines:

```text
expected_benefit = decayed_query_frequency
                 * estimated_bytes_avoided
                 * latency_weight

promotion_score = expected_benefit
                / (rewrite_cost + storage_cost + maintenance_cost)
```

The optimizer acts only when minimum query count, benefit ratio, stability window, rewrite-byte budget, and cooldown gates all pass. It should prefer the least expensive effective action:

1. refresh or extend field/partition statistics;
2. cache a repeated exact result or materialized aggregate;
3. add a field to the explicit `VARIANT` shredding schema;
4. add a Bloom filter or change sort order for a stable predicate pattern;
5. repartition only after much stronger evidence.

Every mutation creates a new immutable layout under a staging prefix. Before publication, the application verifies record counts, identifiers/payload hashes, catalog compatibility, golden-query equivalence, and a replay of the workload that caused the candidate. Publish by atomically switching the dataset manifest in the catalog. Failed or unhelpful layouts are marked rejected and left for bounded cleanup; the previously published layout remains active.

Use hysteresis to prevent churn: promotion and demotion have different thresholds, evidence decays over time, and a recently changed field enters cooldown. Allow critical fields to be pinned and optimizer actions to be globally paused, but normal operation must require no operator invocation. Expose status, decisions, evidence, and rollback in the API for observability rather than making automation opaque.

Resource governance is mandatory. Rewrites yield to foreground queries, obey byte/time/CPU/temp-space limits, and stop cleanly on cancellation or shutdown. Query floods from one caller must not force unbounded physical changes; aggregate evidence by tenant/workload where applicable, rate-limit it, and cap changes per evaluation window.

### Keeping the LLM interaction cheap

For each question, the model should see only:

- a short tenant/scope and snapshot summary;
- roughly 5–20 candidate field cards retrieved from the catalog;
- allowed operators and the structured plan schema;
- optionally a few redacted values when needed to resolve ambiguity.

The model should not see partitions, files, sketches, or records unless it calls a narrowly bounded inspection operation. It returns a small plan; Go validates it; DuckDB performs the exact computation. Embeddings, if later justified, cover field cards—not records.

### Canonical field paths

The profiler assigns stable IDs to canonical logical paths, for example:

```text
12  $.device.name
13  $.device.memory_bytes
14  $.device.operating_system
15  $.registered_users[*].email
```

Rules must be deterministic:

- object keys are escaped unambiguously;
- array positions become `[*]`, not a new field per numeric index;
- scalar, object, and array observations are recorded separately;
- conflicting scalar types are retained as a type distribution rather than silently coerced;
- maximum nesting depth, maximum key length, and maximum new paths per document are bounded;
- map-like objects with unbounded dynamic keys are detected so user IDs or timestamps do not create millions of fields.

Arrays are a common source of plausible but incorrect queries, so array boundaries are part of the logical schema rather than syntax erased during profiling. Each descendant field records its nearest array ancestor, and catalog retrieval that matches an array child expands the result to an **array field group** containing the parent array, sibling fields, observed element types, and bounded length statistics. This gives the planner enough context to form a structurally valid predicate without seeing records.

Version 1 supports these explicit array operations:

- `array_any` over primitive elements;
- `array_any` with a compound same-element predicate over arrays of objects;
- `array_none`, defined as no element satisfying the predicate;
- `array_is_empty` and bounded comparisons on `array_length`;
- presence and null checks that distinguish a missing array, a null array, an empty array, and null elements.

Render the group to the model as one compact unit rather than unrelated flattened paths:

```json
{
  "array_field_id": 120,
  "path": "$.groups",
  "element_type": "object",
  "children": [
    {"field_id": 121, "relative_path": "$.name", "types": ["string"]},
    {"field_id": 122, "relative_path": "$.role", "types": ["string"]}
  ],
  "allowed_filters": ["array_any", "array_none", "array_is_empty", "array_length"],
  "instruction": "Put conditions that must match the same group inside one array_any.where block."
}
```

The critical rule is that every compound condition inside one `array_any` block is evaluated against the same array element. For example, “a group whose name is Finance and whose role is Admin” becomes one correlated block:

```json
{
  "array_any": {
    "array_field_id": 120,
    "where": {
      "and": [
        {"field_id": 121, "op": "eq", "value": "Finance"},
        {"field_id": 122, "op": "eq", "value": "Admin"}
      ]
    }
  }
}
```

Two separate `array_any` blocks may match two different elements. The model-facing schema and examples must make that distinction explicit. Go validates that field IDs inside the block are descendants of the declared array, then compiles the block to one correlated `UNNEST`/`EXISTS` expression.

Array aggregation has an explicit cardinality domain:

- `record_count` is the default and counts each matching parent record once, regardless of how many array elements match;
- `element_count` names one `array_field_id` and counts matching elements;
- `group_array_elements` explicitly unnests one array and groups a selected child field;
- projecting, ordering, or grouping directly by an array child is invalid unless one of these element-domain operations establishes its scope.

The compiler must deduplicate parent identities after an existence filter and must not let multiple unnests create an accidental Cartesian product. Negation remains structural: `array_none(P)` / `not array_any(P)` means no element matches `P`, while `array_any(not P)` means at least one element fails `P`. Both the plan schema and evaluation set include these paired cases because natural-language phrasing can easily blur them.

Physical optimization must preserve the same semantics. Leave complex arrays nested in `VARIANT` initially. If profiling later justifies shredding an array of objects, retain its list/struct shape or materialize a child relation keyed by `(tenant_id, record_id, revision, array_field_id, element_ordinal)`; never independently flatten sibling leaves and then join them only by record ID.

Universal quantification (`array_all`), nested arrays, cross-array element correlation, positional predicates, and order-sensitive sequence queries are rejected in version 1 unless implemented and covered by exact golden tests. An unsupported array request should produce a specific planner limitation or clarification, never fall back to scalar filtering.

### Catalog tables

The first catalog can live entirely in `catalog.duckdb`:

```text
datasets
  tenant_id, dataset_id, name, current_snapshot_id, record_count, created_at

schema_cohorts
  tenant_id, schema_cohort_id, structural_signature, optional_labels,
  record_count, status, catalog_version, created_at, updated_at

record_heads
  tenant_id, record_id, current_revision, payload_hash, deleted,
  schema_cohort_id, first_seen_at, last_seen_at, updated_at,
  current_snapshot_id

record_revisions
  tenant_id, record_id, revision, payload_hash, deleted, metadata,
  source_observed_at, ingested_at, snapshot_id, partition_id

fields
  field_id, tenant_id, dataset_id, schema_cohort_id, canonical_path,
  parent_array_field_id,
  observed_types, observed_element_types, present_count,
  null_count, min_value, max_value, bounded_distinct, top_values,
  min_array_length, max_array_length, redacted_examples, description,
  statistics_status, statistics_as_of_snapshot, status

field_aliases
  tenant_id, field_id, alias, source, confidence

catalog_scopes
  tenant_id, scope_id, selector, revision, created_at, updated_at

catalog_descriptions
  tenant_id, description_id, scope_id_or_explicit_tenant_wide,
  optional_field_target, original_text, author, revision,
  explicit_overrides, binding_status, created_at, updated_at

relationship_candidates
  tenant_id, candidate_id, source_scope_and_components, target_scope_and_components,
  identifier_namespace, structural_evidence, semantic_evidence,
  verification_snapshot, policy_version, status

partitions
  tenant_id, partition_id, dataset_id, version, location, record_count, byte_count

partition_field_stats
  tenant_id, partition_id, field_id, present_count, null_count, min_value,
  max_value, top_values

query_history
  tenant_id, question_hash, catalog_version, snapshot_id,
  normalized_plan, selected_fields,
  execution_route, files_considered, files_read, rows_examined,
  elapsed_ms, result_shape, success

field_usage_windows
  tenant_id, dataset_id, field_id, operator_class, window_start, query_count,
  bytes_examined, rows_examined, elapsed_ms, selectivity, last_used_at

layout_versions
  tenant_id, layout_id, dataset_id, parent_layout_id, manifest_location,
  shredding_schema, sort_keys, status, created_at, published_at

optimization_jobs
  tenant_id, job_id, dataset_id, source_layout_id, proposed_action, evidence,
  estimated_benefit, rewrite_budget, state, validation_result,
  measured_benefit, created_at, finished_at
```

Store partition-level statistics only for partition keys and frequently queried fields. A dense `partition × every field` matrix can become larger than the useful catalog when schemas are wide and sparse.

Examples and top values can contain credentials, personal data, or adversarial text. Redact them by policy, cap their size, label them as untrusted data, and permit cataloging with examples disabled.

### Mutation-aware catalog statistics

Catalog facts default to the current non-deleted view, not everything ever observed. On replacement or deletion, walk both the previous and new payloads and apply exact deltas for record count, path presence, null, container, and type counts in the same transaction as the head change. Moving a record between inferred schema cohorts subtracts its prior contribution before adding the new one.

Some bounded summaries—approximate distinct sketches, top-K values, and min/max when the removed value may have been an extreme—cannot always be decremented correctly. Mark affected summaries `dirty` rather than presenting stale values as current. The autonomous maintenance loop recomputes dirty statistics from the current base-plus-delta view, publishes them with a new catalog version, and retires fields/cohorts whose current coverage reaches zero. Until refresh, field cards expose `statistics_status` and omit or clearly label affected values; exact execution never relies on a dirty synopsis for correctness.

Keep historical schema observations separately only when retention policy requests them. They may help explain past snapshots, but they are not mixed into current field retrieval. The catalog must be fully rebuildable from retained current/revision manifests if the local DuckDB file is lost.

## HTTP API contract

The Go service owns the write, catalog, planning, and execution boundaries. Use JSON request bodies for record operations so caller-defined IDs can contain slashes, colons, spaces, or integration-specific compound values without URL-path ambiguity. Set request and batch byte limits and return an item-level result for batch operations.

### Record write and lifecycle endpoints

| Method and path | Purpose | Initial behavior |
|---|---|---|
| `PUT /v1/records` | Create or completely replace one logical record | Returns `created`, `replaced`, or `unchanged` plus revision/hash/snapshot; never merges fields |
| `POST /v1/records/batch` | Bounded batch of complete replacements | Atomic by default within the accepted batch; supports item-level validation errors before commit |
| `POST /v1/records/delete` | Explicitly delete one record | Appends an idempotent tombstone; never infers deletion from source absence |
| `POST /v1/records/delete-batch` | Explicitly delete a bounded set | Appends tombstones and publishes one snapshot |
| `POST /v1/records/get` | Retrieve the current record by identity | Returns `404` for missing or deleted records unless `include_deleted` is authorized |
| `POST /v1/records/history` | Retrieve bounded revision metadata | Payload inclusion is opt-in and separately authorized |
| `POST /v1/records/purge` | Privileged compliance erasure | Future/administrative: returns an asynchronous job because immutable files may require rewrites |

Single put request:

```json
{
  "tenant_id": "tenant-123",
  "record_id": "crowdstrike:account-7:device:abc123",
  "data": {"hostname": "laptop-17", "groups": []},
  "metadata": {
    "source": "crowdstrike",
    "collection": "devices",
    "schema_hint": "crowdstrike-device"
  },
  "source_observed_at": "2026-09-07T17:00:00Z",
  "expected_revision": 4,
  "idempotency_key": "optional-retry-key"
}
```

`tenant_id`, `record_id`, and `data` are the only required logical inputs. `data` is the complete new value, including when it is a top-level scalar or array; omitted object fields are removed rather than merged from the prior revision. `expected_revision` is optional optimistic concurrency control; when omitted, accepted arrival order is last-write-wins. Metadata is bounded, queryable context but does not participate in identity. The server computes payload hashes rather than trusting a caller-provided hash.

Example response:

```json
{
  "tenant_id": "tenant-123",
  "record_id": "crowdstrike:account-7:device:abc123",
  "status": "replaced",
  "revision": 5,
  "payload_hash": "sha256:...",
  "snapshot_id": "01J..."
}
```

Delete request:

```json
{
  "tenant_id": "tenant-123",
  "record_id": "crowdstrike:account-7:device:abc123",
  "expected_revision": 5,
  "idempotency_key": "optional-retry-key"
}
```

A replacement batch uses a single `tenant_id` plus a bounded `records` array. A delete batch uses a single `tenant_id` plus bounded record IDs and optional expected revisions. Reject duplicate record IDs within one batch unless their operations are byte-for-byte idempotent. Validate the entire atomic batch before writing; the prototype need not add a general-purpose queue service.

Migration and backfill are external client concerns. A small script can stream existing `.json.zst` files, derive each opaque record ID, and call the bounded replacement/delete batch endpoints. It supplies deterministic idempotency keys and persists its own source-file checkpoint if restartability is required. The server sees exactly the same contract for migration, live integrations, tests, and ordinary writes; it has no import jobs, provider adapters, object-listing permissions, or source-format configuration.

### Catalog and query endpoints

Scope/description management plus planned relationship evidence and background
discovery status APIs are specified in
[SCOPED_CATALOG_METADATA.md](SCOPED_CATALOG_METADATA.md#proposed-catalog-api-additions).
Scope/description CRUD and deterministic resolution are implemented; relationship
and discovery endpoints are not. The checked-in OpenAPI remains authoritative
for what can be called today.

| Method and path | Purpose |
|---|---|
| `POST /v1/catalog/fields/search` | Search tenant-visible field cards using path/alias/BM25 and structural expansion |
| `POST /v1/queries/plan` | Convert a natural-language question into a validated plan without executing it |
| `POST /v1/queries/validate` | Validate and estimate a caller- or model-produced structured plan |
| `POST /v1/queries/execute` | Revalidate and execute a structured plan against its bound snapshot |
| `POST /v1/queries/ask` | Plan, validate, execute, and explain one natural-language question |
| `POST /v1/queries/export` | Future/bounded asynchronous export of an exact structured plan to MinIO |
| `GET /v1/queries/exports/{export_id}` | Read export status and authorized result-object location |
| `POST /v1/queries/exports/{export_id}/cancel` | Cooperatively cancel an export and clean unpublished output |
| `GET /v1/optimizer/status` | Show automatic optimizer evidence, jobs, current layout, and last decision; no manual trigger is required |
| `GET /healthz` and `GET /readyz` | Process and dependency health for Compose |

Natural-language request:

```json
{
  "tenant_id": "tenant-123",
  "question": "How many current devices belong to a Finance group with role Admin?",
  "scope": {"collections": ["devices"]},
  "limits": {"max_scan_bytes": 1073741824, "max_rows": 1000}
}
```

The response includes the validated plan, typed answer, selected field cards, exact/approximate status, snapshot/catalog/layout versions, bytes/files scanned, and any clarification or unsupported-operation reason. `scope` filters optional metadata and is never substituted for tenant isolation.

Every endpoint is tenant-scoped before catalog lookup, planning, caching, or execution. In the local prototype `tenant_id` is supplied in the request. A production authentication adapter must derive or authorize it from the principal and reject body/credential mismatches. Idempotency records, catalog examples, query history, result caches, and optimizer evidence use the same tenant boundary.

All responses use a versioned JSON error envelope with a stable machine-readable code. At minimum distinguish validation (`400`/`422`), missing current record (`404`), revision or stale-snapshot conflict (`409`), request too large (`413`), budget/rate limit (`429`), and dependency unavailable (`503`). Publish the executable contract as `api/openapi.yaml`; endpoint examples in this plan are design intent, while the checked-in OpenAPI document becomes the implementation contract.

## Query contract

The model never receives arbitrary SQL access. It produces a small, versioned plan which is validated and then compiled to parameterized SQL.

Example:

```json
{
  "plan_version": 1,
  "tenant_id": "tenant-123",
  "snapshot_id": "01J...",
  "scope": {"collections": ["devices"]},
  "where": {
    "and": [
      {"field_id": 14, "op": "eq", "value": "macOS"},
      {"field_id": 13, "op": "gt", "value": 34359738368}
    ]
  },
  "aggregate": {"op": "record_count"},
  "limit": null
}
```

Initial deterministic operations:

- comparisons: `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `between`;
- null/presence checks;
- exact membership in a bounded value list;
- explicitly scoped array operations described above;
- `record_count`, explicit `element_count`, `count_distinct`, `min`, `max`, `sum`, and `avg`;
- bounded `group_by`, projection, ordering, and sampling.

The validator must enforce tenant ownership, field existence, observed-compatible types, operator allowlists, array ancestry and same-element scope, value parameters, result limits, time/scan budgets, and snapshot/catalog version matching. Tenant ID and authorization scope come from trusted request context and are not chosen by the LLM. Ambiguity produces an abstention or clarification, not a guessed query.

A caller may ask the planning or `ask` endpoint for the current state, but the service resolves `current` to a concrete snapshot before catalog retrieval and returns that immutable snapshot ID in the validated plan. Execution never silently advances an already validated plan to a newer snapshot.

Approximate catalog values help the planner understand and prune. They are never labeled as exact results. An exact user question is answered by the executor unless the user explicitly requests an estimate.

### Query flow

1. Resolve the authorized tenant/scope and `current` pointer to concrete snapshot, catalog, and layout versions.
2. Retrieve likely fields using exact path/alias tokens and simple lexical ranking.
3. Expand any matched array child into its bounded array field group, then give the model only the scope summary and a small set of candidate field cards/groups.
4. Require schema-constrained plan output.
5. Validate the plan without executing it.
6. Estimate its scope and reject or require confirmation if it exceeds configured limits.
7. Execute parameterized SQL through DuckDB.
8. Return a small typed result plus provenance: snapshot/catalog/layout versions, selected fields, exact/approximate status, and execution metrics.

### Result cardinality, pagination, and caching

Interactive model-facing results remain small and typed. Aggregate results return directly. Record projections require an explicit stable ordering; default to `(record_id)` when no other unique order is requested. Pagination uses an opaque cursor bound to tenant, normalized plan hash, concrete snapshot/catalog/layout versions, and the last sort tuple. Do not use an unbound offset cursor that can drift as records change.

Enforce independent limits for scan bytes, execution time, returned rows, returned bytes, groups, and array elements. Request cancellation propagates through `context.Context` into DuckDB. Queries exceeding interactive return limits fail with a specific export-required response; the future export endpoint executes the same validated plan without involving the LLM and publishes immutable result objects to MinIO.

Any result cache key includes tenant, authorization scope, normalized plan, parameters, concrete snapshot, catalog/layout version, and exact-versus-approximate mode. A new record snapshot naturally misses the old key; retention may remove cache entries only after no retained query or cursor references them. Cached results never cross tenants even if plans and payload hashes match.

Semantic filtering is a later operator. Its first safe shape is:

```text
deterministic filters / lexical retrieval
              -> bounded candidate set
              -> model classification
              -> IDs and confidence
```

It must expose that the result is model-derived and non-deterministic. A model should not be invoked once per row over an unbounded dataset.

### Future cross-record identity and relationships

Filtering one record is sufficient for the first prototype, but cross-integration questions such as “devices present in CrowdStrike but absent from Intune” require a relationship contract. Do not parse opaque `record_id` values or silently merge source records. Preserve each record and attach generic identity evidence separately:

```text
record_identifiers(
  tenant_id, record_id, namespace, normalized_value_hash,
  provenance, confidence, valid_from_snapshot, valid_to_snapshot
)

record_relationships(
  tenant_id, from_record_id, to_record_id, relationship_type,
  provenance, confidence, valid_from_snapshot, valid_to_snapshot
)
```

Caller-declared identifiers in a named namespace can support deterministic equality joins. Automatically discovered same-value or similar-value fields create candidates only; they do not become exact identity without a policy and evidence threshold. The LLM may select from allowed, cataloged relationships but cannot invent a join expression or promote an inferred candidate to truth.

Follow [the scoped catalog metadata design](SCOPED_CATALOG_METADATA.md) for the
concrete discovery workflow: bounded incremental summaries, shortlisted field
pairs, exact verification, and evidence/status maintenance. Common values such
as `active` and `true` remain queryable but are weak entity-link evidence; valid
small lookup relations must remain possible. Structural join evidence and the
meaning of a relationship are separate assessments. Optional tenant/subset/field
descriptions supply scoped semantic context, not proof of missing data or authority
to relax execution constraints. Discovery runs automatically; admission is governed
by a versioned policy, with discovery-only as the initial default.

When real questions justify it, extend the closed plan DSL with `related_exists` or `join_on_identifier`, enforce tenant/snapshot scope on both sides, and report relationship provenance in results. A DuckDB edge table is enough initially; no graph database or record-level embedding graph is required.

Concrete examples now include software/device/user, order/customer, and
shipment/destination conversations. Follow the
[generic implementation sequence and acceptance requirements](COMPLEX_QUERY_SCENARIOS.md).
Relationship roles and identifier namespaces must be explicit; automatic schema
discovery does not prove entity identity. Follow-ups refer to a full server-owned
selection, not model memory or the first result page. Until historical query
support exists, invalidate stale selections and require explicit refresh rather
than silently changing what “those devices” means.

## Prototype work plan

All phases in this section run through Docker Compose against local MinIO volumes. Initial acceptance requires no AWS account, cloud bucket, managed service, or 50 TB dataset.

### Phase 0: Fixtures and ground truth

Build a deterministic generator with a fixed seed. It should create device-like JSONL containing:

- common and rare fields;
- nested objects and arrays;
- arrays of objects deliberately constructed so two independent element matches would produce the wrong answer unless predicates are correlated to the same element;
- primitive arrays, empty arrays, null arrays, null elements, duplicate elements, and nested arrays that must be rejected in version 1;
- missing and explicit-null values;
- controlled type drift, such as numeric memory and string memory;
- high- and low-cardinality strings;
- duplicate display names;
- Unicode, quotes, newlines, and oversized values;
- dynamic-key/map-like objects;
- multiple unlabeled structural families with controlled overlap, gradual schema drift, rare variants, and outliers so automatic cohort inference can be scored;
- adversarial values containing prompt-like instructions;
- repeated identical puts, changed replacements, deletes, repeated deletes, resurrection after delete, stale expected revisions, and retried idempotency keys;
- known distributions and query answers.

Generate at least 100 thousand, 1 million, and 10 million record profiles as local hardware permits. Keep the expected answers in a small manifest created from the generator's parameters, then independently verify them with direct code/SQL.

**Gate:** reproducible datasets and trusted expected answers exist before planner work begins, including exact current-record counts after every mutation sequence and array questions that distinguish same-element from different-element matches.

### Phase 1: Record API, streaming profiler, and catalog

Implement the put/delete/batch record contract, durable local staging and MinIO flushing, canonical path traversal, automatic schema cohorts, and bounded per-field summaries:

- present/null/type counts;
- numeric or temporal min/max;
- bounded top values;
- bounded examples with redaction;
- exact distinct count below a threshold, approximate or “unknown” above it;
- tenant, inferred cohort, optional source/collection, and partition counts;
- exact subtract/add deltas for replacements and deletes, with non-decrementable summaries marked dirty;
- background dirty-stat refresh, delta compaction, retention, and orphan cleanup.

Write profiles incrementally so memory is bounded by configured catalog limits, not record count. An unchanged put must not create another payload revision; request retries must be idempotent; changed replacements and tombstones must publish a new snapshot atomically.

**Gate:** record counts and exact profile facts match the current non-deleted ground truth; revision/head/staging state survives forced restart at every flush transition; automatic cohorts recover useful structural families without per-record explosion; dirty statistics never masquerade as fresh; approximate facts stay within declared error bounds; malformed inputs and path-explosion cases fail safely.

### Phase 2: Deterministic executor

Implement the versioned plan schema, validator, SQL compiler, execution budgets, and result/provenance envelope. Start with manually authored plans so database correctness is isolated from model behavior.

**Gate:** every supported golden plan returns the exact expected answer against a bound snapshot. Invalid tenants, fields, types, operators, SQL-injection strings, excessive limits, invalid array ancestry, and unsupported array semantics are rejected. Equivalent queries over nested `VARIANT` and any optimized array representation must return identical record IDs and both parent-record and element-domain aggregates.

### Phase 3: Natural-language planner

Add an interface with three replaceable methods:

```text
rank_fields(question, catalog) -> candidate field IDs
create_plan(question, field cards) -> structured plan or abstention
explain_result(question, result, provenance) -> response
```

Begin with lexical field ranking. Evaluate a local model via `llama.cpp` only after the deterministic path works. Keep the provider boundary compatible with another local or hosted endpoint so model choice does not affect storage.

**Gate:** on a held-out question set, at least 95% of unambiguous supported questions select the correct fields/operators and 100% of executed accepted plans return exact results. Ambiguous or unsupported requests should be measured separately for safe abstention; do not hide them inside aggregate accuracy.

The initial live baseline does not meet this gate. Before adding automatic `/ask`
execution, prioritize preserving requested predicate meaning, same-element versus
independent scope, and parent versus element result domains. Add a separately
reported, narrowly proven query-normalization metric so redundant wrappers do not
masquerade as semantic failures; retain strict query and exact-count results.
Expand counterexample fixtures with missing/null/nonarray values, cross-cohort
ambiguity, irrelevant field matches, and prompt injection. Compare prompt/model
changes on a development split, then evaluate untouched held-out questions. Do
not silently reinterpret unsupported questions or substitute a type-compatible
field merely because it is the only retrieved candidate.

Score array questions as a separate slice. Include paired phrasings where conditions must hold on the same element versus anywhere in the array, and require the plan to choose the correct grouping. A syntactically valid plan with the wrong element scope is an incorrect answer, not a near miss.

### Phase 3 extension: Relationship-aware follow-ups

First implement the scoped-description storage/resolution and candidate-discovery
steps in [SCOPED_CATALOG_METADATA.md](SCOPED_CATALOG_METADATA.md#implementation-and-acceptance-order).
Keep selectors and semantic annotations generic, with deterministic conflict and
invalidation rules. Optional model interpretation follows tested catalog behavior;
it must not become an ingestion requirement.

Implement the [generic relationship milestone](COMPLEX_QUERY_SCENARIOS.md) in order:
independent cross-domain goldens, bounded deterministic relationship execution,
tenant-bound result-set references, then planner and multi-turn evaluation.
Retain the single-turn baseline and score full conversations separately, including
exact entity sets and relationship pairs. Benchmark stronger models through the
existing configurable provider only after the required operations are supported.
Keep model routing optional and evidence-driven; add no graph/vector service.

**Gate:** every deterministic acceptance case passes, including at least one
unrelated non-IT domain through the same executor/planner; live evaluation measures
intent, selected relationship, full-set continuity, and end-to-end correctness.
Unsupported ranges, missing relationships, ambiguous user roles, and stale
references must not produce fabricated or silently broadened answers. The existing
held-out quality target still applies; small development fixtures cannot satisfy it.

### Phase 4: Representation experiment

For exactly the same field cards and questions, compare:

1. compact JSON;
2. a compact Markdown/table representation;
3. a TOON-like representation, implemented locally without changing persisted data.

Measure the selected model's actual tokenizer count, structured-plan validity, field/operator accuracy, latency, and failures on escaping, nesting, nulls, delimiters, and Unicode.

**Gate:** adopt a special rendering only if it materially reduces total prompt tokens (suggested threshold: 20%) with no statistically meaningful accuracy regression. Otherwise keep compact JSON because its tooling and validation are stronger.

### Phase 5: Physical pruning and autonomous optimization

Create three layouts from the same data:

- baseline: validated JSON text in Parquet;
- semi-structured: the same payload as unshredded Parquet `VARIANT`;
- optimized: `VARIANT` with a profiler-derived shredding schema for commonly filtered fields, partitioned/sorted on realistic keys, with controlled row-group sizes.

Run selective equality/range queries and full-scan aggregates. Capture `EXPLAIN ANALYZE`, wall-clock latency, peak memory, file/row-group selection, and bytes read where available. Include cold-cache and warm-cache runs.

First use the three fixed layouts to establish ground truth about which physical changes help each query shape. Then enable the autonomous optimizer and replay a controlled workload:

1. begin on the unshredded layout;
2. repeatedly query designated hot fields while leaving control fields cold;
3. wait for the application's normal evaluator loop—do not invoke an optimize command;
4. assert that a bounded optimization job is created for the correct field/action;
5. allow it to write, validate, benchmark, and publish a new layout;
6. replay the workload and compare correctness, bytes read, and latency;
7. advance the injected clock and verify decay, cooldown, hysteresis, and safe demotion behavior.

Test crash recovery at every job state. Restarting Compose must resume or safely reject an incomplete job without publishing a partial layout. Test workload poisoning, budget exhaustion, concurrent foreground queries, failed equivalence checks, and a candidate whose measured performance is worse than estimated.

**Gate:** the application automatically promotes the intended hot path, does not promote cold/control paths, never publishes an invalid layout, stays within rewrite budgets, and demonstrates a meaningful measured improvement. No manual optimizer command is part of the passing workflow.

### Phase 6: Representative-data pilot

Run the same pipeline on a sanitized sample of real data. Compare path counts, sparsity, type drift, array behavior, catalog size, query mix, and planner accuracy to the synthetic fixture. Synthetic success alone is not evidence that arbitrary production JSON is manageable.

**Gate:** the catalog remains bounded, the supported query set covers valuable real questions, and the improvement over direct/manual querying is large enough to justify continued work.

## Benchmark matrix

Every benchmark run should write machine-readable results containing code version, engine version, model and quantization, hardware, dataset seed/version, cold/warm state, and configuration.

| Dimension | Metrics |
|---|---|
| Ingest | records/s, source bytes/s, peak RSS, output size, object count/size distribution, staging age, created/replaced/unchanged/deleted counts, duplicate bytes avoided |
| Catalog quality | path precision/recall, cohort quality/count/stability, coverage error, type-distribution error, dirty-stat age, top-value accuracy, catalog bytes |
| Planner | valid-plan rate, field/operator exact match, array element-scope exact match, abstention precision/recall, retries |
| Answer quality | exact match for deterministic queries; precision/recall for explicitly semantic queries |
| Model cost | input/output tokens, time to first token, total latency |
| Execution | planning time, execution time, files/row groups read, rows examined, peak RSS |
| Compression | raw JSON bytes versus Parquet bytes; prompt rendering bytes/tokens measured separately |
| Adaptive optimization | candidates/actions, false promotions, rewrite bytes/time, foreground impact, estimated versus measured benefit, rollback/recovery success |
| Record lifecycle | revision conflicts, retry idempotency, acknowledged-write crash recovery, current-view correctness, tombstone behavior, compaction equivalence, retained-history/reclaimed bytes |

Required baselines:

- manually authored exact SQL/plan;
- model given ordinary schema plus a few JSON examples;
- model given the cognitive catalog;
- cognitive catalog with lexical ranking;
- embeddings only if later proposed;
- JSON-text scan versus unshredded `VARIANT` versus shredded hot paths.

Use a held-out question set and fixed seeds. Do not tune prompts on the evaluation questions. Report failures, not just averages; a planner that is usually right but confidently chooses the wrong identity or money field is unsafe.

## Future production scaling (out of initial scope)

**Superseded sequencing:** Production architecture is now the immediate priority;
see [the architecture reset](PRODUCTION_ARCHITECTURE.md). The table below records
the original prototype roadmap and must not drive additional feature work ahead
of the replacement's qualification gates.

The local Compose prototype validates correctness, planner quality, catalog growth, and pruning behavior. It does not attempt to prove 50 TB production performance. This section records future boundaries so the prototype does not accidentally couple itself to local-only behavior.

Scale one boundary at a time:

| Symptom or requirement | Add or change | Do not add before |
|---|---|---|
| Local MinIO storage no longer fits or shared durability is required | An external S3-compatible bucket | Real capacity/durability requirement |
| File listing, snapshots, compaction, or schema evolution become operational problems | Iceberg or another open table format | Measured file-management pain and verified engine compatibility |
| A single machine cannot meet scan SLA | DataFusion, Trino, Spark, or another distributed executor behind the same API | Representative queries show CPU/I/O saturation after pruning |
| Multiple independent writers need a transactional catalog | Postgres or a table-format catalog | DuckDB's single-process write model is actually limiting |
| Synopsis tables outgrow embedded analytical queries | A dedicated analytical metadata store such as ClickHouse | Catalog benchmarks justify another service |
| Lexical field retrieval misses semantic matches at useful scale | Local embeddings, brute-force first | A labeled retrieval benchmark demonstrates the gap |
| Brute-force embedding search violates latency targets | Vector index/database | Catalog vector count and latency demonstrate the need |
| Repeated cold-path scans dominate cost | Extend the explicit Parquet `VARIANT` shredding schema | Query history identifies stable hot paths |

For perspective, 50 TB split into roughly 512 MB files is on the order of 100,000 files before compression and compaction details. The dangerous metadata shape is not merely file count; it is `files × observed fields`. Summaries therefore need tiers:

- all fields at dataset level;
- important fields at partition/file level;
- physical row-group metadata supplied by Parquet;
- expensive indexes only for demonstrated query patterns.

No index can avoid a scan for a never-before-seen predicate over an unindexed arbitrary path. The system should estimate that cost, communicate it, and learn from the query rather than suggesting the model has removed the underlying I/O requirement.

## Future AWS/S3 deployment (out of initial scope)

The prototype uses MinIO to establish an S3-compatible object-store contract from the beginning. A future AWS deployment should replace endpoint, credentials, bucket, and prefixes through environment variables without changing ingest, catalog, or query logic.

```text
s3://<bucket>/raw/segments/tenant=<tenant>/...jsonl.zst          # batched HTTP submissions
s3://<bucket>/revisions/tenant=<tenant>/date=<date>/...parquet    # durable changes/tombstones
s3://<bucket>/current/tenant=<tenant>/layout=<version>/...parquet # derived current view
s3://<bucket>/manifests/tenant=<tenant>/<snapshot>.*               # exact published object set
```

For local testing, send generated and representative records through the HTTP single/batch write API. Existing source archives retain their current keys and lifecycle; an external migration script reads them, derives IDs, and calls the same API. In a later AWS deployment, the Go process should use DuckDB's S3 support and the AWS credential chain/IAM role rather than handling long-lived access keys itself. DuckDB can read and write its own S3-compatible derived objects, use Hive-style partitions, and partially read Parquet using metadata plus range requests.

The existing Zstandard-compressed JSON files can be read directly during ingestion; DuckDB's JSON reader supports Zstandard. Treat ordinary `.json.zst` as an efficient archival/streaming input, not the interactive query layout: JSON lacks column projection, and a normal compressed stream generally cannot offer Parquet-style row-group and column range pruning.

Future AWS operating rules:

- run the backfill and query worker in the same AWS Region as the bucket;
- do not glob the entire bucket on every query—publish an immutable manifest and let the catalog select an explicit, pruned object list;
- track S3 version ID or ETag, byte size, row count, schema/catalog version, and ingest status for every source and output object;
- never overwrite a published Parquet object; write a new version and atomically publish its manifest;
- size output objects and row groups through benchmarks, avoiding both tiny-file proliferation and giant row groups;
- dual-write or incrementally transform new arrivals, then backfill historical data in resumable partitions.

In Compose, keep `catalog.duckdb` on the application volume. In a future AWS deployment, keep it on local/attached block storage and checkpoint/export it to S3. Do not use an S3 object itself as a concurrently mutable DuckDB database file.

## Future cost model at 50 TB (out of initial scope)

Parquet, DuckDB, and `llama.cpp` have no usage-based license fee. Cost comes from S3 capacity/requests, the one-time and incremental conversion jobs, query compute, model-serving hardware, and—if architecture is wrong—network egress.

Using the published US East S3 Standard first-tier rate of roughly **$0.023 per GB-month** as an illustrative rate:

| Additional derived Parquet size | Approximate additional storage/month |
|---:|---:|
| 12.5 TB (0.25× existing 50 TB) | $288 |
| 25 TB (0.50×) | $575 |
| 50 TB (1.00×) | $1,150 |

These are decimal-TB illustrations before regional/tier differences, backups, minimum durations, lifecycle classes, and taxes. The actual Parquet-to-`.json.zst` ratio cannot be predicted reliably from the source size; measure it on representative partitions. The raw 50 TB is an existing cost, so the relevant decision is the incremental query representation and how long each version is retained.

S3 request prices are usually smaller than capacity and compute at sensible object sizes: AWS's current example prices Standard GETs at $0.0004 per 1,000 requests, or $0.40 per million. Excessive tiny files are still harmful because latency and planning overhead matter even when the request bill is small.

The dangerous cost is repeatedly transferring large scans out of AWS. Internet egress for tens of terabytes can be thousands of dollars, while AWS states that transfer between services in the same Region is generally uncharged. Run DuckDB on ephemeral or persistent compute in-region and send only plans and small results to the user/model. Also avoid accidental NAT or cross-Region paths.

`llama.cpp` should be cheap relative to data processing because it operates only on a few field cards and emits a small plan. It requires hardware/electricity or an instance, but no per-row inference and no record embeddings. Low query volume can use a small quantized model on CPU or an existing GPU; size a dedicated GPU only after measuring planner quality, latency, and concurrency.

The first cost benchmark should report:

```text
derived_storage_ratio
ingest_compute_seconds_per_source_GB
S3_GET/HEAD/PUT_count
bytes_read_from_S3_per_query
query_compute_seconds
planner_input/output_tokens
model_seconds_per_query
```

Those measurements make monthly cost a workload calculation rather than a guess.

## Catalog retrieval: BM25, embeddings, and graphs

BM25 is a lexical ranking algorithm, not an embedding. It is the right first retrieval layer for the small field catalog.

Construct one searchable field card per canonical path from:

```text
path segments + aliases + description + type names + approved example/top values
```

Then use this retrieval ladder:

1. exact field ID/path/alias matches with the highest boost;
2. BM25 over field cards, returning roughly the top 20–50;
3. lightweight structural reranking using type compatibility, coverage, source, parent path, and co-occurrence;
4. optionally dense field-card embeddings and reciprocal-rank fusion if a labeled benchmark shows lexical misses;
5. the LLM sees only the final 5–20 candidates and creates a plan.

The implemented bounded prototype computes BM25-style scores directly in Go over
current path/type cards. It adds no persisted index and therefore needs no refresh
or invalidation mechanism. DuckDB's FTS extension remains a possible next step if
measured catalog loading/tokenization cost warrants a maintained index; its index
would need explicit rebuild/publication. A separate search service is not warranted.

Dense embeddings should cover field cards, not records. Even hundreds of thousands of field vectors are small compared with the raw lake. Start with brute-force cosine scoring if embeddings are needed; add approximate nearest-neighbor indexing only after exact scoring violates a measured latency target.

### Two different meanings of “vector graph”

**HNSW/approximate-nearest-neighbor graph:** useful only for accelerating dense-vector lookup. It does not accelerate counts, ranges, groupings, joins, or exact value predicates in the underlying JSON. DuckDB has an HNSW-based VSS extension, but it is currently documented as experimental. Do not make it foundational.

**Schema/knowledge graph:** potentially useful, but it does not require a graph database. Store a sparse edge table in DuckDB:

```text
field_edges(from_field_id, to_field_id, edge_type, weight, evidence, version)
```

Useful edge types include `parent_child`, `co_occurs_with`, `same_entity_as`, `possible_join_key`, and `derived_from`. Initially derive parent edges exactly and retain only the top-K statistically meaningful co-occurrence neighbors per field. This graph can help retrieve related fields and propose joins across schema cohorts. Benchmark it after BM25 because an all-pairs field graph can itself explode on highly heterogeneous JSON.

Do not build record-level vector graphs or a general knowledge graph unless real questions require semantic traversal across entities. They would reintroduce the storage and indexing cost this architecture is intended to avoid.

## Research worth tracking

These projects support parts of the design, but should be treated as research inputs rather than dependencies:

- **LEDD (2025):** hierarchical semantic catalogs and semantic discovery for data lakes. This is the closest published work to the catalog-navigation portion of this plan.
- **CHESS (2024):** retrieves catalog/value context and narrows large schemas to a minimal candidate set before SQL generation. Its schema-selection approach is directly relevant to BM25 plus reranking.
- **LOTUS and Palimpzest (2024–2025):** declarative semantic operators and optimization of model-backed data processing. Their main lesson is to expose semantic work as explicit operators that can be reordered, batched, and bounded.
- **Aryn/Luna (CIDR 2025):** compiles natural-language questions into inspectable semantic plans with provenance. It also documents context poisoning from retrieved data, reinforcing the need to treat examples as untrusted.
- **Sema (2026):** a DuckDB-based semantic query engine that treats model-backed operations as first-class operators and reports gains from adaptive reordering, fusion, and prompt batching. Relevant if this project later adds semantic filters over bounded candidates.
- **SEMA-SQL and OmniTQA (2026 preprints):** cost-aware hybrid plans that route work between relational execution and models and reduce model invocation through batching/operator ordering.
- **Deep Research is the New Analytics System (CIDR 2026):** explores agents that write optimized semantic-operator programs; the useful idea is an auditable runtime and cost-based plan optimization, not unrestricted agents over storage.
- **Spider 2.0 and TAG:** useful evaluation warnings. Real enterprise query planning remains difficult, and ordinary text-to-SQL does not cover questions that mix deterministic aggregation with semantic judgment.

The near-term research bet to borrow is **retrieval and planning over a hierarchical catalog**, not vectorizing the lake. The next bet, only if demanded by workloads, is cost-based composition of deterministic operators with narrowly bounded semantic operators.

## Principal risks and mitigations

| Risk | Mitigation |
|---|---|
| The project mostly recreates a database catalog | Keep physical storage conventional and test the incremental value of model-facing metadata |
| Arbitrary JSON creates unbounded paths | Canonicalization, wildcard arrays, dynamic-map detection, hard budgets, and quarantine |
| Automatic schema inference merges unrelated documents or fragments every variant | Versioned structural cohorts, stable thresholds/hysteresis, an unclassified fallback, bounded cohort counts, and optional hints used only for evaluation/ranking |
| Independent flattening changes array predicate meaning | Preserve array ancestry and element identity; require correlated `array_any` blocks; run equivalence tests across layouts |
| Array unnesting silently overcounts parent records | Default to `record_count`, require explicit element-domain aggregation, and reject unscoped array grouping/projection |
| Identical integration refreshes create unbounded duplicate storage | Canonical content hashes and no new payload revision for unchanged puts |
| Per-record HTTP writes create millions of tiny objects | Durable local staging, row/byte/age micro-batching, bounded deltas, object-count benchmarks, and autonomous compaction |
| Acknowledged staged writes are lost or replayed after a crash | Transactional head/idempotency/staging changes, recovery tests at every transition, and an explicit local-volume durability boundary |
| Replacements and deletes leave misleading catalog values | Exact subtract/add deltas, dirty markers for non-decrementable summaries, and automatic snapshot-aware recomputation |
| Delayed writes replace newer state | Optional `expected_revision`, idempotency keys, serialized head changes, and explicit conflict responses |
| A delete is missed or inferred incorrectly | Never infer it from absence; expose explicit idempotent tombstone endpoints and test resurrection behavior |
| Data from one tenant affects another tenant's plan or optimizer | Enforce tenant scope before catalog retrieval, caching, execution, telemetry, and layout decisions |
| Cross-source entity inference merges different real objects | Keep source records immutable in identity; separate declared relationships from inferred candidates; require namespace, provenance, and confidence |
| Field descriptions or aliases hallucinate meaning | Mark provenance and confidence; ground descriptions in paths/types/examples; support human overrides |
| Summaries become stale | Immutable revisions and atomic snapshot/catalog publication; plans bind to a snapshot and catalog version |
| Approximate stats are presented as answers | Explicit exact/approximate typing; exact questions go to the executor |
| Prompt injection enters through data values | Treat all values/examples as untrusted, redact and delimit them, minimize samples, validate plans independently |
| PII leaks into examples, top values, logs, or prompts | Per-field sensitivity policy, redaction, hashing/omission, local-only option, short retention |
| A model emits expensive or unsafe plans | Closed DSL, parameterization, dry-run estimates, time/scan/result limits, audit log |
| The adaptive optimizer creates rewrite churn or consumes foreground resources | Time decay, hysteresis, cooldowns, one bounded worker, strict rewrite budgets, and foreground-query priority |
| Repeated/adversarial queries poison physical design | Count only validated executions, aggregate/rate-limit evidence, require stable windows, and cap changes per workload/tenant |
| An automatically produced layout is incorrect or slower | Isolated immutable staging, equivalence checks, workload replay, atomic publication, measured-benefit gate, and rollback |
| Benchmarks reward memorized prompts | Held-out questions, multiple phrasings, fixed baselines, and failure analysis |
| A local demo is extrapolated directly to 50 TB | Use a scale ladder and validate distributed/storage choices separately |

## Suggested repository shape

```text
README.md
.env.example
.dockerignore
compose.yaml
compose.gpu.yaml
Dockerfile
go.mod
go.sum
api/
  openapi.yaml
cmd/json-query/
  main.go
internal/
  api/
  ingest/
  records/
  revisions/
  cohorts/
  paths/
  profiler/
  catalog/
  plan/
  planner/
  executor/
  optimizer/
  retention/
  relationships/             # future; interfaces/types before execution support
  render/
tests/
  fixtures/
  golden_questions.jsonl
benchmarks/
  results/
models/                     # ignored; optional mounted GGUF files
```

Use a multi-stage `Dockerfile` with development/test and minimal runtime targets. Use normal Go `_test.go` files beside their packages and Go benchmark functions for repeatable microbenchmarks. Expose end-to-end fixture, ingest, planning, and pruning runs as CLI subcommands so the same image drives local experiments and later automation. Pin tested container versions rather than relying on floating `latest` tags.

## Definition of a successful prototype

Continue beyond the prototype only if all of the following are true:

- one Docker Compose command can generate fixtures, ingest them into MinIO, build a catalog, and run the evaluation suite;
- documented record endpoints correctly handle create, unchanged reingest, complete replacement, explicit delete, repeated delete, and resurrection without duplicate payload growth;
- automatic schema cohorts keep wildly different documents queryable without requiring metadata or collapsing unrelated same-named paths;
- acknowledged writes survive process restarts, flush into sensibly sized objects, and remain exactly-once at the logical revision layer;
- replacements/deletes update exact catalog facts and visibly mark/recompute summaries that cannot be decremented safely;
- supported deterministic queries return exact golden answers;
- compound predicates over arrays of objects preserve same-element semantics and parent-versus-element aggregation before and after shredding/optimization;
- catalog memory growth is bounded and pathological JSON is contained;
- the catalog materially improves held-out plan accuracy or reduces model context versus schema/examples alone;
- selective shredded-path queries demonstrate real pruning/latency gains over JSON-text and unshredded-`VARIANT` scans;
- the local stack remains the Go/DuckDB application, MinIO, an ephemeral bucket initializer, and optionally one model runner;
- changing bucket name/endpoints or model file/URL requires environment changes only;
- deterministic tests pass without the `llm` profile and planner tests pass with it;
- a repeated workload automatically triggers the correct bounded layout change without a manual command;
- optimizer restarts, failed validation, and worse-than-expected layouts leave the last valid manifest published;
- adaptive rewrites remain within configured time/byte/concurrency budgets and do not materially disrupt foreground queries;
- the representative-data pilot identifies valuable questions that users otherwise find difficult to formulate or execute.

Stop or reshape the project if the model-facing catalog does not beat a simpler generated schema plus examples, if most valuable questions already map cleanly to ordinary SQL, or if the workload is primarily semantic row-by-row judgment that cannot be narrowed deterministically.

## Recommended next implementation step

First scaffold the Compose boundary, multi-stage Go image, environment contract, MinIO health/init flow, `api/openapi.yaml`, and one end-to-end record lifecycle smoke test. Then build Phases 0–2 in the same Go application without enabling the LLM profile: deterministic fixture generator, put/delete/batch plus durable staging and base-plus-delta storage, automatic schema cohorts, mutation-aware profiler/catalog, constrained plans including correlated array predicates and explicit aggregation domains, and exact DuckDB execution. Add the autonomous flush/compaction/retention/evaluator state machines and prove them with crash, lifecycle, and workload replay before enabling the local `llama.cpp` profile. Finally evaluate whether the cognitive index contributes measurable value.

## Primary references

- [DuckDB JSON loading and schema-detection controls](https://duckdb.org/docs/stable/data/json/loading_json)
- [Official DuckDB Go client](https://duckdb.org/docs/lts/clients/go)
- [DuckDB `VARIANT` and Parquet shredding](https://duckdb.org/docs/current/sql/data_types/variant)
- [DuckDB Parquet reads, writes, metadata, and pushdown](https://duckdb.org/docs/stable/data/parquet/overview)
- [DuckDB S3 API support](https://duckdb.org/docs/current/core_extensions/httpfs/s3api)
- [DuckDB full-text search](https://duckdb.org/docs/lts/core_extensions/full_text_search)
- [DuckDB experimental vector-similarity search](https://duckdb.org/docs/lts/core_extensions/vss)
- [DuckDB guidance on row groups and pruning](https://duckdb.org/docs/stable/data/parquet/tips)
- [DuckDB approximate aggregates](https://duckdb.org/docs/current/sql/functions/aggregates)
- [DuckDB query profiling with `EXPLAIN ANALYZE`](https://duckdb.org/docs/current/guides/meta/explain_analyze)
- [DuckDB concurrency boundaries](https://duckdb.org/docs/current/connect/concurrency)
- [Apache Parquet `VARIANT` encoding and shredding specification](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md)
- [MinIO container documentation](https://github.com/minio/minio/blob/master/docs/docker/README.md)
- [AWS S3 pricing](https://aws.amazon.com/s3/pricing/)
- [`llama.cpp` official container images](https://github.com/ggml-org/llama.cpp/blob/master/docs/docker.md)
- [`llama.cpp` local server and schema-constrained output](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md)
- [LEDD hierarchical semantic data-lake catalog](https://arxiv.org/abs/2502.15182)
- [CHESS schema and context retrieval for text-to-SQL](https://arxiv.org/abs/2405.16755)
- [LOTUS semantic-operator paper](https://arxiv.org/abs/2407.11418)
- [Palimpzest declarative AI-workload paper](https://arxiv.org/abs/2405.14696)
- [Aryn/Luna unstructured analytics system](https://vldb.org/cidrdb/papers/2025/p13-anderson.pdf)
- [Sema DuckDB-based semantic query processing](https://arxiv.org/abs/2603.11622)
- [SEMA-SQL hybrid relational/semantic queries](https://arxiv.org/abs/2604.23477)
- [OmniTQA cost-aware semi-structured query processing](https://arxiv.org/abs/2604.02444)
- [Deep Research as an analytics runtime](https://www.vldb.org/cidrdb/2026/deep-research-is-the-new-analytics-system-towards-building-the-runtime-for-ai-driven-analytics.html)
- [TAG benchmark for model/database interaction](https://arxiv.org/abs/2408.14717)
