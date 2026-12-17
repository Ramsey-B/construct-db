> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Mission checkpoint: JSON → discovered relationships → exact data

This is the next product deliverable under the architecture go/no-go plan.
Do not substitute another isolated throughput pass for this milestone.

Deployment constraint: [backend portability](BACKEND_PORTABILITY_PLAN.md) keeps
self-hosting first-class and leaves Aurora as an optional future adapter. Share
the semantic contracts and evaluation suite; do not fork this milestone or defer
its accuracy/scale work to build cloud integration. Both backends would have to
preserve the same required behavior, including concurrent reads and writes.

## Acceptance

1. Write arbitrary JSON to tenant-scoped collections with caller IDs.
2. Automatically profile structure and refresh bounded relationship evidence.
3. Surface directional overlap, observed distinctness/uniqueness, coverage limits,
   and candidate provenance. Common booleans/status values must not create joins.
4. Approve a discovered mapping with its intended meaning, without manually
   supplying the field pair. Inference alone is never executable authority.
5. A question discovers its collections, retrieves the approved relationship,
   selects fields, passes intent/compiler checks, and returns native raw data or
   exact aggregates. The harness must not inject the answer's relationship.
6. Replacements/deletions refresh evidence instead of accumulating stale values;
   revocation during planning suppresses an answer using the old mapping.
7. Exercise actual-model held-out questions separately from deterministic plumbing
   tests. Count incorrect accepted answers, supported answers and refusals separately.
8. Repeat the integrated path under concurrent reads/writes and resource growth.

## First bounded implementation

Use the existing Go worker and control PostgreSQL, not another service. Enroll
collection pairs for periodic refresh; infer scalar field pairs automatically
inside those scopes. Bound records, record bytes, fields, candidate count and
background concurrency. Initial evidence describes a deterministic current-record
sample, not full-population cardinality, uniform sampling or uniqueness proof.
Queries execute against the full selected native data, not the discovery sample.

This first slice does not claim global all-collection pair search, compound-key
inference, transformed/CPE joins, production API migration or TB qualification.
Those remain explicit work, not implied by a candidate becoming executable after
trusted approval. Existing manual compound declarations remain supported.

## Current implementation and next work

The [2026-10-09 distributed checkpoint](NATIVE_SCALEOUT_QUALIFICATION.md) now runs
the existing metadata/relationship/query path on `live_expandable_v1`, not only
the single-replica test table. Existing data redistributes onto a genuinely new
fourth backend without changing raw records/revisions. The four-node five-minute
fixed-arrival gate passes 9,600 exact queries and 1,200 concurrent replacements;
the initial three-node capacity failure is retained and warmup remains a comparison
confounder. A separate seed passes bounded navigation and reverse-answer rejection
controls across 1,004 populated collections/1,010 partitions. Approved live-model
runs now also pass at 256 → 4,096 source rows, with two repetitions at the larger
size: 30/30 exact supported attempts, six appropriate refusals, zero wrong accepted
or missed supported answers, and 920 concurrent replacements. Maximum metadata
input remains 2,566 bytes with unchanged model and prompt/suite hashes. Ingestion
was dominated by serial control transactions and a half-core PostgreSQL quota.
The [write-path follow-up](NATIVE_SCALEOUT_QUALIFICATION.md#write-path-profiling-follow-up-2026-10-09)
adds bounded parallel bookkeeping and scope-grouped exact visibility. With two
control CPUs, 7,680 growth writes take 173 s instead of 552 s; discovery takes
77 s instead of 93 s. Every raw record and 16 scripted query cases pass. The first
fixed-rate run on this larger layout completes all 480 exact queries and 1,920
replacements, but the single writer narrowly fails the backlog gate. Its failure
is retained; the two-stream 60-second replay passes both unchanged capacity gates,
all 480 exact queries and 1,920 independent raw-byte/revision checks. The unchanged
three-minute repeat passes another 1,440 exact queries and 5,760 verified
replacements, with no second-half backlog growth. Keep cold/warm capacity controls
separate; do not restart the closed guard-tuning experiment below.

[Set-based completion](NATIVE_SCALEOUT_QUALIFICATION.md#set-based-completion-protocol-2026-10-09)
now amortizes completion into one bounded, per-record-fenced transaction. All
fault/overlap controls pass; 7,680 real growth writes take 153 s at the unchanged
two-CPU control budget (previously 173 s), with raw and metadata-driven query
oracles intact. The single-writer mixed backlog gate still fails, so this is not
an ingestion-capacity closure. The three-minute two-writer gate passes 1,440 exact
queries and 5,760 verified replacements; p95 is 633 ms / 563 ms with no growing
backlog. Admission/schema/catalog batching has subsequently been implemented for
active scopes: 7,680 new writes take 115 s, with exact raw/query verification.
After a retained narrow single-writer failure, skipping only redundant fresh-owned
preflight passes a three-minute **single-writer** gate: 1,440 exact queries and
5,760 verified replacements, p95 508 ms / 462 ms. Recovery/visibility fences and
natural-language/data contracts stay unchanged; no new engine is added. The
predeclared identical repeat has another 1,440 exact queries and 5,760 verified
replacements but a transient batch-backlog peak of 3 (limit 2). That checkpoint
did not reliably close the single-writer gate.

The [delay-attribution follow-up](NATIVE_SCALEOUT_QUALIFICATION.md#transient-delay-attribution-and-redundant-write-work-2026-10-09)
removes redundant fresh-intent inference and unchanged-catalog conflict locks.
Full recovery validation and exact acknowledgment semantics remain intact. Two
predeclared three-minute repeats both pass: **2,880 exact scripted queries and
11,520 verified replacements**, query p95 442–478 ms / batch p95 331–362 ms.
The second trial reaches both backlog limits; no higher rate is inferred.
The [payload/writer sweep](NATIVE_SCALEOUT_QUALIFICATION.md#payload-and-writer-sweep-discovery-size-correction-2026-10-09)
now passes four 1/64 KiB screens (one/four writers), totaling 1,920 exact queries
and 7,680 verified replacements. It also finds and fixes an indexed-discovery
64 KiB per-record ceiling without increasing aggregate snapshot memory or slots.
Post-fix 256 KiB discovery finishes in 4.6–6.5 s. Four overlapping writers complete
all 1,920 larger writes/480 exact queries, but fail the tail-backlog capacity gate;
the single writer falls further behind. Planner metadata remains 2,331 bytes.
Binary outbox transport removes a redundant base64/JSON encoding step while
retaining crash/recovery and exact raw checks. The completed three-minute control
CPU comparison adds 2,880 exact queries and 11,520 verified large replacements.
Three CPUs improve observed query/batch p95 to 724/1,730 ms versus 3,507/6,380 ms
at two, but still fail the write-backlog gate. The next target is attribution of
admission and native-load tails; neither a CPU increase alone nor correct eventual
completion closes this capacity requirement. The [payload-path correction](NATIVE_SCALEOUT_QUALIFICATION.md#large-payload-admission-fix-2026-10-09)
now uses fast built-in compression and binary transfer for bounded temporary raw
payloads, and reuses constructor-private immutable inference before admission.
It preserves raw bytes, legacy numeric semantics, caller-mutation defenses,
freshness bounds and full recovery validation. Complete race/crash/frozen-page
controls pass. A two-CPU-backend pair has one pass and one failure; increasing
control memory to 2 GiB passes the query gate but still narrowly misses the write
gate. The completed final resource pair (three control CPUs / 2 GiB) has one pass
and one failure, with query p95 587/4,725 ms and batch p95 693/3,496 ms. All 2,880
answers and 11,520 independent raw checks are exact, but latency closure remains
open. Control CPU throttling is zero; next isolate maintenance/I/O stalls against
retained state rather than repeat quota increases. Gates remain unchanged.
Fresh-ingestion, skew and higher-rate
work remain separate requirements. This is storage/discovery-path progress with
no new service, model tuning or expansion of live-model accuracy evidence.

Latest capacity work combines exact, scope-specific coverage checks into one
indexed scan. An initial rewrite which disabled index pruning was rejected; the
retained revision uses a conservative prefilter without weakening scoped refusal
checks. Native correctness controls and two unchanged five-minute runs pass:
19,200 exact queries and 2,400 writes in total, with peak final-quarter query
backlogs of 23 and 26 (limit 32). Whole-window scheduled query p95 is 4.8 seconds
in the first run because of initial queueing, then 967 ms in the repeat. A separate
one-minute shared-queue test passes another 1,920 queries/240 writes and 27,520
raw checks against an acknowledged-before-query revision floor. The optimization
now also covers fixed `routed_v1`: replicated tests prove the combined guard scans
exactly the two requested partitions out of 16, preserves indexed pruning, and
keeps exact/refused outcomes during acknowledged replacements. All 28 existing
routed integration cases pass. Expandable lifecycle qualification now also passes:
21 injected process-death boundaries across three protocols, exact raw joins and
active-generation pruning, including 2 → 8 → 16 bucket growth. A four-run live-growth
comparison completes 4,192 exact queries and 551 acknowledged replacements. The
combined candidate does not improve throughput repeatably and has higher
post-growth p95, so expandable layouts retain their previous scan policy. This
experiment is closed; next is added-node usable capacity with fixed offered
traffic and the actual-model accuracy oracles, not another guard-shape iteration.
[Growth qualification and rollout decision](NATIVE_ONLINE_LOAD.md#completed-paired-comparison-and-decision).
[Replicated scan evidence](NATIVE_DISCOVERY_REFRESH_LOAD.md#replicated-combined-coverage-qualification-2026-10-08).
Production API deployment is unchanged. Two full live-model replays also pass: 20/20 supported
answer attempts, 4/4 expected refusals and zero wrong accepted answers, during
529 replacements. Replays now bind the saved native layout and report actual
query strategies, verifying the indexed compiler rather than silently exercising
the legacy path. [Native model evidence](NATIVE_FIELD_CHOICES.md#native-execution-replay-after-the-binding-repair-2026-10-08).
[Current experiment and controls](NATIVE_DISCOVERY_REFRESH_LOAD.md#combined-coverage-scan-investigation-2026-10-08).

Previous follow-up: the longer native load repeat did **not** sustain the target:
1,200 writes completed, but 1,205 queries remained at the five-minute boundary,
before a subsequent host-sleep interruption canceled drain. The earlier
three-minute pass is not repeatable-capacity acceptance. The engine was stopped
after a confirmed thermal-emergency sleep; no safety settings were disabled.
[Historical failed repeat](NATIVE_DISCOVERY_REFRESH_LOAD.md#longer-repeat-outcome-2026-10-08).

Accuracy implementation now constrains unambiguous explicit field/literal pairs
in the model schema and independently checks them on receipt. The exact retained
name/version swap is rejected before execution even without a second-model veto.
An additional hosted test exposed large-integer rounding, motivating request-bound
decimal-string transport outside JSON's float64-safe integer range. This is a
model-boundary encoding only; the compiler still receives the exact integer and
arbitrary string-to-number casts remain forbidden. Current model-test outcomes
are recorded in [field choices](NATIVE_FIELD_CHOICES.md).
With the clarified answerability contract and exact literal metadata, the final
compiler-stage hosted suite passes twice: **16/16 supported attempts, 6/6 expected
negative decisions, zero wrong accepted plans**, across 50 actual model calls.
Supported cases needed no recovery. Earlier failed controls remain retained.
This established the tested model/compiler boundary; the subsequent full native
replays and repeated five-minute capacity passes are summarized above. Applying
the scan optimization to partitioned replica layouts and validating capacity
growth on that topology remain the next physical-scale work.

Latest implementation: fresh writes atomically reserve first ownership during
admission, removing a redundant claim transaction and pre-load lookup while
retaining exact post-load proof and token-fenced completion. The native worker
also uses driver-owned UTF-8 parameter interpolation instead of one-shot server
prepare/execute/close. Recovered writes retain their pre-load reconciliation.
These follow the compact coverage predicates and same-statement typed raw returns.

The unchanged **32 queries/s + four replacement writes/s** three-minute gate now
passes: **5,760 exact queries, 720 writes, zero rejections**, with automatic metadata
refresh running. Final-quarter peak query backlog is 15 against limit 32, versus
53 in the old-path control and 40 with only the fresh-write change. Query
scheduled-to-result p95 is 571 ms. All new trials have valid clock-integrity
measurements; the earlier thermal-interrupted run remains excluded.
See [repair and retained controls](NATIVE_DISCOVERY_REFRESH_LOAD.md#fresh-write-and-single-request-checkpoint-2026-10-08).
The five-minute repeat was canceled at 280 monotonic seconds after a confirmed
clamshell sleep caused 34.35 seconds of clock divergence. It is retained as an
interrupted run, not a second pass. Post-change crash/recovery and exact-parameter/
raw-identity tests pass on the real engine.

**2026-10-08 capacity follow-up: the latest live gate is not all-green.**
A fixed-model replay at four engine CPUs returned 9/10 supported answers and
2/2 expected negative decisions. One interpretation swapped the software name
and version literals; independent interpretation disagreed and execution was
blocked. No wrong answer was accepted. The preceding 44/44 result remains valid
for that run, but is not evidence that this nondeterministic failure disappeared.
The model, prompts and refusal rules are held fixed during the resource comparison.
[Retained failing replay](../../tests/nativejson/testdata/measurements/native-capacity-live-cpu4.json).
The matching two-CPU replay passed 10/10 supported and 2/2 negative cases. Together
the two runs scored 19/20 supported and 4/4 negatives across 96 actual model calls,
with 523 concurrent replacements. The one missed supported answer still fails the
combined live gate; a passing repeat does not erase it.

The capacity harness now measures real 2-versus-4 CPU quotas, scheduled-to-result
p95/p99, every-arrival backlog and actual indexed-value freshness. It uses the
automatically maintained catalog and records selected compiler strategies; the
earlier hand-built raw-only catalog is retained only as diagnostic evidence.
See [resource-comparison methodology](NATIVE_DISCOVERY_REFRESH_LOAD.md#resource-comparison-harness-2026-10-08).

The completed three-minute baseline passes **4,320/4,320 exact database queries
and 720/720 writes**, with no rejected arrivals: 24 queries/s and four individual
writes/s, query p95/p99 176/296 ms, and tail indexed-value lag at most 11.55 s.
At matched one-minute loads, two-to-four engine CPUs improved query p95 from
560 to 172 ms. However, 32 queries/s failed sustained backlog gates, including
after a short passing pool-size trial. More query lanes rejected writes; doubling
control PostgreSQL CPU improved metadata freshness but did not fix query capacity.
[Complete results and retained failures](NATIVE_DISCOVERY_REFRESH_LOAD.md#resource-comparison-outcome-2026-10-08).

The earlier resource sweeps above predate the write/client optimization. The
immediate work is repeatable mixed-load capacity on stable hardware and full
end-to-end replay of the new binding checks, then populated-data growth with
independently added execution capacity. Isolated compiler-stage model tests do
not replace native result execution or integrated mission acceptance.

### Earlier passing live regression set

**Earlier 2026-10-08 follow-up: 44/44 supported attempts passed.**
The original, alias/quoted-value, grown-concurrent and IT/commerce suites returned
44/44 supported answers correctly and 12/12 expected negative decisions, with
zero wrong accepted answers or failed requests across 200 actual model calls.
All 44 supported answers succeeded without recovery in this final set. Earlier
runs separately demonstrated successful recovery of real refusals and connection
failures; those failures and all intermediate attempts remain retained.

[Earlier evidence, costs and exact settings](NATIVE_FIELD_CHOICES.md#previous-live-checkpoint-array-binding-and-bounded-recovery)
use `gpt-5.4-mini`, medium reasoning, 4,096 output tokens, an explicit 60-second
request deadline and opt-in bounded model recovery. Application defaults and `.env`
were not changed. The grown suite ran twice against 4,096 sources per pair and
1,000 distractor collections during 469 replacements over 234.68 seconds. The
query populations were deliberately preserved by those replacements; this is
concurrent-read/write correctness, not a maximum offered-load benchmark.

Concrete fixes: discovery no longer judges operation support before seeing
schema; one extra call per question can recover a model refusal or transport
failure without bypassing validation; and unresolved `X element(s)` hints can
bind to an observed array while retaining literal-field ambiguity and population
precedence. Explicit field IDs and quoted values keep literal semantics. Native
collision/tenant/array controls, the race suite and static checks pass. Following
the hosted replay, the literal-only call-site scope was additionally hardened and
verified with real-engine regressions and another complete race/static run.

The resource comparison above follows the offered ingestion/query load, exact
results and tail-freshness gate at matched populations. Keep the live accuracy
suite as a required check throughout, including its newly observed refusal.
The earlier fresh four-worker
discovery result (111.94 seconds vs a one-worker deadline failure) remains a
freshness result on shared hardware, not a resource-scaling curve. Production API
cutover and broader unseen-question coverage remain separate deliverables.

### Earlier witness-only checkpoint

**Earlier 2026-10-08 checkpoint: the strict live-accuracy gate was failing.**
The final witness-ID implementation was tested against actual hosted models and
native execution, not scripted model responses. Supported refusals and transport
errors fail the gate even when no incorrect data is returned:

| Final-code run | Exact supported answers | Correct negative decisions | Remaining failures |
| --- | ---: | ---: | --- |
| GPT-5.4 mini, original challenge ×2 | 15/16 | 4/4 | One provider timeout |
| GPT-5.4 mini, grown population + writes ×3 | 27/30 | 6/6 | Two unsupported refusals, one provider timeout |
| GPT-5.4 mini, aliases and quoted literals | 9/10 | 2/2 | One unnecessary field clarification |
| GPT-5.4, aliases and quoted literals ×2 | 18/20 | 4/4 | One unnecessary field clarification, one timeout |
| GPT-5.4 mini, Intune/Entra and commerce | 5/6 | 4/4 | One customer-join provider timeout |

These runs accepted **zero wrong query plans/data**, but neither model meets the
all-supported-questions gate. Keep this separate from earlier all-green runs.
[Full evidence and failed attempts](NATIVE_FIELD_CHOICES.md#earlier-checkpoint-witness-ids-v4)
include exact plan checks, raw-record comparisons, all model traces and token usage.
No per-question retries or best-of-run scoring were used. Provider limits remain
15 seconds to response headers and 20 seconds total; timeouts are not evidence of
a database capacity failure, and silently increasing them is not an accuracy fix.

Implemented fixes include bounded singular/plural entity lookup, mandatory
two-collection relationship scope, punctuation-sensitive literal validation, and
safe question-evidence IDs. Two earlier cases where both model interpretations
agreed on the wrong plan are retained; model agreement is not the correctness
oracle. Evidence text remains exact and all server grounding checks remain active.

The population increased 16× to 4,096 sources per collection, with 1,000 distractor
collections. A fresh one-worker run missed its three-minute discovery deadline;
a fresh four-worker run caught up in 111.94 seconds and passed replacement,
deletion, revocation, scripted-query and eight live-query controls. Final-code
grown querying ran during 583 acknowledged replacements over 291.85 seconds.
Those replacements change join references but preserve exact result populations.
Four workers share one process and the same hardware; this measures freshness
under concurrency, not a multi-node throughput speedup or changing-answer snapshot
test. The maximum grown per-call metadata input was 2,357 bytes, excluding prompt
instructions and the bounded response schema.

At that checkpoint, the next two gates were:

1. Diagnose and reduce unnecessary discovery/intent refusals, with frozen
   first-attempt scoring and a bounded provider latency/error policy. Any fallback
   must be separately reported with call/token/latency costs and must repeat all
   validation; never bypass a refusal or disagreement to manufacture an answer.
2. Compare offered ingestion/query load, tail freshness and exact answers at
   matched data sizes as CPU/database capacity increases. The current 16-record
   closed-loop growth writer is fixture construction, not maximum ingestion capacity.

Production API cutover remains separate. Preserve reusable local fixtures so each
model diagnostic does not spend another growth cycle rebuilding the same data.

**Current opt-in path:** [automatic indexed relationship discovery](NATIVE_INDEXED_RELATIONSHIP_DISCOVERY.md)
now connects shared per-collection value indexes, resumable field discovery,
candidate publication, trusted approval and the exact-query regression suite.
V2 candidate reads/approvals reject stale collection evidence. At 1,001 fields
per side, the routing test evaluates one nominated pair, not all 1,002,001
combinations. This closes the manual-field-selection/publication gap for enrolled
scalar scopes. Continuous-write availability/cost, skew/crowded-value recall,
global collection enrollment and actual-model accuracy remain open.
The [incremental index follow-up](NATIVE_RELATIONSHIP_INDEX_DELTAS.md) now retains
unchanged fields/postings and resumes root deltas across writes. It also reuses
pair walks when evidence content is unchanged. The subsequent
[incremental pair follow-up](NATIVE_INCREMENTAL_RELATIONSHIP_PAIRS.md) also handles
changed content through bounded journals, dirty-source queues and retained matches.
The [observed-publication follow-up](NATIVE_OBSERVED_RELATIONSHIP_PUBLICATION.md)
separates asynchronous discovery evidence from strict current evidence. It allows
automatic observation publication and explicit trusted semantic approval without
a globally clean manifest, while reporting changed/unobserved roots. Hot-root
summary freshness and continuous-load lag remain unqualified; this is not
completion of the scale milestone. The [pinned parent-cut follow-up](NATIVE_PINNED_PARENT_CUTS.md)
now preserves an in-progress aggregation through writes and feeds its completed
historical root into observed discovery. By itself it did not solve initial
capture or hot-leaf completion; the subsequent changes below address those.
The [busy-range topology follow-up](NATIVE_PINNED_PARENT_CUTS.md#busy-range-topology-follow-up)
now initializes and subdivides oversized ranges while writes remain outstanding,
so quiet descendants can progress. It preserves exact in-flight counters and
does not weaken currentness checks. This addressed topology before the bounded
leaf-input and observed-acquisition changes below.
The [pinned leaf-cut follow-up](NATIVE_PINNED_LEAF_CUTS.md) now lets a captured
leaf finish through subsequent writes, using size-capped temporary inputs with
automatic release/expiry. The subsequent [observed range-input protocol](NATIVE_OBSERVED_RANGE_INPUTS.md)
removes the initial quiet-generation and all-children-current acquisition barriers
for discovery: v4 retains explicitly observed inputs, while strict current APIs
still require v3. Exact query execution is unchanged. Continuous-load lag/cost,
discovery recall, resource-growth behavior and actual-model accuracy remain open;
this is not the end-to-end scale milestone.
The [mixed-load refresh gate](NATIVE_DISCOVERY_REFRESH_LOAD.md) now measures
actual-value metadata lag alongside scheduled writes and exact queries. It exposed
publication starvation between continuously changing index batches; durable
metadata handoffs now let enrolled publishers consume complete batches without
stopping raw ingestion. Resource-growth and live-model accuracy remain separate
qualification gates, not implied by these local workload results.
The follow-ups below record the incremental implementation history.

The native candidate now connects autonomous sampled discovery, durable trusted
approval, metadata navigation and exact query execution. See
[implementation and retained tests](NATIVE_RELATIONSHIP_MILESTONE.md).
This is NOT completion of this milestone or production readiness.

The [observed-field selection follow-up](NATIVE_FIELD_CHOICES.md) replaces free-text
field generation with indexed candidates and server-validated choice IDs. The
baseline now passes 8/8 supported and 2/2 negative cases. A challenge diagnostic
replay also passes 8/8 and 2/2, BUT an earlier challenge run accepted one wrong
reverse-record answer and refused another supported question. Do not erase that
failure with a later passing run. Exact cause of the earlier wrong answer was not
captured; full intent/result-ID diagnostics and a semantic output-binding guard
are now added. General accuracy is NOT qualified. Scripted growth, array, scoped
annotation and 10,000-field regressions remain separate from live-model results.

The [answer-contract follow-up](NATIVE_FIELD_CHOICES.md#answer-contract-follow-up-2026-10-01)
tightens grading to include execution mode/population, not just matching numbers,
and adds deterministic reverse filtered-record and wrong-output controls. This
does not close the earlier unexplained live-model failure or qualify scale.

At the earlier hosted-approval-blocked checkpoint, local work began on item 2:
[coordinated value-summary core](NATIVE_RELATIONSHIP_SKETCHES.md). Bounded growth,
partition replacement and generation-fence tests pass. The native worker is NOT
switched over. A measured tiny-source/large-target recall gap also requires
adaptive refinement; fixed-size sketches alone do not meet the scaling goal.
The [durable checkpoint follow-up](NATIVE_RELATIONSHIP_CHECKPOINTS.md) now connects
write/recovery generations to opt-in automatic partition rebuilds. It does not
yet aggregate those checkpoints into replacement relationship candidates; the
full discovery/query/scale milestone remains open.
The [adaptive range follow-up](NATIVE_ADAPTIVE_RELATIONSHIP_RANGES.md) adds durable
recursive splitting and child-summary aggregation within each root. Writes now
invalidate only the affected leaf and its ancestors. This addresses oversized
record ranges, not wide-schema limits, root contention or collection-wide
candidate publication; those remain necessary before claiming scalable discovery.
The [field-page follow-up](NATIVE_RELATIONSHIP_FIELD_PAGES.md) removes the
all-fields summary blob ceiling using resumable bounded leaf/parent work and
indexed current-field reads. It also reclaims superseded summary builds. This
does not yet publish collection-wide candidates or qualify ingestion cost,
hot-root availability, model accuracy or TB-scale deployment.
The [collection-evidence follow-up](NATIVE_COLLECTION_RELATIONSHIP_EVIDENCE.md)
now merges known field pairs across all identity roots in a coherent snapshot,
with freshness tokens covering previously absent roots. Real concurrent writes,
replacement/deletion refresh and a saturated all-root oracle pass. This is not
yet the automatic candidate publisher. Its measured ~15.2 MB metadata transfer
per saturated pair makes candidate routing and version-bound reuse important
before broad deployment; bounded work alone does not establish cheap queries.
The [freshness-checked reuse and bounded selection follow-up](NATIVE_RELATIONSHIP_EVIDENCE_REUSE.md)
now reuses merged fields only after reading current manifests, eliminating
repeated field-entry reads on the saturated fixture. A shared-hash batch selector
finds renamed field candidates without calculating every pair's overlap and
preserves explicit uncertainty. This is not durable all-field routing or an
autonomous publisher cutover. Those, change-heavy refresh cost and skew refinement
remain the next integration work before end-to-end scaling claims.

Next, in order:

1. Qualify the new candidate-selection/output-binding path without best-of-repeat
   scoring. Reproduce the wrong accepted answer with retained intent diagnostics
   or establish its root cause; also track intermittent collection-name
   singularization failures. Expand separately authored question/schema variants.
   No missing operands, silently narrowed ambiguity, or refusals counted as
   supported-query successes. See the follow-up for final verification status.
2. Qualify the new indexed evidence path beyond its enrolled scalar fixtures.
   It replaces prefix sampling in opt-in mode and retains approval/catalog/query
   interfaces. Whole-collection index rebuilding is replaced by root deltas;
   pair restarts are replaced by bounded incremental invalidation. Next address current-manifest availability
   during sustained writes, sample skew, crowded routing, candidate truncation
   and metadata cost.
   Measure discovery precision AND recall as field/collection/value cardinality
   grows; do not treat an explicit refusal or missing candidate as supported-query
   success. Avoid a global field Cartesian search or per-question raw rescans.
3. Run that complete path under simultaneous ingestion, reads and background
   refresh at increasing row/collection sizes and added resources. Report accepted
   answer exactness, supported-query availability, metadata lag, scan work,
   queue growth, latency and cost separately. Do not combine old isolated
   capacity passes with these new semantic checks into a production claim.

Worker enrollment remains at most 16 directed collection pairs per process;
it does not discover the pair scopes automatically. The legacy publisher samples
128 current records per side and 64 observed paths per collection; indexed mode
uses the complete root summaries and a paged field walk, with its own explicit
skew/routing/output limits. These are prototype limits, NOT acceptable final
collection/field/recall ceilings. For the legacy publisher, native LIMIT
bounds returned rows, not physical scan/sort work; the refresh's physical I/O and
cancellation/resource behavior still need qualification. Full-population current
cardinality, transformed/CPE joins, multi-hop/grouped aggregates, object-storage
economics and production HTTP integration remain open.
