> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Architecture go/no-go: one product path

2026-09-25. This is the current next-work authority. It supersedes incremental
file-plane tuning as the default next task, including the next-work paragraphs
in earlier profiling/discovery reports. Those implementations and evidence remain.

## Decision to make

Can one maintained distributed mutable engine, our Go metadata/planning layer,
and bounded control metadata deliver the original JSON-in / natural-language /
exact-data-out product? Apache Doris is the existing candidate, not yet the choice.
Do not promote it based on a record count, a metadata-only benchmark, or an
unconnected scripted query. Do not add a second permanent analytical engine to
the same deployment.

Deployment direction (2026-10-01): [self-hosted first, optional Aurora](BACKEND_PORTABILITY_PLAN.md).
Preserve a small backend boundary around the shared Go semantic/query contract.
Aurora is a future opt-in alternative to qualify, not an AWS dependency or a new
implementation priority. Its write path, semantic parity, scale and incremental
engineering cost must qualify before support is promised. No generic adapter
framework, dual-engine deployment or default change is authorized by this plan.

Current verdict: **not qualified for production or migration**. Candidate
qualification is active. Historical file-plane improvements are not credited as
progress on engine qualification unless exercised through the selected backend.

2026-10-09 distributed checkpoint: [real node addition and fixed-rate load](NATIVE_SCALEOUT_QUALIFICATION.md)
passes automatic existing-data redistribution to a fresh fourth BE and five minutes
of 32 exact queries/s plus four replacements/s (9,600 queries, 1,200 writes,
137,600 raw/freshness checks). The initial three-node startup arm fails capacity
and remains retained; cold/warm coordinator effects prevent attributing the whole
improvement to BE4. The actual live-expandable layout now also passes deterministic
navigation/reverse-answer controls with 1,004 populated collections and 1,010
partitions. A stale scripted witness adapter was repaired without changing server
semantics. After explicit external-call approval, the unchanged live-model suite
passes at 256 and 4,096 source rows: 30/30 supported answer attempts, 6/6 expected
refusals, zero wrong accepted/missed answers during 920 concurrent replacements.
Maximum model metadata input remains 2,566 bytes across 16× growth, with identical
model/prompt/suite hashes. This closes the planned distributed live-model comparison.
The original growth cost (552 s writes plus 93 s discovery) exposed serialized
per-record control work and a half-core PostgreSQL quota. Bounded parallel
bookkeeping, grouped exact visibility checks, and two control CPUs reduce that
same growth to 173 s writes plus 77 s discovery; raw integrity and all 16 scripted
query cases pass. The retained single-writer mixed run completes 480 exact queries
and 1,920 replacements but narrowly fails write-backlog capacity. The two-stream
60-second replay passes the same offered rates and gates, with all 480 queries
exact and all 1,920 acknowledged raw payloads/revisions independently checked.
An unchanged three-minute repeat passes another 1,440 exact queries and 5,760
verified replacements, with no second-half backlog growth. See the
[write-path/capacity follow-up](NATIVE_SCALEOUT_QUALIFICATION.md#write-path-profiling-follow-up-2026-10-09).
Control capacity must grow along with storage/query capacity. No prompt tuning
or another isolated guard-shape experiment is indicated by these results.

The next implemented increment is [set-based completion](NATIVE_SCALEOUT_QUALIFICATION.md#set-based-completion-protocol-2026-10-09):
up to 16 exactly visible records share seven SQL statements and one fenced commit.
Crash, cancellation, shared-counter and overlapping-owner tests pass. Alternating
completion-only measurements improve 3.89×; full 7,680-record growth falls from
173 to 153 seconds at the same resource limits, with exact raw/query checks.
The single-writer mixed capacity gate still fails despite correct eventual results;
its failure and a separate seed-worker timeout remain retained. The unchanged
three-minute two-writer gate passes 1,440 exact queries and 5,760 verified
replacements, with p95 633 ms / 563 ms and no growing backlog.

[Set-based admission and metadata](NATIVE_SCALEOUT_QUALIFICATION.md#set-based-admission-and-metadata-2026-10-09)
are now implemented for active scopes, retaining the compatible dirty-lock order
during live copying. Full growth falls again to 115 seconds at the same resources;
every raw record and exact query case passes. A first three-minute single-writer
run still misses the peak-backlog gate (3 batches, limit 2), despite zero backlog
growth and all correct results. Removing only fresh-owned intents' redundant
pre-load visibility probe then passes the same three-minute single-writer gate:
1,440 exact queries, 5,760 verified replacements, p95 508 ms / 462 ms. Recovery
preflight and exact post-load/token checks remain. The predeclared unchanged
repeat remains fully correct and faster at p95 (459 ms / 414 ms), but briefly
exceeds the batch-backlog limit again (3 versus 2). At that checkpoint the
single-writer gate was not reliably closed; both trials and earlier failures
remain retained.

[Transient-delay attribution](NATIVE_SCALEOUT_QUALIFICATION.md#transient-delay-attribution-and-redundant-write-work-2026-10-09)
then identifies slow periods inside the write call, not predominantly in the
independent readback. Fresh canonical records now avoid redundant inference while
retaining digest/exact-wire checks and full recovery validation. Unchanged catalog
evidence avoids conflict-row locks/WAL. Two predeclared three-minute trials of the
new code both pass: **2,880 exact queries and 11,520 independently verified
replacements**, query p95 442–478 ms / batch p95 331–362 ms. The repeat reaches
the unchanged peak-backlog limits, so no higher offered rate is qualified by it.
The [payload/writer screen](NATIVE_SCALEOUT_QUALIFICATION.md#payload-and-writer-sweep-discovery-size-correction-2026-10-09)
now passes 1/64 KiB records with one/four writers at 32 records/s plus eight exact
queries/s. It exposes and fixes a real discovery-size ceiling: 256 KiB writes
were accepted but indexed refresh still enforced the legacy 64 KiB record cap.
Indexed snapshots now admit larger individual records inside the unchanged 8 MiB
aggregate/16-slot bounds, with bounded native responses and a constraint migration.
Durable write payloads now use binary PostgreSQL parameters instead of base64 JSON.
Post-fix 256 KiB discovery succeeds; four overlapping writers complete all 1,920
replacements/480 exact queries, but tail backlogs fail capacity. Single-writer
throughput is insufficient. These retained failures motivate the paired control
resource comparison, not another prompt change or relaxed gate. Maximum scripted
planner input is 2,331 bytes despite the larger physical records.
The three-minute resource pair completes another 2,880 exact queries and 11,520
verified 256 KiB replacements. Three control CPUs improve observed query/batch
p95 to 724/1,730 ms versus 3,507/6,380 ms at two CPUs, and eliminate control CPU
throttling, but the write-backlog gate still fails. Native CPU throttling and
admission time remain significant. The [subsequent payload fix](NATIVE_SCALEOUT_QUALIFICATION.md#large-payload-admission-fix-2026-10-09)
isolates costly unsuccessful payload compression and redundant pre-admission
inference. Temporary outbox and frozen-leaf raw columns now use built-in LZ4;
snapshots use typed binary transport with unchanged byte/slot/freshness limits.
Validated constructors retain private immutable per-record inference, never a
global cache or trusted caller metadata; recovery still validates raw fully.
Mutation/race/crash/paging/takeover controls pass. Increasing storage CPU alone
produces one pass and one failure, both retained. With these fixes and 2 GiB control
memory, the query gate passes but the write gate still narrowly misses. The
completed three-control-CPU / 2 GiB pair has one pass and one failure: query p95
587 versus 4,725 ms, batch p95 693 versus 3,496 ms. All 2,880 answers and 11,520
raw checks are exact, but this profile is **not repeatably qualified**. Neither
trial has control CPU throttling. The next target is attribution of maintenance/
I/O stalls on retained state, not another blind quota increase. No queue gate or
exactness requirement is relaxed; host-sleep trials do not count as evidence.
**Remaining capacity work includes rate/skew and paired control/storage resources,
plus fresh ingestion**, not only replacement of existing keys. No new engine or
dependency is introduced; live-model accuracy evidence is unchanged by these
deterministic load tests.

2026-10-08 growth checkpoint: [expandable query lifecycle and load comparison](NATIVE_ONLINE_LOAD.md#completed-paired-comparison-and-decision)
passes exact results/pruning across 21 injected crash boundaries and four concurrent
growth runs (4,192 exact queries, 551 acknowledged replacements). The combined
guard provides no repeatable capacity gain on expandable layouts, so their default
stays unchanged. Close that optimization experiment. Next, measure additional
usable node capacity with fixed offered reads/writes and actual-model accuracy
oracles against growing collections; do not substitute more isolated guard tuning.

Current product milestone: [discovered relationships to exact data](PRODUCT_MILESTONE.md).
The [new integrated path](NATIVE_RELATIONSHIP_MILESTONE.md) refreshes sampled
relationship candidates automatically, persists trusted approvals and lets
`AskDiscovered` retrieve the mapping without hand-supplied join pairs. Actual-model
development checks now use [observed field choices](NATIVE_FIELD_CHOICES.md):
baseline 8/8 supported exact and 2/2 correct negatives; a diagnostic challenge
replay also passes, but an earlier challenge accepted one wrong answer. Its exact
cause remains unproven; new diagnostics and semantic output binding do not erase
that failure. General accuracy remains unqualified. Prefix-sample relationship recall
is explicitly NOT a scalable discovery solution. Next work is qualifying the
semantic fixes, then scalable relationship evidence and complete-path growth;
do not return to isolated throughput tuning or declare this production-ready.

Local discovery work now includes a [coordinated value-summary core](NATIVE_RELATIONSHIP_SKETCHES.md)
with bounded retention, replacement-aware aggregation and generation fencing.
It fixes the prefix-order counterexample in component tests, not in the running
worker yet. Population-skew tests show why adaptive refinement is necessary;
do not equate bounded sketches with qualified discovery recall at all scales.

Earlier implementation: [scoped native description discovery](NATIVE_DESCRIPTION_DISCOVERY.md)
uses optional collection/field notes to resolve unfamiliar physical names through
bounded word-posting lookups. Notes remain untrusted context, not join or query
authority. CAS revisions and per-word counters invalidate changed or temporarily
added/deleted candidates before answers are returned. One ambiguous description
cannot be disambiguated merely by supplying a join declaration. The larger test
exposed a planner choice scanning irrelevant postings; an owner-key expression
index removes that route while retaining direct description updates. The final
race-enabled integration passes 26 described queries and 20 concurrent replacements,
with unchanged ≤869-byte context at 100/1,000 notes, plus original array/join/raw
controls. Actual plans use term-index seeks with no irrelevant-posting filtering. Held-out
model accuracy and the full sustained offered-rate workload remain separate
requirements; no production/API cutover or 50-TB qualification is implied.

Earlier: [bounded native collection discovery](NATIVE_COLLECTION_DISCOVERY.md)
connects indexed cross-collection field/name lookup to the existing complete
planning/execution path. The earlier growth tests bypassed this by supplying the
right collections. Opt-in `AskDiscovered` now refuses missing/broad/ambiguous or
incomplete lexical evidence and rechecks candidate stability after execution.
Trusted declarations still authorize joins; hints never do. Exact-name lookup
passes twelve scripted end-to-end cases at 100/1,000 collections and 64/512 entity
rows, including raw bytes, arrays and compound joins, plus ambiguity/drift/gap
refusals. Execution plans show bounded index seeks; all final race checks pass.
This does not qualify unfamiliar-name interpretation, semantic completeness or model
accuracy. No public API cutover. The next qualification must keep those limitations
separate from scripted metadata-navigation/execution correctness.

Capacity checkpoint: [added-compute capacity repair](NATIVE_COMPUTE_CAPACITY.md) qualifies a
bounded local configuration, not the product. Doubling actual VM CPUs 4→8 and
BE quotas 1→2 removes sustained backlog at the same offered rate: short-run
cutoff writes fall 642→4–5. With the same memory/queue/admission bounds, four
publishers and three explicitly configured ingress endpoints complete six minutes
of 16 writes/s plus 8 exact queries/s, all 5,760 raw/revision acknowledgments and
eight expansions. Strict tail peak is 16 (exactly its limit), cutoff backlog three;
two-publisher long arms fail at 20/19. Whole-window write p95 worsens with four
publishers. Preserve all attempts; this is not repeatable headroom or independent-node
scaling. The harness now honors the worker CLI's existing ingress configuration
and refuses capacity passes based only on post-window draining. No public backend
cutover or new dependency. **Next work: growing row/collection cardinality through
one complete metadata/relationship/planner/native-query path**, with exact accepted
answers and unsupported-query refusals. Stop tuning the fixed fixture unless it
regresses. Production and general LLM accuracy remain unqualified.

Earlier: [bounded key-affine publication](NATIVE_PARALLEL_PUBLICATION.md) removes
the single serialized publisher without multiplying queue/byte/admission budgets.
Race, ordering/cancellation/shutdown, exact-byte and partial-admission process-death
controls pass. Fixed-resource completion improves 275.8→234.7 s with two lanes;
four lanes regress versus two, particularly query latency. With two lanes and only
the FE CPU quota raised 1→2, completion is 225.1 s, cutoff backlog 642 versus the
original 1,084, and write p95 46.5 versus 92.2 s. All three new runs complete all
2,880 writes, 1,440 exact queries and eight expansions, with zero recovery loads.
**The serialized bottleneck is repaired, but sixteen-write/s capacity is not:**
backlog still grows. Keep the compatibility default and opt-in candidate; next
qualify actual added VM/FE/BE compute at fixed admission and workload, including
repeats and a longer non-growing-backlog gate. Do not add publisher concurrency
blindly or weaken exactness. This is neither independent-node scaling nor an LLM
answer-accuracy qualification. Original services are restored; native fixtures
are stopped. Final health/disk and synthetic-volume cleanup are in the follow-up.

Earlier: [batch reservation fix](NATIVE_BATCH_RESERVATION.md) commits ownership
with admission, preserving immediate public asynchronous recovery and existing
pending leases. Native race/crash/cancellation/takeover controls pass. The same
16-write/8-query workload passes every exactness gate; measured recovery loads
are zero and native loads fall 1,448→365. But completion worsens 258.9→275.8 s
and cutoff write backlog 975→1,084. **This fixes fragmentation, not capacity.**
Foreground-only instrumented serial stages account for 258.4 s, excluding the
concurrent test readbacks. The next step identified then was two key-affine publication lanes under
the existing shared queue/byte/slot bounds, with ordering and crash controls,
then repeat the same workload. Do not increase admission budgets or weaken proof.
Keep batching opt-in; no public cutover or production-scale qualification.
Original services are healthy, native fixtures stopped; 38 GiB VM disk remains.

Earlier: [fixed mixed-arrival qualification](NATIVE_FIXED_MIXED_RATE.md) tests
three-minute windows at 8 and 16 writes/s with a fixed 8 queries/s, on fresh
single-record/coalesced fixtures. All four runs pass exact queries, every raw
record/revision, all offered arrivals and eight expansions. At 8 writes/s both
clear migration backlog during arrivals; at 16 both accumulate about 1,000
writes and need 71–79 seconds of drain. Fewer native calls do not fix capacity.
The next bounded target is the **admission-to-claim recovery interleaving**:
unclaimed batch members are eligible for single-record recovery during group
admission. In the high-rate batched arm at least 1,078 of 1,448 native loads come
from recovery, with only 370 foreground batch attempts. Reproduce/attribute this
and qualify crash-safe foreground ownership before another concurrency increase.
Do not disable recovery or weaken exactness/deadlines. Batching stays opt-in;
this is not independent-node scaling or an LLM-answer qualification. Original
services are restored healthy, native fixtures stopped, with 48 GiB free.

Earlier: [bounded batching](NATIVE_BATCH_PUBLICATION.md) implements opt-in
`WriteBatch`, automatic foreground coalescing and automatic batched recovery.
Each record retains durable admission, byte/revision proof and token-fenced
completion. Race/failure controls pass. The final matched-write pair passes all
720 writes, eight expansions and exact-data checks, reducing native load/visibility
calls by 64.9%. However traffic is 95.017 s batched versus 93.314 s single-record,
with similar backlog: **no write-throughput improvement is qualified**. Keep it
opt-in. Next gate: longer rate sweeps with fixed offered reads as well as writes,
before promoting batching or increasing worker/admission concurrency. No public
API cutover or independent-node/LLM-scale qualification occurred.
Original services are restored healthy, native fixtures stopped, with 82 GiB free.

Earlier: [scheduled-write CPU comparison](NATIVE_SCHEDULED_RATE_CPU.md) uses fresh
fixtures and a fixed eight-writes/second offered window. The final matched pair
requires all 720 writes, all eight expansions, exact scalar/array/join results,
complete raw/revision checks and reclaimed dirty keys. Both pass. Doubling BE CPU
ceilings (0.5 to 1 per BE, memory/admission unchanged) reduces mixed traffic time
from 132.418 to 102.911 seconds and scheduled-to-ack p95 from 43.355 to 20.399
seconds. Backlog still grows in both arms; this is CPU sensitivity, not linear
scale-out or sustainable offered-capacity qualification. Next candidate: bounded
publication/visibility batching with exact per-record acknowledgment and replay
controls, then the same matched test and a longer fixed-rate run. FE saturation
is a measurement clue to isolate, not yet a demonstrated architectural ceiling.
Original applications are healthy; native fixtures are stopped; VM has 95 GiB free.

Post-cleanup follow-up: [immediate bounded cutover recheck](NATIVE_POST_CLEANUP_CUTOVER.md)
repairs the measured cleanup-to-next-turn gap without upgrading the dirty-cleanup
transaction's scope lock. A fresh transaction reacquires generation/ownership,
honors retry/quarantine, and uses the existing byte/key/pending checks. The 64 MiB
diagnostic goes from zero completed expansions at its deadline to all eight with
final exact raw/revision verification. Final race controls preserve lock-overlap,
process-crash, corruption and fairness invariants. Larger sustained pressure and
resource-to-throughput growth remain distinct gates. The final 512.3 MiB,
sixteen-writer pressure run passes in 237.214 s traffic with eight expansions,
1,653 writes, 2,070 exact queries and every final raw/revision check. A preceding
host-sleep-interrupted run and a final-raw-export memory failure remain failed;
clock-validity reporting and a byte-paged, still-complete oracle address those
qualification hazards without higher limits. Write p95 remains 3.8–3.9 s. This
does not change the production/migration verdict or qualify arbitrary LLM answers.
Scoped cleanup of the stopped replicated qualification fixture is complete:
VM free space increased from 5.0 GiB to 116 GiB before the subsequent CPU comparison.
Only its five containers and five `json-storage-native-growth-20260928-v6` volumes
were removed; original applications
remain healthy and pre-cleanup measurement artifacts have unchanged checksums.
The subsequent comparison above uses fresh prefixes and namespaces. Historical
control metadata was retained, but the deleted native datasets cannot be resumed. This cleanup is
test-environment maintenance, not evidence of production retention or scaling.

Historical stage-cost checkpoint (cutover failure subsequently repaired above):
[bounded attribution](NATIVE_STAGE_COSTS.md) separates
Go preparation, PostgreSQL work, native loads, exact visibility and copy/proof
costs without another service. A smaller 64 MiB diagnostic passes exact queries,
all eight expansions and final raw/revision verification. Native operations
dominate its measured costs. Removing a duplicate canonicalization pass improves
that microbenchmark about 41%, not qualified overall capacity. The next substantive
candidate is bounded outbox publication and multi-key exact visibility, with
partial-failure/replay tests and controlled byte-rate comparison. The larger
pressure failure remains unresolved; no timeout/proof budget has been relaxed.
The post-change 64 MiB repeat also fails convergence: 1,358 checked writes and
2,202 exact queries, but zero completed expansions and no final full-data oracle.
Bulk copying finishes; a two/three-key dirty backlog persists above the wire-byte
cutover threshold. Prioritize byte-rate balance/cutover liveness before counting
faster publication as progress. The initial diagnostic pass does not qualify the
final revision. Details and retained failure evidence are in the stage report.

2026-09-29 protected-capacity follow-up: [background reservation](NATIVE_PROTECTED_MAINTENANCE.md)
separates foreground waiting lanes from a bounded recovery/maintenance budget.
Bulk copy now counts as a background operation; drain-phase replay reuses that
permit. Targeted tests show autonomous recovery of a crashed writer and exact
cutover while every foreground lane/connection remains occupied. This is not a
physical CPU/I/O reservation. The fixed-four-slot, eight-CPU comparison fails the
unchanged pressure deadline, finishing only the first four expansions. Added CPU
alone is not a qualified repair. Measure write/copy/verification costs and backlog
rates before another concurrency increase; preserve the separate query/model gates.
The final revision also makes completed/no-progress live catch-up steps yield
their scheduler position after committing dirty cleanup. New starvation controls
and the complete smoke/race regression suite pass. Both the earlier protected
race pressure run and final non-race run fail convergence; the latter checks 657
writes/1,242 queries but never reaches final full-data verification. A deliberately
interrupted CPU-profile diagnostic is labeled separately, not a capacity failure.
Race overhead is substantial in that sample, but removing it does not fix the
pressure gate. Do not continue blind budget tuning or promote the candidate.

2026-09-29 waiting-lane follow-up: [fair admission and backend capacity](NATIVE_FAIR_ADMISSION.md)
adds bounded PostgreSQL waiting seats and independent admission connections; no
new service. On four VM CPUs/four slots the unchanged pressure gate passes all
eight expansions, 1,616 writes, 3,682 exact queries and final raw/revision checks.
Copying retry churn disappears and write p95 improves to 4.4–4.5 seconds, but the
worst gap remains 14.7 seconds. **Eight VM CPUs, two CPUs per backend and six slots
fail convergence at 300 seconds**: seven expansions, 2,274 writes and 4,564 checked
queries; final full-data verification is not reached. Better foreground service
does not qualify write/maintenance scaling. Next: isolate compute with four slots,
measure backlog/service costs at controlled arrival rates, and reserve/qualify
autonomous recovery and maintenance progress under saturated foreground queues.
The current nonblocking recovery path has no starvation guarantee. Preserve the
deadline and exactness checks; independent-node and model/catalog gates remain open.

Earlier 2026-09-29 admission follow-up: [shared submission admission](NATIVE_SUBMISSION_ADMISSION.md)
adds a PostgreSQL-backed execution pool shared by writers, recovery processes and
maintenance replay. The sixteen-writer 512.3-MiB pressure gate now passes on the
four-CPU VM: all eight expansions finish in 271.304 seconds, with 1,458 checked
writes, 3,107 exact queries and final full raw/revision verification. Deadline and
exactness checks are unchanged. Query p95 during copying is 311–326 ms, but write
tails remain poor (maximum observed acknowledgment gap 14.411 seconds); this is
admission protection, not unlimited capacity or fairness. An initial bounded run
hit a full retained-fixture disk; its failure is preserved, and the VM disk was
expanded without deleting data before the passing repeat. A six-CPU VM/two-CPU FE
repeat also passes exactness, serving 3,971 queries and 1,482 writes. Query throughput
improves about 28%, but all-expansion time is essentially unchanged (271.826 seconds)
and the worst acknowledgment gap worsens to 18.990 seconds. This is **not general
write/maintenance scaling qualification**. Next: fair/cheap admission and a matched
write-budget/backend-capacity sweep with per-stage cost evidence; preserve query
service and the deadline. Fixed four-slot and one-CPU-per-BE limits remained in
both runs. Details and remaining independent-node/model gates are in the linked
report. No new service or production API cutover was introduced.

2026-09-28 larger-byte follow-up: [shared-worker expansion gate](NATIVE_MULTISCOPE_EXPANSION.md)
raises the initial raw population to 512.3 MiB across four writable collections.
The initial run fails in its second expansion with native result-serialization
memory pressure, and observes a 17.719-second fence while background copying
delays a fenced job. Subsecond small-fixture results do not generalize. Priority
scheduling, sampled-byte copy pages and statement-local native batch sizing are
implemented; native race/crash controls pass. The same-resource repeat now passes
all eight expansions, 1,179 foreground writes, 3,818 exact queries and final raw
verification. Its worst sampled fence is 4.162 seconds, not the earlier subsecond
small-fixture timing. **The 16-writer pressure run fails the unchanged 300-second
budget before finishing its first bulk copy**: 900 checked writes and 587 exact
queries, but no final full-data oracle. No memory refusal recurred. Frontend CPU
quota saturation is observed, not isolated as the sole cause; the race generator
also consumes substantial CPU. Next: competing-submission control and an explicit
added-compute comparison that restores maintenance/read headroom. Do not just
increase fixture bytes or extend the timer. A separate scheduler repair removes
the fixed 16-candidate busy-prefix ceiling with bounded keyset pages. Independent
nodes, within-hot-collection parallelism and model/catalog accuracy remain open.
No memory limits, exactness guarantees or production-scale verdict were relaxed.

2026-09-28 live catch-up: [versioned live protocol](NATIVE_LIVE_CATCHUP.md) now
reduces changed-record backlog before fencing, with revision-conditional cleanup,
pending-intent exclusion, exact physical-revision checks and atomic budget rechecks.
The repeated load sweep passes raw/scalar/array/join oracles; final fences are
**0.550–0.728 seconds** on the original resource limits, including the churn case
previously at 3.752 seconds. Explicit key/wire-byte/pending thresholds and a
two-second pre-replacement drain deadline bound the attempted drain, **not total
pause time under outages or uncertain replacement**. Next: sustained larger-byte
and multi-scope headroom/physical-cost qualification, followed by added-resource
evidence. Preserve the separate model/catalog accuracy gate. This is still a
32.1-MiB maximum local fixture, not production-scale approval.

Earlier 2026-09-28 sustained coexistence: [load gate](NATIVE_ONLINE_LOAD.md) passes exact
queries and raw/revision checks during autonomous expansion across 256/1,024
records, 4/32-KiB payloads and one/four writers. **The final write fence grows from
0.615 to 3.752 seconds** as changed-data backlog grows. Doubling frontend CPU
does not remove it (3.826 seconds in the repeat). This is about 32.1 MiB maximum,
not TB scale. Its required live dirty-key catch-up and final drain budgets are
implemented in the fresh opt-in protocol above. Do not proceed as though hardware
alone has solved online resizing.

2026-09-28 concurrent-copy follow-up: [online copy protocol](NATIVE_ONLINE_EXPANSION.md)
adds a fresh `online_expandable_v1` layout. Reads and acknowledged writes continue
during bulk copying, with transactional deduplicated dirty IDs, a durable finite
high-water key, exact fenced catch-up and automatic worker recovery. Local race
tests cover concurrent foreground operations, process-death boundaries, two-worker
growth and corruption refusal. **Final catch-up still pauses new writes**; the
70-dirty-key v3 fixture measured 1.126 seconds, not a production bound. Next gate:
byte-growing foreground coexistence and dirty-backlog/pause budgets. If a hot
collection exceeds that budget, implement safe unfenced catch-up or reassess the
growth primitive before deployment. No 50-TB or hosted-model accuracy claim.

2026-09-28 durable expansion: [maintenance protocol](NATIVE_DURABLE_EXPANSION.md)
adds a fresh `expandable_v1` layout with a durable per-scope admission fence,
exact outbox draining, 64-key verified copy pages and never-reused native partition
generation names. The normal worker resumes jobs after six tested process-death
boundaries, including unknown successful replacement. Two-worker recovery,
label-independent stale-write/tombstone controls and corrupt-copy refusal pass.
Existing layout regressions still pass. The separate concurrent-copy follow-up
above removes this older protocol's full-copy fence for fresh opt-in namespaces.
This older protocol pauses new writes to the affected collection for its full
copy. That is a real deployment limitation, not solved by bounded Go memory or
more replicas. Do not deploy it as production online resizing without this next
gate. Catalog-growth/model accuracy and independent-node capacity remain separate.

2026-09-28 routing integration: [fresh routed layout](NATIVE_ROUTED_LAYOUT.md)
connects generated routing to authority writes/recovery, trusted metadata and
every compiler path. Two final warm race-enabled runs pass 28 exact cases each;
all 52 compiled scan nodes per run prune to one of five partitions. Unknown scopes
refuse before admission; partition replica drift refuses at startup; the old
bounded-layout live lifecycle still passes. A scripted bounded-discovery/planner
pipeline passes with 647-byte planner context and no raw-profile scan. Existing
namespaces are unchanged. That gate identified durable maintenance fencing and
expansion recovery as the next work (now implemented above); growth/capacity
coexistence and catalog-navigation accuracy remain open. Fresh static scope
provisioning is not automatic collection growth or online resizing.

2026-09-28 partition follow-up: [native expansion component gate](NATIVE_PARTITION_EXPANSION.md)
passes existing hot-partition rebuilds from 2 → 8 → 16 buckets, growing the whole
table from 8 → 24 logical tablets with three replicas each. Exact raw/proof state,
revisions/tombstones, array filters, compound joins and frozen writes survive.
Native generated routing preserves escaped caller IDs after direct partition
literals failed. An explicit routing predicate prunes 5/5 partitions to 1/5;
identity filters alone do not. Two strengthened race-enabled repeats pass.
The next work identified there was versioned routed-layout/compiler integration
(now covered above), then durable maintenance fencing and crash recovery. The
older supported layout remains fixed at eight tablets. This is a tiny single-writer-fenced component test, not a production
growth protocol, automatic catalog-discovery test, or hosted-model accuracy result.

2026-09-28 growth follow-up: [collection/node-growth gate](NATIVE_COLLECTION_NODE_GROWTH.md)
separates 100 → 1,000 collection exactness from adding usable storage capacity.
The separate three-node 100 → 1,000 collection test passes all 6,000 writes,
full collection aggregate oracles and 24 scripted questions; context remains
bounded. The first fourth-node redistribution attempt fails on a shared VM disk
above the balancing watermark. After disk expansion, existing data redistributes
and the added node performs real scan work, but the combined growth attempt then
refuses a write at its 1.5-GiB BE process limit. These failures are retained; node
health or a passing early phase is not a completed scale-out result. A subsequent
**isolated, adequately provisioned fresh-node run passes** 6,000 writes, all
collection aggregates and 36 scripted questions before/after node addition and
at 1,000 collections. Existing replicas redistribute across four BEs and the
new BE performs useful scan work. The retained-node rejoin attempt still misses
its distribution gate; fresh-fixture success does not fix that or prove sustained
warm capacity. There are only 4.5 MB of raw JSON and explicitly supplied scopes.
More importantly, the
current table has only eight fixed tablets and no partition-growth mechanism.
**Next architectural priority is engine-native partition growth and safe expansion
of existing hot data**, alongside bounded automatic collection discovery. Neither
adding replicas nor increasing initial buckets resolves indefinite growth. The
linked gate defines the migration/correctness tests before any production claim.

2026-09-28 replicated follow-up: [three-backend routing and recovery](NATIVE_REPLICATED_RECOVERY.md)
adds a fresh, separately versioned three-replica/two-write-quorum layout and
explicit allowlisted load failover. Exact native-state checks remain mandatory
after every submission; immutable intents/labels and token fences are preserved.
Two actual SIGKILL/restart cycles pass on one FE plus three BEs: exact degraded
reads and replacement with one BE down, no acknowledgment with two down, durable
recovery and convergence of all 24 replicas. The second cycle also checks an exact
read during quorum loss. The first undersized-memory attempt remains a failure;
the corrected local resource profile is a correctness fixture, not a capacity gain.
**Next: coordinator/client failover and sharded growth beyond the replication factor,**
with placement/rebalance/query-work evidence and adequate resources. Three nodes
with three replicas each retain the whole fixture; this does not demonstrate added
usable storage capacity. PostgreSQL control-plane scaling/HA, in-flight failure
availability, hosted accuracy and sustained large-byte capacity remain open.
The post-fault race compatibility sequence also has one retained wide-field
pending-write refusal. A subsequent instrumented wide-field case passes, but the
cause is unresolved; no missing record was acknowledged. Precise claim/visibility
and queue-time diagnostics are now in place. Resolve that intermittent availability
boundary before treating the full integrated gate as clean; do not use the passing
replicated fault cycles or a fresh successful case to erase it.

2026-09-27 capacity follow-up: [integrated process/tenant gate](NATIVE_INTEGRATED_CAPACITY.md)
passes all twelve fixed-work phases across four tenants, two schema/data populations
and 1/2/4 independent application processes, including reverse-order repeats.
All 1,536 replacements, 1,536 scalar/array/compound-join/cold-field answers and
full raw/revision oracles pass. Automatic compaction recovers after every phase;
peak sampled BE RSS is 2.03 GiB. Planner context stays at 1,723 bytes or less.
Four processes deliver about twice the completed write/query pairs of one on the
same node, with higher per-request latency. These are tiny-byte fixtures and
scripted model responses, not hosted accuracy or horizontal-capacity evidence.
The next gate identified then was actual multi-BE routing, placement and replicated
failure semantics, not additional client workers presented as storage scale-out. The layout
then pinned one replica and the loader one BE endpoint; the replicated follow-up
above now provides separate contracts. Do not cut over the API or call the 50-TB
goal proven.

2026-09-27 integration follow-up: [versioned bounded native layout](NATIVE_BOUNDED_LAYOUT.md)
now provisions fresh namespaces and attaches existing versioned tables through the
real authority/planning path. Worker bootstrap recognizes the layout, derives
coverage on new admissions, and replays pending bytes unchanged. Unknown/mismatched
versions fail closed; old tables are not relabeled or migrated. Separate integrated
question and wide-field suites preserve historical layout scores. Initial Compose
validation passes 10,000-field discovery, compound joins/arrays, lifecycle guards,
and a three-minute versioned-layout soak (46,080 replacements / 6,124 exact reads).
The next gate identified then was multi-tenant/worker growth of the integrated
path, measuring authority lag and metadata/query/compaction work together—not another isolated storage-only
benchmark; the capacity follow-up above now covers a small fixed-work version.
Hosted accuracy, existing-table migration and horizontal capacity
remain unqualified; no public API cutover.

2026-09-27 memory fix: [bounded/reclaimable segment metadata](NATIVE_MEMORY_STABILITY.md).
A targeted cache release reduces idle BE RSS from 2.78 to 1.77 GiB without a restart,
identifying materially underestimated retained segment metadata. Both Compose
profiles now enable automatic pruning and bound cached segment count, keeping the
3-GiB BE limit unchanged. A subsequent warm four-minute mixed test passes 61,440
replacements and 6,947 exact scalar/array/join reads, with automatic compaction and
no manual cache flushing or restart. This addresses the measured local retention
failure; it is not horizontal-capacity or production approval. Earlier failures,
including a separate post-fix pending-admission refusal, remain documented.
**Cache-only warm-repeat qualification fails:** the subsequent Compose soak retains
1,560 table versions after its drain deadline despite bounded RSS. Do not count
the first passing soak as sustained recovery qualification. The storage harness's
separate manual/automatic-compaction race is corrected and its nine samples pass.
Follow-up: bounded physical VARIANT promotion plus two cumulative compaction
workers passes consecutive three/four-minute warm Compose runs: 107,520 replacements,
14,891 exact concurrent queries, all 512 long-tail path oracles and automatic
backlog recovery. Peak sampled BE RSS stays at 2.31 GiB or less. Final authority,
raw-query, field/array and scripted planning regressions pass on the same backend.
This resolves the reproduced local gate for the new test layout, not existing-table
migration or horizontal qualification. Next: integrate the bounded layout with an
explicit layout-version contract, then schema/tenant growth and multi-worker
capacity. No public API cutover or blanket engine-capacity claim.

2026-09-27 latest: [indexed coverage](NATIVE_INDEXED_COVERAGE.md) implements an
opt-in, atomically published compatibility-marker index. Coverage and answers remain
in one statement; independent storage scans avoid a shared-CTE materialization trap.
Cache-controlled index-on/off tests show coverage avoids proof-column decoding at
2,048/16,384 rows. Final Compose tests pass 42 measured executions, exact array/join
controls, concurrent type changes and old/new pending replay. Complete-query reads
fall about 60% for the measured nonempty aggregate and 99% for the empty case;
small-run latency is mixed. Earlier failed/confounded approaches are retained.
Update: [compact proof/write measurements](NATIVE_COVERAGE_STORAGE.md) now preserve
mixed-v1/v2 replay and reduce marker payload by 82.6% in a matched 4,096-record,
512-cohort-field experiment. Settled index overhead falls from 24.2% to 9.4% of
the no-index native baseline (total active data+index, not total disk allocation).
Small batches still create large pre-compaction overhead in every layout; v6
complete-query latency is not improved despite fewer bytes. The initial Compose
repeat hits the 3-GB BE memory limit and rejects queries/loads; VARIANT compaction
allocation failures are retained in the report, not treated as a capacity pass.
The labeled post-restart Compose repeat passes query/storage checks and reproduces
settled sizes without a budget increase; this is not a fix for sustained memory use.
Memory pressure recurs in the final raw-query mutation regression (transaction
33514 is rejected with `MEM_LIMIT_EXCEEDED`). The broader regression run fails;
prior passing suites must not be presented as an overall pass. Sustained native
memory/compaction diagnosis is the immediate open gate, including old layouts.
Next: sustained
automatic-compaction/batch-size/headroom and exact mixed-load gates, then multi-tenant
and horizontal qualification. This is not production approval.

Earlier: [field-local numeric projection](NATIVE_FIELD_PROJECTION.md) keeps
eligible scalar, array and join queries columnar when unrelated decimal fields are
present. Exact raw bytes and integer precision are preserved; excluded numeric
operands remain guarded by original-value type evidence. Final controls pass 42
exact executions, 14 coverage refusals and 30 reads during 20 replacements, including
a rebuilt Compose run. Legacy pending intents retain their serialized encoding.
This is eligibility/correctness evidence, not a capacity or hosted-accuracy result.
Next: snapshot-consistent coverage without a full-scope row scan, followed by
mixed-load/multi-worker gates. Existing-record/catalog migration remains explicit.

Earlier: [array-subtree cost](NATIVE_ARRAY_COST.md) adds guarded pruning for
eligible array aggregate/join queries without breaking same-element semantics.
Two runs each pass 48 measured answers; final controls pass nested/both-side array
filters and 30 reads during 20 replacements. Repeat measurements show 93–97% less
uncompressed read data and approximately 2.0–2.7x lower median latency. No capacity
or new hosted-accuracy claim. Critical next constraints: unrelated decimal fields
still force raw fallback, and coverage still scans every scoped row. Qualify
field-local projections and snapshot-consistent coverage before extrapolating these
gains to varied integration data or massive environments. Multi-worker gates remain open.

Earlier: [columnar join cost](NATIVE_JOIN_COST.md) replaces whole-document
processing for eligible scalar count/sum joins with guarded native subcolumns and
parent-distinct semi joins. All 42 local measured answers match exact oracles;
8,192-row-per-collection tests show 96–97% less uncompressed read volume and
2.2–3.5x lower median latency. Arrays remain the raw baseline; full-scope coverage
scans remain mandatory. This is execution-cost evidence, not horizontal capacity,
new hosted accuracy, or a production decision. Next execution work is array-path
pruning and a sound way to reduce coverage scans, then mixed-load/multi-worker gates.

Earlier: [paged catalog implementation](NATIVE_PAGED_CATALOG.md) separates
stored field metadata from model context in the qualification adapter. The default
path no longer merges a 256-field collection blob. All five hosted explicit-field
queries pass at 64/65/256/257/10,000 fields, using bounded indexed retrieval and
14 model calls. This is schema-breadth evidence, not large-data or general accuracy
qualification. Two-collection/query budgets remain; unfamiliar-name discovery,
metadata lifecycle, physical query costs and horizontal tests are still open.

Earlier: [accuracy and growth checkpoint](NATIVE_ACCURACY_SCALE_CHECKPOINT.md).
The new live 20-case challenge passes 18/20: all 14 supported answers exact,
zero wrong accepted in the final run, two incorrect refusal classifications.
An earlier revision accepted the wrong output entity; its capture is now a
regression and explicit output clauses are bound in Go and generation schemas.
Eighteen actual model-intent replays stay exact through 10/100/1,000 records with
identical model context and a drained write outbox. No horizontal capacity claim.
**Historical v10 implementation ceilings were made explicit tests:** two selected collections,
64 model-context fields and 256 accumulated schema fields with no overflow recovery.
Paged storage/lookup now addresses the accumulated-field ceiling; semantic catalog
discovery and relational coverage still need qualification, followed by physical-cost
and 1/2/4-worker qualification—not more tuning of the ten-case
baseline. Gate B and C remain open; no production or migration approval.

Earlier: [independent intent admission](NATIVE_INTENT_ADMISSION.md)
replaces candidate-visible approval in the default native qualification path.
Go constructs join sides from minimal intent; two unanchored interpretations must
agree before execution, with stricter filter grounding. Local real-engine and
admission controls pass. Its initially blocked hosted run was subsequently approved
and scored 9/10; later results are above. Correlated model errors remain possible.
Gate B remains open; no scale gate or production decision changed.

Earlier: [catalog-bound admission](NATIVE_CATALOG_ADMISSION.md) fixes
invented IDs, illegal operators/sides and explicit clarification handling. Live
development revisions scored 6/10, 9/10 and 7/10; the last accepted one wrong empty
join result. A new deterministic contradiction guard rejects that exact plan in
local replay and real-engine admission tests, but has no new hosted score.
Do not cherry-pick the 9/10 or treat review approval as semantic proof. Gate B
remains open; move to independent semantic tests rather than more prompt-only
optimization of ten known questions. Scale gates below remain unchanged.

Earlier baseline: [maintained structure and semantic admission](NATIVE_MAINTAINED_METADATA.md)
now removes raw profiling from the default Ask path and replaces revision fences
with same-statement type compatibility. Automatic admission-time schema shards,
value-write availability, strict semantic-review admission and existing regressions
pass locally. The [first reviewed hosted run](NATIVE_MAINTAINED_LIVE_EVAL.md) passes
7/10 frozen development cases, with 5/6 supported exact answers and no wrong
accepted results observed; invalid IDs and refusal/clarification gaps remain.
Next gates are held-out real-model
semantic reliability, actual tag/ingest/scan costs, conservative-catalog lifecycle
and current statistics, then horizontal mixed-workload qualification. The type-tag
encoding is deliberately unqualified economically; do not hide its overhead.

Measured follow-up: [columnar type evidence](NATIVE_TAG_COST.md) replaces text-tag
parsing with narrow native subcolumns in the qualification adapter. Two small
warm-cache runs reduce profiled scanner CPU by 43–48% versus text tags while
preserving compatibility checks. Compacted overhead was 3.08% versus a no-tag
control, but early reported sizes were much larger; steady-state ingest/compaction
and schema-diversity costs remain open. All scoped rows still scan; arrays/joins
are still the raw baseline. The approved hosted v2 retest is now recorded above:
16 calls, no retries. No broad accuracy or capacity claim follows.

Previous integration: [scoped native pipeline](NATIVE_PIPELINE_QUALIFICATION.md)
connects the existing profiler and shared model transport to native authority and
execution. Scripted end-to-end and scalar-column differential tests pass. The
first approved hosted run passed 6/10 frozen development cases: five exact
supported answers, one correct abstention, one transport failure, one invalid
plan rejection and two incorrectly accepted empty answers. Gate B accuracy is
open; a scoped, syntactically valid plan is not proof of semantic correctness.
EXPLAIN confirms raw-column pruning for the eligible scalar aggregate path, not
general array/join efficiency or index elimination. The subsequent implementation
above addresses the synchronous profiling/revision-fence reference mechanism;
it does not complete Gate B or C. No further file-plane microtuning or blanket
capacity claim.

2026-09-25 implementation update: [native per-record authority](NATIVE_RECORD_AUTHORITY.md)
now passes conflicts, no-op suppression, lost replies, process-death recovery,
expired-label/stale-worker replay and real Compose-worker recovery. This resolves
the tested single-record write gap, not all of Gate A. The typed-query follow-up
and remaining integration/access-path work are recorded below.
Query follow-up: [the native query contract](NATIVE_QUERY_CONTRACT.md) now implements
validated typed filters, same-element arrays, admitted compound joins, parent-distinct
counts/integer sums and exact raw output with statement-bound coverage/budgets.
The combined race-enabled regression passes 27 fixed exact cases plus concurrent
mutations. Ordinary numeric fields no longer disable unrelated usable fields;
legacy/structural coverage gaps still refuse. This is a raw-JSON scan correctness
baseline, not a cheap large-scale physical plan or completed general query surface.
The scoped pipeline update above now connects metadata and the provider boundary,
with narrow scalar-column qualification against the exactness oracle. Live-model
evaluation and scalable incremental metadata remain open. No API cutover.

Temporary outbox bandwidth, batched ingestion and horizontal control-plane capacity
remain explicit scale gates—not reasons to resume unrelated file-plane tuning.

## Preserve the actual product requirements

- Opaque tenant/collection/record IDs; varied JSON without user-authored schemas;
  original JSON retrievable; replacement and explicit deletion; duplicate writes
  do not create unlimited permanent copies.
- Automatically inferred paths, types, array ancestry, formats and cardinality;
  scoped descriptions; evidenced relationships including declared compound keys.
- Bounded schema context for the LLM, validated plans, same-element array filters,
  complex joins/aggregates and machine-readable results. No corpus-sized embeddings.
- Incorrect answers must not be accepted as exact. Coverage and type ambiguity
  must be explicit. Supported-query availability matters too: refusing everything
  is not an accuracy pass.
- Ingestion, metadata maintenance and execution must have a horizontal growth
  path. Broad exact queries still require data-processing work; cost must be measured.
- Go and local Docker Compose for qualification; no AWS or 50-TB local fixture.

Physical promotion is a resource budget, not a logical-schema limit. Preserve raw
JSON and the full discovered field catalog when only a bounded subset of paths
becomes separate physical columns. Long-tail fields must remain queryable with
the same correctness/coverage rules; their higher cost must be measured rather
than silently turning them into missing values. The current 64-path native layout
is a new-table experiment, not an implicit migration or universal optimal count.
Admission/batching must be sized against compaction service rate, and scale tests
must include old-layout backlog competing with new writes. Healthy-memory samples
alone cannot qualify a system whose outstanding versions keep growing.

### Consistency scope, without silently changing existing contracts

Single-query consistency is mandatory: filtering, joining, counting, coverage
checks and raw output must refer to compatible committed data. A separate
preflight followed by an unpinned query is not sufficient.

Arbitrary time travel and reusing an old dataset snapshot for later conversational
queries are **not established requirements in the original vision**. They became
hard requirements in earlier architecture plans. For this experiment test current
statement reads; this does not establish historical compatibility. A possible
product contract is latest-data follow-ups, with explicitly bounded materialized
results for stable pagination. That is a proposal, not approval to change `/v1`,
existing pin guarantees, or silently rerun an old result against new data.
Settle that product choice before migration; do not build a historical storage
subsystem merely to make the candidate resemble the old implementation.

## Three finite gates, in order

| Gate | Required evidence | Stop / rejection rule |
| --- | --- | --- |
| A. Engine compatibility | Real concurrent cross-collection joins/aggregates/raw output with statement-bound coverage; failure-injected write outcomes; viable per-key authority and finite retry policy; raw/type/array exactness | A wrong accepted result blocks integration. If repairing the engine requires table-wide application serialization or another storage protocol, reject/reassess, not another tuning ladder. Known missing application authority is not an engine capability. |
| B. One integrated product path | Same engine behind writes, automatic schema discovery, validated natural-language planning, joins/counts/raw results; IT and independent non-IT datasets; frozen independent questions | No separate old-backend model score plus new-backend SQL score. Report exact supported answers, wrong answers and refusals separately. A discovered failure becomes development evidence; reserve new holdouts before changing prompts. |
| C. Architecture scaling | Identical integrated workload on 1/2/4 independent execution workers; increasing populated bytes and schema diversity; simultaneous changes, failure/rebalance and steady-state compaction | No horizontal improvement or unbounded coordination/metadata/history backlog means reassess the architecture. Local resource exhaustion alone is not proof the architecture cannot scale; report the confound and use appropriate hardware before a capacity verdict. |

Gate A must be resolved before a full API port. Gate B must exist before more
isolated tuning is presented as product-scale progress. Gate C is required before
any claim that massive environments are supported. Object-store topology, full
durability/restore, operating cost and a stable supported engine build are part of
production promotion, not optional follow-up polish.

## First executable discriminator

Add a local native-engine test that changes linked source/target records in atomic
batches while querying them through independent table references. Return coverage,
aggregate count and joined raw rows in **one statement**. Check exact invariants
against every complete published state, not just the final state. Include raw-only
documents that would otherwise silently disappear from typed predicates, even when
the typed candidate set is empty. Test tenant and collection scope. Keep a
deliberately split preflight/query control to demonstrate why the single-statement
boundary matters. This tests an engine primitive, not a finished generic compiler.

Also inject loss of a successful Stream Load response and observe same-content
retry behavior without changing labels or treating ambiguous outcomes as success.
Record what native receipts can and cannot establish; do not disguise missing
durable application authority as solved idempotency.

## Evidence discipline and remaining work

- Every run records its fixture/workload, resource topology, actual raw bytes,
  successful and refused operations, elapsed time and exactness oracle. Retain failures.
- No arbitrary throughput/SLO claim: set numerical load gates before each capacity
  run and keep them unchanged. Compare equal resources and offered load as well as
  added-resource scale-out; measure tokens/cost separately from engine bytes/CPU.
- Freeze unrelated file-plane work, new services, model upgrades, auto-index agents,
  and optional features until they are necessary for one of the three decisions.
- Reuse schema inference, validated semantics, relationship contracts and exactness
  tests. Do not rewrite them merely to make another isolated experiment.
- A passed Gate A probe is not a Gate A completion. Write authority, response-loss
  reconciliation, type coverage and generic compiler enforcement need explicit
  resolutions, not an ever-growing list of unowned caveats.

## Source constraints checked for this experiment

Doris documents statement-scoped committed reads, not repeatable historical reads
across statements. Its load labels have time/count-based retention; they are not
permanent operation identity. These inform the tests, not a claim about the installed
binary: [transactions](https://doris.apache.org/docs/4.x/data-operate/transaction/).
Duplicate-label responses expose an existing job status but do not provide the
original complete row-count receipt: [Stream Load](https://doris.apache.org/docs/4.x/data-operate/import/import-way/stream-load-manual/).
The actual runtime must pass the probes; no engine upgrade is used to obtain a pass.

## Gate A findings and decision (2026-09-25)

Implemented `TestArchitectureGate` in the existing native Go module. In the
[race-enabled probe](../../testdata/measurements/native-architecture-gate-v1-final.log):

- 40/40 atomic updates completed across two related collections and eight tablets.
  Two readers checked 163 statements: 35 exact nonempty results, 44 exact empty
  results, and 84 correct coverage refusals. Joined raw bytes and counts agreed
  with the same committed epoch; same-element array traps did not falsely match.
- Four fixed states checked source/target raw-only records and scope isolation.
  The negative control demonstrated a false zero after a separate successful
  coverage preflight; the single-statement coverage/result query refused it.
- A proxy discarded a successful native write response. The caller did not
  acknowledge success. Retrying the identical content-bound label reported
  `Label Already Exists` / `FINISHED`, without the original row-count receipt.
  The row existed exactly as written. This identifies usable native status, not
  a finished application reconciliation or label-expiration protocol.
- The engine accepted two different payloads for the same identity and revision;
  the second overwrote the first. Sequence ordering is not conflict admission.

**Decision: direct Doris-only writes are a no-go for the required write contract.**
Keep Doris provisionally as the storage/execution candidate: the current-statement
correctness probe supports a path without an application-owned historical table
protocol for each ordinary query. Do not port the API or call Gate A complete.

The next implementation identified by this initial probe was to qualify a **per-record authority and
recovery adapter using existing PostgreSQL control metadata**, not another engine
or a domain-wide publisher. Reuse the admission semantics and tests from
`tests/fileplane/collection_admission.go`, but not its domain generation/lock or
table-pair publication protocol. Acceptance must cover:

1. Two independent writers racing the same key/revision: conflicting bodies
   cannot both be accepted. Stale writes and stale resurrection are rejected.
   Disjoint keys proceed independently; unchanged bodies avoid native rewrites.
2. Content-bound durable intent before submission; process death and lost response
   before/after native visibility; exact recovery without inventing another label,
   treating an unknown outcome as success, or silently dropping an operation.
3. Finite receipt retention and replay after native label expiration, including
   replacement/delete interleavings. State monotonicity must not rely on permanent
   native labels, unbounded payload history or a PostgreSQL mirror of the corpus.

The [follow-up implementation](NATIVE_RECORD_AUTHORITY.md) now exercises these
single-record cases. It uses bounded temporary PostgreSQL payload storage, not a
permanent mirror, and retains one current metadata head/tombstone per identity.
The distinction between finite receipt history and safe tombstone reclamation,
plus PostgreSQL outbox bandwidth, must remain visible in the scale decision.

In parallel conceptually, not as a separate backend success score, the selected
compiler must put typed-coverage checks in its execution boundary. This probe's
SQL is hard-coded and scans the entire selected scope for coverage. It is **not**
a generic, cheap completeness implementation. Whole-document raw-only treatment
of any decimal is also too restrictive for the eventual general product; typed
semantics/fallback support and their availability tests remain Gate A work.

This was a 2,366-byte initial mutation batch, 24 linked pairs, one native backend,
no hosted model calls, and a four-second concurrent phase—not capacity evidence.
The installed runtime identifies itself as `doris-4.1.3-rc02-7126cf65d96`; the
existing pinned image and 4-CPU/6-GiB container profile were unchanged. A supported
stable-build decision is still required before production.

The [full live regression run](../../testdata/measurements/native-architecture-gate-v1-regressions.log)
also passes under the Go race detector, including the original native raw/array/
replacement/delete/stale-delivery tests, 8,192-record join/sum fixture, protocol
unit tests and a second gate run (201 concurrent statements, 40/40 updates).
`go vet ./...` passes in `tests/nativejson`. The
[structured report](../../testdata/measurements/native-architecture-gate-v1.json) retains
the failed and successful probes separately. A green diagnostic suite means its
observations match the oracle, **not** that the missing write contract is implemented.

### Preserved failures and environment changes

The [initial run](../../testdata/measurements/native-architecture-gate-v1-initial.log)
failed before execution because the qualification VM had only about 815 MiB free,
below the metadata-store threshold. Four explicitly identified, rebuildable
file-plane Docker cache layers (about 1.9 GB) were removed; no images, databases,
volumes or saved measurements were deleted. CPU/memory/disk safety limits were
not increased or bypassed. A [second startup attempt](../../testdata/measurements/native-architecture-gate-v1-retry.log)
reached the frontend before a backend was live; the harness now checks both.

The [first executing probe](../../testdata/measurements/native-architecture-gate-v1-ready.log)
passed concurrent query checks but failed its new response-loss harness. The
[diagnostic](../../testdata/measurements/native-architecture-gate-v1-fault-diagnostic.log)
identified forwarded gzip negotiation being decoded as JSON in the proxy. The
test proxy now lets its own transport negotiate/decode compression. Engine
semantics, expected results and receipt acceptance rules were not relaxed.
