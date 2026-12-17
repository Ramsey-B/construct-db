> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Distributed capacity and model accuracy checkpoint

2026-10-09 UTC. Continue the product's JSON-in / inferred metadata / exact-data-out
path on the real `live_expandable_v1` layout. Do not equate more containers with
usable capacity, or scripted query correctness with live-model accuracy.

## Fixed experiment contract

An isolated `colima-json-scaleout` Docker context uses an 8-CPU, 24-GiB VM with a
fresh 100-GiB disk. The previous VM, its seven services, and retained evidence are
untouched. Image and Compose configuration remain pinned in
`tests/nativejson/compose.replicated.yaml`.

- FE: 2 CPUs, 2-GiB container, 1-GiB JVM heap.
- Each BE: 1 CPU, 4-GiB container, 3-GiB engine memory limit.
- Three replicas and two-replica write quorum; disk safeguards unchanged.
- Control PostgreSQL stays on the original VM. The original node/model arms use
  its existing half-core budget; the later ingestion comparison explicitly grows
  that budget to two CPUs, as recorded below.
- Each measured load arm uses a fresh 544-record, four-collection fixture.
- Fixed offered traffic: 32 queries/s and 4 replacements/s; eight query lanes,
  16 SQL connections, four automatic relationship-refresh workers.
- Exact count, sum, same-element array filtering, joins, and raw-record bytes.
  Raw results must meet an independently recorded acknowledged-before-query
  revision floor. Tail queues and metadata freshness must pass during the offered
  window; draining a queue afterward cannot turn a failure into a pass.
- Record Docker identities/budgets and clock integrity. Profile real scans on the
  fourth BE, not merely addresses in query scheduling output.

## Node-addition evidence

`TestNativeScaleOutPlacement` adds a fresh fourth backend to the existing
three-backend dataset. It refuses retained-node rejoin, insufficient VM memory,
or unsafe disk utilization. The fourth node must have the same per-node resource
budget. No manual tablet movement, decommission, or weakened safety threshold is
used. Existing tablet identities, three distinct healthy replicas, synchronized
versions, and every raw record/revision/deletion bit are checked.

The first run passed in 20.68 seconds. All 544 records retained the same identity
digest; the existing 24 replicas redistributed 6/6/7/5 across four backends.
[Retained node-addition evidence](../../tests/nativejson/testdata/measurements/native-scaleout-placement.json).
Later health/version assertions are also replayed against that retained real
inventory by `TestScaleoutRetainedReplicaEvidence`.

## Fixed-rate results

| Arm | Window | Exact queries | Writes | Query backlog at cutoff | Write backlog at cutoff | Gate |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Three BEs, initial startup | 60 s | 1,920 | 240 | 144 | 18 | Fail |
| Four BEs, same budgets | 60 s | 1,920 | 240 | 1 | 0 | Pass |
| Four BEs, sustained repeat | 300 s | 9,600 | 1,200 | 1 | 0 | Pass |

Counts include drain; the cutoff columns prevent misinterpreting eventual
completion as sustainable capacity. The four-node arm's tail peak was four
queries and one write per pair, within limits of 32 and two respectively. Query
service p95 was 106.256 ms versus 421.630 ms in the initial arm. All four backends
performed useful profiled scans, including 265 rows on the new backend.

These sequential arms do **not** isolate a proportional node-count speedup:
the initial FE was cold and the later FE had more warmup. Do not attribute the
whole difference to BE4. The initial coordinator averaged about 1.76 CPU cores
and was quota-throttled while the BEs averaged about half a core each. Profiles
show substantial parsing/planning/scheduling time. Coordinator capacity and
startup behavior therefore need explicit controls, not more BE-only claims.

[Failed three-node arm](../../tests/nativejson/testdata/measurements/native-scaleout-three-baseline.json),
[passing four-node arm](../../tests/nativejson/testdata/measurements/native-scaleout-four-baseline.json).

The five-minute repeat passed unchanged budgets: query service p95 95.469 ms,
write service p95 246.532 ms, tail query peak eight, tail write peak one per pair,
137,600 exact raw/acknowledgment-floor checks, and 81 automatic relationship
publications per pair. All four BEs scanned useful rows; BE4 accounted for 284
profiled rows. Container identities/budgets stayed fixed and the wall/monotonic
clock check passed. [Sustained report](../../tests/nativejson/testdata/measurements/native-scaleout-four-sustained.json).

## Accuracy and collection-growth gate

The same milestone can now provision the actual routed, three-replica live layout
with `NATIVE_QUALIFICATION_LAYOUT=live`; default local gates remain `bounded`.
Unknown layout names fail. Worker startup rebinds the real native layout.

`NATIVE_RELATIONSHIP_SEED=1` runs `TestNativeRelationshipModelSeed`, using the
normal writes, automatic discovery, evidence-bound approvals and semantic
regressions to create a reusable synthetic fixture. It includes four meaningful
collections, 1,000 populated distractor collections, and six separate-tenant
ambiguity controls. Routed provisioning creates 1,010 physical partitions.
Seed mode explicitly does not claim the full milestone's later mutation/revocation
checks; that existing test remains unchanged in scope.

The first distributed seed attempt reached 1,000 distractors and passed field
discovery/output controls, then failed a stale scripted reverse-query adapter:
it serialized `verbatim_evidence` while asserting membership in a `witness_id`
schema, and its intermediate decode lost the differently named evidence field.
The adapter now uses the original supplied question witness for the current wire
format; it does not alter server validation, live model requests, or expected
result populations. A database-free regression proves the old format fails the
modern schema and the repaired format passes both schema and runtime decode.
The negative population/mode/missing-filter checks still run.
[Retained failed attempt](../../tests/nativejson/testdata/measurements/native-scaleout-model-seed-legacy-adapter-failure.json).

The corrected fresh seed passed in 121.16 seconds: 1,004 populated collections in
the model tenant and 1,010 physical partitions. Scripted discovery stays bounded
at 0/100/1,000 distractors (maximum input 2,834 bytes, falling to 2,366 bytes after
the historical-wide-schema control). Both reverse raw-result checks pass; all
eight wrong-population/mode/omitted-filter controls refuse before execution.
[Passing seed report](../../tests/nativejson/testdata/measurements/native-scaleout-model-seed-final.json).
These are deterministic checks, not live-model answers.

`TestNativeRelationshipModelReplay` verifies fixture bytes before live calls,
grows source populations through ordinary writes, and can replace join references
while the real model answers frozen questions. Its oracle independently checks
full-population results, not the metadata sample. Supported exact answers,
expected refusals, and wrong accepted answers remain separate. Models and prompts
are held fixed; provider credentials remain in the local environment, never in
reports. This follows the independent, repeatable evaluation approach in
[official OpenAI evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices).

Live evaluation resumed after explicit user approval on 2026-10-09. The earlier
permission rejections happened before process launch and made no API calls; they
are not failed model attempts. The retained cluster was restarted with unchanged
budgets, then the local-only fixture verifier passed again before external calls.

Both actual-model arms pass on the four-BE live-expandable layout:

| Source rows per collection | Repetitions | Exact supported attempts | Expected refusals | Wrong accepted / missed | Concurrent replacements | Actual API calls | Max metadata input |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | 1 | 10/10 | 2/2 | 0 / 0 | 329 | 48 | 2,566 B |
| 4,096 | 2 | 20/20 | 4/4 | 0 / 0 | 591 | 96 | 2,566 B |

In total: **30 supported answer attempts and six expected refusals**, not 36
distinct questions, during 920 acknowledged replacements. Every supported answer
passes on its first attempt; the existing recovery policy only reconfirms the
negative decisions. All 144 provider requests return HTTP 200. Both reports
confirm `gpt-5.4-mini-2026-03-17`, identical prompt/suite/recovery hashes, native
layout and resource budgets, and stable container identities during measurement.
Neither prompts nor server query/accuracy rules changed for these runs.

The model's maximum metadata input remains 2,566 bytes across 16× source growth;
this excludes instructions and response schemas. The smaller arm reports 59,949
input / 17,413 output tokens; the two-repetition larger arm reports 119,589 input /
32,665 output tokens. Input usage per question attempt is therefore about 4,996
versus 4,983 tokens, not 16× larger. These are provider usage counts, not a billing
estimate or a guarantee for arbitrary future schemas. No raw corpus is embedded
or transmitted to the provider.

Checks cover native joins, distinct parent populations, exact integer sums,
same-element arrays, empty-result semantics, raw record IDs/bytes and appropriate
refusals. The oracle verifies execution predicates/output mode as well as returned
values, so dropping a filter cannot pass merely by also producing zero rows.

[Approved 256-row live report](../../tests/nativejson/testdata/measurements/native-scaleout-model-256-approved.json),
[approved 4,096-row repeated live report](../../tests/nativejson/testdata/measurements/native-scaleout-model-4096-approved.json).

### Growth cost retained, not hidden

The larger arm adds 7,680 records through ordinary `WriteBatch` calls in batches
of 16, with four autonomous discovery workers running. Writes take **552.140 s**;
automatic relationship evidence catches up in **92.839 s**, within the existing
180-second gate. Both source populations are fully covered before model questions
begin. This serial race-enabled correctness fixture is not maximum ingest capacity,
but the 644.980-second total is real observed cost and must not be described as
cheap/scalable ingestion solely because query accuracy passes.

The small live-write window is 164.632 s; the large repeated window is 295.663 s.
End-to-end question p95 is 19.244 s and 18.674 s respectively, including multiple
model calls. Do not confuse these with native SQL service latency. Total Go test
runtime is 166.84 s for the smaller arm and 942.46 s for growth plus the larger
arm. The concurrent model writer is closed-loop and deliberately preserves result
populations; offered-rate capacity and raw acknowledgment-floor evidence come from
the separate workload above, not this writer.

The reusable fixture is `nativejson_rel_dm01dx1ddgeg`. The rejected first seed is
`nativejson_rel_dm01b9gmgoyw`; keep its failure report, do not count it as passed.
`TestNativeRelationshipFixtureVerify` provides a read-only local preflight using
`NATIVE_RELATIONSHIP_VERIFY_NAMESPACE`; it shares the exact fixture verifier used
before real model replays and performs no writes/provider calls.

Approved live configuration: frozen `relationship-navigation-holdout-v1`, first 256
then 4,096 source rows per collection, four refresh workers, live replacements,
`gpt-5.4-mini`, medium reasoning, 4,096 output tokens, 60-second request timeout,
and the existing one-extra-call-per-question recovery policy. Keep prompts,
questions, results and failed attempts fixed/retained. The 4,096-row arm completed
two repetitions. The retained fixture is now grown; its four queried collections
contain 8,224 live records, alongside the unchanged distractor/ambiguity fixtures.

## Write-path profiling follow-up (2026-10-09)

The original control PostgreSQL container was hard-capped at **0.5 CPU / 512 MiB**,
separate from the four storage nodes. A local-only 512-new-record profile attributes
15.944 of 32.771 write seconds to admission transactions and 8.170 seconds to
completion transactions; native loading takes 2.139 seconds. The bottleneck is
predominantly control work, not uploading JSON to storage.

Implemented without changing record/query semantics:

- Run up to four independent admission/completion transactions inside each batch.
  Every record retains its own revision, lease/token, pending-work and commit
  checks. Batch size remains 16, encoded bytes remain capped at 8 MiB, submission
  limits stay unchanged, and all in-flight transactions join before returning.
  `SetBatchControlWorkers(1..4)` is startup-only; four is the default.
- Group visibility checks by tenant/collection, using one prunable scan per scope
  instead of one per record. Each record still has its own raw-length bound,
  exact-byte/revision/deletion/schema/coverage comparison and duplicate detection.
- Record batch elapsed time separately from overlapping per-record service time.
- Add `NATIVE_RELATIONSHIP_GROWTH_ONLY=1`: no model calls, normal batch writes,
  autonomous discovery, complete raw-record verification and 16 scripted exact
  pipeline checks. Scripted checks are not fresh LLM accuracy evidence.
- Add optional `NATIVE_RELATIONSHIP_GROWTH_LOAD_SECONDS=60`: eight full
  `AskDiscovered` requests/s plus two 16-record replacement batches/s. Original
  deadlines are fixed, backlog is checked at every arrival in the last quarter,
  and each acknowledged payload/revision is independently read back. The writer
  changes raw whitespace, not semantic populations; final restoration uses normal
  writes and is excluded from measured capacity.

The first full optimized run, still on the half-core control database, completes
7,680 writes in **334.363 s**, then discovery catches up in **157.654 s**. Every raw
record and all 16 query cases pass. That is a 39% write-time reduction from the
original 552.140 s, but only a 24% reduction including discovery. The stronger
mixed workload **fails capacity** at that budget: 228 queries and 72 batches are
backlogged at the 60-second cutoff. Deadline failures are retained, not counted as
correct answers or hidden by drain time.

The CPU-capacity comparison increases only control PostgreSQL from 0.5 to two
CPUs, without restarting it or changing its memory/disk or storage-node budgets.
The Compose limit is now configurable as `DISTRIBUTED_PG_CPUS`; the legacy default
remains 0.5 for reproducibility. `DISTRIBUTED_PG_MEMORY` independently defaults to
512 MiB. Native qualification should explicitly supply its control budget, not
assume adding storage nodes grows the write authority too. Resource capture now
supports `NATIVE_REFRESH_CONTROL_CONTEXT` when control and storage use separate
Docker contexts.

At two control CPUs, the same 7,680-record growth takes **172.603 s**, with
**77.131 s** discovery catch-up: 3.20× faster writing and 2.58× faster end-to-end
growth than the original run. All raw records and 16 scripted exact query cases
pass. This comparison includes both code changes and a larger control CPU budget;
do not attribute the entire gain to code or to storage-node expansion.

The first two-CPU mixed run completes all 480 exact queries and 1,920 replacement
records, including 1,920 independent raw/revision checks. Query capacity passes
(tail backlog 5, limit 8; scheduled p95 588 ms). The single serial batch caller
still misses the write gate (tail backlog 4, cutoff 3, limit 2; scheduled p95
1.626 s). The report remains failed. A separate two-stream test retains the
original deadlines, total rates and gates; the streams are collection-affine so
same-key writes never race within this fixture.

The 60-second two-stream replay **passes both original capacity gates**: 480/480
exact metadata-driven queries, 1,920/1,920 acknowledged replacements and independent
raw/revision checks. Query tail backlog peaks at 5 (limit 8), with 3 requests at
cutoff; batch backlog peaks at 2 (limit 2), with zero at cutoff. Scheduled-to-complete
p95 is 793 ms for queries and 731 ms for write batches. No query/write errors occur.
Original raw fixture bytes are restored and all four collections verified again.
This is the already-grown dataset: the replay correctly reports zero growth
writes, so its startup is not another fast-ingestion measurement.

The unchanged **180-second repeat also passes**: 1,440/1,440 exact queries,
5,760/5,760 acknowledged replacements and independent raw/revision checks,
zero workload errors. Query tail backlog peaks at 5 (limit 8), with 4 at cutoff;
batch backlog peaks at 2 (limit 2), with 1 at cutoff. Both have zero second-half
backlog growth. Scheduled-to-complete p95 is **747 ms for queries and 677 ms for
batches**. The same two control CPUs, four storage BEs and FE retain stable
container identities/budgets throughout each measurement; clock integrity passes.
All original fixture raw bytes are restored and verified after the run. Across
the passing 60- and 180-second two-stream windows: **1,920 exact query executions
and 7,680 verified replacements**. These repeat scripted query shapes, not 1,920
different questions or actual model calls. They test real byte/revision churn
with stable semantic populations, not arbitrary field-shape changes under load.

Evidence retained:

- [Serial 512-record stage profile](../../tests/nativejson/testdata/measurements/native-ingest-profile-before-512.json)
- [Optimized half-core full growth](../../tests/nativejson/testdata/measurements/native-ingest-profile-after-4096.json)
- [Half-core mixed-load failure](../../tests/nativejson/testdata/measurements/native-ingest-mixed-after-4096.json)
- [Two-CPU growth and single-writer capacity result](../../tests/nativejson/testdata/measurements/native-ingest-growth-mixed-control2.json)
- [Two-CPU, two-stream mixed-load pass](../../tests/nativejson/testdata/measurements/native-ingest-mixed-control2-writers2.json)
- [Three-minute unchanged mixed-load repeat](../../tests/nativejson/testdata/measurements/native-ingest-mixed-control2-writers2-sustained.json)

The failed mixed fixture `nativejson_rel_dm0dzedehqs0` deliberately retains its
partially completed workload and is **not** a clean model replay fixture. Do not
disable fixture verification or describe it as the untouched original model data.
The fully completed two-CPU fixture `nativejson_rel_dm0eak9cmo54` was restored
through 32 acknowledged replacements of the known whitespace-only payloads, then
all four queried collections were verified before the two-stream replay. This
does not change the failed capacity report. The original live-model fixture
`nativejson_rel_dm01dx1ddgeg` has not been modified by these comparisons.

## Set-based completion protocol (2026-10-09)

The next write-path increment replaces per-record completion transactions with
one bounded transaction for the eligible, exactly visible members of a batch.
Seven set-based SQL statements lock/verify heads and immutable intents, update
current heads, delete token/digest-fenced outbox entries, release grouped lane
capacity, and decrement relationship root/range counters with exact multiplicity.
Sorted head/outbox/lane/root locking is compatible with the single-record path.
The batch remains capped at 16 records / 8 MiB; no queue or native-slot limits grow.

Stale revisions/ownership tokens are refused individually. SQL errors, invalid
shared counters, cancellation and ambiguous commits never acknowledge eligible
members. A completed commit can cover multiple records internally, but the API
does not promise atomic multi-record writes. Durable recovery and caller retry
resolve an unknown outcome. Raw visibility is still proved before completion;
there is no WAL-only or asynchronous-visibility acknowledgment.

The new tests cover four identities sharing a relationship ancestor, multi-scope
accounting, a stolen token beside 15 valid members, cancellation just before commit,
counter-corruption rollback, and overlapping reversed-order batch/single owners.
Process-death tests exercise the real batch path immediately before and after
commit, alongside existing admission/load/visibility fault boundaries.

Measured with the same two control CPUs / 512 MiB and four storage backends:

- An alternating ABBA comparison on identical keys/payload shapes completes
  256 records per arm. Four-worker per-record completion takes 0.800 s total;
  set-based completion takes 0.206 s (**3.89× faster for completion only**).
  Every result is checked; admission/native load/proof/readback are outside the
  timed section. No metadata workers run in this isolated comparison.
- Real growth still uses four autonomous metadata workers and the 1,004-collection
  fixture. All 7,680 new writes complete in **153.042 s**, versus 172.603 s in the
  previous same-resource run: 11.3% less write time, about 50.2 records/s.
  Discovery takes 77.634 s; total growth is 230.676 s. All raw records and 16
  metadata-driven exact query cases pass. This remains too slow for bulk-ingest
  ambitions; the comparison is historical, not a randomized end-to-end trial.
- The following 60-second single-writer mixed test remains a **capacity failure**.
  All 480 queries and 1,920 replacements/raw checks complete correctly, with no
  execution errors. Query tail backlog peaks at 9 (limit 8); batch backlog peaks
  at 4 (limit 2), with 3 batches still outstanding at the cutoff. Scheduled p95 is
  670 ms / 1.498 s respectively. Original raw fixture bytes are restored and
  independently verified. Do not turn correct eventual completion into a pass.
- Across that growth/mixed/restoration run, completion requires 602 transactions
  for 9,632 records. Batch completion elapsed time is 19.429 s; admission remains
  88.426 s. The previous comparable run has 45.580 s completion and 89.176 s
  admission across 600 batches (restoration not included there). Do not compare
  overlapping per-record service-time sums as though they were elapsed time.
- The unchanged **180-second two-writer workload passes** both capacity gates:
  1,440 exact queries and 5,760 acknowledged replacements, each independently
  read back. No execution errors or second-half backlog growth; all original raw
  bytes are restored and verified. Query tail backlog peaks at 8 (limit 8), with
  3 at cutoff; batch tail backlog peaks at 2 (limit 2), with zero at cutoff.
  Scheduled p95 is **633 ms for queries / 563 ms for batches**, compared with
  747 / 677 ms in the prior same-resource three-minute run. This is a retained
  capacity pass, not a large safety margin or a claim about actual-model latency.
  The replay correctly records zero new growth writes. Model calls remain zero.

The initial fixture seed is retained as **failed**: despite passing its query
checks, its background worker reported `write failed ... i/o timeout`. The cause
was not established. A separate strict read-only check verified all source IDs
and exact raw bytes before reusing `nativejson_rel_dm0fs1x8xreg` for growth; the
growth run reports no worker errors. This does not erase the seed failure or
weaken the preflight. The original live-model fixture remains untouched.

Final validation: native batch fault/crash suite passes (24.013 s), five repeated
overlapping-owner runs pass, `go test -race ./...` passes (26.835 s), and
`go vet ./...` passes. The original approved model fixture's full raw/ID verifier
passes separately (0.49 s). No model/provider calls or new dependencies were used.

Evidence:
[failed seed](../../tests/nativejson/testdata/measurements/native-finish-batch-seed.json),
[alternating completion comparison](../../tests/nativejson/testdata/measurements/native-finish-batch-abba.json),
[full growth and retained single-writer capacity failure](../../tests/nativejson/testdata/measurements/native-finish-batch-growth-mixed.json),
[three-minute two-writer pass](../../tests/nativejson/testdata/measurements/native-finish-batch-mixed-writers2-sustained.json).

At this completion-only checkpoint, admission and its schema/field-catalog work
still used per-record transactions. The next implementation was to batch
classification/capacity reservation and merge
metadata once per touched shard, preserving per-record refusal, scope-maintenance
locks, lane byte/entry limits, immutable reservations and relationship generations.
Do not claim completion batching alone is fully amortized bulk ingestion.

## Set-based admission and metadata (2026-10-09)

Active-scope batch admission now reserves accepted records and updates their
metadata in one bounded PostgreSQL transaction. Raw canonicalization is reused
instead of being repeated. Revision/no-op/pending/capacity decisions remain
per-record; capacity-refused new keys do not leave empty heads. No-op results and
owned immutable intents become available only after a confirmed commit.

Heads lock in key order, lanes in numeric order, and metadata/root lock sets in
stable order. Pending intents are read in a fresh statement **after** head locks:
a joined locking read could miss another writer's newly committed outbox when
that writer did not change the existing head. A maintenance-locked scope is
refused without blocking unrelated scopes. Schema merges occur once per touched
shard; field masks/formats are merged in the separately paged catalog without
applying the compact schema's 256-field/64 KiB cap to that catalog. Relationship
root/range generations and pending counts advance by the number of physical
admissions, not just one per batch. Completion/recovery still checks each token.

During live copying, the gate rolls back its read-only transaction and falls back
to the existing per-record path. That preserves dirty-key-before-head lock order
with existing writers and the exact dirty-record tracker. There is no unsafe
copy-phase batching claim. Normal active scopes use the new path by default.
The 16-record / 8 MiB, lane, native-slot and queue limits are unchanged.

Tests cover cancellation on both sides of commit, process death before commit,
shared-lane capacity refusal beside healthy writes, locked-scope isolation,
reversed-order overlapping replacements, and live-copy dirty tracking. A shared
shard with over 320 fields matches the old paged catalog exactly while explicitly
overflowing the compact schema. Existing batch fault/recovery tests run against
the default new path; historical per-record interleaving tests select that path
explicitly rather than silently disabling batching whenever hooks are present.

Qualification fixture creation must not overlap bootstrap DDL with a running
discovery test. An initial seed failed when a concurrently launched fixture test
issued `CREATE INDEX IF NOT EXISTS` while refresh workers held relation locks;
PostgreSQL's deadlock report identifies that DDL/refresh cycle. This failed attempt
is retained; setup and runtime workloads are separated in subsequent runs. The
isolated seed passed. This also leaves a deployment prerequisite: perform control
schema migration before starting workload workers, not on arbitrary hot paths.

The first full growth run with batched admission completes 7,680 new records in
**115.310 s**, versus 153.042 s after completion batching alone (24.7% less write
time, 66.6 records/s). Autonomous discovery takes 87.546 s; total growth is
202.856 s, versus 230.676 s. All original raw bytes and 16 exact metadata-driven
query cases pass, using the same two control CPUs / 512 MiB and four storage BEs.
The subsequent **180-second single-writer run remains a retained capacity failure**:
all 1,440 queries are exact and all 5,760 replacements pass independent raw/revision
checks, with no execution errors or second-half backlog growth. Query backlog
passes (tail peak 8, limit 8), but batch backlog briefly reaches 3 (limit 2), even
though it is zero at cutoff. Scheduled p95 is 488 ms for queries / 622 ms for
batches. Correct eventual completion does not override the unchanged backlog gate.
The synthetic fixture is restored and completely verified after that run.

That run performs 842 batched admission transactions rather than 13,472 per-record
transactions (growth, workload and restoration). Admission transaction time totals
52.509 s; including preparation, batch admission elapsed time is 61.939 s. Native
loading takes 55.912 s and visibility checks 34.687 s. Admission is no longer the
overwhelming stage, but total bulk-ingest throughput remains below the target.

The follow-up also removes the redundant *pre-load* visibility check for fresh
intents reserved in the current confirmed admission. This matches the existing
single-record write protocol. Mixed old/new pending work and recovery retain the
preflight; every uploaded record still requires exact post-load visibility and
token-fenced completion. The growth timings above precede this follow-up and
must not be described as measurements of the final preflight optimization.

Evidence so far:
[DDL-overlap seed failure](../../tests/nativejson/testdata/measurements/native-admit-batch-seed.json),
[isolated seed pass](../../tests/nativejson/testdata/measurements/native-admit-batch-seed-isolated.json),
[growth and retained single-writer capacity failure](../../tests/nativejson/testdata/measurements/native-admit-batch-growth-mixed-single.json).

Two **predeclared unchanged 180-second single-writer repeats** of the final
batching/preflight code produce one pass and one narrow failure. Both return all
1,440 queries exactly and verify all 5,760 acknowledged raw payloads/revisions,
with no execution errors, valid clocks, stable resources, zero second-half backlog
growth, and restored/verified fixtures. Neither replay performs new growth writes.

| Final-code trial | Query p95 | Batch p95 | Query tail peak / limit | Batch tail peak / limit | Capacity |
|---|---:|---:|---:|---:|---|
| [A](../../tests/nativejson/testdata/measurements/native-admit-batch-fresh-single-a.json) | 508 ms | 462 ms | 6 / 8 | 2 / 2 | Pass |
| [B](../../tests/nativejson/testdata/measurements/native-admit-batch-fresh-single-b.json) | 459 ms | 414 ms | 7 / 8 | 3 / 2 | Fail |

Trial B has zero batch backlog at every quarter-window checkpoint and at cutoff,
but the gate checks **every** final-quarter arrival. Its transient peak of three
still fails. Do not weaken the gate, cherry-pick A, or call the single-writer gate
reliably closed. Across the pair: 2,880 exact scripted query executions and 11,520
verified replacements; zero provider calls or newly measured model accuracy.

The remaining issue is transient write-delay headroom, not an observed wrong
answer or persistent backlog growth. Admission, native upload and completion now
all contribute material latency. The harness also serializes caller-side record
preparation and an independent post-ack oracle before the next batch. These two
previously untimed stages now feed existing `record_prepare` and
`oracle_read_after_ack` counters, without moving deadlines, acknowledgments or
oracle work. That diagnostic addition follows the two reports above; zeros in
those historical stage fields are **not** proof that oracle/preparation cost zero.
Use the next trace to locate delay spikes before further tuning. Then qualify
payload-size/offered-rate/concurrent-writer sweeps, including overlapping lane
locks. Do not assume a fixed 16-record batch or a single control database scales
write throughput merely by adding storage nodes.

Final regressions: native batch admission/completion/fault/crash suite passes
(39.588 s), including wide-catalog parity and cursor stability/invalidation;
ten opposite-order concurrent replacement repeats pass (6.034 s).
`go test -race ./...` passes (26.602 s) and `go vet ./...` passes.
The original live-model fixture's strict full raw/ID verifier passes (0.52 s).
No provider calls, dependency additions, public API cutover or schema migration
were part of this implementation. Isolated test containers are stopped afterward
with data volumes retained; existing application services stay running.

## Transient-delay attribution and redundant write work (2026-10-09)

The [instrumented diagnostic](../../tests/nativejson/testdata/measurements/native-delay-diagnostic-single.json)
keeps the original workload and gates: 180 seconds, one writer, two 16-record
batches/s, eight exact scripted queries/s, four autonomous refresh workers, two
control CPUs / 512 MiB, and four one-CPU storage BEs. It checks all 1,440 queries
and 5,760 acknowledged replacements correctly, then restores/verifies the fixture.
Its final-quarter gate passes, but whole-window batch p95 is **878 ms**: a slow
period around seconds 111–122 occurs *before* that gate's final-quarter interval.
This is not evidence that the intermittent delay was fixed.

The bounded numeric trace retains the 32 slowest scheduled-to-verified batches,
with preparation, acknowledgment and oracle timestamps. Caller preparation and
the independent raw-read oracle each average about **16 ms/batch**. Several
consecutive `WriteBatch` calls during the slow period take 400–700 ms, accumulating
roughly one second of queue wait. The oracle's largest measured call is 129 ms;
it is not the dominant explanation. Total admission transactions take 29.223 s,
native loads 29.632 s, completion 13.872 s and repeated intent validation 9.430 s
(362 batches including restoration). Stage totals do not establish which shared
resource caused that individual slow period.

Two bounded changes reduce redundant work without moving acknowledgment or
relaxing any query/raw/revision check:

- Before the catalog upsert, an indexed lookup excludes field evidence whose
  existing mask and formats already cover the incoming evidence. PostgreSQL's
  previous `ON CONFLICT ... DO UPDATE ... WHERE` still locked unchanged rows.
  The conflict check remains as a concurrency fence; new fields, types, formats,
  raw-fallback/gap flags and cursor invalidation keep their existing behavior.
  An [alternating eight-arm execution-plan check](../../tests/nativejson/testdata/measurements/native-catalog-covered-wal.json)
  measures 91 row-lock WAL records / 4,914 bytes for each old unchanged-catalog
  query versus zero for each prefiltered query. Execution times are similar;
  this is reduced write amplification, not a standalone latency speedup claim.
- Fresh batch intents retain their already canonicalized record only within the
  current call, after confirmed admission. Validation still hashes the wire,
  checks the original canonical digest, re-encodes and exactly compares the cached
  record, and checks key/lane/revision binding. Returned slices do not alias the
  cache. It avoids reconstructing the projection/schema from JSON yet again.
  Reclaimed/persisted intents never acquire that cache and retain full validation.
  Exact native post-load proof and token-fenced completion are unchanged.

Tests cover altered cached raw/projection/tags/coverage, altered wire (including a
recomputed wire digest), wrong keys/lanes/revisions, and returned-slice aliasing.
Fresh versus recovery validation agrees on arrays, decimals, oversized integers,
duplicate keys, raw-only documents, Unicode, coverage versions and tombstones.
The native batch/fault/crash suite passes (39.084 s); the final module-wide race
suite passes (34.569 s), including both coverage versions, and `go vet ./...`
passes. The strengthened historical/new field-mask union check also passes.
No dependency, schema migration,
service, native slot, batch bound or connection-pool increase is involved.

Two predeclared, unchanged three-minute post-change trials both pass:

| Trial | Query p95 | Batch p95 | Query tail peak / limit | Batch tail peak / limit | Capacity |
|---|---:|---:|---:|---:|---|
| [A](../../tests/nativejson/testdata/measurements/native-fresh-validation-single-a.json) | 442 ms | 331 ms | 4 / 8 | 1 / 2 | Pass |
| [B](../../tests/nativejson/testdata/measurements/native-fresh-validation-single-b.json) | 478 ms | 362 ms | 8 / 8 | 2 / 2 | Pass |

Each returns all 1,440 exact queries and verifies every one of 5,760 acknowledged
raw payloads/revisions, with no execution errors, valid clocks, stable container
budgets and a restored/fully verified fixture. Batch backlog is zero at cutoff;
query backlog is three at cutoff in each trial and drains correctly. Trial B
reaches both peak limits, so the result does not establish headroom at a higher
offered rate. The final pair totals **2,880 exact scripted queries and 11,520
verified replacements**. Both use the grown fixture without new bulk-growth
writes; the prior 115-second growth measurement is not remeasured here.

For the same 5,792 admitted/restored records, intent-validation service demand
falls from 9.430 s in the diagnostic to **0.710 / 0.690 s**. The older final-code
pair had batch p95 462 / 414 ms and one retained capacity failure; neither that
failure nor the diagnostic's earlier-window stall is removed from the evidence.
These are bounded local regression results, not isolated causal estimates of all
tail-latency changes. The query/compiler/model contract has not changed; these
trials make zero provider calls and do not enlarge the live-model question suite.
The untouched approved model fixture also passes its full raw/ID verifier
(0.59 s). Benchmark containers are stopped with their data volumes retained;
the original application services remain running.

**Next qualification moves to payload/rate/concurrency sweeps, not more identical
single-writer repeats:** use 1 KiB, 64 KiB and 256 KiB raw-payload targets, honoring
the existing encoded-byte cap when choosing batch size; independent collections
plus deliberately overlapping control lanes; then compare added control and
storage resources at fixed offered rates. Preserve the exact read/write oracle,
predeclared trials and failed runs. Measure both fresh ingestion and replacement,
including autonomous metadata catch-up, rather than extrapolating small-record
replacement throughput to bulk ingestion.

## Payload and writer sweep; discovery-size correction (2026-10-09)

The first fixed screen uses 60-second windows at **32 records/s plus eight exact
queries/s**, one or four callers, four refresh workers and unchanged container
budgets. These are normal (non-race) builds; race qualification runs separately.
Do not compare these timings directly with the earlier `-race` capacity trials.
Payloads contain deterministic changing JSON string data, not whitespace/zero
padding. Queried join keys, amounts and array values remain invariant. This
isolates byte volume at a stable field shape; it does not substitute for separate
wide-schema, large-array, or new relationship-discovery recall qualification.
The harness first admits the shape and waits for autonomous discovery, then starts arrivals.
It selects disjoint record IDs and adapts batch size to the unchanged 8 MiB encoded
wire limit: 16 records at 1/64 KiB, eight at 256 KiB. The batch arrival rate changes
to preserve the same record rate. Reports preserve both rates and selected IDs.

| Baseline payload / callers | Query p95 | Batch p95 | Result |
|---|---:|---:|---|
| [1 KiB / 1](../../tests/nativejson/testdata/measurements/native-payload-1k-w1-r32.json) | 295 ms | 326 ms | Pass |
| [1 KiB / 4](../../tests/nativejson/testdata/measurements/native-payload-1k-w4-r32.json) | 207 ms | 196 ms | Pass |
| [64 KiB / 1](../../tests/nativejson/testdata/measurements/native-payload-64k-w1-r32.json) | 258 ms | 672 ms | Pass |
| [64 KiB / 4](../../tests/nativejson/testdata/measurements/native-payload-64k-w4-r32.json) | 231 ms | 400 ms | Pass |
| [256 KiB / 1](../../tests/nativejson/testdata/measurements/native-payload-256k-w1-r32.json) | — | — | Discovery setup fails |
| [256 KiB / 4](../../tests/nativejson/testdata/measurements/native-payload-256k-w4-r32.json) | — | — | Discovery setup fails |

Each passing screen completes 480 exact queries and 1,920 independently verified
replacements. The four passing screens total 1,920 queries / 7,680 replacements.
Both 256 KiB arms store the setup records but fail the three-minute discovery
catch-up deadline **before timed arrivals**. Their failures remain retained. This
is a document-size qualification failure, not a measured ingestion-throughput cap.
All six fixtures are restored through normal writes and fully verified. Failed
arms stay failed after cleanup; cleanup may recover only the run's selected keys
and refuses unrelated pending intents or unrecognized raw bytes.

The cause is explicit: the indexed snapshot path reused a 64 KiB legacy sampling
limit, and its durable temporary raw rows had the same database constraint. The
[bounded correction](NATIVE_RELATIONSHIP_FIELD_PAGES.md) permits indexed records
within the existing 8 MiB aggregate leaf envelope without increasing that envelope
or the 16 active snapshot slots. Per-key native response allowances sum to no more
than 8 MiB; overtaking growth subdivides. Long non-key strings remain unsupported
relationship fields without hiding the document's usable reference fields. A
schema migration updates the per-row temporary-raw check while retaining the
aggregate cap. Typed native projection's existing 1 MiB policy remains unchanged.

Separately, admission transfers exact durable payloads as typed `bytea[]` parameters
instead of serializing them as base64 JSON and reparsing that JSONB while holding
lane locks. Control metadata remains bounded JSON. Per-key identity/digest/token
checks, admission/completion atomicity and persisted recovery bytes are unchanged;
the inserted row count must match all accepted records. This uses the existing
PostgreSQL driver, with no new service or dependency.

New tests cover large raw traversal up to the leaf bound, preservation of small
join-key evidence beside a huge string, rejection of duplicate-key poison,
bounded response allowances, retained 256 KiB/2 MiB records, and subdivision when
two records grow to 5 MiB during capture. Frozen large records resume using only
PostgreSQL after the native connection is closed. Existing field-page/leaf-cut
controls plus new cleanup/binary-transport tests pass (63.624 s); the full native
batch/crash suite passes after binary transfer (38.451 s), and the module-wide
race suite passes (37.498 s). `go vet ./...` passes.

The unchanged-resource 256 KiB reruns now finish discovery setup in **4.6 / 6.5 s**
(one/four writers); neither hits the old size ceiling. Their capacity results
remain failures, not erased by correct eventual answers:

| Post-fix callers | Exact queries | Independently checked writes | Query / batch p95 | Capacity |
|---|---:|---:|---:|---|
| [1](../../tests/nativejson/testdata/measurements/native-payload-fixed-256k-w1-r32.json) | 480 | 1,352 of 1,920 offered | 261 ms / 45.7 s | Growing write queue; drain deadline |
| [4](../../tests/nativejson/testdata/measurements/native-payload-fixed-256k-w4-r32.json) | 480 | 1,920 of 1,920 offered | 865 ms / 1,077 ms | Tail query/batch backlog 11/7 exceeds 8/4 |

The second arm measures four genuinely overlapping write calls, not merely four
configured callers. Its 480 MiB of acknowledged raw data is independently checked;
maximum structured planner input is **2,331 bytes** in both arms. These are scripted
proposal replays through discovery and exact execution, not new live-model trials.
Both fixtures restore and fully verify through normal revisioned writes. Resource
and stage counters remain in the reports. PostgreSQL consumes about 1.7 CPUs on
average in the four-writer arm under its two-CPU quota; admission dominates control
time. A predeclared three-minute three-CPU/two-CPU comparison follows, with identical
payloads, four callers, offered rates, storage budgets and gates. Changing payload
content exercises physical replacement, not fresh-record bulk ingestion.

### Completed three-minute control-resource comparison

The predeclared order is three CPUs, then restored two CPUs. Each arm offers
5,760 replacements (1,440 MiB of raw bytes) and 1,440 exact queries. **Every query
and acknowledged replacement passes its independent oracle in both arms**; all
offered operations finish, including the bounded post-window drain. Both retain
four overlapping callers and 2,331-byte maximum structured planner input.

| Control CPUs | Query p95 | Batch p95 | Tail peak queries / batches | Result |
|---|---:|---:|---:|---|
| [3](../../tests/nativejson/testdata/measurements/native-payload-256k-w4-r32-cpu3-180.json) | 724 ms | 1,730 ms | 8 / 8 | Query gate passes; write gate fails |
| [2](../../tests/nativejson/testdata/measurements/native-payload-256k-w4-r32-cpu2-180.json) | 3,507 ms | 6,380 ms | 35 / 26 | Both capacity gates fail |

The unchanged limits are eight queued queries / four queued batches in the final
quarter. At the window cutoff the three-CPU arm has four batches outstanding;
the two-CPU arm has 23. Control CPU throttling is zero at three CPUs versus 16.36 s
at two; average CPU use is about 1.7 in both. The observed latency improvement
therefore supports provisioning control capacity, but **does not close the write
gate or establish linear resource scaling**. This is one ordered pair, not an
alternating repeated causal estimate; background storage work remains a confounder.

Native backends still have one CPU each. BE1/BE2 accumulate 55.65/31.52 s of
throttling in the three-control-CPU arm and 67.89/38.83 s in the two-CPU arm.
Admission remains the largest measured write stage (201 / 236 aggregate caller
seconds across 728 calls); native load totals 112 / 123 caller seconds. These
overlapping stage totals are not elapsed wall time. The next bounded performance
investigation should separate admission lock/serialization/storage work and native
load delay, then vary the limiting resource at the same offered workload. Merely
adding more control CPU or accepting eventual completion is not sufficient.

All arms restore and fully verify the workload fixture. The separate original
live-model fixture passes read-only exact raw verification afterward (1.806 s).
Final module-wide `go test -race ./...` passes (37.710 s), and `go vet ./...`
passes. The first final race attempt could not bind its loopback HTTP test server
inside the sandbox; the unchanged suite passes with local-network permission.
The temporary control CPU allocation is restored to two; no persistent Compose
resource setting is changed. Fresh-ingestion, hot-lane and higher-rate profiles
are available in the harness but are **not** claimed as executed by this screen.
The isolated native containers/VM are stopped with volumes and reports retained;
all seven original local services remain healthy.

## Large-payload admission fix (2026-10-09)

The follow-up instruments admission sub-stages rather than increasing limits.
The [retained same-budget diagnostic](../../tests/nativejson/testdata/measurements/native-payload-admission-detail-before.json)
completes 1,920 verified 256 KiB replacements and 480 exact queries but fails the
write gate (tail peak 11 batches versus limit four). Of 79.80 aggregate admission
seconds, **45.12 s is durable outbox insertion**, 8.74 s is schema/catalog work,
3.96 s is root/range invalidation and 0.79 s is commit. Remaining time includes
initial locking/classification and other control statements; overlapping caller
seconds are not elapsed workload time.

The [session-private storage comparison](../../tests/nativejson/testdata/measurements/native-outbox-storage-threeway.json)
isolates one contributor without modifying live data. Across alternating policies,
an eight-record ~4.2 MB incompressible canonical batch takes 79–87 ms with pglz,
28–32 ms with compression disabled, or 31–34 ms with LZ4. All three store the same
4,203,672 bytes: the pglz attempts cost CPU without saving space. On the separately
generated compressible input, LZ4 retains 19,064 bytes versus pglz's 50,864 bytes
or 4,196,800 bytes uncompressed; all values read back exactly. These are temporary
tables, not end-to-end throughput or WAL measurements.

Authority bootstrap now idempotently sets **LZ4 only on the temporary outbox wire
column**. The pinned PostgreSQL 16 build already supports it; no service or Go
dependency is added. Existing pending values are not rewritten. Byte digests,
native payloads, intent tokens, admission limits, atomicity, lease/recovery and
acknowledgment checks are unchanged. Alternate control builds must support LZ4.
Apply this migration before workers start, not inside a live capacity experiment.

The migration test retains a pglz pending intent, applies bootstrap, creates an
LZ4 intent, repeats bootstrap and verifies that both physical encodings still
exist and both recover with exact bytes (2.290 s under `-race`). Its first test
attempt had a 30 s fixture lease but a 10 s test recovery deadline; explicitly
setting the test lease to 25 ms corrects that harness mismatch without changing
production leases. Full native batch/crash regressions pass (38.126 s), as does
the module-wide race suite (37.537 s). Integrated three-minute testing follows at
the unchanged two-control-CPU/four-one-CPU-backend resource limits and workload.

The [first integrated LZ4 arm](../../tests/nativejson/testdata/measurements/native-payload-lz4-single-endpoint-a.json)
completes all 5,760 verified replacements/1,440 exact queries with no second-half
write-backlog growth. Query/batch p95 is 779/1,213 ms, and average outbox insertion
falls from the diagnostic's 182 to 86 ms/call. However, tail peaks of nine queries
and eight batches still fail the unchanged 8/4 gate. This failure remains retained.
All records restore and verify. Control throttling falls to 2.37 s over this arm;
native BE1/BE2 still accumulate 45.75/38.13 s. This isolates a useful write fix,
not complete capacity closure.

The replay was using one stream-load coordinator despite four available backends.
It now honors the worker's already-existing `DORIS_LOAD_URLS` administrator
allowlist and records endpoint count/routing turns. The next arm uses the four
explicit local BE endpoints, with no resource/rate/gate change. Routing remains
content-bound and exact-visibility checked; it never trusts redirects or model
addresses. The single-endpoint failure is not retroactively labeled distributed
load routing, and no automatic backend-discovery framework is added.

The [four-endpoint/one-CPU-backend arm](../../tests/nativejson/testdata/measurements/native-payload-lz4-routed-a.json)
confirms 728 routing turns, 5,760 byte-exact replacements and 1,440 exact queries,
but still fails the gate (tail peaks 12 queries / nine batches; p95 3,905/3,308 ms).
Routing alone is not credited as a latency improvement. All four native backends
are CPU-throttled: 56.64, 52.31, 25.71 and 19.58 aggregate seconds respectively.
The next two predeclared three-minute arms change **only BE CPU quota from one to
two per backend**, keeping the four-endpoint route, two control CPUs, FE/memory/VM
budgets, offered rates, refresh workers, exact oracles and gates unchanged.

The [first two-CPU-backend attempt](../../tests/nativejson/testdata/measurements/native-payload-lz4-be2-a.json)
is **clock-invalid**, not a completed capacity comparison: wall and monotonic
elapsed time differ by 27.80 s. The unchanged two-second clock guard cancels
arrivals at about 62 monotonic seconds. Before cancellation, 484 exact queries and
1,928 raw checks complete; canceled operations are not successes. Its scoped
failure cleanup restores and fully verifies all 32 selected records. Retain this
report and run the same pair with macOS `caffeinate -i` scoped to the test process;
do not disable the guard, count the shortened run as a pass, or reinterpret the
unoffered post-cancellation schedule as measured throughput.
The [second attempt](../../tests/nativejson/testdata/measurements/native-payload-lz4-be2-b.json)
also cancels on clock skew (158.65 s), despite idle-sleep prevention. macOS power
logs confirm **Clamshell Sleep** at 12:44:25 and 12:48:16 local time, followed by
lid-open wake at 12:52:12. Process-scoped idle prevention cannot prevent closed-lid
sleep. Both fixtures restore and verify; neither attempt qualifies capacity.
Resume the same two valid trials with the laptop awake and lid open; the clock
guard and load remain unchanged.

The valid two-CPU-backend pair is retained without best-of-repeat selection:
[C](../../tests/nativejson/testdata/measurements/native-payload-lz4-be2-c.json) passes with
query/batch p95 1,322/989 ms and tail peaks 7/4, but
[D](../../tests/nativejson/testdata/measurements/native-payload-lz4-be2-d.json) fails with
p95 1,954/1,702 ms and tail peaks 17/9. Both complete 1,440 exact queries and
5,760 independently checked replacements, with valid clocks and verified restores.
Backend throttling falls below four aggregate seconds in each, so another storage
CPU increase alone is not the next fix. The first pass does not close this gate.

### Constructor-bound inference reuse

The next implementation removes repeated parsing **before admission**, distinct
from the earlier fresh-intent cache after canonical admission. `NewRecord` already
derives projection and schema from validated raw input; canonicalization and schema
bookkeeping were deriving them again. Constructors now retain a private immutable
per-record result. All identity/raw/projection scalar inputs must still match;
changes re-enter full inference. Public projection/tag slices are ignored and
restored from private copies, as full regeneration did previously. Returned schema
maps/slices are independent copies. Coverage is still regenerated by the existing
validator. There is no global cache, permanent metadata corpus, wire-format change,
or caller-controlled cache flag. JSON decoding cannot recreate this private result,
so persisted/reclaimed intents still undergo full raw validation.

Equivalence, poisoned public metadata, raw/identity/revision/deletion mutation,
legacy/field-local numbers and aliasing tests pass. The initial cache test exposed
empty format maps decoding as nil; reconstruction now preserves the profiler's
allocated-empty-map shape as well as encoded semantics. Full module race checks
pass (22.515 s), and native batch/crash plus compression-migration controls pass
(40.650 s). The 256 KiB canonicalization/schema microbenchmark improves from
10.19 to 1.31 ms/op and 12.92 to 1.08 MB allocated/op (20 iterations, normal build).
Those component timings are not an integrated capacity pass. The next complete
trials retain LZ4, four endpoints, two CPUs per BE and two control CPUs, with the
same workload/gates. Reports identify this additional constructor strategy.

The [constructor-reuse integrated trial](../../tests/nativejson/testdata/measurements/native-payload-inference-be2-a.json)
retains all 5,760 verified replacements/1,440 exact queries and reduces measured
canonical work from ~10.4 to 1.38 ms/record, and schema preparation from 4.37 to
0.027 ms/record. Query/batch p95 is 975/917 ms. Tail peaks 14/6 still fail the 8/4
gate; this useful improvement is not declared capacity closure.

### Bounded background snapshot payloads

The indexed discovery worker also persisted large temporary raw values through
JSON/base64 and default compression while sealing a root. Frozen leaf insertion
now uses typed key/boolean/hash/bytea arrays in the same transaction, and the raw
column uses built-in LZ4. The exact old JSON envelope size is calculated from small
serialized headers plus base64 encoded lengths, without allocating a redundant
payload-sized envelope. An equivalence test covers nil/empty/binary/escaped inputs
and the eight-MiB bound. The raw-response, aggregate eight-MiB, encoded sixteen-MiB,
record-count, slot, generation and expiry constraints are unchanged. Inserted row
count must equal the retained records. No native I/O moves under a control lock.

The idempotent compression migration leaves existing frozen rows intact. Tests
retain both old pglz and new LZ4 cuts, rerun bootstrap, close native access, and
resume from PostgreSQL with exact raw-byte accounting. Large/growing-record,
field-page and leaf-cut controls pass under `-race` (36.264 s), including eleven
pages across writes/pending deletion, takeover without native rereads, expiry and
sixteen-slot backpressure. The module race suite passes (22.809 s); `go vet` passes.
Reports include actual leaf compression policy and `metadata_leaf_persist` timing.
The next full trial retains the same two-CPU control/backend profile and all gates.

The [combined-fix trial](../../tests/nativejson/testdata/measurements/native-payload-binary-leaf-be2-a.json)
still misses the strict tail gate (11 queries / five batches versus 8/4), although
all 1,440 queries and 5,760 replacements are exact, with no second-half write
queue growth and p95 1,208/913 ms. All 479 snapshot insertions succeed, persisting
134,392,259 raw bytes in 3.35 aggregate seconds (mean 7.0 ms, max 61.5 ms). It is
retained as a failure, not selected around the earlier one-off pass.

Resource inspection then finds the control container at 535,166,976 of 536,870,912
bytes, with a cumulative 1,003,436 memory-limit hits and nonzero I/O pressure.
A full cache alone does not prove the cause; these counters are cumulative.
Authority heads/outbox/field-entry/leaf tables plus indexes occupy roughly 1.1 GB
across the retained fixtures, while PostgreSQL uses 128 MB shared buffers.
The next fixed trial changes only control memory to **2 GiB**, with two control
CPUs, two CPUs per backend, unchanged shared buffers, and no swap in that arm.
Reports now capture current memory and memory-limit/OOM event counters alongside
CPU counters so the resource hypothesis can be checked, not assumed. No cache,
database or fixture reset is performed to manufacture a favorable comparison.

The [2 GiB/two-control-CPU trial](../../tests/nativejson/testdata/measurements/native-payload-memory2g-a.json)
passes the query gate (peak eight) but still misses the write gate by one batch
(peak five). All 1,440 queries and 5,760 replacements are exact; p95 is 692/735 ms.
Control memory grows from 362,573,824 to 2,131,337,216 bytes and limit-hit counters
increase by 15,506. Post-run memory pressure averages are zero, but CPU `some`
pressure averages 17.30% over 60 s, with nonzero I/O pressure. More memory improves
this observed arm but does not remove all transient delay; filling a page cache
is not itself proof of an architectural leak or of additional memory being needed.
The next two fixed trials change only control CPU quota to three, retaining
2 GiB memory and the same two-CPU backend limits, workload, code and strict gates.

The [first final-profile trial](../../tests/nativejson/testdata/measurements/native-payload-control3-final-a.json)
passes both unchanged gates: 1,440 exact queries / 5,760 verified replacements,
p95 587/693 ms, tail peaks five queries / four batches and one outstanding batch
at cutoff. Its clock is valid and the fixture fully restores.

The [unchanged confirmation](../../tests/nativejson/testdata/measurements/native-payload-control3-final-b.json)
**fails both capacity gates**: query/batch p95 4,725/3,496 ms, final-quarter
peak backlogs 22/6 versus limits 8/4. All 1,440 queries and 5,760 independently
checked writes still finish exactly; the clock is valid and all fixture records
restore and verify. Both trials use three control CPUs / 2 GiB with no container
swap, four two-CPU / 4 GiB BEs, four explicit load endpoints and four autonomous
refresh workers. Neither the workload nor the gates changed. This pair therefore
does **not** qualify that resource profile. Keep the passing and failing reports.

Control CPU throttling is zero in both. Outbox insert caller-time increases from
59.52 to 82.44 aggregate seconds; native load from 90.74 to 119.17 seconds;
control finish from 63.60 to 80.64 seconds. Constructor/schema costs remain nearly
unchanged. This is broad tail contention, not evidence that another inference
rewrite or another control CPU quota increase will fix it.

Post-run read-only inspection finds 737 retained outbox intents with 23,777,112
logical wire bytes / 22,735,643 stored wire bytes, versus 4,881,186,816 allocated
table/index/TOAST bytes (4,875,026,432 in TOAST). The field catalog occupies
2,030,944,256 bytes, including 1,645,658,112 index bytes. These are shared retained
test-fixture totals, not this namespace's live data size. Autovacuum has run;
allocated reusable pages are not necessarily live duplicates or a memory leak.
The observations identify a maintenance/I/O hypothesis, not its causal proof.
No retained fixture was deleted and no `VACUUM FULL`, reindex, reset or truncation
was used to manufacture a favorable result.

**Next bounded investigation:** capture in-window control and native I/O/CPU
pressure, PostgreSQL checkpoint/vacuum deltas and wait samples alongside the
existing operation stages. Identify whether outbox churn, metadata maintenance,
or native compaction aligns with the stalls before changing policy. Any resulting
fix must pass an unchanged pair on the retained, aged fixture, not just a fresh
database. Do not repeat resource increases without attribution, weaken the tail
gate, or remove recovery payload durability. Fresh ingestion and skew remain
separate qualifications; this workload replaces 32 existing keys and does not
exercise arbitrary wide schemas or large arrays.

Final module-wide `go test -race ./...` passes (22.928 s), and `go vet ./...`
passes. The original saved relationship fixture also verifies all IDs/raw bytes
read-only (0.59 s test body, no writes/model calls). These checks validate the
implemented fixes, not the failed capacity requirement. The paired load test
uses scripted proposals through real discovery/query execution; it adds no new
live-model accuracy claim. Maximum structured planning input remains 2,331 bytes.
The final ordered-readback storage-profile check also passes under `-race`
(3.02 s test body). After testing, control CPU/memory return to the observed
pre-experiment two CPUs / 512 MiB; memory-plus-swap is set to the Compose-default
1 GiB equivalent (the original swap limit was not captured). All seven original
services remain healthy. The isolated backends return to one-CPU limits, and
their containers/VM are stopped with all volumes, fixtures and reports retained.

## Reproduction

From `tests/nativejson`, on a fresh explicitly selected Docker context:

```sh
export DORIS_BE_CPUS=1 DORIS_BE_CONTAINER_MEMORY=4g DORIS_BE_MEMORY_LIMIT=3072M
export DORIS_FE_CPUS=2 DORIS_FE_CONTAINER_MEMORY=2g DORIS_FE_HEAP=1024m
export DORIS_REPLICATED_VOLUME_PREFIX=json-storage-native-scaleout-20261009
export NATIVE_REFRESH_DOCKER_CONTEXT=colima-json-scaleout
docker --context "$NATIVE_REFRESH_DOCKER_CONTEXT" compose --env-file /dev/null \
  -f compose.replicated.yaml up -d --wait fe be1 be2 be3
export DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441
export DORIS_FE_URL=http://127.0.0.1:18430 NATIVE_QUALIFICATION_LAYOUT=live
export NATIVE_REFRESH_LOAD=1 NATIVE_REFRESH_PAIRS=2 NATIVE_REFRESH_ROWS=256
export NATIVE_REFRESH_WORKERS=4 NATIVE_REFRESH_SECONDS=60
export NATIVE_REFRESH_WRITE_RATE=2 NATIVE_REFRESH_QUERY_RATE=32
export NATIVE_REFRESH_QUERY_WORKERS=8 NATIVE_REFRESH_SQL_CONNECTIONS=16
export NATIVE_REFRESH_PROFILE=1
export NATIVE_EXPANSION_RESOURCE_CONTAINERS=json-storage-native-replicated-fe-1,json-storage-native-replicated-be1-1,json-storage-native-replicated-be2-1,json-storage-native-replicated-be3-1
NATIVE_REFRESH_REPORT=/private/tmp/scaleout-three.json \
  go test -race . -run '^TestNativeRelationshipRefreshLoad$' -count=1 -timeout=8m -v
```

Read that report's namespace, then pass it as `NATIVE_SCALEOUT_NAMESPACE` to
`TestNativeScaleOutPlacement`, with `NATIVE_SCALEOUT_REPORT` set to a unique file.
Keep all resource variables unchanged. The test starts BE4 itself. Do not rerun
this addition gate against a cluster that already knows BE4.

Append `,json-storage-native-replicated-be4-1` to the resource-container list and
set `NATIVE_REFRESH_REQUIRED_SCAN_HOST=172.31.83.14` for four-node load arms.
Use `NATIVE_REFRESH_SECONDS=300` for the five-minute gate. Always use distinct
report paths and retain failed attempts.

For the fixture setup, set `NATIVE_RELATIONSHIP_SEED=1`,
`NATIVE_RELATIONSHIP_REFRESH_WORKERS=4`, and a unique
`NATIVE_INDEXED_RELATIONSHIP_REPORT`, then run `TestNativeRelationshipModelSeed`.
For an existing fixture, verify with `TestNativeRelationshipFixtureVerify` first.
After external-call approval, set `DORIS_RELATIONSHIP_MODEL=1`,
`NATIVE_RELATIONSHIP_REPLAY_NAMESPACE`, `NATIVE_RELATIONSHIP_SOURCE_ROWS`,
`NATIVE_RELATIONSHIP_SUITE=relationship-navigation-holdout-v1`,
`NATIVE_RELATIONSHIP_LIVE_WRITES=1`, `NATIVE_MODEL_RECOVERY=1`, and a unique
`NATIVE_RELATIONSHIP_REPLAY_REPORT`; run `TestNativeRelationshipModelReplay` with
a 22-minute test timeout. Supply credentials locally; never paste them into reports.

The approved API settings, with `OPENAI_API_KEY` supplied only in the local
environment, are:

```sh
export PLANNER_PROVIDER=openai PLANNER_ALLOW_REMOTE=true
export PLANNER_BASE_URL=https://api.openai.com/v1 PLANNER_MODEL=gpt-5.4-mini
export PLANNER_REASONING_EFFORT=medium PLANNER_MAX_OUTPUT_TOKENS=4096
export PLANNER_REQUEST_TIMEOUT_SECONDS=60 DORIS_FIELD_HINT_CHALLENGE=0
export DORIS_RELATIONSHIP_MODEL=1
export NATIVE_RELATIONSHIP_REPLAY_NAMESPACE=nativejson_rel_dm01dx1ddgeg
export NATIVE_RELATIONSHIP_REFRESH_WORKERS=4
export NATIVE_RELATIONSHIP_SUITE=relationship-navigation-holdout-v1
export NATIVE_RELATIONSHIP_LIVE_WRITES=1 NATIVE_MODEL_RECOVERY=1
NATIVE_RELATIONSHIP_SOURCE_ROWS=4096 NATIVE_RELATIONSHIP_REPEATS=2 \
  NATIVE_RELATIONSHIP_REPLAY_REPORT=/private/tmp/scaleout-live-4096-new.json \
  go test -race . -run '^TestNativeRelationshipModelReplay$' -count=1 -timeout=22m -v
```

The original smaller arm used 256 rows and one repetition. After growing this
fixture, it cannot be replayed as a 256-row fixture; do not truncate its population
or discard growth to manufacture a smaller comparison.

## Architecture implications

Storage/scan capacity and coordinator query capacity are separate scaling axes.
Doris supports Observer FEs for increased query concurrency, so a saturated FE
is not by itself a reason to replace the storage engine. This deployment has only
one FE; additional-FE routing, visibility guarantees and failure behavior still
need qualification through the same Go query path. Prefer a small client-side
connection-routing boundary over adding another permanent service solely for
this test. [Doris 4.x architecture](https://doris.apache.org/docs/4.x/features-architecture/system-architecture/),
[FE/BE expansion](https://doris.apache.org/docs/4.x/admin-manual/cluster-management/elastic-expansion/).

No production API migration, compiler-policy relaxation, new data engine, or
model/prompt change is part of this checkpoint. The fixed-rate fixture tests
concurrency; the model fixture tests metadata navigation with collection/row
growth. Neither should be presented as the other workload.

The planned live-model comparison is complete, and fixed offered traffic now runs
on the larger populated layout. Both the per-record control path and its CPU
budget mattered; storage nodes alone cannot fix a constrained control database.
The original half-core run and the two-core single-writer capacity miss remain
part of the result, alongside the passing two-stream run. Further ingestion gains
should target the measured per-record control round trips and metadata publication
costs, retaining raw acknowledgments, revision fences and exact-query checks.
Repeat cold/warm node-capacity controls before claiming node-count speedup. Do not
reopen the closed combined-guard experiment or alter prompts to hide throughput
failures.

The preceding implementation checkpoint passed `go test -race ./...` in 25.939
seconds and `go vet ./...`. The preceding approved live checkpoint changed no Go code;
both model integration runs passed with the race detector. After growth and all
920 replacements, the read-only 4,096-row fixture verifier passed again in 0.51
seconds, checking every current ID and raw JSON payload in the four queried
collections against deterministic generators (zero model calls or writes).
Final ingestion-change verification passes `go test -race ./...` in 26.510 s and
`go vet ./...`; the original live-model fixture verifier passes again in 0.51 s.
The final native batch fault suite passes in 17.922 s and covers bounded concurrency, concurrent
cancellation/recovery, independent scopes, stale owners, suffix corruption,
false/lost receipts, partial publication and process death during admission,
submission, visibility and completion. No new engine, service, dependency or
external model call was introduced by this work.

The isolated scale-out containers are stopped with their
volumes retained; the original seven services remain running. Resume the
`json-scaleout` VM and start this Compose stack **with `--profile growth` and
the recorded resource/volume variables**, including BE4, before verifying and
replaying the retained fixture. Never recreate it with a different volume prefix
and describe that as resuming the saved dataset.
The existing local control PostgreSQL container is left at **two CPUs / 512 MiB**.
Its data and process were retained, not recreated. Supply `DISTRIBUTED_PG_CPUS=2`
when recreating that service with Compose; the runtime resize does not modify
Compose's legacy half-core default. Use `nativejson_rel_dm0eak9cmo54` for the
clean, restored ingestion fixture, or the untouched original
`nativejson_rel_dm01dx1ddgeg` for the approved model fixture.
