> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Profiling scan cost and mixed-load freshness

The `fileplane-profile-load` qualification mode measures the current distributed
candidate. It does not add a service, change a budget, or enable the production
HTTP backend. No model calls are involved.

This document preserves the **pre-fix** measurements. The
[native profiling and autonomous maintenance follow-up](NATIVE_PROFILE_MAINTENANCE.md)
implements file-unit evidence reuse, proof-backed current-query admission,
automatic active-ingestion packing and work-conserving scheduling. The current
load command exercises that implementation and reports native IO separately.

## Experiment

1. Seed 256, 1,024 and 4,096 actual JSON records through the normal collection
   writer. Measure one bounded, full-column raw scan and a complete automatic
   profile on the same unchanged source. Report engine processed rows/bytes,
   CPU/wall time, returned rows, checkpoint payload bytes and readiness latency.
2. On the 256-record domain, apply ordinary single-record replacements without
   maintenance until the existing file admission refuses. Verify that profiling
   refuses before engine submission. This is separate from the controlled run.
3. On the 4,096-record domain, run two 60-second phases: one replacement every
   ten seconds, then one every second. Each changes only an unselected generation
   value on the same record: field names, types, relationships and query matches
   stay unchanged. Measure actual writes, missed scheduled slots, write latency,
   schema readiness, profiler restarts, successful fresh queries and refusals.
4. The background profiler runs concurrently with the writer and a query loop.
   The loop executes an old pinned count, then attempts a fresh catalog-bound
   join returning the original related JSON. It waits 500 ms between cycles;
   this is closed-loop, not a claim of fixed offered query throughput.
   The test uses the existing worker loop with a 25-ms poll interval. The
   standalone `profile-worker` binary currently uses five seconds; this is an
   optimistic scheduling profile, not that binary's default cadence.
5. Stop writes and queries, measure catalog catch-up, and verify all 4,096 live
   records were profiled, the final hot-record revision/body is exact, the count
   remains correct, and reader pins are released.

The fixture has 4,095 generic `objects` plus one `owners` record. Exactly 2,048
objects match the same-element array predicate; the related result is one exact
owner JSON body. These immutable answer oracles validate every successful query.
Historical answers are recorded separately and are **not** current-answer
availability. A pending/incomplete current catalog must refuse a fresh query.

## Maintenance and interpretation

The controlled phases explicitly rebuild the active slice when either raw or
selected-column files reach six. Rebuilds use the existing guarded native rewrite;
they consume engine work and invalidate/requeue profiling normally. Their count
and latency are reported. This is **test-only maintenance**, not a newly shipped
active-ingestion controller. The unassisted phase exposes that missing capacity
behavior rather than concealing it behind fixture rebuilding.

- Scan amplification is the sum of engine-reported profiling input divided by
  the matching full-column scan. It is not measured S3 traffic or physical disk
  IO; caching, compression, pushdown and operator accounting can differ.
- Engine CPU/wall counters are summed across successful pages. End-to-end ready
  time also includes SQL round trips, checkpointing, polling and catalog work.
- Checkpoint bytes are exact serialized payload sizes written at successful page
  boundaries, not retained-state size multiplied by raw record count. Discarded
  checkpoint rows count detected superseded attempts and are a lower bound on
  wasted work, excluding terminal-publication races and failed queries.
- WAL is a **cluster-wide PostgreSQL LSN delta**, including concurrent writes,
  profiling, catalogs, maintenance and background database activity. It is not
  attributed exclusively to profiling.
- Readiness fraction counts successful observations, not an exact time-weighted
  availability SLO. Sampling pauses while the main test thread writes/rebuilds.
  The longest observed unready interval and post-write catch-up are separate.
  `last_write_to_ready_ms` is an upper bound measured at the final readiness
  verification, not the instant the last generation first became ready. It can
  include already-ready time near the end of the load phase.
- Fixed-duration phases report actual work and missed write slots; blocking work
  cannot be represented as having sustained the requested schedule.

The mode passes only when its accounting and correctness oracles pass. A passing
report does **not** certify acceptable freshness or production throughput;
`scale_qualified` remains false. Preserve failed runs and report poor availability
even when every returned answer is correct.

## Reproduce

Build the existing runner in Docker context `colima-json-qualification`, then:

```sh
go run ./cmd/distributed-qualify -mode fileplane-profile-load -disposable \
  -output testdata/measurements/new-profile-load.json
```

Use a fresh filename. The runner retains the existing engine identity/memory
gates. Its observer hooks are private qualification hooks, default to nil and
do not persist document bodies, issue SQL or change scheduling.

## Measured result: profiling/freshness is an architectural bottleneck

The [first completed report](../../testdata/measurements/fileplane-profile-load.json)
passes the measurement and exact-answer checks, **not capacity qualification**.
The largest fixture is only 435,051 raw JSON bytes. These results do not support
production-scale claims, even though existing refusal safeguards prevent an
incomplete catalog from authorizing an answer.

### Unchanged-snapshot scan ladder

| Records | Profile pages, including EOF | Engine processed rows | Row-scan amplification | Engine-byte amplification | Catalog ready |
| --- | --- | --- | --- | --- | --- |
| 256 | 5 | 1,280 | 5× | 13.52× | 441 ms |
| 1,024 | 17 | 17,408 | 17× | 27.72× | 1,502 ms |
| 4,096 | 65 | 264,192 | 64.5× | 77.56× | 7,625 ms |

Each profile covers exactly the expected records with one EOF pass and no
superseded attempts. At 4,096 records, profiling reports 12,195,176 processed
bytes versus 157,231 for the baseline scan. The profile writes 773,947 bytes of
checkpoint payload across pages; the largest single checkpoint is only 15,556
bytes. Bounded memory/checkpoints therefore do **not** imply bounded total work.
The engine reports 448 ms CPU and 814 ms summed wall time for those pages;
round trips, persistence, polling and catalog work also contribute to readiness.

The present keyset queries repeatedly process the admitted slice. In this layout,
work grows with both its record count and its page count. Increasing the page
limit would not fix that access pattern or the invalidation problem below.

### Concurrent replacements and queries

| Measurement, each phase 60 seconds | One replacement / 10 seconds | One replacement / second |
| --- | --- | --- |
| Actual replacements / missed schedule slots | 6 / 0 | 60 / 0 |
| Fresh query successes / refusals | 15 / 81 | 1 / 99 |
| Correct historical pinned queries | 96 | 100 |
| Ready catalog observations | 75 / 542 (13.84%) | 0 / 253 |
| Completed profile EOF passes during load | 6 | 0 |
| Superseded attempts detected | 2 | 71 |
| Discarded checkpoint rows, lower bound | 192 | 22,848 |
| Engine rows processed by profiling | 1,607,680 | 1,466,368 |
| Engine bytes processed by profiling | 70,694,016 | 64,592,353 |
| Checkpoint payload bytes written | 4,683,552 | 4,200,238 |
| Cluster-wide WAL bytes during load | 9,154,696 | 10,368,240 |
| Test-only active-slice rebuilds | 2 | 20 |
| Write latency p50 / p95 | 226 / 272 ms | 187 / 253 ms |
| Catalog drain after stopping writes and queries | 1 ms | 7,932 ms |

The singleton fresh success in the faster phase can occur before the first
replacement; it does not demonstrate continued current-catalog availability.
Every successful query matches its exact oracle. After draining, both phases
cover all 4,096 records, return the expected count of 2,048, retrieve the final
replacement's exact raw body/revision, and release their reader pins.

This is fixed-schema churn of an **unselected value**, not a succession of new
fields. Nevertheless each change invalidates the whole slice generation. At one
write per second, the profiler repeatedly abandons work before EOF, and fresh
query preparation depends on that unfinished catalog. Correct refusal protects
accuracy, but near-zero current-answer availability is not a usable scale result.

The separate unassisted run accepts four replacements, then inventory sees at
least nine files and refuses the physical input budget. Profiling refuses before
submitting an engine query. The maintained phases above are possible only because
the fixture explicitly rebuilds; autonomous active-ingestion maintenance remains
missing.

### Completed rerun after harness fixes

The [corrected final run](../../testdata/measurements/fileplane-profile-load-final-retry.json)
finishes normally and passes all three measurement/correctness groups. It
reproduces exactly the 5× / 17× / 64.5× row-scan and 13.52× / 27.72× / 77.56×
engine-byte amplification ladder. The 4,096-record profile takes 7,365 ms.

- One replacement per ten seconds: six writes, no missed slots, 13 fresh successes
  and 84 refusals, 97 exact historical answers, 65/536 ready observations and six
  EOF passes. Two fixture rebuilds are still required.
- One replacement per second: 60 writes, no missed slots, one fresh success and
  98 refusals, 99 exact historical answers, zero of 253 ready observations and
  zero EOF passes during load. There are 73 superseded attempts and at least
  23,232 discarded checkpoint rows; profiling processes 1,499,136 engine rows.
  Twenty fixture rebuilds are still required. Catalog drain after stopping load
  takes 7,537 ms.

Both phases finish with exact current coverage, raw replacement bytes/revisions
and counts, and the test checks no reader pins remain in its small/large domains.
Together the two completed runs reproduce the bottleneck; they are not a
statistical production benchmark or a passing fresh-availability SLO.

## Required architecture changes, in order

1. **Replace repeated whole-slice page scans with bounded single-pass work.**
   Enumerate immutable file/row-group work units under a pinned snapshot; apply
   applicable deletes and prove complete, disjoint live-record coverage. Persist
   a source-bound cursor and evidence together, with replay-safe recovery. Verify
   engine input grows approximately with the covered input, not input times page
   count. Do not replace this with an unbounded result stream or larger limits.
2. **Make evidence invalidation finer-grained.** Retain unchanged unit evidence,
   rebuild affected units on replacement/delete and remerge bounded ancestors.
   Bind evidence to both data and applicable delete state. Compaction must not
   silently reuse evidence whose coverage identity changed; either verify a
   coverage-preserving mapping or rebuild the affected units. Do not subtract
   values from non-invertible cardinality sketches or extrema.
   Evaluate deriving bounded field/type evidence from JSON already decoded by
   ingestion, with atomic publication/source binding, to avoid rereading new
   content solely for inference. This does not by itself solve removal of old
   evidence: replacements/deletes still require correct unit replacement/merging.
3. **Separate query execution validity from optional catalog enrichment.**
   Design query-local admission around current, complete projection/type,
   relationship and ownership proofs for the exact fields being used. Older
   descriptive metadata may assist planning only with explicit freshness/version
   labels; it must not authorize unsafe casts, joins or stale-range pruning.
   Missing or changed required fields must still infer/validate or refuse.
   This is a planned contract change, not permission to relabel stale catalogs
   as current. It must preserve exact raw results and aggregates.
4. **Ship active-ingestion headroom control.** Reuse guarded rewrite and growth
   primitives in an autonomous, bounded controller with crash recovery and
   backpressure before file/byte admission is exhausted. Qualification must run
   without the fixture's explicit rebuild calls. Private-target migration packing
   alone does not cover this path.
5. **Use work-conserving scheduling and requalify mixed load.** Drain available
   bounded work with fairness/concurrency budgets; reserve idle polling for idle
   workers. The standalone five-second per-step interval is worse than this
   test's 25-ms interval, but scheduler tuning alone cannot fix repeated scans
   and whole-slice restarts. Repeat fixed-rate writes plus queries, crash/replay,
   deletes, schema changes and concurrent maintenance. Report successful fresh
   answers, lag, costs and resource limits—not just historical success/refusals.

These changes preserve the collection/raw-JSON/metadata-guided-query design and
do not require another service or a larger model. Their implementation and
qualification are still required before extending the scale claim. Broad-query
execution, physical growth, schema-width limits and held-out natural-language
accuracy remain separate gates.

## Verification and retained evidence

The [live profiler regression](../../testdata/measurements/fileplane-profile-load-regression.json)
passes all 14 groups, including crash recovery, stale-generation fences, unknown
submission pin retention and late-field discovery beyond 1,024 records. Root
tests/vet and nested file-plane race tests/vet also pass.
The [final-image regression](../../testdata/measurements/fileplane-profile-load-final-regression.json)
repeats all 14 groups successfully after the harness shutdown fix.

The [initial failed probe](../../testdata/measurements/fileplane-profile-load-initial.json)
is retained: the harness incorrectly counted normal worker shutdown cancellation
as a profiling error after the first rung. Shutdown accounting was corrected;
live worker errors are still failures.

The [interrupted repeat](../../testdata/measurements/fileplane-profile-load-repeat.json)
reproduced the baseline scan costs, then exposed a second harness bug at query
shutdown: clearing the shared stop channel could race the query goroutine's
observation of its closure. The runner was terminated for diagnosis, not counted
as a completed load result. The shared channel is now immutable, with a separate
test-goroutine-owned flag recording that results were drained. Storage/engine
containers were not restarted.

The first completed load and profiler-regression runner image:
`sha256:02ff420435521e351f1fa92117a9acee725f697cef8092ff70692d614f7637ea`.
The shutdown-fix runner is
`sha256:cd2a85667441c0c5848b1d09cb71cfde210e766061497e25cb6d19b555f210ca`.
Its [first attempt](../../testdata/measurements/fileplane-profile-load-final.json)
failed immediately while seeding because compilation cache from rebuilding filled
the local Docker VM disk. Removing only the inspected 994.6-MB compilation-cache
entry restored headroom; this is retained as an environment failure, not silently
counted as a passing workload.
The completed load report retains the unrestarted engine lifetime memory peak of
91.706%, below the unchanged 95% gate; that is not a workload-specific peak.
Engine resources and scan/page/memory limits were unchanged. Only inspected
rebuildable compilation cache and unused runner images were removed for disk
headroom; databases, buckets and reports were preserved. No model calls or new
production API behavior were introduced.
