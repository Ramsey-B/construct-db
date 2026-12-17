> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Concurrent ingestion, discovery refresh, and exact queries

Follow-up to [observed range inputs](NATIVE_OBSERVED_RANGE_INPUTS.md). The new
opt-in `TestNativeRelationshipRefreshLoad` tests the whole automatic metadata
pipeline while raw writes and compiled native queries continue. This is a small
local capacity/availability experiment, not production or TB-scale qualification.

## Combined coverage scan investigation (2026-10-08)

The compiler uses a single combined coverage scan in place of one scan and
aggregate per joined collection on non-routed and fixed `routed_v1` layouts.
Fixed routing passed the replicated qualification below. Expandable layouts
retain separate scans until their split/growth lifecycle is qualified too.
The combined shape retains exact tenant/collection
predicates **per side**, full-scope type checks, and same-statement raw/aggregate
execution. A conservative indexed prefilter unions incompatibility markers;
the scoped predicates still decide refusal. Different collections may require
different types for the same JSON path: allowed masks are never merged across
collections. Non-indexed compilation keeps its existing fallback.

The first OR-only rewrite was rejected despite apparently better short-run
timing: its mixed identity/token predicate stopped using the coverage index.
[Retained rejected experiment](../../tests/nativejson/testdata/measurements/native-combined-coverage-pruning.json).
Its initial absolute byte gate also failed on the old shape at 2,048 rows per
side, because the old shape decoded identity columns. The final test therefore
compares each index-enabled scan against its matched index-disabled scan and
compares combined versus separated bytes; it does not assume identity decoding
is zero. No timing improvement from this rejected version is an acceptance result.

The [index-preserving revision](../../tests/nativejson/testdata/measurements/native-combined-coverage-prefilter-final.json)
passes 18 asymmetric-scope exact answers, 12 nonmatching-join coverage refusals,
28 reference-versus-columnar array executions, 16 array coverage refusals, two
raw budget refusals, and 60 reads during 20 replacements. At 256 and 2,048 rows
per side, the combined guard's profile reports zero uncompressed row bytes;
the old guard reports about 15 KB and 125 KB. Disabling the index makes the
combined guard decode about 26 KB and 210 KB. These are **row decoding** counters,
not zero total I/O or a promise of constant cost with data growth.

The matched load controls retain all previous rates, budgets and resources:

- [Separated scans after engine restart, 60 seconds](../../tests/nativejson/testdata/measurements/native-capacity-separated-coverage32-60.json):
  1,920 exact queries and 240 writes eventually finish, but tail query backlog
  peaks at 630 and both write lanes also miss capacity.
- [Separated scans on warmed engine, 60 seconds](../../tests/nativejson/testdata/measurements/native-capacity-separated-coverage32-warm60.json):
  all 1,920 exact queries and 240 writes finish; writes keep up, but peak query
  backlog is 90 (limit 32). Warm-up explains much of the first comparison, so
  the rejected OR-only rewrite's peak of 83 is not evidence of a capacity fix.

`NATIVE_REFRESH_SEPARATE_COVERAGE=1` selects the old indexed scan shape **only in
the test harness**, after normal query-plan validation. Reports label the shape
with `coverage_scan`. `NATIVE_COMBINED_COVERAGE=1` enables the separate native
correctness/pruning gate; `NATIVE_COMBINED_COVERAGE_REPORT` retains its evidence.
The [first five-minute mixed-load run](../../tests/nativejson/testdata/measurements/native-capacity-prefilter-coverage32-300.json)
passes: 9,600 exact queries, 1,200 completed writes, zero rejected writes, final
quarter peak query backlog 23 and boundary backlog 6 (limit 32). Both write
lanes peak at their limit of two; metadata freshness stays inside its existing
budget. Clock integrity and unchanged resource checks pass. Query service p95
is 370 ms, but scheduled-to-result p95 is **4,803 ms** due to the initial backlog;
this is not a whole-window latency-SLO pass. The
[unchanged repeat](../../tests/nativejson/testdata/measurements/native-capacity-prefilter-coverage32-repeat300.json)
also passes: another 9,600 exact queries and 1,200 writes, zero rejected writes,
tail peak backlog 26 and boundary backlog 3. Its service p95 is 341 ms and
scheduled-to-result p95 is 967 ms. Both are completed, clock-valid five-minute
passes at the same four-CPU/6-GiB engine, half-CPU control database, four refresh
workers, eight fixed query lanes and 16 native SQL connections. These sequential
trials are not randomized attribution of the timing gain to the compiler alone;
the index-on/off byte reduction is the direct physical-cost evidence.

An optional `NATIVE_REFRESH_SHARED_QUERY_QUEUE=1` load-generator comparison lets
free workers take the oldest unclaimed arrival instead of stranding work in fixed
round-robin lanes. Worker count, original deadlines, total requests and every
arrival's backlog accounting remain unchanged. `query_dispatch` labels the mode.
The five-minute pass above uses the original fixed lanes, not this alternative.

The [one-minute shared-queue comparison](../../tests/nativejson/testdata/measurements/native-capacity-prefilter-shared-freshness32-60.json)
passes 1,920 exact queries and 240 writes, with peak backlog 13 and scheduled
query p95 342 ms. It also performs **27,520 raw-record freshness checks**: every
returned raw revision must be at least the latest replacement acknowledged before
the query began. Later overlapping replacements are allowed. Earlier runs checked
exact known fixture bytes but did not impose this acknowledgment floor; do not
retroactively credit them with it. The shared queue remains opt-in rather than
changing the baseline dispatcher or its backlog threshold.

Full native-module `go test -race ./...` passes (25.682 s), and `go vet ./...`
passes. The first race run caught the routed compiler's one-scope scan contract;
the optimization was restricted to non-routed layouts instead of weakening that
test or asserting unmeasured partition pruning. No replica or accuracy requirement
was lowered. The follow-up below completes that fixed-routing qualification;
expandable layouts remain on the prior shape.

The same compiler also passes [two actual-model native replays](NATIVE_FIELD_CHOICES.md#native-execution-replay-after-the-binding-repair-2026-10-08):
20/20 supported attempts, 4/4 expected refusals and zero wrong accepted answers
while 529 replacements run. Layout detection on replay startup was repaired so
this evidence uses the indexed native path. This is a separate accuracy-under-
writes test, not model calls at the capacity benchmark's 32 queries/s.
After qualification, the mission engine was stopped with volumes retained.

## Replicated combined-coverage qualification (2026-10-08)

The same indexed optimization now runs on fixed `routed_v1` partitions. It needs
no additional service, index, model call, or per-record metadata. The existing
three-backend Compose fixture retains three replicas and two-replica write quorum.
Sixteen tenant/collection partitions isolate the test scopes; 1,792 incompatible
records in seven foreign scopes must neither affect answers nor broaden scans.

The [race-enabled qualification](../../tests/nativejson/testdata/measurements/native-combined-routed-final.json),
[fixed-replica comparison](../../tests/nativejson/testdata/measurements/native-combined-routed-fixed-replicas.json)
and [repeat](../../tests/nativejson/testdata/measurements/native-combined-routed-repeat.json)
retain the physical plans and index-on/off counters. The latter two explicitly
verify 32 tablets with three distinct replica placements each. Each run checks:

- Combined coverage scans exactly the **two named requested partitions out of
  16**; separate controls scan one named partition each. Partition identities,
  not just counts, are asserted. Selected populations grow from 256 to 2,048
  records per side; all guards must still report zero incompatible scoped rows.
- Index-enabled combined guards decode fewer bytes than their matched index-off
  controls, and no more than separated indexed guards. These are row-decoding
  counters, not total I/O or a latency/capacity promise. Distributed timing is
  variable; lower decoded bytes is not credited as higher throughput.
- 18 asymmetric-scope exact answers, 12 nonmatching-row coverage refusals, 28
  reference-versus-columnar array executions, 16 array coverage refusals and two
  raw-budget refusals. Compound joins retain output-parent deduplication.
- 20 array/scalar replacements with 30 aggregate and 30 raw-record reads. Another
  16 replacements alternate valid and incompatible join-key types on both sides
  while count/sum/raw readers run. All 48 reads started after a write acknowledgment
  must observe the new valid/refused state: stale successes and stale refusals fail.

The [uncontrolled-replica repeat](../../tests/nativejson/testdata/measurements/native-combined-routed-replica-variance-failure.json)
failed the no-increased-decoding gate: 21,329.92 versus 21,258.24 approximate bytes
at 2,048 rows per side. It remains a failed report. Replica selection was random,
so the next comparison pins each of the engine's three replica choices in turn
for both query shapes; the gate is unchanged, not loosened. In that comparison,
all three choices report **22,712.32 bytes for both indexed shapes**, versus about
216 KB with the combined index disabled. This supports the replica-state explanation
for the earlier discrepancy but does not prove its exact compaction cause. It also
means the apparent byte advantage from earlier random-replica runs is not credited.
The replicated result qualifies correctness and pruning, not a demonstrated speedup;
combined guard timings in that comparison were higher than separated timings.
Fixed replica selection is test-only; pooled sessions restore default replica
selection, enabled indexes and disabled profiling before correctness checks.

The [existing routed integration suite](../../tests/nativejson/testdata/measurements/native-routed-combined-final.json)
also passes all 28 query cases plus escaped identities, admission fencing,
reopen/replay, deletion recovery and layout-drift controls. It asserts exactly one
two-partition guard for eligible indexed joins, with single-partition answer/raw
scans. Non-indexed and reference paths retain their previous pruning requirements.
Full native-module race tests and vet pass. These tests make zero model calls;
the preceding live-model evidence remains separate.

Reproduce after starting `tests/nativejson/compose.replicated.yaml` services
`fe be1 be2 be3`, with the existing local control PostgreSQL running:

```sh
cd tests/nativejson
DORIS_SQL_ADDR=127.0.0.1:19430 \
DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_FE_URL=http://127.0.0.1:18430 \
NATIVE_COMBINED_ROUTED=1 \
NATIVE_COMBINED_ROUTED_REPORT=/private/tmp/native-combined-routed.json \
DORIS_ROUTED_LAYOUT=1 \
NATIVE_ROUTED_REPORT=/private/tmp/native-routed-combined.json \
go test -race -count=1 -v -run '^TestNative(CombinedCoverageRouted|RoutedLayoutIntegration)$' .
```

Follow-up completed: [expandable lifecycle and paired load comparison](NATIVE_ONLINE_LOAD.md#completed-paired-comparison-and-decision).
Correctness/pruning pass across all three expansion protocols, but the candidate
has no repeatable throughput benefit and higher post-growth p95 in both runs.
Keep separate guards for `expandable_v1`, `online_expandable_v1` and
`live_expandable_v1`; this experiment is closed. Next measure sustained mixed-load
capacity with additional storage nodes: three backends with replication three validate distributed execution
but put a copy of every tablet on every backend, so this fixture alone cannot
measure storage-capacity growth. The production API deployment is unchanged.

## Longer-repeat outcome (2026-10-08)

The next [five-minute attempt](../../tests/nativejson/testdata/measurements/native-capacity-single-request32-repeat300-awake.json)
does **not** reproduce the earlier three-minute pass. All 1,200 writes finished,
but query backlog was already about 1,200 at the offered-window boundary. The
reported boundary backlog is 1,205 and final-quarter peak is 1,230 (limit 32).
This was visible **before** the clock interruption; do not explain it away as
sleep or present the earlier pass as a repeatably qualified capacity fix.

At 322 monotonic seconds, during drain, the host clock guard detected 35.15 seconds
of suspension and canceled the run. It had returned 9,239 exact queries, with no
rejected writes. Power logs show clamshell sleep at 19:57:04 local, wake at
19:57:42, then `Dark Wake Thermal Emergency` at 19:57:51 lasting 1,007 seconds.
Consequently aggregate latency/resource timings are not uninterrupted comparison
evidence. The pre-sleep backlog still establishes a missed offered-load target.

There were zero shared native SQL-pool waits. A sampled count profile before
suspension spent 58 ms parsing, 229 ms planning (including 74 ms table locking
and 126 ms rewrite), 81 ms scheduling, and 144 ms waiting/fetching. This remains
a planning/execution contention investigation, not justification for raising
pool limits or dropping exact coverage checks. No performance change was made
from this interrupted diagnostic alone. The engine was stopped with volumes
preserved; further sustained local qualification needs an awake, cooled host.
[Retained power-event evidence](../../tests/nativejson/testdata/measurements/native-capacity-single-request32-repeat300-awake-interruption.json).

## Fresh-write and single-request checkpoint (2026-10-08)

Historical three-minute pass; see the longer-repeat failure above for current
capacity status.

The previously failing **32 queries/s plus four replacement writes/s** gate now
passes its three-minute window on the same four-CPU/6-GiB engine, half-CPU/512-MiB
control database, eight query lanes, 16 SQL connections and four refresh workers.
No arrival, accuracy, freshness or backlog budget was relaxed. Automatic metadata
refresh remains running throughout; count, sum and original-JSON results retain
their independent exact oracles.

Two avoidable costs were removed:

- `Authority.Write` reserves a fresh intent's ownership atomically with durable
  admission, reusing the batch path's protocol. A newly owned intent needs neither
  a second claim transaction nor a pre-submission visibility query. Exact native
  visibility **after** submission and token-fenced completion remain mandatory.
  Existing pending/recovered intents still reconcile before loading. A process
  death after reservation waits for the existing lease before takeover; ambiguous
  admission commits cannot enter the new fast path. See [authority protocol](NATIVE_RECORD_AUTHORITY.md).
- The native worker and authority fixture enable the MySQL driver's UTF-8
  parameter interpolation, avoiding prepare/execute/close for each one-shot
  parameterized lookup. Escaping is driver-owned, not custom SQL concatenation;
  the default UTF-8 collation remains unchanged. See [driver contract](https://github.com/go-sql-driver/mysql#interpolateparams).

| Awake run | Exact queries / writes | Final-quarter peak query backlog | Scheduled-to-result query p95 | Verdict |
| --- | ---: | ---: | ---: | --- |
| [24/s baseline](../../tests/nativejson/testdata/measurements/native-capacity-awake-baseline24.json) | 4,320 / 720 | 9 (limit 24) | 6,906 ms | Pass; cold early queue caught up |
| [Old write + prepare control, 32/s](../../tests/nativejson/testdata/measurements/native-capacity-legacy-write32-control.json) | 5,760 / 720 | 53 (limit 32) | 1,988 ms | Fail |
| [Fresh write only, 32/s](../../tests/nativejson/testdata/measurements/native-capacity-fresh-write32.json) | 5,760 / 720 | 40 (limit 32) | 2,725 ms | Fail |
| [Both changes, 32/s](../../tests/nativejson/testdata/measurements/native-capacity-single-request32.json) | 5,760 / 720 | 15 (limit 32) | 571 ms | Pass |

The [five-minute repeat](../../tests/nativejson/testdata/measurements/native-capacity-single-request32-repeat300.json)
was **interrupted, not passed**: at 280 monotonic seconds the clock guard observed
34.35 seconds of wall/monotonic divergence and canceled the run. It had completed
8,893 exact queries and 1,119 writes, with no rejected writes. macOS recorded
`Clamshell Sleep` at 19:30:52 local and wake at 19:31:29; this is not attributed to
the earlier thermal event. Its post-cancellation unfinished-work/backlog metrics
are not a completed five-minute capacity comparison. The passing three-minute
run remains valid; repeatability over the longer window remains unverified.
[Power-log evidence](../../tests/nativejson/testdata/measurements/native-capacity-single-request32-repeat300-interruption.json).

Every run in the table has valid wall/monotonic integrity and zero rejected writes. The
three-minute combined run has query service p95 320 ms and write service p95
475 ms. The fresh path performs 720 visibility reads and zero separate claims,
versus 1,440 visibility reads and 720 claims in the old-path control. These are
ordered local trials, not randomized experiments: the work reduction is directly
measured, but timing differences should not be attributed to one change alone.
The gate limits final-quarter backlog, not whole-window p95; the cold baseline's
large initial queue is explicitly retained, not described as a latency-SLO pass.

The harness retains two **test-only** controls: `NATIVE_REFRESH_LEGACY_WRITE=1`
selects the frozen old single-write path, and `NATIVE_TEST_PREPARE_PARAMETERS=1`
selects prepare/execute/close. Reports record `write_path` and
`native_parameter_mode`; neither switch is a production worker option.

For the combined repeat, use the reproduction command below with
`NATIVE_REFRESH_QUERY_RATE=32`, `NATIVE_REFRESH_QUERY_WORKERS=8`,
`NATIVE_REFRESH_SQL_CONNECTIONS=16`, `NATIVE_REFRESH_PROFILE=1`, and a unique report
path. `NATIVE_REFRESH_SECONDS=300` selects the longer five-minute window. Keep the
host awake without disabling thermal protections. The fixture still has 544
records across four collections; larger populated bytes and independently added
compute are the next scaling experiment, not a conclusion of this fixed-fixture
capacity repair. This historical checkpoint preceded the field/literal repair and
the completed native replays now recorded in [field choices](NATIVE_FIELD_CHOICES.md).

Correctness verification after both changes: `TestNativeFreshWriteProof`,
`TestNativeAuthority` and `TestNativeParameterRoundTrip` pass together on the real
engine (4.38 s). Checks include process death before load and after visibility,
lost responses, stale token/tombstone fencing, admission rollback, and exact
UTF-8/quotes/backslashes/control-character/injection-shaped/integer bindings.
Quoted Unicode tenant/collection/record identities preserve exact raw JSON.
The attempted routed-layout regression stopped during provisioning because this
single-backend fixture cannot meet its two-replica minimum; it is not counted as
a pass or a parameter regression. Multi-node batch/routing gates were not rerun
on this single-backend capacity fixture. No replica requirement was weakened.
Native-module `go test -race ./...` passes (24.12 s), and `go vet ./...` passes.
No hosted model calls, credentials, global pool limits or host thermal settings
were changed by this repair.
The temporary mission engine was stopped after verification, preserving its
volumes and all reports. All seven pre-existing local services remain healthy.

## Profiling and raw-return checkpoint (2026-10-08)

Historical checkpoint; the fresh-write/single-request results above supersede its
capacity status, not its retained correctness and interruption evidence.

Implemented bounded phase attribution and two compiler changes:

- Write admission, claim, stream load, native visibility and acknowledgment are
  measured separately. Count, sum and raw-return queries separate submission/
  engine wait from result reading. Background sketch/discovery time is separate;
  its expected retry/fencing errors are not foreground answer failures.
- Indexed type guards use two set-overlap predicates instead of long OR trees
  of individual token tests. Version, missing-proof and unqualified-row guards
  remain intact, as do mixed v1/v2 compatibility and unusual-mask fallback.
  Doris documents [inverted-index acceleration for array overlap](https://doris.apache.org/docs/4.x/sql-manual/basic-element/sql-data-types/semi-structured/ARRAY/).
- Eligible indexed raw-return plans now match typed columns/array subtrees and
  semi-join the original raw rows **within the same statement**. There is no
  second request that could attach a different revision's JSON to the match.
  Strategies are `native_columnar_records` and `native_array_records`. Missing/
  null predicates, unsupported paths/types and non-indexed catalogs retain the
  reference fallback. This does not add support for new logical query operators.

The real-engine [correctness/pruning regression](../../tests/nativejson/testdata/measurements/native-coverage-records-complete.json)
passes through 16,384 records, including 28 array/reference executions, compound
and reverse raw joins, 30 concurrent raw reads, two raw-result budget refusals,
16 array coverage refusals, mixed proof versions and deletion recovery. Raw
bytes are compared with the reference path; a matching identity cannot return
the deliberately nonmatching replacement payload.

**At this earlier checkpoint, capacity was unresolved.** The
[compact-guard-only three-minute trial](../../tests/nativejson/testdata/measurements/native-capacity-overlap-sustained.json)
completed 5,760 exact queries and 720 writes but failed the original backlog
budgets (436 queries still outstanding at the offered-window boundary). It had
no significant wall/monotonic discrepancy. Sampled engine profiles split time
among parsing, planning, dispatch and execution; this is not evidence of a
single SQL-pool bottleneck. Query submission means were 255/257/287 ms for
count/sum/records; result reading was negligible by comparison.

The subsequent [raw-return sustained trial](../../tests/nativejson/testdata/measurements/native-capacity-columnar-records-sustained.json)
is **environment-interrupted, not valid capacity comparison evidence**. It
returned 5,109 exact queries and completed 699 writes before a query timeout
and cancellation. The engine resource timestamps span 00:03:29–00:22:55 UTC,
while the entire Go test reported only 229 seconds. macOS power logs explicitly
recorded `Dark Wake Thermal Emergency` at 18:06:53 local and sleep lasting 956
seconds until 18:22:48. The engine timeout immediately followed resume. This
does not establish that the compiler change caused the timeout, nor erase the
uninterrupted overload failure above. The earlier
[60-second profiling run](../../tests/nativejson/testdata/measurements/native-capacity-profile-before.json)
also has about 44 seconds of wall/monotonic divergence; the power log confirms
46 seconds of clamshell sleep during it. It must not be used as the timing
baseline for an optimization claim. [Retained interruption evidence](../../tests/nativejson/testdata/measurements/native-capacity-host-interruptions.json).

The harness now observes both clocks every second, cancels on a greater-than-
two-second discrepancy, and records `clock_integrity.valid=false`. A later
clock correction cannot erase the failure. Existing retained reports are not
rewritten to pretend they had this protection. The previous 24-query/s and
32-query/s three-minute reports below have aligned recorded elapsed times;
there is no basis to dismiss all prior overloads as host sleep.

The next step at that checkpoint was to repeat comparisons with an awake, thermally
stable host and this integrity guard. Qualify the existing 24-query/s baseline
first, then the unchanged 32-query/s gate; do not change arrival budgets or
disable thermal safeguards. Keep planner/dispatch and native write stages in
the evidence. Grow populated bytes and independently provisioned execution
capacity after this checkpoint; the separate live-model binding failure also
remains open. The mission engine was stopped after the thermal event; data and
all failed-run evidence are retained.

Post-change verification: native `go test -race ./...` passes (23.64 s), and
`go vet ./...` passes. Clock-integrity tests cover forward/backward jumps and
corrections; compiler tests check routed raw fetches retain full tenant,
collection and routing predicates. Seven pre-existing containers remain healthy.

## Resource-comparison outcome (2026-10-08)

Historical resource sweep, before the fresh-write/single-request repair above.

The repeatable three-minute baseline passes at **24 native queries/second plus
four individual replacement writes/second**: 4,320/4,320 exact queries and
720/720 completed writes, with no rejected work or worker errors. Scheduled-to-
completion query p95/p99 are 176/296 ms; write p95/p99 are 322/461 ms. Final-quarter
indexed-value lag peaks at 11.55 seconds, publication stagnation at 4.15 seconds,
and metadata drains in 7.50 seconds. This uses four engine CPUs, 6 GiB engine RAM,
the existing half-CPU/512-MiB control PostgreSQL, four refresh workers, four query
lanes and eight shared native SQL connections. The fixture has 544 populated
records across four collections; these rates are not whole-product maxima.

At matched 60-second, 24-query/s workloads, increasing engine CPU quota from two
to four reduced query p95 from 560 to 172 ms, with both exactness/freshness gates
passing. But **32 queries/second did not pass sustained mixed-load qualification**.
A one-minute passing configuration failed its three-minute repeat. More request
concurrency and a larger control-DB quota did not fix the combined gate.

| Engine / control CPUs | Queries/s | Read lanes / SQL slots | Window | Query backlog at window end | Result |
| --- | ---: | --- | ---: | ---: | --- |
| 2 / 0.5 | 24 | 4 / 8 | 60 s | 2 | [Pass](../../tests/nativejson/testdata/measurements/native-capacity-cpu2-catalog24-a.json) |
| 4 / 0.5 | 24 | 4 / 8 | 60 s | 0 | [Pass](../../tests/nativejson/testdata/measurements/native-capacity-cpu4-catalog24-a.json) |
| 4 / 0.5 | 24 | 4 / 8 | 180 s | 1 | [Pass](../../tests/nativejson/testdata/measurements/native-capacity-cpu4-catalog24-sustained.json) |
| 2 / 0.5 | 32 | 8 / 16 | 60 s | 360 | [Fail](../../tests/nativejson/testdata/measurements/native-capacity-cpu2-catalog32-pool16.json) |
| 4 / 0.5 | 32 | 8 / 16 | 60 s | 8 | [Short pass only](../../tests/nativejson/testdata/measurements/native-capacity-cpu4-catalog32-pool16.json) |
| 4 / 0.5 | 32 | 8 / 16 | 180 s | 132 | [Fail](../../tests/nativejson/testdata/measurements/native-capacity-cpu4-catalog32-pool16-sustained.json) |
| 4 / 0.5 | 32 | 16 / 32 | 180 s | 61 | [Fail; 89 writes rejected](../../tests/nativejson/testdata/measurements/native-capacity-cpu4-catalog32-lanes16-pool32.json) |
| 4 / 1 | 32 | 8 / 16 | 180 s | 772 | [Fail](../../tests/nativejson/testdata/measurements/native-capacity-cpu4-control1-catalog32.json) |

The two-CPU/16-slot run was CPU-throttled in 674/732 measured periods; the matching
four-CPU run had no quota throttling. However, the sustained four-CPU failure had
zero client SQL-pool waits. The control DB really was capped at half a CPU; raising
it to one CPU reduced tail indexed-value lag from 10.90 to 8.05 seconds, but query
backlog worsened. These services share a four-vCPU VM: changing quotas does not add
physical cores, and redistribution/competition confounds an independent-host
scale-out inference. Neither pool size nor control CPU is established as the sole
remaining bottleneck. Do not treat the short pool-size improvement as a completed fix.

Across the 11 maintained-catalog trials in the
[machine-readable comparison](../../tests/nativejson/testdata/measurements/native-capacity-resource-comparison.json),
34,080 completed database queries matched their exact count/sum/raw-data oracles.
That includes post-window drains from failed capacity tests; it is not a throughput
claim. 4,471 writes completed and 89 offered arrivals were explicitly rejected in
the over-concurrent control. Earlier raw-catalog controls and the oracle-development
failure remain retained but are excluded from those totals.

The separate fixed-model checks scored **19/20 supported answers, 4/4 expected
negative decisions, zero wrong accepted answers**, across 96 model calls and
523 concurrent replacements. One name/version binding disagreement blocked a
supported answer. See [live evidence](NATIVE_FIELD_CHOICES.md#current-live-checkpoint-fixed-model-resource-comparison).
The combined mission gate remains open, even though the lower-load database
baseline is green. No model prompts, answer oracles, freshness budgets or global
application pool/model defaults were relaxed to obtain a pass.

### Implementation gates recorded at that checkpoint

1. Attribute the 32-query/s backlog with query planning/execution profiles and
   admission → stream load → visibility/ack timings. Keep count/sum/raw-return
   costs and background discovery work separate. Stop blind quota/pool sweeps.
2. Fix the demonstrated contended stage; repeat the same three-minute offered
   workload with reads, writes and discovery together. Explicit rejection is safer
   than an unbounded queue, but does not count as meeting offered capacity.
3. Repair the generic field/value binding inconsistency without relaxing the
   independent interpretation guard or discarding the failed live case.
4. Then grow populated bytes/schema diversity with independently provisioned
   execution and control capacity, retaining the same answer oracle. A faster
   fixed-population CPU-quota trial does not close that growth gate.

All engine data and measurement artifacts are retained. The temporary control
CPU change is restored; no other local service or application credential changes
are part of this work.

Final verification: native `go test -race ./...` and `go vet ./...` pass. The
resource-evidence unit test rejects changed/missing container identity, CPU,
memory, start time and Docker context. Compose validates with `DORIS_CPUS=2`.
All seven pre-existing local services remained healthy; the mission engine is
stopped after testing, with its volumes retained.

Reproduce the passing baseline from `tests/nativejson`, after starting the
mission engine and verifying its four-CPU quota and the control DB's half-CPU
quota (use `--env-file /dev/null` for Compose; do not print `.env`):

```sh
NATIVE_REFRESH_LOAD=1 NATIVE_REFRESH_PAIRS=2 NATIVE_REFRESH_ROOTS=2 \
NATIVE_REFRESH_ROWS=256 NATIVE_REFRESH_WORKERS=4 NATIVE_REFRESH_SECONDS=180 \
NATIVE_REFRESH_WRITE_RATE=2 NATIVE_REFRESH_QUERY_RATE=24 \
NATIVE_REFRESH_QUERY_WORKERS=4 NATIVE_REFRESH_SQL_CONNECTIONS=8 \
NATIVE_REFRESH_DOCKER_CONTAINER=json-storage-mission-doris-1 \
NATIVE_REFRESH_CONTROL_CONTAINER=json-storage-distributed-postgres-1 \
NATIVE_REFRESH_REPORT=/private/tmp/native-capacity-baseline-repeat.json \
go test . -run '^TestNativeRelationshipRefreshLoad$' -count=1 -v -timeout=8m
```

Use unique report paths for every trial. Held-out model replay requires the
existing explicit remote-model opt-in and synthetic-fixture verification; keep
its model settings and question suite unchanged across resource comparisons.

## Workload and independent checks

### Resource-comparison harness (2026-10-08)

The extended harness holds populated data, offered rates, worker counts and
memory fixed while changing the engine's actual Docker CPU quota. Optional
read-only snapshots record container identity, start time, CPU/RAM limits and
cgroup CPU/throttling counters before and after the window. A label alone is
not resource evidence. This is vertical engine capacity within one four-vCPU
VM; the control PostgreSQL and Go client are unchanged.

The comparison uses two pairs, 256 source records plus 16 targets per pair,
two populated roots per collection and four refresh workers. Query lanes start
at four; eight/sixteen-lane controls are reported separately. Writes are offered
at two/second/pair; read rate is configurable.
Every last-quarter arrival is checked against one second's backlog budget.
The report includes service and scheduled-to-completion p95/p99, rejected and
unfinished work, exact query results, actual indexed-value lag, and final drain.
The 256-source limit here belongs to the **exact sketch-based freshness oracle**,
not a storage limit. Larger-population hosted accuracy uses the separate replay.

The final harness obtains the automatically maintained field catalog instead
of supplying physical eligibility itself. Count/sum queries choose
`native_array_subtree`; raw record queries retain `raw_json_baseline` with
maintained coverage guards. These are the same compiler strategies available to
the live pipeline. Earlier `cpu2-b`, `cpu4-a`, and `cpu4-rate32-a` reports used the
old hand-built raw-only catalog; retain them as diagnostics, **not** as the
product-path scaling comparison. An earlier `cpu2-a` failure was an oracle bug
parsing three-digit record indices with a two-digit scanning width; fixed before
the completed trials.

Hosted replays keep model, prompts, suite and the larger synthetic dataset fixed
at each allocation. They run separately from the open-loop capacity window and
include their existing concurrent replacement writer. Therefore the capacity
rate is native database queries/second, **not natural-language requests/second**.
Keep model interpretation failures separate from database saturation; an
incorrect accepted answer or a missed supported answer fails the live gate.

### Original workload defaults

Each enrolled pair has 32 source JSON records and 16 target records. Identity
hashes deliberately populate the requested number of roots in each collection.
Scheduled arrivals offer two replacements/second/pair through bounded queues;
the generator does not slow down to match the writer. Payloads change both a join
reference and a per-record pulse value. Four queries/second rotate among exact
counts, integer sums and raw records with same-array-element filters.

The relationship is discovered automatically and explicitly approved with its
synthetic meaning. Query field definitions/plans are fixture-supplied, not model
generated; this does **not** qualify natural-language navigation under load.
The target keys keep the join population stable while references and raw payloads
change. The oracle checks the expected count/sum, exact record IDs, and complete
raw JSON. Changing-population joins, deletion/resurrection and arbitrary-model
interpretation remain separate regression/qualification work.

Freshness sampling reads the actual pulse-value hashes in the field index. The
fixture's 32 distinct values fit an exact sketch; sampled/truncated sketches
fail this oracle. For each record, lag starts at the first acknowledged change
not yet represented by the observed value or a later replacement. Intermediate
replacements may be coalesced. v4 generation watermarks and publication timestamps
are not treated as proof that values are fresh. Publication stagnation is measured
with the test's monotonic clock; earlier diagnostic reports used database wall
timestamps and are not directly comparable for that metric.

The harness reports scheduled/completed/rejected work, service and end-to-end
latencies, dirty roots, field/pair queues, temporary raw retention, actual-value
index lag, publication changes and final drain. Sampling itself adds control-DB
work. Pass criteria are fixed before the run: all offered work completes, no
unexpected worker errors, at least two publication changes per pair during load,
and throughout the final quarter at most one second of offered write/query backlog
and 30 seconds of index lag/publication stagnation. A separate 60-second drain
allowance requires current root vectors, current published observations and no
retained raw cuts; draining afterward cannot repair a failed load-window gate.

## Bottleneck found and repaired

Before this change, an index could finish its field queue and select another root
target in the **same transaction**. Under ongoing updates there was no durable
complete input set for the relationship publisher to observe. More workers improved
index lag but did not reliably fix publication starvation.

The index now seals a completed bounded metadata batch. Its durable
`ObservationBarrier` binds the run, content digest, sequence, and exact root-build
vector. Existing baseline pins retain its inputs; fields/postings are left stable
until enrolled publishers acknowledge that basis. Observation publication writes
two fixed-size receipts atomically with its evidence. A receipt from a different
basis, an uncommitted publication, or the other tenant cannot release the handoff.

Receipt checks use exact keys for at most the existing 16 configured scopes.
Removed enrollment no longer holds the batch. A partner with no baseline roots
does not freeze a populated collection indefinitely. There is no timer-based
assumption that a publisher must have finished, no relaxed completeness check,
and no new service or raw history log. Metadata indexing can be backpressured by
a slow publisher; raw admission and independent range-summary maintenance continue.
A stopped/poisoned enrolled publisher can delay shared-index freshness: this is
an explicit operational tradeoff, not an availability guarantee.
Workers sharing a collection index must use the same enrollment set. Independent
partial enrollment views for the same index are not qualified by this protocol;
disjoint-collection scope sharding and authoritative shared enrollment need their
own growth tests before claiming broader worker-topology support.

Concurrent leaf captures also retry a conflicting free-slot reservation using
fresh transaction snapshots, at most 16 attempts. They reuse the captured native
inputs instead of repeating I/O. The existing 16-slot and 8-MiB-per-cut budgets
remain unchanged; genuinely exhausted capacity still rejects allocation.

Apply the additive receipt-table schema and upgrade metadata workers together.
Old workers do not understand the new durable state. Mixed versions remain
unsupported in the qualification namespace.

## Reproduction

Start the isolated native fixture from `tests/nativejson/README.md`, using the
existing local control PostgreSQL. Run from `tests/nativejson`:

```sh
NATIVE_REFRESH_LOAD=1 NATIVE_REFRESH_PAIRS=4 NATIVE_REFRESH_ROOTS=8 \
NATIVE_REFRESH_WORKERS=2 NATIVE_REFRESH_SECONDS=180 \
NATIVE_REFRESH_REPORT=/private/tmp/native-refresh-load.json \
go test -race . -run '^TestNativeRelationshipRefreshLoad$' -count=1 -v -timeout=8m
```

Defaults: one pair, two roots/collection, one worker, 60 seconds. The comparison
uses one versus four pairs and one versus two workers on the same native
container resources. Workers use independent authority connection pools in one
Go test process; they are not additional machines. No hosted model calls occur.

## Measured larger-layout results

All rows below use four pairs/eight collections, eight populated roots per
collection, eight offered writes/second and four offered queries/second.

| Implementation | Workers | Window | Tail maximum actual-value index lag | Result |
| --- | ---: | ---: | ---: | --- |
| Before handoff | 1 | 60 s | 38.0 s | Failed; one pair never republished |
| Before handoff/retry | 2 | 60 s | 16.4 s | Failed; 51 reservation backpressure errors and publication-age diagnostics |
| With handoff/retry | 1 | 60 s | 34.7 s | Failed the freshness budget |
| With handoff/retry | 2 | 180 s | 13.1 s | Passed |

The three-minute run completed **1,440/1,440 writes and 720/720 exact queries**,
with no rejected arrivals or worker errors. Each pair republished 24–25 times.
Final-quarter publication stagnation peaked at 8.42 s; write backlog peaked at
four requests (half a second of offered writes). At cutoff, value lag was 4.13 s;
the remaining metadata drained to current observations in 1.46 s. Offered-to-
completion p95 was 184.94 ms for writes and 61.98 ms for queries. These are single
finite runs, not confidence intervals, saturation limits, or production SLOs.

The older one-minute diagnostic reports used database wall-clock publication
ages. One contained an anomalous 160-second age; the final harness instead uses
local monotonic change observations. The one-worker failure independently
exceeded the actual-value lag budget, so that failure is not based only on the
wall-clock diagnostic. Failed reports are retained, not replaced by passing runs:

- [Before: one worker](../../tests/nativejson/testdata/measurements/native-refresh-growth-one-worker.json)
- [Before: two workers](../../tests/nativejson/testdata/measurements/native-refresh-growth-two-workers.json)
- [After: one worker](../../tests/nativejson/testdata/measurements/native-refresh-barrier-one-worker.json)
- [After: two workers, three minutes](../../tests/nativejson/testdata/measurements/native-refresh-sustained-two-workers.json)

## Regression checks

The final small-layout rerun (one pair, two roots per collection, one worker,
60 seconds) passed with 120/120 writes, 240/240 exact queries, no rejections,
and a 1.26-second drain. The indexed relationship milestone report passed with
18 exact queries, 12 field-choice exact queries, and successful discovered-output
checks. Both reports explicitly record zero actual model calls:

- [Final small-layout baseline](../../tests/nativejson/testdata/measurements/native-refresh-baseline-final.json)
- [Indexed-query regression](../../tests/nativejson/testdata/measurements/native-refresh-query-regression.json)

Targeted race-enabled checks also passed for discovery-state validation, indexed
discovery, field and pair deltas, pair backpressure, leaf cuts, parent pins,
observed parent pins, and observation handoff binding/receipts. The receipt tests
cover restart, stale receipts, rollback, removed enrollment, empty partners, and
tenant separation. Native-module vet and compilation checks, plus the core
relationship-sketch race tests, passed. These checks protect existing behavior;
they do not expand the load test's scale or model-accuracy claims.

## Remaining qualification

Repeat under larger populations, wider schemas, skew, large payloads, process
failures, disjoint worker scope shards, and actual additional CPU/disk capacity.
Measure root-lock waits and physical scan/WAL/vacuum cost; these runs report
logical queues/retention and latency, not isolated physical-I/O attribution.
Natural-language accuracy and the earlier unexplained live-model wrong answer
remain open. Do not generalize this finite small-data result to 5/50 TB or
1,000-collection answer quality.
