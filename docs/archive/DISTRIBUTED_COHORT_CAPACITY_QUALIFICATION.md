> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Publication cost, bounded growth and array fan-out

Measured 2026-09-16. Follow-up to
[bounded group commit](DISTRIBUTED_GROUP_COMMIT_QUALIFICATION.md). This is still
an isolated Go qualification route, not the production `/v1` implementation or
an LLM accuracy evaluation. No service, dependency or engine resource limit was
added or increased.

**Status at the end of this experiment: the normal-build mixed-load run failed when a worker was
OOM-killed.** Four accepted requests remain fenced/pending in that fixture.
Earlier correctness passes and throughput improvements do not override this
repeated-load reliability failure. No worker was restarted and no uncertain
mutation was replayed to obtain a passing report.

Subsequent work is recorded separately in the
[repeated-load memory qualification](DISTRIBUTED_MEMORY_QUALIFICATION.md), including
diagnostic headroom, a controlled engine rebuild and an automatic memory gate.
The stopped-worker statements below describe this original failure interval.

## Implemented changes

### Exact verification with one scan per side

The original symmetric `EXCEPT ALL` proof references expected and actual inputs
twice. The new variant attaches `+1` to every expected row and `-1` to every
actual row, groups by **all original typed columns**, and sums the absolute
imbalances. Zero means identical multisets, including duplicate counts and nulls.
It does not use a hash, sample, numeric approximation or a count-only comparison.

The old verifier remains in the comparison runner and final independent full-data
oracle. Live equivalence cases include duplicates, missing duplicates, nulls,
substituted values, empty inputs and a one-cent difference above the exact-double
integer range. The new variant also executes the ordered replace/delete,
array-shrink, all-delete, tenant-collision and partial-publication fixtures.

### Larger input work, still byte bounded

The qualification request ceiling increases from 128 to 512 operations and the
group ceiling from 512 to 2,048 operations. These are ceilings, not a promise a
group of that size fits. Request payloads remain capped at 256 KiB, group inputs
at 512 KiB, and the queue at four pending requests / 1 MiB. The four-partition
group cap and no-wait-for-fill behavior remain unchanged. In the 512-record
fixture, the byte limit allows two requests in a group but refuses a third.

Actual input array elements are counted from the raw fixture documents, not
trusted from declared fixture counters. A request that alone exceeds 16,384
elements is refused before acceptance; combining requests cannot exceed that
same input-element budget. Unit tests isolate this limit using compact elements
that fit the byte budget. Missing/null arrays contribute zero; unsupported
fixture projection shapes fail explicitly. This is not a change to the generic
lossless-ingestion product contract.

**Input budgets do not bound old array rows touched by a replacement/delete.**
Output/old-row work, wide typed projections, schema evolution and historical
storage need additional independent admission and maintenance limits. The live
test varies generated arrays from two to 32 elements, not arbitrary nesting.

### Packed raw input experiment

The optional raw compiler feeds one bounded JSON literal through a typed array
of rows instead of generating hundreds of SQL `VALUES` expressions. Each row
contains slice, tenant, opaque ID, original integer revision, opaque JSON body
string and delete flag. Revisions convert directly to BIGINT; bodies are not
parsed and serialized as intermediate JSON. The exact raw verifier still uses
independently generated literal expected rows, not the packed source helper.

This only reduces expression expansion at the raw-input boundary. Exact key
predicates and the array MERGE still exist, and SQL/payload size budgets still
apply. It is not a file ingestion path or proof of constant planning cost.
Live checks include quoted/Unicode IDs, JSON text containing quotes and exact
values above 2^53, and the ordered mutation fixture with the packed writer.

## Measurement safeguards

The first two reports are retained as **instrumented diagnostics**, not clean
throughput comparisons:

- [Initial instrumented run](../../testdata/measurements/distributed-cohort-capacity-initial.json):
  685 SQL checks, 121.318 seconds, race detector enabled.
- [Instrumented repeat](../../testdata/measurements/distributed-cohort-capacity-repeat.json):
  657 SQL checks, 114.282 seconds, race detector enabled.

Fetching detailed unpruned query profiles cost 486–991 ms for several initial
first-group samples. This occurred before activation and altered lag, grouping
and acceptance. Those costs are explicitly recorded as `diagnostics_ms`; do not
simply subtract them and call the resulting throughput a corrected benchmark.

The corrected runner separates one-group `profile_*` cases from load cases.
Normal load cases record already-returned query CPU/rows/bytes/timing statistics
without fetching full profiles. Diagnostic cases capture exact finished-query
planning, stage and physical-input evidence for raw/array writes, both snapshot
attribution queries and both verification queries. Missing or oversized profiles
fail diagnostics rather than becoming zero-cost evidence.

An isolated resource sample after the initial test showed coordinator container
memory at 1.467 GiB of its 1.5-GiB limit and workers at about 1.41 GiB. This is a
single container-memory observation, not a heap measurement or peak/soak result.
It reinforces the need for a steady-state memory gate; short successful tests
are not evidence of comfortable headroom.

## What the initial diagnostics establish

For the first 128-record group in the matched diagnostic cases:

| Proof | Original physical input positions / stages | Single-pass positions / stages |
| --- | ---: | ---: |
| Changed raw rows | 2,308 / 7 | 1,154 / 4 |
| Changed array rows | 2,822 / 7 | 1,411 / 4 |

That is direct evidence of removed scan work. It is **not** a guarantee of a
matching end-to-end throughput improvement. The instrumented repeat's 128-record
throughput did not improve even though its physical verification work stayed
lower. Scheduling, planning, commits, attribution and backpressure still matter.

The first 512-record diagnostic group spent about 300–408 ms planning each of
the four main statements, versus 16–53 ms of reported execution CPU per query.
These CPU counters are not total coordinator CPU and cannot be subtracted from
wall time to identify every wait. They nevertheless justify testing expression
representation and recording planning separately from scan volume.

The instrumented growth tests reached roughly 165–166 input operations/s with
readers at 512 records/request, versus 86–101 at 128, but publication-lag p95
grew to 11.6–12.4 seconds. The heavier-array case dropped to about 50 parent
operations/s. These results exposed tradeoffs; they did not pass capacity.

## Interpretation rules for the corrected comparisons

- `double_scan_128` and `single_scan_128` use the same 48 offered requests,
  128 operations/request, 250-ms global cadence, four producers and two readers.
- The 512-record variants offer 12 requests at one-second intervals: the same
  6,144 total record operations and nominal 512 operations/s, but different
  request granularity. Arrival windows differ slightly (11 versus 11.75 seconds).
- Four request slots can hold more records when requests are larger, even though
  queue byte limits are unchanged. Larger-batch acceptance is therefore not a
  pure commit-amortization comparison. Always include drain time and lag.
- `single_scan_512` versus `packed_512` holds the workload constant and changes
  only the raw input representation. Without-reader measurements are separate.
- `fanout_2` versus `fanout_32` holds parent request size and arrival cadence
  constant, but naturally increases bytes and projected element work.
- Reader queries are closed-loop with the existing 100-ms pause; this is not
  thousands of users or a fixed independent query arrival rate.
- Service p95 describes groups of different sizes. Input operations include
  superseded operations and repeated missing-key deletes. Bytes are encoded
  input bytes, not compressed storage bandwidth. Refusals are not successes.
- Profiles and safety-barrier cases are not included as throughput evidence.
  The runner keeps `scale_qualified: false` independently of correctness success.

## Corrected race-enabled comparisons

The [isolated-profile run](../../testdata/measurements/distributed-cohort-capacity-isolated-profiles.json)
passed 876 SQL checks in 153.632 seconds. Its
[repeat](../../testdata/measurements/distributed-cohort-capacity-isolated-profiles-repeat.json)
passed 929 checks in 143.000 seconds on the same uninterrupted stack. Detailed
profile retrieval was absent from all throughput cases (`diagnostics_ms: 0`).

| Case | First / repeat operations/s | First / repeat lag p95 | Repeat accepted / refused |
| --- | ---: | ---: | ---: |
| Original verification, 128 records | 90.27 / 100.57 | 5.655 / 4.959 s | 13 / 35 |
| Single-pass verification, 128 records | 102.41 / 116.42 | 5.177 / 4.361 s | 13 / 35 |
| Single-pass, 512 records | 180.90 / 207.38 | 10.978 / 9.429 s | 7 / 5 |
| Packed raw input, 512 records | 176.53 / 207.10 | 11.377 / 9.361 s | 7 / 5 |
| 512 records, no readers | 277.42 / 307.00 | 6.679 / 5.949 s | 9 / 3 |
| Two elements, 128 records at 1 request/s | 84.07 / 95.97 | 5.234 / 4.147 s | 11 / 1 |
| 32 elements, same parent cadence | 55.58 / 55.86 | 8.589 / 8.574 s | 7 / 5 |

All accepted work published and every queue drained. Single-pass verification
removed work and improved these paired measurements. Packed input lowered one
raw planning sample from 182.59 to 66.52 ms, but **did not improve end-to-end
throughput in either comparison**. Keep it as a test variant, not the default
capacity recommendation. Larger batches trade higher throughput for worse
freshness; arrays remain a significant capacity dimension.

These runs used Go's race detector. They establish concurrency correctness and
relative diagnostic behavior, not normal-build capacity. The Go driver runs on
the host, outside the engine container caps; its cost must not be mistaken for
an intrinsic Trino limit.

## Remove redundant Go-side validation

The growth tests exposed avoidable driver cost too. `identity()` was invoking
full projection validation/coalescing merely to hash a selection, so repeated
identity checks reparsed every raw array. Identity now only serializes and hashes
the immutable selection. Admission, claim, compilation and activation continue
to validate; any payload/base-vector mutation still changes the hash and fails
the durable selection check. Encoding/work accounting also shares one decode
instead of validating the same JSON and counting its arrays again.

A normal-build host microbenchmark (two samples, 200-ms runs) measured:

| Identity input | Before | After | Allocations before / after |
| --- | ---: | ---: | ---: |
| Two 512-record, two-element requests | 5.69–5.71 ms | 0.66–0.70 ms | ~24,630 / 7–8 |
| Two 128-record, 32-element requests | 8.89–9.26 ms | 0.96–0.97 ms | ~23,340 / 10–11 |

This is an isolated hash-path improvement, not an 8–10x database throughput
claim. Future cohort reports explicitly record `client_race_detector_enabled`.
Use normal-build runs for capacity and separate race-enabled runs for concurrency
checks; changing both instrumentation and code is not a controlled speedup test.

## Normal-build failure: worker OOM, not a capacity pass

The [normal-build report](../../testdata/measurements/distributed-cohort-capacity-normal-build.json)
records `client_race_detector_enabled: false` and overall failure. Completed
earlier cases reached 216.27 operations/s for ordinary 512-record requests,
221.85 for packed input and 366.38 without readers. Those are **partial results
from a failed run**, not a successful capacity qualification or a controlled
comparison with the previous code/race-enabled runs.

During `fanout_2`, worker 1 died. Docker reports `OOMKilled=true`, exit 137 and
zero restarts under its unchanged 1,536-MiB limit. The array MERGE then failed
with `PAGE_TRANSPORT_TIMEOUT`; reader queries were also interrupted. The worker
log ends without a Java heap OOM message. The surviving worker's JVM occupied
1,578,164 KiB RSS, mostly anonymous memory, with 153 threads; cgroup current
memory was about 1.60 billion bytes. Its configured heap maximum is only 768 MiB.
RSS versus heap capacity is not a precise native-memory breakdown and does not
by itself establish a leak, but a heap limit alone clearly did not protect the
whole-process/container budget.

[Captured Docker, procfs and durable-journal evidence](../../testdata/measurements/distributed-cohort-capacity-oom-evidence.json)
records the failure and the surviving worker's near-cap memory. These are
sequential read-only observations, not synchronized peak profiles.

The queue kept its published watermark at 1. Request 2 remains applying, with
its raw snapshot confirmed but its array step still `submitting`; requests 3–5
remain queued. Pending work is four requests / 175,640 bytes. This is fail-closed
publication, **not automatic recovery or successful queue drain**. The runner did
not advance ownership or retry the uncertain mutation. Earlier `fanout_32` and
semantic passes cannot be credited to this incomplete normal-build run.

Worker 1 remains stopped, and surviving engines have not been restarted. Preserve
this fixture and its journal if rebuilding the disposable stack later. Restarting
an engine does not authorize replay or prove an unresolved commit absent.

## Remaining architectural gate

**First priority is now steady-state worker memory and fault recovery.** Before
another throughput claim, capture heap, direct/native buffers, metaspace/code,
threads and cgroup memory over repeated load, with diagnostics outside timed
cases. A controlled restart with native-memory tracking may be needed; it would
start a fresh diagnostic interval, not erase the failed one. Do not guess which
allocation is leaking, merely increase memory until a short run passes, or
treat restarting between every benchmark as stable operation. Qualify a bounded
whole-process memory envelope and repeated failure/recovery at that envelope.

Retain exactness improvements that reduce measured work, but do not equate
larger queues/batches or a better microbenchmark with production readiness.
This path still pays for two analytical commits, two snapshot-attribution queries
and two exact verification queries for every publication group. The next decision
must account for that fixed cost, old-row/array work, planning and metadata growth,
reader interference and required freshness together.

If this SQL-driven write boundary cannot meet one large tenant's target rates,
the next write-plane experiment should stage bounded immutable batches in the
existing bucket and amortize native table publication over them, with exact
source-bound receipts and reader protection. That is a candidate to qualify,
not an assertion that a particular ingestion library or commit protocol already
solves it. Do not reintroduce per-shard UNION growth or unsafe parallel writers.

History-independent recovery for the actual grouped native compiler, retention,
old-reader protection, large manifests, long mixed-load/maintenance tests, generic
inference and end-to-end LLM evaluation remain explicit gates. No 50-TB or
production capacity claim follows from these tiny local fixtures.

## Reproduce

```sh
# Normal-build capacity run; use -race separately for concurrency qualification.
go run ./cmd/distributed-qualify -disposable -mode cohort-capacity \
  -output testdata/measurements/distributed-cohort-capacity-local.json
```

Use the existing isolated Compose stack and an unused report filename. The mode
does not restart services or clean up retained fixtures. Do not run competing
qualifications on this resource-limited stack or replay an unknown write.
The presently stopped worker must be investigated/restored before another run
can pass the two-worker preflight. Full Go tests, vet and targeted race tests
passed after the final source changes; the normal-build live run did not.
