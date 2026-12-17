> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Fixed-data capacity diagnosis and execution changes

Date: 2026-09-10. This follows [the scale/accuracy experiment](SCALE_ACCURACY.md).
It targets query execution cost, not credentials, deployment roles or new services.
All changes remain in the qualification compiler/harness; `/v1` is unchanged.

Fixture retention note: the older initial concurrency fixture
`cardinal_1789078289848303051` was retired to reclaim 2.6 GiB during later
membership qualification. Its `scale-concurrent-initial.json` report remains;
the controlled baseline `cardinal_1789078630316851255` below was preserved.

Outcome: keep the direct compound semi-join and boolean-only array existence.
They improve measured capacity while preserving every tested answer. The selected
compiler still saturates below 50 offered QPS on this VM; no production/50-TB
readiness claim follows.

## Controlled baseline

The retained `cardinal_1789078630316851255` fixture has 1,299,000 source records
after deletion plus 300,000 target records, about 1.506 GB logical raw JSON.
The fixed-size test reads it without modifying records. All nine intervals use
the same four queries and independently computed expected answers: 432,666 parent
matches, 100,000 related target records, 25,000 account-scoped targets, and 649,000
parents matching independent array predicates.

The workload crosses 1/2/4 independent reader engines with 10/25/50 offered queries
per second for ten seconds per interval. Every query reads the fixture revision
and its answer in one transaction. A changed revision or wrong answer fails the
test. Queue capacity is eight. Latency includes queueing; deadlines begin at offer
time. Actual offer duration, drain duration, per-query-type completions and mean
execution time, queue occupancy, snapshot-read time and cgroup CPU deltas are logged.

Readers are warmed before timing, run in one process, and each use two engine
threads and 256 decimal MB managed memory. The container is capped at four CPUs,
2 GiB and 256 PIDs, on the same four-vCPU qualification VM. PostgreSQL/MinIO run
outside that container. This is neither cold-I/O measurement nor multi-host scaling.
The fixed-data sweep deliberately has no concurrent writer; a separate growth
test checks overlap with writes. Queries are executed individually; there is no
answer cache, query coalescing, materialized answer or precomputed result shortcut.

The [baseline report](../../testdata/measurements/scale-capacity-baseline.json) completed
1,559 reads with exact answers. At 50 offered QPS, two readers delivered 22.92
completed QPS and four delivered 24.64; four readers consumed an average 3.83 CPU
cores. Peak cgroup memory was 433,414,144 bytes. Increasing reader count alone
therefore provided little throughput improvement on this machine. Snapshot-read
p95 was roughly 4–6 ms for two readers, compared with roughly 130–140 ms execution
p95. CPU-heavy query work, rather than memory exhaustion or the small revision
read, is the measured bottleneck for this workload.

## Direct compound semi-join

Profiles showed the correlated `EXISTS` form becoming a delimiter join, grouping
300,000 target keys, an inner hash join and another semi hash join. The new typed
compiler emits an explicit semi-join against a source subquery projecting only
approved relationship keys. The engine now generates one hash semi-join and two
scans, without the delimiter scan/grouping/extra join. It still reads all source
files for these broad predicates; this is not a partition-pruning improvement.

Semantics stay unchanged: each target record counts once if any source matches;
multiple target records sharing keys still count separately; every compound key
and both tenant constraints remain enforced. Null keys do not match; empty string
keys can match. The raw comparison route is unchanged. These semantics align with
DuckDB's [documented semi-join behavior](https://duckdb.org/docs/current/sql/query_syntax/from#semi-and-anti-joins),
and are checked by native counterexamples, not assumed from query syntax.

The [direct semi-join report](../../testdata/measurements/scale-capacity-semijoin.json)
passed all 1,765 completed reads and native duplicate-key/tenant/null/array/deletion
regressions. At one reader and 10 offered QPS (balanced, unsaturated workload),
mean broad-join execution fell from 125.0 to 82.7 ms; scoped-join execution fell
from 83.4 to 65.0 ms. Simple counts did not materially improve, as expected.

| Configuration | Baseline completed / offered | Direct semi-join | Baseline p95 total | Direct p95 total |
| --- | ---: | ---: | ---: | ---: |
| 2 readers, 25 QPS | 245 / 250 | 250 / 250 | 424 ms | 86 ms |
| 2 readers, 50 QPS | 239 / 500 | 315 / 500 | 506 ms | 347 ms |
| 4 readers, 50 QPS | 255 / 500 | 322 / 500 | 592 ms | 437 ms |

All completed answers were exact. Rejected requests remain reported separately.
At two readers/50 offered QPS, measured completed throughput rose 22.92 → 30.63 QPS.
This still is not 50 achieved QPS. Under rejection, the accepted query-type mix
varies (recorded in each stage); the balanced unsaturated per-query timings above
are the cleaner evidence for individual-query improvement. One short sweep per
candidate is not a statistical SLO or sustained production-capacity guarantee.

## Boolean-only array existence (selected with the semi-join)

The second change uses `list_contains(list_transform(array, element -> predicate),
true)` for typed existential predicates, rather than building matching structs with
`list_filter` and then counting them. It preserves the conjunction inside one
lambda and keeps independent existential groups separate. Null elements/fields,
empty/null arrays, duplicate elements and compound joins are covered by the native
regression. The raw route remains unchanged. Function semantics are documented in
DuckDB's [list function reference](https://duckdb.org/docs/current/sql/functions/list).

The [boolean-existence report](../../testdata/measurements/scale-capacity-boolean-exists.json)
passed all 1,887 completed reads and the extended native regressions. At two
readers/25 offered QPS, all 250 queries completed, with p95 total latency of 78 ms
(baseline: 245/250 and 424 ms). At two readers/50 offered QPS, completed throughput
was 32.68 QPS (baseline: 22.92); 165/500 requests were still rejected. Four readers
completed 36.44 QPS at the 50-QPS offer, rejecting 125/500. Every completed answer
was exact. Peak cgroup memory was 305,668,096 bytes.

At two readers/10 QPS, the balanced mean execution times were 44.3/76.0/63.7/46.1 ms
for parent count/broad join/scoped join/independent-array count respectively, versus
48.5/126.1/87.7/56.2 ms in the original baseline. This is a measured constant-factor
improvement, not elimination of the full scans. The first one-reader/10-QPS interval
also recorded 150 ms p95 total and a 10.104-second offer duration; its higher latency
remains in the report without attributing it to an unmeasured cause. No run or
unsuccessful offer is discarded.

## Recheck during ingestion and mutation

The [optimized concurrent report](../../testdata/measurements/scale-concurrent-optimized.json)
reruns the original growth/mutation/rate-ramp workload in a fresh namespace, with
two readers. All **1,327 completed answers were exact**, all writes succeeded, and
each interval observed intermediate committed ingestion snapshots. The first also
observed the replacement and deletion states. Ingestion overlaps approximately the
first three seconds of each twenty-second offered-load interval, not its entirety.

| Final records / offered rate | Prior completed / offered | Optimized completed / offered | Prior p95 | Optimized p95 |
| --- | ---: | ---: | ---: | ---: |
| 699,000 / 10 QPS | 200 / 200 | 200 / 200 | 85 ms | 59 ms |
| 999,000 / 25 QPS | 500 / 500 | 500 / 500 | 154 ms | 61 ms |
| 1,599,000 / 50 QPS | 444 / 1,000 | 627 / 1,000 | 596 ms | 386 ms |

The largest stage still rejects 373 requests (37.3%). Its capacity is improved,
not solved. Peak cgroup memory was 1,184,526,336 bytes; each 100,000-record append
sequence took 2.860–3.347 seconds. This is direct harness ingestion, not HTTP write
throughput. The prior report remains `scale-concurrent-rate-ramp.json`.

The [three-domain smoke regression](../../testdata/measurements/scale-smoke-optimized.json)
also passed: 32 typed plus 32 raw observations over the 9,999- and 99,999-primary-
record stages. Native compound-join counterexamples and host race tests/vet for
`tests/architecture` and `cmd/runtime-qualify` passed. No live model rerun is claimed
here; the model contract and prompt did not change. Its previous 22/23 result and
remaining blocked unsupported case remain the last model evidence.

## Reproduce

Start with a completed `scale-concurrent` fixture from the existing local Docker
Compose stack. Supply its exact namespace; the probe rejects missing/malformed
names and incomplete fixture revisions. Reports refuse to overwrite existing files.

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe

SCALE_CAPACITY_BINDING=cardinal_1789078630316851255 \
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-capacity -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-capacity-new.json
```

The host watchdog pins the built image and removes only its own labeled probe
container. Fixture namespaces and all prior reports are retained. Native join
counterexamples create a separate tiny namespace; they do not modify the large
fixture. A `passed` report means exact completed answers, not zero rejections.

## Remaining scale gates

Follow-up: [snapshot-correct selective access paths](SELECTIVE_ACCESS_PATHS.md)
implements an element index and retains separate initial/expanded qualification
reports. Eligible predicates prune to one index file versus 50 parent files on a
new one-million-record fixture. It also measures indexed versus typed load and
storage, and checks mutations, stale coverage and tenant collisions. This different
selective workload does not replace the broad-query saturation evidence above.

[Mixed-read/write measurements](SELECTIVE_MIXED_LOAD.md) extend that fixture with
64-record publication batches. The initial batched path reaches its write target
while the per-record path does not; neither sustains its 50-QPS mixed read offer.
These measurements include file amplification and preserve failed attempts, and
do not substitute for an equal-achieved-write-rate comparison or long-running soak.

The [routing-cost comparison](SELECTIVE_ROUTING.md) supplies the equal-write-rate
experiment: legacy/combined/combined/legacy metadata lookups, each with the same
batched writer. Missing the completed write target invalidates that comparison.
It also removes an extra oracle-only epoch lookup from BOTH routes; comparisons
with the older mixed profile must account for that harness-overhead reduction.

The final parent-filtered comparison completed 5,997/6,000 reads exactly, committed
all 7,680 scheduled changes, and rejected three reads. It passed correctness, not
a strict zero-rejection throughput gate. Updating 64 IDs still required 32 source
files (down from 50), so bounded parent location is the next architectural gate.

Array predicate evaluation and broad source scans remain material work. A system
at 50 TB cannot rely on a constant-factor compiler improvement or copying this VM's
reader count. Next architectural evidence needs selective pruning/materialization
with snapshot-bound coverage, larger arrays and join fan-out, data beyond VM cache,
and sustained production-reader traffic during publication. Any learned physical
layout must preserve raw fidelity, same-element semantics, replacements/deletes,
and fall back or refuse when its coverage is incomplete. General model accuracy
and unseen-schema/result-set tests remain separate gates; this work changes the
physical execution of approved plans, not what the model can safely infer.
