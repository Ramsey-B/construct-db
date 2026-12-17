> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Compact coverage: write and storage qualification

2026-09-27. Local native-adapter experiment, **not production or migration approval**.
No new product, service, model call, raw-record migration or public API cutover.
Subsequent [memory/compaction work](NATIVE_MEMORY_STABILITY.md) preserves these
results, diagnoses cache retention, and corrects a manual/background merge race
in the storage harness. Read that status before treating isolated passes below
as sustained workload qualification.

## Change and correctness

`coverage_v2` records the types actually present at each path, with the full SHA-256
path encoded more compactly. This removes repeated incompatibility markers without
sampling, dropping paths or reducing hash precision. Query predicates search for
incompatible observed bits and support frozen v1 and new v2 records together.
Both versions remain part of the atomic record/revision publication and the same
query statement as the answer. Old raw-identity no-ops still do not backfill proof.

The unit oracle exhausts 128 actual masks against all five supported expectations
for both protocols. Additional tests cover full-hash roundtrip, malformed tags,
unknown type bits, oversized proof refusal and persisted-intent tampering/replay.
[Live v6 query evidence](../../tests/nativejson/testdata/measurements/native-coverage-index-v6-compact.json)
passes the existing read-cost, exact-answer, array, compound-join, delete, concurrent
replacement and old/no-proof recovery controls, plus mixed-v1/v2 recovery/mutation.
No wrong accepted answer was observed; this is not a new hosted-model accuracy score.

## Matched write/storage experiment

Code: coverage_storage_test.go (retired source).
[Initial report](../../tests/nativejson/testdata/measurements/native-coverage-storage-v1-initial.json).
[Post-restart Compose repeat](../../tests/nativejson/testdata/measurements/native-coverage-storage-v1-compose-restart.json)
also passes all nine layout/phase measurements and reproduces the same active
data/index byte counts. Its qualification process is capped at 0.5 CPU/384 MiB;
do not compare its encoding times directly to the host Go process. Its initial
native load waits total 1.101 s (none), 1.634 s (v1), 1.236 s (v2). Both successful
runs are small matched experiments, not sustained ingestion throughput estimates.

Three isolated layouts: existing row tags without a coverage column/index, v1
coverage plus its index, and v2 coverage plus its index. Each holds the same 4,096
records, eight tablets, one replica and Zstandard compression. Each record includes
arrays, nulls, a fractional unrelated field, a varied deterministic payload, and
32 cohort-specific fields across 16 cohorts (512 distinct field names plus common
fields). Writes rotate layout order each 256-record batch. Phases insert all records,
replace every record, then tombstone one quarter. Exact count/sum answers are checked
before and after each compaction in every layout: 18 oracle executions per run.

Automatic compaction is disabled only on these fresh fixture tables while measuring
and restored afterward. The test explicitly compacts their resolved tablet IDs,
checks completion and consolidated row/segment counts, and records backend rowset
data/index byte counters. This uses the engine's
[local compaction API](https://doris.apache.org/docs/4.x/admin-manual/open-api/be-http/compaction-run/).
It does **not** measure sustained background-compaction throughput or CPU/I/O cost.

Initial insert results (decimal MB):

| Metric | No coverage index | v1 | v2 |
| --- | ---: | ---: | ---: |
| Serialized marker JSON | 0 | 47.694 MB | 8.303 MB |
| Complete native load payload | 24.553 MB | 72.296 MB | 32.905 MB |
| Active compressed data after compaction | 6.877 MB | 7.497 MB | 7.144 MB |
| Active index after compaction | 0 | 1.045 MB | 0.379 MB |
| Active data + index after compaction | 6.877 MB | 8.542 MB | 7.523 MB |
| Sum of 16 native load waits | 1.117 s | 1.962 s | 1.289 s |

v2 reduces marker serialization by **82.6%**, complete write payload by **54.5%**,
and settled index bytes by **63.7%** relative to v1. Settled total overhead relative
to the no-index baseline falls from **24.2% to 9.4%**. These percentages belong to
this fixture, not a 50-TB cost forecast. Raw JSON in the initial population totals
5.900 MB; native payloads also include typed projection, type tags and row metadata.

Replacement compaction returns to approximately the initial settled size
(v2 7.528 MB); it does not retain two current copies. After deleting one quarter,
v2 settles to 6.699 MB and returns exactly 3,072 live records. There are still 4,096
physical current rows because the explicit delete mechanism retains tombstones.
These observations do not qualify indefinite tombstone retention or vacuum policy.

Full-compaction wall times in the initial run are roughly 0.8–1.7 seconds across
layouts/phases, including HTTP polling and scheduling. Initial encoding times
include fixture generation and serialization; they are not isolated proof CPU
benchmarks. The final implementation avoids repeatedly converting the same path
hash for each type bit. Load timings exclude durable PostgreSQL admission/outbox,
bucket writes, replication, sustained concurrency and end-to-end acknowledgment.

## Important limits exposed

The first Compose repeat **failed** after the successful local query/storage runs:
the BE process reached 3.02 GB against its configured 3.00 GB limit. A query was
explicitly canceled and the following load was rejected. Follow-up logs show
VARIANT subcolumn-tree allocation failures during background compaction, including
a tablet in that repeat's coverage fixture. This identifies memory/headroom as an
open availability gate; it does not establish that compact markers alone caused
the pressure. Retained fixtures and caches share this process. Evidence:
[query failure](../../tests/nativejson/testdata/measurements/native-coverage-index-v6-compose-memory-failure.json),
[storage failure](../../tests/nativejson/testdata/measurements/native-coverage-storage-v1-compose-memory-failure.json),
[selected diagnostic log](../../tests/nativejson/testdata/measurements/native-coverage-v6-compose-memory-failure.log).
A restart/retry is a separate experiment, not a fix or sustained-capacity pass.
The labeled retry subsequently passes both the query and storage suites without
deleting data or increasing the engine's memory budget. It reproduces settled
storage sizes but does not resolve the prior memory failure. The next experiment
must track memory growth and recovery under continuous work, not reset it away.

Pressure then **recurs** in the final race-enabled regression selection: the
existing raw-query concurrent-replacement test fails publication of transaction
33514. Its BE log confirms `MEM_LIMIT_EXCEEDED` at 3.00 GB, not a wrong accepted
answer. Concurrent compaction allocation failures resolve to that raw-query
fixture, which does not use the new coverage index. This is a shared engine
memory/availability problem, not evidence isolating its root cause to v2 tokens.
[Regression and transaction-specific evidence](../../tests/nativejson/testdata/measurements/native-coverage-v6-regression-failure.log)
is retained. The broader integration regression command **did not pass**. Unit
tests with the race detector and `go vet ./...` pass. Do not replace this outcome
with the successful isolated suites or the previous turn's regression results.

Small batches plus broad schemas are expensive **before compaction**, even without
the coverage index. The v2 initial population occupies 58.162 MB of active rowsets
before consolidation versus 7.523 MB after; after a full replacement it reaches
65.686 MB before returning to 7.528 MB. Each 256-record batch spreads across eight
tablets. This tiny-rowset effect cannot be solved just by making markers smaller.

Backend active-rowset totals are not filesystem allocation or total disk usage.
Old compacted files may remain until reclamation, and transient compaction output,
logs, replicas, PostgreSQL and object storage add space. Do not present these active
bytes as peak disk capacity or assume immediately reclaimed storage. Prior reports
and local fixture data are retained; nothing was deleted for this experiment.

The v6 complete-query test still prunes proof columns, but latency can be worse than
the row guard in this small fixture. v2 checks more possible incompatible type bits
and supports two protocols. Lower write size is not proof of higher query QPS.

## Next gates tied to the product goal

1. Sustained automatic-compaction experiment: vary bounded batch size, schema
   diversity, replacements/deletes and concurrent queries; measure arrival versus
   service rate, tablet/segment backlog, VARIANT metadata/cache and compaction
   memory, disk high-water, answer accuracy and tail
   latency. Require a stable backlog/headroom margin, not merely a final drain.
2. Apply measurements to batching/admission limits; do not hide an overloaded
   compaction pipeline behind growing queues or an inaccurate/partial answer.
3. Test multi-tenant skew and heterogeneous long-tail paths, then multi-worker
   scaling. Preserve exact or refused semantics during all changes and failures.
4. Measure the durable authority/outbox and raw-storage paths, replica/recovery
   costs and model semantic accuracy against the same native backend before cutover.

This removes much of one proof representation's cost. It does not yet establish
cluster capacity, arbitrary-schema affordability or reliable hosted LLM planning
at production load. The old row guard remains the oracle and existing layout default.

## Reproduction

With local Doris and control PostgreSQL running, from `tests/nativejson`:

```sh
go test -race ./... -count=1
go vet ./...
DORIS_COVERAGE_INDEX=1 NATIVE_COVERAGE_REPORT=/tmp/coverage-query-new.json \
  go test -race . -run '^TestNativeCoverageIndex$' -count=1 -v
DORIS_COVERAGE_STORAGE=1 NATIVE_COVERAGE_STORAGE_REPORT=/tmp/coverage-storage-new.json \
  go test . -run '^TestNativeCoverageStorage$' -count=1 -v
```

The existing Compose qualification service exposes both switches. Use fresh report
paths to retain prior evidence. The storage harness rejects nonlocal BE endpoints
and never compacts an existing user table. No credentials for hosted models are needed.
Final tested Compose image manifest:
`sha256:824e6ca2ff046377c2b478af98ad925f66e4358045c8c015b12a5513155d96ae`.
VM-local bind-mount report files were explicitly retrieved to this workspace.
