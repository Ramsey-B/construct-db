# Distributed backend: phase-0 capability slice

**Frozen reference experiment, not the current product backend.** Keep callable
probes and safety controls until the [retirement gates](../../ROADMAP.md#code-retirement)
pass. Use [current status](../../STATUS.md) rather than historical “next” notes.

Measured 2026-09-16 UTC (2026-09-15 local). Implements the first slice of the
[distributed architecture plan](../../docs/archive/DISTRIBUTED_JSON_ARCHITECTURE_PLAN.md).
**Phase 0 is incomplete. Production `/v1` is unchanged.**

File-based successor experiment: [Go Parquet and catalog commit fencing](../fileplane/README.md)
uses this same local PostgreSQL/MinIO/Trino stack from a separate Compose test job.
Its first exactness/recovery tests pass. The [growing-table qualification](../../docs/archive/DISTRIBUTED_FILEPLANE_SOAK.md)
adds `-mode fileplane-smoke` and `-mode fileplane-soak`, sharing the engine/cgroup
gates but using a separately built Go test image. The workload is not a controlled
A/B with the SQL writer. Bounded maintenance remains required; fixtures are retained.
The [identical-data layout comparison](../../docs/archive/DISTRIBUTED_FILEPLANE_LAYOUT.md)
adds `-mode fileplane-layout -source-report <successful-soak-report>`: p95 was
8.05 seconds accumulated versus 2.30 seconds fresh bulk, with full equality and
memory checks passing. This is evidence for maintenance work, not online compaction.
The [maintenance probe](../../docs/archive/DISTRIBUTED_FILEPLANE_MAINTENANCE.md) adds
`-mode fileplane-maintenance`: bounded selected-file reading passes, but rewrite
metadata preparation grows with unrelated partitions and fails its bounded-work
gate. The implementation needs a manifest-scoped preparation path before porting.

The [native follow-up](../../docs/archive/DISTRIBUTED_NATIVE_MAINTENANCE.md) adds
`-mode fileplane-native-maintenance`: native partition compaction, with implicit
manifest merging disabled, passes the same local growth and exactness gates.
Metadata bytes and fenced online integration still need qualification.

The [fenced-adoption probe](../../docs/archive/DISTRIBUTED_MAINTENANCE_ADOPTION.md) adds
`-mode fileplane-maintenance-adoption`: private native staging plus atomic guarded
adoption/publication passes local fault and recovery tests. Metadata lifecycle
and sustained mixed-load qualification remain required.

Latest: [native group recovery and sustained load](../../docs/archive/DISTRIBUTED_GROUP_RECOVERY_AND_SOAK.md)
adds `-mode cohort-recovery` (intentional isolated engine restarts) and
`-mode cohort-soak` (15-minute arrival window on one growing table pair).
Receipt-bearing native MERGEs recover proven commits without retained query
history or mutation replay. Absent/conflicting outcomes remain fenced; this is
not yet complete autonomous failure recovery. See the
[write-plane reassessment](../../docs/archive/DISTRIBUTED_WRITE_PLANE_REASSESSMENT.md) for the
bounded file-ingestion/commit-fencing experiment and explicit stop/go criteria.
The completed soak passed correctness/memory gates, not sustained capacity:
32/226 requests were refused, windowed lag p95 rose from 12.87 to 28.13 seconds,
and 1,643 current data/delete files held about 2.9 MB. No production-scale or
LLM accuracy qualification is implied.

Earlier: [publication cost and bounded growth](../../docs/archive/DISTRIBUTED_COHORT_CAPACITY_QUALIFICATION.md)
adds `-mode cohort-capacity`: exact single-pass verification, 128/512-record
comparisons, actual input-array work limits, two/32-element arrays and an optional
packed raw-input compiler. Detailed profiles are isolated from load measurements.
Input identity hashing no longer reparses projections. Correctness passes do not
qualify capacity; large batches still trade throughput for freshness.
The subsequent normal-build run **failed: worker 1 was OOM-killed** under the
unchanged container cap. Its journal remains fenced with four pending requests;
no replay was performed. The [memory follow-up](../../docs/archive/DISTRIBUTED_MEMORY_QUALIFICATION.md)
preserves that journal, rebuilds only the engines at their original limits and
tests a bounded expression cache. Capacity runs now automatically include cgroup
memory samples and a fail-closed headroom/OOM/restart gate. Grouped recovery and
sustained capacity remain unqualified.
The revised heap/metaspace budget passed three uninterrupted normal-build runs:
2,249 SQL checks, zero OOM/limit-hit events and all new queues drained. Worst peak
headroom was about 8.7%. This is a local reliability mitigation, not proof of a
long-term memory plateau or production throughput.

Earlier: [bounded cross-request group commit](../../docs/archive/DISTRIBUTED_GROUP_COMMIT_QUALIFICATION.md)
extends `-mode cohort` with frozen group selection, originating-request revisions,
atomic group activation, ordered-reference checks and matched singleton/grouped
load cases. Queue and engine limits are unchanged. Throughput improves in the
local comparison, but most overload requests are still refused; this is not a
capacity pass. Grouped native crash recovery and finite history remain gates.

Earlier: [shared-table concurrent publication](../../docs/archive/DISTRIBUTED_COHORT_PUBLICATION_QUALIFICATION.md)
adds `-mode cohort`: bounded durable acceptance, a whole-table-pair publisher,
changed-key verification and pinned joins/aggregates during partial commits.
Small/large batches and concurrent overload report acceptance, refusal, backlog,
publication lag and per-stage time. Factored exact key predicates improve the
observed timings; overload still refuses most requests. Capacity is not qualified.

Earlier: [native partition scans](../../docs/archive/DISTRIBUTED_NATIVE_SCAN_QUALIFICATION.md)
add `-mode native-scan`: 1/16/128 real identity partitions inside two logical
tables, native broad joins/aggregates, full-stage and manifest diagnostics,
selective reads, replacement/delete and pinned-view split checks. No per-slice
UNION or new service. The precision failures and successful repeat are retained.
Shared-table writer coordination and much larger metadata tests remain gates.

Earlier routing experiment: [bounded physical routing and splitting](../../docs/archive/DISTRIBUTED_ROUTING_QUALIFICATION.md)
adds `-mode routing`: immutable published roots, indexed point traversal, bounded
copy-on-write candidates, two-leaf atomic activation, and a budget-triggered split.
The runner compares 1/4/16 physical shards and grows unrelated directory entries
to 100,000. It checks retained roots, cross-shard joins and exact aggregates.
Its small UNION query emitter is a fixture oracle, **not** a massive-scale planner.
Two runs passed; a subsequent repeat exhausted the coordinator Java heap. The
failed report is retained. After query-history tuning, three fresh runs passed
966 checks on one uninterrupted coordinator at the same CPU/memory limits; see
the routing qualification for measurements and the remaining steady-state gate.
The existing receipt/recovery mode also passed again with the shorter query
history: 129 SQL checks, including recovery after engine restarts erase history.

Earlier fixed-bucket comparison: [fixed-key growth and target pruning](../../docs/archive/DISTRIBUTED_PRUNING_QUALIFICATION.md)
adds `-mode pruning`: 4,096/16,384/65,536 unrelated array elements, five layout/compiler
profiles, three mutation rounds, compaction, exact oracles and file/scan counters.
The restricted compiler now supports explicit MERGE target-key predicates.
Static buckets show growing selective read work; the routing and native-partition
follow-ups address that boundary. No new service or Go dependency was added.

Latest: [atomic receipt/history-loss qualification](../../docs/archive/DISTRIBUTED_ATOMIC_RECEIPTS.md)
adds `-mode receipts`, which **restarts the isolated Trino engines**. It tests a
receipt-bearing raw and array mutations, changed-parent validation, and atomic
two-table view activation with 4,096 unrelated records. Both writers lose all
responses and recover after separate engine restarts. General projection coverage,
retention, freshness and scale remain open.
The expanded array fixture passes correctness but processes 3,986 rows to validate
two changed parents. Fixed-key read amplification in the current four-bucket
layout is the next architecture gate, not a scale pass.

Follow-up: [durable intent and real recovery faults](../../docs/archive/DISTRIBUTED_PUBLICATION_RECOVERY.md)
adds `-mode recovery`, actual HTTP response loss and writer process interruption,
known-query reconciliation and old-epoch publication rejection. Exact attempt
discovery now recovers committed lost-ID writes while query history remains.
Missing/ambiguous evidence still blocks the affected domain. The original capability measurements below are
retained; they are not replaced by the follow-up's warmer samples.

## What is running

An isolated Compose project contains PostgreSQL, MinIO, one Trino coordinator
and two workers. Iceberg is the table format/catalog library, not an extra
service. Go drives the bounded HTTP statement protocol and stores a tiny
published-snapshot registry in PostgreSQL. No new Go dependency, model call,
embedding index, message broker or second serving database is introduced.

The fixture keeps canonical JSON in an Iceberg VARCHAR column and derives typed
array rows with parent revision and element ordinal. A separate target table
tests compound relationships. This is **fixture-owned SQL and a hand-chosen
projection**, not the generic inference/compiler/LLM integration port.

Pinned inputs:

- Trino 483 image index:
  `sha256:db58cc93e593a2706553745f276bb119c9810e69918be56ecde088ba7ccb0534`.
- PostgreSQL 16 Alpine image index:
  `sha256:97ff59a4e30e08d1c11bdcd9455e7832368c0572b576c9092cde2df4ae5552a3`.
- MinIO `RELEASE.2025-04-22T22-12-26Z`; mc `RELEASE.2025-04-16T18-13-26Z`.
- JDBC catalog schema V1, initialized by [init.sql](init.sql), checked against
  [Iceberg 1.11.0 JdbcUtil](https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/core/src/main/java/org/apache/iceberg/jdbc/JdbcUtil.java).
  That dependency version is pinned in [Trino 483's build](https://github.com/trinodb/trino/blob/483/pom.xml).

Each Trino container has a 1-CPU/1,536-MiB cap, 640-MiB Java heap and 512-PID
limit; coordinator scheduling is disabled. PostgreSQL and MinIO each have
0.5 CPU/512 MiB. Total configured service caps are 4 CPUs/5.5 GiB, excluding
the Go runner, startup helper and VM overhead. The qualification VM has 4 CPUs
and approximately 8 GB RAM; other retained local services also share it.
These are smoke-test resources, not a production sizing recommendation.
The memory follow-up reduced the original 768-MiB heap, capped metaspace at
256 MiB and expression caches at 256 entries, and enabled native-memory tracking.
These internal budget changes do not increase the container's resources.
The coordinator now limits `query.executor-pool-size` to 32 within its existing
512-PID cap. The original default exhausted that cap during the growth runner;
the failure is retained in the performance evidence, not counted as a pass.

Configuration and bootstrap SQL are copied into small derived images because
this qualification VM does not support workspace bind mounts. Existing
DuckLake/prototype containers and their volumes are not reused or modified.

## Run

From the repository root, with Go 1.24 and the existing qualification context:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/distributed/compose.yaml up -d --build --scale worker=2 \
  --wait --wait-timeout 180

go run ./cmd/distributed-qualify -disposable \
  -output testdata/measurements/distributed-capability-local.json
```

Choose a **new** output filename on every run; reports are never overwritten.
The runner deliberately targets only the named qualification context, local
Trino port 18083 and private PostgreSQL port 15434. It checks the three engine
container identities/resource limits, Trino version, two active workers and
catalog bootstrap before creating fixture tables. This is a local safety check,
not production authentication. Preflight failures produce a blocked report and
submit no SQL.

Compose supports `DISTRIBUTED_TRINO_IMAGE`, `DISTRIBUTED_S3_ENDPOINT`,
`DISTRIBUTED_S3_KEY`, `DISTRIBUTED_S3_SECRET`, `DISTRIBUTED_WAREHOUSE`,
`DISTRIBUTED_BUCKET`, `DISTRIBUTED_PG_PORT` and `DISTRIBUTED_TRINO_PORT` overrides.
This fixed qualification runner still requires the documented version, ports
and two-worker profile; changing those requires explicitly updating the runner
and recording a different qualification. Bucket initialization targets the
local MinIO service; external warehouses must already exist. No `.env` is read
by these commands and no external bucket/model credentials are needed.

Each run creates a unique `lake.dq_<timestamp>` schema and retains tables,
snapshots and the PostgreSQL registry for inspection. Runs are not a retention
implementation: monitor disk usage before repeating or growing fixtures.
To stop only these services while retaining evidence/volumes:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/distributed/compose.yaml down
```

## Checks and measured results

The small fixture deliberately includes duplicated array elements, predicates
split across different elements, identical IDs in different tenants/accounts,
duplicate relationship keys on distinct target records, missing/null/empty
arrays, a decimal sum and integer `9007199254740993`.

Exact assertions cover:

- Correlated versus independent array predicates; parent counts versus element
  multiplicity; compound tenant/account/owner joins and grouped aggregates.
- Complete body replacement, explicit deletion, target replacement/deletion,
  and a later higher-revision resurrection (not general stale-retry protection).
- Raw/derived snapshot mismatch rejection via a full multiset comparison.
- Old-view answers during a partial multi-table commit; atomic activation of a
  snapshot vector in PostgreSQL; reloading that vector through a new connection.
- Three retained views with different exact answers; additive schema evolution
  without changing old snapshot answers.

| Report | Capability outcome | SQL steps | Normal three-table publication | One-second diagnostic |
| --- | --- | --- | --- | --- |
| [Initial](../../testdata/measurements/distributed-capability-initial.json) | Failed: client encoded empty rowset as `null` instead of `[]`; fixed with regression test | Stopped at mismatch | Not measured | Not qualified |
| [Coverage run](../../testdata/measurements/distributed-capability-coverage.json) | Passed | 71 | 1,342 ms | Failed |
| [Repeat](../../testdata/measurements/distributed-capability-repeat.json) | Passed | 71 | 1,543 ms | Failed |

The two successful runs used fresh fixture schemas on the same already-running
cluster, not cold/restarted machines. The repeat also overlapped host-side Go
checks. Initial compound/grouped queries reported two participating nodes, with
the coordinator excluded from scheduling. This is a distributed capability
check, **not** a large shuffle/large-to-large join or scale-out benchmark.

`publication_ms` covers a no-fault raw insert, derived insert, target delete,
query-to-snapshot attribution, coverage validation and registry commit.
`partial_publication_scenario_ms` separately includes deliberate intermediate
read assertions and must not be treated as normal publication latency. There is
no acknowledged ingestion endpoint or fixed-arrival workload yet; neither timing
is an end-to-end production freshness SLO. Both one-second misses are retained
as an early warning, not hidden by the passing correctness status.

Exit zero means only `capabilities_passed`. Always inspect
`one_second_publication_passed` and `phase_0_complete`; the latter is explicitly
false. These runs provide no 50-TB, many-user or LLM answer-accuracy evidence.

Go verification passed: `go test ./...`, `go vet ./...`, and targeted race tests
for the client, runner and distributed package. Existing environment-gated native
suites are not rerun by ordinary Go checks. The live fixture is exercised by the
explicit runner, not an implicit `go test` invocation.

## Publication boundary: what is and is not proved

Iceberg commits are attributed using the exact statement query ID in snapshot
summary metadata, not the newest timestamp or largest snapshot ID. Trino 483
writes `trino_query_id` during commit in
[IcebergUtil](https://github.com/trinodb/trino/blob/483/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergUtil.java).
The test repeats this lookup after discarding local commit information except
the query ID. **It does not actually lose a network response or crash a writer.**

Raw and projection snapshots must match before registry activation. The tiny
fixture checks that using `EXCEPT ALL` in both directions. This is an exact
fixture oracle, not a scalable full-table check to run on every production
batch. Target snapshot selection is fixture-owned; no general coverage or
cross-source batch protocol is implemented yet.

The Go client requires deadlines and bounds SQL size, page bytes, total response
bytes, pages and rows. It preserves numeric response tokens, refuses redirects,
cross-origin continuations, changing query/column identity and nonterminal
success, and never automatically resubmits a failed write. Best-effort DELETE
cancellation is **not** writer fencing or proof of rollback. The protocol follows
the [Trino statement API](https://trino.io/docs/current/client/client-protocol.html).
It accepts trusted SQL only; it must not be exposed as the LLM execution API.

## Next blocking work, before a broad application port

1. Extend the now-tested durable statement journal to accepted batches and
   unknown-submission recovery. Known-query reconciliation passes real response
   loss; lost IDs can now be discovered from exact retained query history, while
   missing/ambiguous history and unsuccessful outcomes still block indefinitely.
2. Extend the tested cooperative epoch/publication guard to a production writer
   boundary. Running-query interruption safely refuses takeover; it does not yet
   prove successful failover in all cases. A lease or pointer swap cannot do so.
3. Replace fixture-wide coverage comparison with bounded per-batch proof while
   preserving exact raw/projection revision and array-ancestry semantics.
4. Establish reader-view protection and safe snapshot expiration; current runs
   retain everything and have no physical GC safety proof.
5. Measure publication stage costs and batch behavior, then repeat the unchanged
   freshness gate. The sequential three-table path currently misses one second.
   If it cannot meet the required profile, decide the writer/backend boundary
   before adding services or porting the product.
6. Only after the phase-0 recovery boundary is sound, run the plan's one-large-
   tenant growth and 1/2/4-worker scale-out kill tests, followed by generic
   inference/compiler and LLM scenario parity.
