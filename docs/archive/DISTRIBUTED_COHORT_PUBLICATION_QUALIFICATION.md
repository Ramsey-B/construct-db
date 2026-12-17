> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Shared-table publication under concurrent ingestion and queries

Measured 2026-09-16. This is a qualification of the proposed distributed backend,
not a production API change. No service or dependency was added.

## Result

The bounded, serialized publisher preserved a consistent raw/array snapshot pair
while producers accepted replacements/deletes and readers executed joins and
exact aggregates. Accepted work drained; overload was explicitly refused.
**Correctness passed for this fixture; production capacity did not.**

The first run exposed expensive repeated per-record SQL predicates. Factoring
them into exact `(slice, tenant)` groups with an ID membership list preserved
the key set and substantially improved the observed timings. Separate independent
slice/tenant/ID lists would admit crossed keys and are not used. Unit tests and a
live adversarial query check the distinction, escaping and deterministic output.

Reports are retained, not overwritten:

- [Initial per-key predicates](../../testdata/measurements/distributed-cohort-initial.json)
- [Grouped exact predicates](../../testdata/measurements/distributed-cohort-grouped-scope.json)
- [Grouped repeat](../../testdata/measurements/distributed-cohort-grouped-scope-repeat.json)

| Case | Initial service p95 | Grouped service p95 | Initial / grouped record operations per second | Initial / grouped refusals |
| --- | ---: | ---: | ---: | ---: |
| 8 records/request, no readers | 1.951 s | 1.405 s | 4.09 / 4.27 | 0/6 / 0/6 |
| 128 records/request, no readers | 4.125 s | 1.501 s | 33.53 / 67.20 | 0/6 / 0/6 |
| 128 records/request, two readers | 6.719 s | 2.813 s | 20.64 / 46.45 | 12/16 / 11/16 |

The grouped mixed case still had 10.613-second publication-lag p95 and
760-ms query p95. Queue depth reached its four-request limit, then drained.
In the grouped no-reader cases only one request was pending at a time, versus
four in the initial 128-record case. These are short diagnostic runs, not SLOs.
Later runs used the same already-running engines, so cache/JIT/load differences
are not controlled; do not attribute the whole speedup solely to the compiler.

The grouped repeat passed 241 SQL checks in 45.966 seconds under the race
detector. Its 128-record service p95 was 1.545 seconds without readers and
2.786 seconds with readers; mixed-load throughput was 50.05 record operations/s,
publication-lag p95 9.804 seconds, and query p95 599 ms. Again 5/16 overload
requests were accepted, all five published, and the queue drained. Full Go tests,
`go vet ./...`, and targeted race tests also passed. All reports explicitly keep
`scale_qualified: false`; `capabilities_passed` is not a capacity pass.

Initial 128-record verification took 1.594–1.979 seconds without readers and
2.696–3.237 seconds with readers. After factoring predicates those ranges were
395–548 ms and 727–1,157 ms. PostgreSQL view activation was 5–10 ms in those
grouped cases. Remaining cost is dominated by analytical writes, attribution
and verification, not the final registry transaction.

## Implemented protocol

The Go qualification runner uses the existing PostgreSQL, Trino/Iceberg and
MinIO services. The existing resource caps are unchanged; see the
[stack description](../../tests/distributed/README.md).

1. Multiple producers submit immutable requests into a durable PostgreSQL queue.
   The head row is locked to assign sequence numbers in acceptance-commit order.
   A duplicate request with the same payload returns its existing sequence;
   changing that payload is refused. Acceptance does not mean query visibility.
2. A single owner reserves the **entire raw/array table pair**. Another claim is
   refused while that reservation is held, including between the two commits.
   Independent slice ownership is not sufficient protection for shared tables.
3. The owner journals immutable SQL and commits raw changes in one MERGE, then
   commits the ordinal-preserving array replacement in one MERGE derived from
   that exact raw snapshot. Replacement removes surplus old ordinals; explicit
   deletion removes both parent and children. Tenant identity participates in
   all key matches.
4. Exact multiset comparisons check changed raw records against submitted data
   and changed array records against the new raw projection. Normal publication
   does not run a whole-table oracle. Statement confirmation and exact snapshot
   attribution use the existing durable journal; blind retries are not added.
5. One PostgreSQL transaction checks the confirmed snapshot pair, activates it,
   records the published sequence and releases queue capacity/ownership.
   Each reader fetches the vector once and pins every table reference to it.
   Queries may overlap later publication without mixing revisions.

The publisher loop runs automatically within the test; producers do not manually
trigger it. This is not yet the production background service.

Pending work, including the applying request, is limited to four requests and
1 MiB of encoded payload. Each request allows at most 128 record operations and
256 KiB; fixture documents are at most 4 KiB. These are diagnostic admission
bounds, not proposed product limits. Overflow is refused **before acceptance**,
not silently dropped. Queue payloads, journal SQL and snapshots remain retained
after publication for inspection; this is not bounded historical storage.

## Test design and accuracy checks

Each case owns a fresh table pair with 8,192 background parents across 16
identity partitions, four owner records in another partition, replacement/delete
targets and a colliding ID in another tenant. Changed records touch four hot
partitions. This is one tenant's shared table pair, not many tiny tenant tables.
Most background arrays are empty; this is not a representative 50-TB dataset.

Cases are separate, not summed into one throughput claim:

- Safety: two 8-record requests, one producer and two readers. After raw commits,
  array submission is paused until a successful reader that started during this
  interval proves it still sees the old published pair. Partial activation,
  wrong-source activation and duplicate activation must fail. Its deliberate
  barrier is reported separately and excluded from the throughput comparison.
- Small batches: six 8-record requests, one every two seconds, no concurrent
  readers. This workload is arrival-limited after optimization.
- Larger batches: six 128-record requests, one every two seconds, no readers.
- Overload: sixteen 128-record requests at fixed 250-ms global intervals across
  four producer goroutines, with two concurrent readers. Rejected requests are
  not retried or counted as successfully ingested.

Acceptance is open-loop at scheduled deadlines; maximum submission lateness is
reported. Readers are closed-loop with a 100-ms pause between queries, not an
emulation of thousands of independent users. Each query checks parent count,
array cardinality, duplicate elements, exact decimal sum, missing/deleted rows,
parent/child revision agreement and a compound owner/account join. Independent
Go arithmetic supplies aggregate expectations. A final full raw/array multiset
oracle and other-tenant check run outside throughput timings.

The competing claim test submits another claim while the reservation is held;
it is not a simultaneous-winner race, backend credential fence or failover test.
Readers have independent result buffers; live runs use Go's race detector.

Service time includes commits, query/snapshot attribution, changed-key checks
and activation. Publication lag uses PostgreSQL timestamps from acceptance to
activation. Reported operations/second uses all published record operations
over the arrival-plus-drain interval, including repeated deletes of a missing
record; it is neither net inserts/second nor measured saturation capacity.
Small-sample p95 is descriptive only. Background oracle/setup time is excluded.
Backlog peaks are sampled at 100 ms; queue limits are enforced transactionally.
Current data/delete files, manifest and snapshot counts are recorded separately.

## Architecture decision and next gates

Update: the [bounded group-commit implementation and comparison](DISTRIBUTED_GROUP_COMMIT_QUALIFICATION.md)
now implements frozen cross-request selection, ordered coalescing and atomic
published-through activation. It improves the short local comparison but still
refuses most offered work; production capacity and grouped crash recovery remain
open. The original experiment plan below is retained for context.

Keep the native-partition read path and atomic snapshot-vector publication.
Do not claim that one SQL commit pair per request is a massive-scale ingestion
architecture. A bigger queue merely postpones refusal and worsens freshness.

The next write-path experiment should be **bounded group commit across accepted
requests**, not unrestricted competing writers:

1. Select a contiguous accepted sequence range using byte, record, partition and
   maximum-wait budgets. Persist the selection before any analytical write.
   Batch boundaries must survive restart; no mutable recomputation on retry.
2. Resolve repeated identities in sequence order, preserving each operation's
   revision and defining visibility for superseded requests. Test replace/replace,
   replace/delete, delete/replace, array shrink and tenant-colliding keys against
   an independent ordered reference model. Do not silently change per-request
   read-after-write semantics to make coalescing appear correct.
3. Publish one verified snapshot pair and advance the contiguous published
   watermark atomically. Unknown commit outcomes keep the whole selected group
   fenced. Port and fault-test history-independent receipt recovery for this
   exact compiler before relying on restart recovery.
4. Sweep group sizes and sustained offered rates with readers. Measure bytes/s,
   operations/s, admission refusal, lag, verification work, files and obsolete
   bytes. Test low arrival rates too so batching does not impose unbounded delay.
   Require stable backlog/storage over retention cycles, not merely final drain.
5. If acceptable throughput/freshness still cannot be reached, revisit the write
   plane before the API/LLM port. A safe serialized cohort remains a write-capacity
   boundary; horizontal ownership alone cannot remove it from shared tables.
   Any multi-cohort scheme must retain native broad joins, one-large-tenant
   capacity and bounded query planning, rather than reintroduce per-shard UNIONs.

Other open gates: large manifest lists, long mixed-load/maintenance soak,
reader-protected finite history, uncertain-outcome recovery for this native
compiler, generic inferred types and arrays, and the end-to-end LLM question
suite. These handwritten queries exercise backend accuracy, not LLM accuracy.
Earlier receipt tests do not automatically qualify the new native MERGEs.
Cooperative PostgreSQL ownership cannot exclude a rogue table-credential holder.

## Reproduce

Use the existing isolated stack; this mode does not restart services or delete
data. Each invocation creates new fixtures and requires a new report path.

```sh
go run -race ./cmd/distributed-qualify -disposable -mode cohort \
  -output testdata/measurements/distributed-cohort-local.json
```

Do not run concurrent qualifications on the small stack. Preserve failures and
unknown attempts rather than resubmitting them into the same fixture.
