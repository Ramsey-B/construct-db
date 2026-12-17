> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Scale limits and the execution decision

**Follow-on implementation plan:** [distributed JSON architecture](DISTRIBUTED_JSON_ARCHITECTURE_PLAN.md)
now turns the next architecture gate into a staged Trino/Iceberg qualification
and migration plan. The measurements and implementation limits below remain
unchanged; they do not qualify the replacement backend.

## Decision

The current segmented adapter is a **bounded single-node qualification**, not
the massive-environment architecture. Do not promote it by increasing constants
or adding more identical readers alone. Preserve its exact query semantics and
test oracles, but qualify horizontal execution before further layout tuning.
Production `/v1` is unchanged.

There is no honest promise of arbitrary-size, arbitrary-complexity queries at
constant cost. The useful objective is scalable storage and ingestion, bounded
LLM context, inexpensive selective queries, and explicit resource/latency budgets
for broad exact queries. Adding compute can reduce latency; it does not erase
the work of reading, joining or maintaining the relevant data.

## Limits already visible in the code

These are limits of `tests/architecture/segment_*`, **not DuckLake format limits**
and not claims about the separate production API.

| Boundary | Current mechanism | Consequence / required change |
| --- | --- | --- |
| Routing | `partFor` uses only the first SHA-256 byte; `init` permits at most 256 segments | Raising the segment constant would not create more than 256 reachable buckets. Need versioned routing and online split/move, preserving pinned views. |
| Base size | At most 131,072 base rows per segment; load profile uses 16,384 × 64 | Configured maximum is 33,554,432 base rows across 256 segments, plus bounded hot versions. Hash skew can hit a segment bound earlier. This is a record/admission bound, not a TB capacity forecast. |
| Document size | Qualification writes admit at most 4,096 raw bytes | Large/wide integration responses are not qualified by this fixture. |
| Write lifetime | At most 512 request receipts per tenant, without receipt expiration | New requests eventually stop. Need a stated retry retention contract and safe receipt retirement, not unbounded growth or silent loss of idempotency. |
| Update throughput | One serialized batch publisher; at most 64 records per batch; one proactive segment rebase per publication | Additional query readers do not scale publication. Need independently owned write shards and measured catalog/commit contention. |
| Query routing | Each read validates the entire segment vector, then joins visibility metadata | Metadata/planning work grows with segment count. Need bounded hierarchical routing/coverage proofs; do not simply discard validation. |
| Query execution | Each SQL request executes within one native engine; no exchange/shuffle or distributed reducer | More workers can serve separate requests, but do not split one large join across machines. |
| Common predicates | A frequent value can match most parents; independent groups revisit large membership sets | Generation pruning removes history, not work on the active matching set. Need selective access paths or exact maintained summaries where applicable; otherwise budget a broad computation. |
| Relationships | Fixed schema and 100,000 immutable target records in this workload | No evidence for mutable large-to-large joins, skewed compound keys, or arbitrary inferred-schema growth. |
| Retention | Three retained generations per segment; pinned views can block rebase; process-local reader barrier | Need bounded lease policy, distributed reader/owner fencing, and steady-state physical backlog tests. Never delete data needed by a live view. |

Source: [adapter](../../tests/architecture/segment_rebase_test.go),
[publication](../../tests/architecture/segment_batch_test.go),
[query visibility](../../tests/architecture/segment_query_test.go),
[reclamation](../../tests/architecture/segment_gc_test.go).

## Storage concurrency is not distributed query execution

DuckDB describes its engine as single-node and vertically scalable.
[DuckDB scalability FAQ](https://duckdb.org/faq#how-does-scalability-work-in-duckdb)
DuckLake allows multiple processes to read/write a shared dataset, and its
catalog resolves compatible concurrent commits. That does not, by itself,
distribute a SQL join across those processes.
[DuckLake overview](https://ducklake.select/docs/stable/),
[conflict resolution](https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution)

These upstream references were checked on 2026-09-15; they describe capabilities,
not benchmark results for the installed build. No engine/extension upgrade was
made to obtain a passing result.

Many independent small tenants can be routed to separate workers. A single
massive tenant with cross-source joins is the harder case and must not be
substituted with the many-small-tenants benchmark. Object storage capacity also
does not establish catalog capacity, ingestion throughput or query affordability.

## Measurements added for this decision

One retained image supports `segment-load` and `segment-load-control`: the same
v5 routing-key layout and catalog visibility join, with physical key pruning
enabled or disabled. Coverage validation, old views, raw/typed/key integrity,
publication schedule, queue size, deadlines and stop-after-failure policy are
unchanged. No model calls, result cache or new service is introduced.

The fixed-arrival runner records arrival-to-dequeue time (including scheduler
delay), transaction-begin time, service time and cgroup CPU deltas. Read-stage
samples distinguish coverage, the oracle epoch check, Go query construction and
native planning/execution. They include the five post-phase exact-answer checks;
queue/service samples do not. Stage percentiles cannot be added to obtain an
end-to-end percentile. Native execution is not called pure CPU time.

Detailed native profiles run **outside** the offered-load phase. They report
planner/optimizer timing, operator CPU timing, rows scanned and file events.
Operator time can overlap across threads and must not be subtracted from wall
time to invent a network-wait measurement. File events are not unique objects or
billed S3 requests; reported bytes are not a total storage-cost estimate.

`segment-growth` tests 250,000 / 1,000,000 / 4,000,000 parents with 64 segments,
100,000 fixed targets, five query shapes and two rounds under the same resource
limits. It retains visibility checks, uses an independent Go oracle, and does
not claim the first round is cold (seeding touched the data). It is an isolated
growth diagnostic, not concurrent capacity, long-duration stability or an LLM
accuracy evaluation.

### Matched control

Retained image: `json-storage-architecture-probe:segment-cost-qualification`,
`sha256:98824dd645fdd5a3efa7a4cd5b39dbd4824427f856fb4eda6e061895326b7159`.

`testdata/measurements/segment-cost-control.json` completes in 139.466 seconds
and **fails capacity**. Binding: `segment_load_1789528922065254975`.

| Pruning disabled | Exact / offered | Rejected | Late writes / 30 | Query p95 | Write p95 | Rebases |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 QPS, phase 0 | 300 / 300 | 0 | 0 | 538 ms | 267 ms | 0 |
| 10 QPS, phase 1 | 300 / 300 | 0 | 0 | 801 ms | 821 ms | 12 |
| 25 QPS, phase 2 | 217 / 750 | 533 | 11 | 1.802 s | 1.112 s | 42 |

No completed query is wrong and no query execution errors occur. All 5,760
changed images/tuple/key sets and old views pass, including recovery. Cleanup
permanently removes 1,170 retired objects in this private fixture. Its reports
and live objects remain retained. The three-reader phase is not run after failure.

At 25 QPS, arrival-to-dequeue p95 is 1.469 s versus 453 ms service p95 and
0.301 ms transaction-begin p95. Coverage p50/p95 is 54/91 ms; native planning/
execution is 199/345 ms; Go construction is 0.052/0.088 ms. Thus the implementation
is backed up behind expensive service, not spending the bulk of its time building
SQL strings. The cgroup uses 97.96 CPU-seconds over 31.54 seconds (~3.11 cores),
with zero cgroup throttling. This is not evidence that the four-core quota alone
caused the failure. PostgreSQL/MinIO CPU is outside that measurement.

Post-phase native profiles put planner plus optimizer time around 2–3 ms,
while scan operators dominate accumulated operator time. The independent-array
shape reads 222 file events and reports 11,962,284 cumulative scanned rows; native
wall latency is 269 ms. These are engine work counters, not distinct record
counts. The same profile reports no temporary spill; this does not prove all
concurrent executions had zero spill or bound whole-process memory.

### Matched pruning-enabled arm

`testdata/measurements/segment-cost-pruned.json` completes in 90.717 seconds
on the same image and **fails capacity**. Binding:
`segment_load_1789529077359651926`.

| Pruning enabled | Exact / offered | Rejected | Late writes / 30 | Query p95 | Write p95 | Rebases |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 QPS, phase 0 | 300 / 300 | 0 | 0 | 521 ms | 255 ms | 0 |
| 10 QPS, phase 1 | 293 / 300 | 7 | 0 | 1.137 s | 901 ms | 12 |

No query execution errors or wrong completed answers occur. All 3,840 changed
images/tuple/key sets, old views and recovery checks pass. Cleanup permanently
removes 814 retired objects from this private fixture. Higher load is not run.

At phase one, queue p95 is 885 ms, service p95 325 ms and begin p95 0.494 ms.
Coverage p50/p95 is 21/39 ms, native plan/execute 158/288 ms, and Go construction
0.057/0.090 ms. The probe consumes 92.97 CPU-seconds over 31.12 seconds (~2.99
cores), without cgroup throttling. Rebase staging takes 43–84 ms; those samples
cover staging only, not full validation/commit/publication latency.

The matched post-phase-one profiles retain the file reduction (83 → 71 for
rare/common/scoped, 84 → 72 for related, 160 → 136 for independent groups).
Nevertheless native wall latency for the independent-group query increases from
221 to 256 ms; accumulated hash-join time rises from 37 to 92 ms, while scan time
falls from 253 to 243 ms. These measurements support investigating remaining
execution work, not blaming SQL-string construction or assuming fewer files
means higher throughput. They do not establish a universal causal slowdown:
this is one sequential A/B pair, not a randomized repeated capacity study.

The outcome is **no demonstrated capacity benefit**, with all semantic checks
preserved. Do not spend another round of micro-optimization claiming to remove
the architectural single-node limit.

### Active-data growth

`testdata/measurements/segment-cost-growth.json` passes in 54.229 seconds on
the same image: all **30 answers are exact** across the three sizes. No writes
or concurrent readers are mixed into these query measurements.

| Shape, second round | 250k parents | 1m parents | 4m parents | File events at each size |
| --- | ---: | ---: | ---: | ---: |
| Rare | 72 ms | 118 ms | 148 ms | 65 |
| Common | 80 ms | 130 ms | 276 ms | 65 |
| Related targets | 104 ms | 197 ms | 376 ms | 66 |
| Scoped | 83 ms | 124 ms | 231 ms | 65 |
| Independent groups | 140 ms | 261 ms | 561 ms | 129 |

The related-target answer is **80,000 at every size**, while native accumulated
operator CPU rises from 0.065 to 0.230 to 0.602 seconds. Independent-group CPU
rises from 0.083 to 0.299 to 0.861 seconds. File count alone is therefore not a
cost bound: active files contain more data, and unchanged output cardinality
does not establish constant execution cost.

The engine's cumulative scan counter for independent groups rises from
1,800,256 to 7,200,256 to 28,800,256. Treat these as engine-specific counters,
not literal distinct physical rows read: the prior A/B profiles can report the
same cumulative scan count despite different file pruning. Measured wall time
and operator CPU independently show increasing work. The rare fixture's matching
set also grows (25/100/400), so it is not a fixed-matching-set experiment.

In this immutable growth diagnostic optimizer timing is roughly 30–50 ms,
unlike the low-millisecond post-load optimizer samples. Planning is not free,
but neither explains away the increasing scan/join costs. Reported peak buffer
memory reaches about 317 MB at four million parents, with no reported temporary
spill. This is not a claim that total native memory fits inside the configured
256 MB managed-memory setting or that arbitrarily large joins cannot spill/OOM.

No empirical maximum dataset size was reached or established here. We found
an increasing work curve and explicit implementation bounds, **not** a universal
four-million-record ceiling or a linear TB extrapolation. The hard architectural
gap remains the absence of horizontal execution and online shard growth.

### Verification and retained evidence

`go test ./...`, `go vet ./...`, and
`go test -race ./tests/architecture -run 'TestSegment|TestMembership' -count=1`
pass. The local read-view tests exercise both pruning modes and reject mismatched
tenant, definition, coverage, transaction and closed-transaction reuse. The
control disables only physical pruning, not validation or visibility semantics.

The three report files and their fixtures are retained. Cleanup deleted only
1,984 retired objects across the two new load fixtures. To make room for the
tests, 6.603 GB of unused, rebuildable build cache was removed from the isolated
Docker context; tagged images, volumes and prior reports were preserved. The VM
has approximately 3.2 GiB free after the runs. No production API or credentials
changed, and no LLM accuracy improvement is claimed by these execution tests.

### Reproduce

Run sequentially, with unused output paths and sufficient disk space:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -image json-storage-architecture-probe:segment-cost-qualification \
  -mode segment-load-control -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-cost-control-new.json

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -image json-storage-architecture-probe:segment-cost-qualification \
  -mode segment-load -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-cost-pruned-new.json

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -image json-storage-architecture-probe:segment-cost-qualification \
  -mode segment-growth -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-cost-growth-new.json
```

Limits: four probe CPUs, 2 GiB container memory, two native threads and 256
decimal MB managed memory per engine. PostgreSQL/MinIO are outside those caps.
The capacity gate retains an eight-request queue, two-second arrival-based
deadline, one-second query p95 and publication deadline, and zero permitted
errors/rejections/late writes. It does not load `.env` or call an LLM.

## Next architecture gate: scale work, not just worker count

Stop iterating on single-node micro-optimizations as the proof of massive scale.
Keep the Go API, semantic catalog, typed plan validation, query oracles and object
storage. The next bounded execution prototype must demonstrate the following:

1. **One large logical tenant, several physical shards.** Version the placement
   map. Query all required shards at an explicit compatible view; reject missing
   coverage, incompatible schema or unavailable shards instead of returning a
   plausible partial count. Separate tenants are an additional test, not a proxy.
2. **Selective queries remain selective as unrelated data grows.** At 1×/4×/16×
   total data, keep the matching set fixed and measure bytes, rows, partitions,
   planning time and requests. The current rare fixture keeps selectivity fixed,
   so its matching set grows; it cannot prove a fixed-result service curve.
3. **Exact distributed semantics.** Cover correlated array predicates, independent
   existential groups, missing/null/mixed types, duplicate relationship keys,
   compound keys and global distinct counts. Sum partial counts only when disjoint
   ownership proves it valid. Cross-shard joins require exchange, a bounded exact
   broadcast, or proven co-location—not arbitrary local joins followed by sums.
4. **Both sides mutate.** Replace/delete source and target records while querying;
   validate old and current views, retries, resharding and target-key changes.
   Declare the consistency model across shards; never assemble unrelated latest
   snapshots and label the result a single atomic view.
5. **Show horizontal benefit.** Run 1/2/4 workers at fixed total compute to expose
   coordination overhead, then at fixed resources per worker to test scale-out.
   Record actual CPU, memory, storage/network requests and per-query work. A local
   Compose deployment tests the protocol, not real multi-host network scaling.
6. **Bound the steady state.** Run past receipt/retention/maintenance cycles;
   measure ingest lag, physical bytes and file count after reclamation. Failure,
   paused readers, skewed keys and unavailable workers must not corrupt answers
   or permit unbounded storage growth.

Do not quietly write a general distributed SQL engine in Go. First determine
whether the supported plan subset is safely shard-local/decomposable. If the
required large-to-large joins are not, qualify a distributed execution backend
behind the same typed-plan contract. Verify connector support for snapshots,
deletes, schema evolution and the actual lake format; raw Parquet compatibility
alone is insufficient. Adopt a backend only with measured benefit and exactness,
preferably replacing the execution role rather than adding duplicate stores.

## Keeping LLM queries accurate and cheap

The LLM discovers a bounded, scoped semantic catalog, proposes a typed plan and
receives bounded results/provenance. It does not ingest TBs of raw JSON. Metadata
retrieval can suggest fields and relationships but cannot establish completeness
or prove a join. Ambiguous relationships must request clarification or decline.

Automatic indexes/summaries need storage, build and maintenance budgets plus
snapshot/definition coverage. An exact answer may use one only when coverage is
complete for that query. Otherwise execute a budgeted exact path, offer an async
job, or explicitly report unsupported/over-budget. Never silently sample or
substitute approximate results. LLM token cost and database execution cost are
separate metrics; a one-token count can still require a very expensive query.

Rerun the same model question suite against each physical backend, including
follow-ups, unfamiliar domains, schema drift and adversarial ambiguity. Database
oracle success alone does not prove natural-language interpretation accuracy.
