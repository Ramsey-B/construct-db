> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Integrated native capacity gate

2026-09-27. Follow-up to [bounded layout integration](NATIVE_BOUNDED_LAYOUT.md).
This is a single-backend application-concurrency experiment, not distributed
capacity qualification or a public API cutover.

## What the executable gate checks

`tests/nativejson/capacity_test.go` exercises the default `NativePipeline.Write`
and `Ask` paths, including PostgreSQL admission/catalog metadata, native publication,
bounded field discovery, intent admission, compiled execution and typed coverage.
Workers are separate OS processes, synchronized after bootstrap. They use the real
90-second authority lease, not the short fault-injection fixture lease.

- Four tenants reuse record IDs but have different expected amounts. Workers
  interleave writes within tenants rather than owning disjoint tenants.
- Each phase does the same 128 full replacements and 128 exact aggregate queries.
  One, two and four worker processes run in forward and reverse order:
  `1, 2, 4, 4, 2, 1`. No retry turns an incomplete write or failed answer into a pass.
- Query shapes cover scalar sum, same-element array filters, compound-key joins
  with duplicated targets, and a cold cohort field in a collection whose logical
  field count exceeds the physical promotion budget. Matching array elements are
  duplicated; mismatching elements must not be
  combined. Results count each source record once.
- A separate raw/revision oracle checks every current entity after each phase.
  Replacements change revision/epoch while preserving aggregate operands, allowing
  exact concurrent query expectations without pretending to know their snapshot.
  The raw oracle is necessary: invariant aggregates alone cannot detect stale writes.
- Two populations use 32 and 128 entities per tenant, plus 16 owner records per
  tenant. They contain respectively 128 and 512 cohort-specific fields across
  documents, plus shared fields. This jointly grows data and schema diversity;
  it is not an isolated byte-scaling or field-count experiment.
- Every answer records admission-to-ack and full `Ask` latency, bounded metadata
  rows/bytes and planner/discovery context bytes. No raw record profiling or raw
  payload in planner input is allowed. The provider is scripted: zero hosted calls,
  and no new evidence of natural-language model accuracy.
- Memory and version/segment backlog are sampled during each phase and afterward.
  Every phase must empty its authority outbox and drain to at most 64 native table
  versions within 60 seconds using automatic compaction. No forced compaction,
  manual cache flushing or backend restart is allowed within a run.

The reported rate is completed **write-then-query pairs per second**, with closed-loop
offered load. It is neither independent maximum write throughput nor an open-loop
query SLO. Write latency includes publication and durable acknowledgment; it does
not measure a separate asynchronous recovery-worker queue.

## Reproduction

Use the existing isolated qualification context and PostgreSQL control container.
Keep the other heavy qualification stacks stopped on the small VM. Preserve volumes.

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline build qualification

docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline run --no-deps \
  -e DORIS_CAPACITY=1 qualification \
  -test.run '^TestNativeIntegratedCapacity$' -test.v -test.count=1 -test.timeout=25m
```

For a structured report, mount an evidence directory and set
`NATIVE_CAPACITY_REPORT` to a fresh filename in that mount. Docker VM mounts may
not be the host working directory; explicitly retrieve the evidence if needed.
`NATIVE_CAPACITY_SMOKE=1` selects one small, one-worker phase only.

The Compose client retains a total 0.5-CPU/384-MiB budget across all its child
processes. The native all-in-one container retains four CPUs, 6 GiB total and a
3-GiB BE limit. There is one BE, eight table buckets and one replica. SQL/query/
condition caches are disabled on each worker's single initial SQL connection;
other caches are warm/unspecified. This is not a cold-storage cost measurement.

## Measured result

The [Compose report](../../tests/nativejson/testdata/measurements/native-capacity-compose-v1.json)
and [complete log](../../tests/nativejson/testdata/measurements/native-capacity-compose-v1.log)
pass all twelve phases in 214.18 seconds, including population and compaction
drain. There are 1,536 acknowledged replacements and 1,536 exact answers (384 per
query shape), zero remaining outbox entries, and twelve complete raw/revision
oracles. Backend start time remains `2026-09-28 04:05:48` throughout this run.
The engine was started for this qualification session; do not join this uptime
claim to previous-day evidence. The preceding host
[smoke test](../../tests/nativejson/testdata/measurements/native-capacity-smoke-v1.json)
is not included in the Compose totals or rates.

| Application processes | 32 entities/tenant, pairs/s | 128 entities/tenant, pairs/s |
| --- | ---: | ---: |
| 1 | 10.53–11.36 | 12.87–13.23 |
| 2 | 18.47–18.77 | 22.22–22.33 |
| 4 | 20.70–21.81 | 25.10–27.69 |

Ranges are forward/reverse observations, not confidence intervals. Four processes
give roughly twice the completed work of one, not four times. Per-phase p95 write
latency ranges from 55.0 to 142.3 ms and `Ask` from 44.7 to 243.3 ms. The larger
population runs later on the same warmed backend and is faster; that is **not**
evidence that growing data makes queries cheaper.

Current raw populations contain just 284,091 and 1,136,696 bytes, respectively
(192 and 576 total records including owners). This is a small integrated contention
test, not a large-byte storage workload. Peak sampled BE RSS is 2.03 GiB; retained
segment samples stay at or below 256. Table versions reach 1,536 during the run,
then every phase automatically drains to 16–32 versions within the deadline
(at most ten one-second drain samples). Sampling is not a continuous memory peak
or evidence of indefinite steady state.

Maximum planner context is unchanged at 1,723 bytes and discovery context at 594
bytes. Maximum metadata transferred per `Ask` rises from 76,244 bytes / 781 rows to
94,082 bytes / 957 rows; raw profiling remains zero. These are metadata returned
to the Go client, not a measurement of all PostgreSQL disk reads or executor work.
The stable prompt size supports the metadata-first approach over this fixture,
not semantic correctness of a hosted model or constant total query cost at 50 TB.

[Resource snapshots](../../tests/nativejson/testdata/measurements/native-capacity-resources-v1.txt)
show no CPU quota throttling or cgroup OOM events in client/backend counters at
the captured times. They do not establish a bottleneck attribution for the
sublinear four-process gain. The qualification image manifest is
`sha256:fcefcec78090b6341613f670114142be9fc0aa9bdff54a1dbfe611e94cec9db1`.
The Go race regression suite and `go vet ./...` also pass; the measured Compose
binary is not race-instrumented.

The subsequent [warm integrated regressions](../../tests/nativejson/testdata/measurements/native-capacity-regressions-v1.log)
also pass: 10,000-field catalog discovery, layout validation, process-death recovery,
delete/reinsert, raw output, array/join questions and refusal controls. These use
the same backend without restarting after the capacity sweep; scripted language
fixtures remain distinct from hosted-model accuracy.

## Remaining scale decision

Update 2026-09-28: the [replicated routing/recovery follow-up](NATIVE_REPLICATED_RECOVERY.md)
implements the separate three-replica layout and bounded endpoint failover described
below, with two passing node-death/recovery cycles. It does not close the remaining
horizontal-capacity, coordinator/control-plane HA or hosted-accuracy gates.

Passing this gate only permits advancing to distributed qualification. It does not
establish a 50-TB ceiling or remove one. The next discriminating implementation is
a real multi-BE topology with explicit routing/replication semantics, using the same
write/query oracle. Adding more application processes must not be scored as adding
storage or execution capacity.

Two concrete implementation boundaries must change for that test: the current
bounded layout explicitly requires one replica, and the write adapter targets one
configured BE endpoint. Add an explicit replicated layout/topology contract and
qualified load routing/failover, preserving old layout validation and immutable
intent replay. Do not silently relabel the existing single-replica tables or
forward credentials through arbitrary redirects. A three-BE topology on this VM
can exercise correctness/failure semantics only if it fits its resource budget;
horizontal performance evidence requires adequate independently provisioned capacity.

Before production: demonstrate balanced placement and query work across BEs;
replicated visibility and recovery during a BE failure; bounded control-plane
admission/catalog work under tenant and schema growth; sustained open-loop overload
with explicit refusals/backpressure; and increasing stored bytes without prompt
growth or silently incomplete answers. Hosted held-out language accuracy and
unsupported-query behavior remain a separate required gate. Do not keep extending
single-node fixtures in place of that topology and failure work.
