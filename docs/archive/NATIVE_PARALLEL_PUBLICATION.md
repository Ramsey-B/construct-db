> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded key-affine publication

This addresses the single serialized publisher measured after the
[batch reservation fix](NATIVE_BATCH_RESERVATION.md). It is an opt-in native
candidate change, not a new service or public backend cutover.

## Contract

`NewBatchWriterWithWorkers(ctx, authority, workers)` accepts 1–4 publisher lanes.
`NewBatchWriter` still uses one lane. Each record's full tenant/collection/ID
identity deterministically selects a lane using the existing authority-key hash.
Within one writer instance, same-key attempts execute in enqueue order; distinct
keys on different lanes can progress independently. Across instances/processes,
the existing authority revision/token protocol—not this queue—arbitrates writes.
This does not promise fairness between keys that hash to
the same lane, nor FIFO order by caller start time before enqueue. An attempt
that returns pending still requires retry or automatic recovery; it is not an
acknowledgment of completion.

All lanes of one writer share the **same global** 32-request / 32-MiB encoded-wire accounting,
including queued and executing requests. Per-lane channels have pointer capacity
but do not independently admit 32 requests or allocate payload budgets. Batch
limits stay at 16 distinct keys / 8 MiB, with the existing 10-ms collection window.
Each publisher acquires an existing foreground submission slot. Background
recovery/maintenance reservations, token ownership, leases, exact byte/revision
proofs and completion fences are unchanged.

Shutdown cancels every lane, drains its queue and carried request, resolves
buffered caller replies and joins all publishers before `Close` returns. Global
accounting is released exactly once per request. Caller cancellation while queued
does not strand a lane. Cancellation after admission retains the existing durable
recovery contract and does not imply rollback.

The soak opts in with `NATIVE_BATCH_WRITES=1 NATIVE_BATCH_WORKERS=2` or `4` (1 is the
default; values outside 1–4 are rejected). Reports record `coalescer_workers`;
parallel runs use `foreground_publication=key_affine_coalescer_v2`. No slot, byte,
queue, lease or timeout limit is increased.

## Safety evidence

All reports/logs live under `tests/nativejson/testdata/measurements/`.

- `native-parallel-unit-v1.log`: default Go race suite passes in 20.742 s;
  `go vet ./...` passes. New controls cover same-key ordering, other-lane
  progress while one key blocks, queued cancellation, global count/byte bounds,
  two/four-lane shutdown and invalid worker counts. Existing one-lane behavior
  remains covered. Additional focused race repetitions pass.
- `native-parallel-controls-v1.log`: real native controls and established
  authority regressions pass in 30.772 s. One/two-lane coalescers preserve exact
  native bytes. A real two-lane child dies after partial admission: automatic
  recovery completes every committed member, then retries converge for both
  already committed and never-admitted keys. The established reservation,
  cancellation, expiry/takeover, partial/lost/false receipt and crash-boundary
  tests also pass.
- `native-parallel-controls-v2.log`: the four-lane native coalescer also passes
  exact-byte verification (2.142 s race-enabled package run).
- `native-parallel-unit-final-v1.log`: final default race suite passes in
  21.108 s; `go vet ./...` passes.

## Capacity protocol

Run `mixed_rate` on fresh native volumes with two and four lanes, sixteen writes and eight
exact business queries per second for 180 seconds. Require all 2,880 writes,
1,440 queries, eight expansions, final raw/revision proof and dirty reclamation.
Keep the four-CPU/16-GiB VM, three 1-CPU/3-GiB BEs, 1-CPU/2-GiB FE, four foreground
and two background slots, sixteen caller lanes, two readers, two maintenance
workers and 30-second publication leases. Recovery stays automatic and
single-record. Keep the existing extra 120-second drain allowance; eventual
completion alone is not sustainable capacity.

Inspect end-of-window backlog, scheduling latency, query exactness and recovery
publication—not native call count alone. Multiple publishers' service durations
overlap; do not interpret their summed stage times as a single serial timeline.

## Fixed-resource results

All three runs complete every offered write/query, all eight expansions, exact
raw/revision checks and dirty reclamation. Clock checks pass, recovery performs
zero native publications, and containers have no OOMs or restarts.

| Measurement | One publisher, reserved admission | Two publishers | Four publishers |
| --- | ---: | ---: | ---: |
| Traffic including drain | 275.770 s | 234.737 s | 249.445 s |
| Writes outstanding at 180 s | 1,084 | 792 | 1,045 |
| Scheduled-to-ack write p95 | 92.183 s | 59.330 s | 72.714 s |
| Scheduled query p95 | 291 ms | 642 ms | 2,862 ms |
| Foreground native loads | 365 | 735 | 1,272 |
| Recovery native loads | 0 | 0 | 0 |

Artifacts: `native-reservation16-v1.json/.log`, `native-parallel2-v1.json/.log`,
`native-parallel4-v1.json/.log`, and corresponding resource logs.

Two publishers remove part of the serialized bottleneck: completion is about
15% faster, cutoff backlog 27% lower and write p95 36% lower than one publisher.
But **none sustains sixteen writes/s during this expansion workload**. Four lanes
make smaller batches and more native requests; expansion and query latency also
worsen. Do not promote four lanes or raise admission to hide this result.
Each arm is one local run, not a statistical capacity curve or an engine ceiling.

The frontend reaches its one-CPU quota in multiple resource samples. In the
four-lane container, a during-run cgroup snapshot records 1,547 throttled periods
and 125.711 seconds cumulative throttled time (including startup/seeding, not a
traffic-only delta). This supports a controlled frontend-quota test, not a claim
that all elapsed delay was CPU throttling. The follow-up keeps two publishers,
raises only the FE quota from one to two CPUs, and retains the four-CPU VM,
backend/memory/admission budgets, workload, exactness and deadlines.

## Frontend-quota result

`native-parallel2-fe2-v1.json/.log` passes every exactness/completion gate, with
zero recovery publications, a valid clock and no OOM/restarts. FE is 2 CPUs/2 GiB;
each BE remains 1 CPU/3 GiB and the VM remains 4 CPUs/16 GiB. These are shared CPU
ceilings, not new physical machines or independent cores. The fresh fixture starts
with 38.949 GiB available versus approximately 51 GiB for the earlier arms; host
caches, shared PostgreSQL history and run-to-run variation are not reset.

| Measurement | Two publishers, FE 1 CPU | Two publishers, FE 2 CPUs |
| --- | ---: | ---: |
| Traffic including drain | 234.737 s | 225.140 s |
| Writes outstanding at 180 s | 792 | 642 |
| Scheduled-to-ack write p95 | 59.330 s | 46.523 s |
| Scheduled query p95 | 642 ms | 315 ms |
| Foreground native loads | 735 | 743 |
| Last expansion completed | 124.247 s | 120.407 s |

The FE uses more than one CPU in a during-run sample. Its cumulative throttling
counter increases only 0.636 seconds between the recorded pre/post-test snapshots
(including seed/final proof), versus substantial throttling seen in the one-CPU
four-lane run. That is not a matched traffic-only throttling comparison.
The quota change helps, but is not a complete capacity repair: the last run still
has 642 queued arrivals and second-half backlog growth of 4.36 writes/s.

Relative to the original reserved single publisher, the combined changes reduce
completion time 18.4%, cutoff backlog 40.8%, and write p95 49.5%. Query p95 is
315 ms versus the original 291 ms: do not claim a universal read-latency gain.
`native-parallel-comparison-v1.json` verifies matching workload/byte/queue/lease/
slot fields, all offered arrivals, eight expansions, exact final checks, clocks,
zero recovery publication and the intended worker counts before deriving results.

## Decision and next gate

Completed follow-up: [added-compute capacity repair](NATIVE_COMPUTE_CAPACITY.md)
tests the actual larger VM/backend compute budget and adds an enforced finite-window
capacity gate. It supersedes the remaining local capacity status below and carries
the latest results and environment handoff. The proposal below is historical.

The single-publisher serialization is removed by an opt-in, bounded implementation.
Two lanes are the better measured candidate; keep the one-lane compatibility
default. Four lanes are not a capacity improvement over two on this resource
budget. FE quota alone is not the remaining answer, and no hard engine-size ceiling
has been established by these local runs.

Next measure **actual added compute** with two lanes and unchanged admission,
memory, workload and exactness budgets: increase VM capacity and FE/BE CPU ceilings
together, using fresh matched fixtures and repeated runs. Require lower backlog
and latency, then a longer arrival window with non-growing backlog before calling
the offered rate sustainable. Inspect native load/visibility, control-store and
maintenance timings; do not infer a bottleneck solely from operation counts or
raise worker/queue limits blindly. If added compute does not help, isolate shared
storage/control-store or query-planning costs before another architecture claim.

Independent-node growth/failure and the complete metadata/relationship/LLM path
remain necessary gates. These are fixed deterministic scalar/array/join oracles
over about 128 MiB, not evidence for arbitrary questions, 1,000 collections or
5/50-TB accuracy. No hosted-model calls, public backend cutover or new service.

## Disk preparation

Before the new load fixture, eight verified-unused volumes were deleted: the
`_fe-data`, `_be1-data`, `_be2-data`, `_be3-data` sets for
`json-storage-native-mixed-baseline-v1` and
`json-storage-native-mixed-coalesced-v1`. These contained only older synthetic
8-write/s fixtures. Their exact database state was not backed up; it can be
regenerated, not undeleted. All measurement reports, application volumes,
the reservation and newer coalesced fixtures were preserved.
This restored roughly 13 GiB of headroom so disk pressure would not confound
the capacity comparison.

Before the four-publisher run, the four verified-unused volumes for
`json-storage-native-mixed16-baseline-v1` were also deleted. These held the older
single-record 16-write/s synthetic fixture; its reports remain. The two-publisher
and reserved-admission single-publisher fixtures are retained. The fresh
two-/four-publisher clusters started with approximately 51 GiB available each.
Application data is untouched; the removed synthetic states can be regenerated,
not undeleted.

## Environment handoff

All seven original application containers are restored healthy. Native FE and
three BEs are stopped; their current volumes are
`json-storage-native-parallel2-fe2-v1_{fe,be1,be2,be3}-data`, with the FE quota
still configured at two CPUs on those stopped containers. The two-/four-publisher
fixtures (`json-storage-native-parallel2-v1`, `json-storage-native-parallel4-v1`),
reserved single-publisher fixture and reservation safety fixture remain available.
Explicitly choose the intended prefix and quotas when restarting tests.

Final VM filesystem: 197 GiB total, 160 GiB used, 29 GiB available (85%). Check
headroom before another fresh fixture; do not silently delete application data.
All reports/logs are retained. No `.env`, credentials, VM allocation, persistent
sleep setting, or public API default was changed.
