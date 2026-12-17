> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Added-compute capacity repair

Follow-up to [bounded parallel publication](NATIVE_PARALLEL_PUBLICATION.md).
This fixes the local qualification configuration, not the public application
backend or general LLM accuracy. No new service, queue, index, or storage protocol.

## Change and controlled comparison

For the initial compute-only comparison, keep two key-affine publishers,
four foreground/two background admission slots,
the shared 32-request/32-MiB writer budget, sixteen calling lanes, two readers and
two maintenance workers. Keep FE 2 GiB/1024m heap and each BE 3 GiB/2304M native
memory. Keep durable admission, leases, recovery, exact-byte acknowledgments,
query oracles and the 120-second post-arrival allowance.

The previous best configuration had a four-CPU VM, FE quota two CPUs, and three
BE quotas one CPU each. Raise the VM to **eight CPUs** and each BE quota to **two
CPUs**; FE remains two. Increasing only container quotas without VM capacity is
not the same experiment. The control store and other VM work share those CPUs.
The host-side Go generator still shares one physical host with the VM.

Use fresh native volume sets, leaving previous measurements and application data
untouched. The first added-compute run uses the unchanged prior code. Only the
later test harness adds an explicit finite-window capacity gate and longer window;
no publication/query implementation changes separate the compared runs.

The original per-record verification SQL remains unchanged. Inspection suggested
possible query-planning overhead, but the measured compute repair does not require
rewriting it or relaxing its duplicate/raw/type checks.

## Regression gate

`NATIVE_REQUIRE_CAPACITY=1` makes a mixed-rate test fail if correct data is returned
but its offered-load gate fails. After all ordinary exactness and expansion checks:

- Every offered write and read must complete.
- All eight expansions must finish before the last quarter of arrivals begins.
- Throughout that last quarter, write/read backlog may not exceed one second's
  offered demand: 16 writes and 8 reads for this fixture. The checker evaluates
  every arrival boundary and the window endpoint, not just the old sparse samples.
  Completions can only reduce backlog; draining after the window cannot hide it.
- A wall/monotonic clock discontinuity invalidates the capacity result.

This is a declared **finite-window regression criterion**, not a production SLA,
an asymptotic stability proof, or a guarantee of one-second request latency. Early
expansion bursts can exceed the tail budget and are retained in latency reports.
Reports expose `capacity_gate` even when enforcement is not requested. Native
queries still have to return exact scalar, same-element-array and join results;
every acknowledged raw record/revision is independently checked.

`NATIVE_OFFERED_WINDOW_SECONDS` accepts 180–600 for `mixed_rate`, default 180.
Longer tests offer proportionally more work, retain both expansion rounds (10 s
and halfway through arrivals), and keep the same extra 120-second drain allowance.
They are not faster versions of the short workload. Other profiles reject these
new options rather than silently ignoring them.

Unit controls cover bounded service, omitted arrivals, post-window drain,
within-quarter stalls that sparse checkpoints would miss, invalid completion
timestamps, instantaneous boundary completions and invalid window settings.

## Three-minute results

All runs below offer 16 writes/s plus 8 exact queries/s for 180 seconds, with
128 source records per collection and 256-KiB payloads. Each completes all 2,880
writes, 1,440 queries, eight expansions and final raw/revision/dirty checks.

| Measurement | Previous 4-CPU VM | 8-CPU initial | 8-CPU strict repeat |
| --- | ---: | ---: | ---: |
| Traffic including drain | 225.140 s | 180.189 s | 180.189 s |
| Write backlog at cutoff | 642 | 4 | 5 |
| Scheduled-to-ack write p95 | 46.523 s | 2.699 s | 2.264 s |
| Scheduled query p95 | 315 ms | 101 ms | 91 ms |
| Recovery publications | 0 | 0 | 0 |
| Finite-window gate enforced | No | No | Yes, pass |

The initial eight-CPU run has exactly four writes outstanding at each 45-second
checkpoint; the strict repeat has 5/4/7/5. The latter's final-quarter peak is ten
writes and one query, below the declared 16/8 bounds. No post-arrival backlog drain
is being substituted for service capacity. Early expansion still causes temporary
queues, reflected in the whole-window write p95.

Artifacts under `tests/nativejson/testdata/measurements/`:
`native-parallel2-fe2-v1`, `native-compute8-v1`, `native-compute8-v2` JSON/logs and
the corresponding resource logs. All clocks are valid; post-run checks report no
OOMs or restarts. `native-capacity-unit-v1.log` records the complete default race
suite passing in 20.391 s; `go vet ./...` also passes. Focused capacity-gate race
controls pass in `native-capacity-gate-unit-v1.log` and `-v2.log`.

This is a controlled resource-growth result at one offered rate, not a linear
scaling curve. These replicas still share one VM, physical host and disk. Fresh
fixtures do not reset all host caches or the shared PostgreSQL history. Native
load count increases as smaller queues produce smaller batches; operation counts
alone would have misclassified the actual capacity improvement.

## Longer-run failure and ingress routing repair

`native-compute8-long-v1.json/.log` preserves a **failed strict capacity gate**.
All 5,760 writes, 2,880 exact queries, eight expansions and raw/revision checks
finish, in 360.217 s traffic. Cutoff backlog is five writes and zero reads. But
the final-quarter peak reaches **20 writes**, above the declared 16-write limit;
the read peak is two. Correct data and eventual completion do not erase that
failure. Clock checks pass; containers have no OOMs or restarts.

Inspection found that the soak only configured `DORIS_LOAD_URL`, pinning all
ingestion to BE1, while the real authority-worker CLI already supports the
allowlisted round-robin `DORIS_LOAD_URLS` setting. Resource samples show BE1 doing
more CPU work than its peers; that is a candidate explanation for the transient
queue, not proof that every delay originated there.

The soak now applies the existing validated endpoint list to the observer/seeding
authority and every foreground/background client **before any traffic**. An unset
list retains the historical single-ingress arm. Invalid lists fail closed; endpoints
still cannot come from JSON, models or redirects. Reports include `load_endpoint_count`.
The capacity environment now lists the three existing loopback BE ports. There
is no new router/proxy, resource increase, altered acknowledgment, or relaxed gate.

The fresh matched six-minute follow-up is `native-balanced8-long-v1`. Per-BE
native row/received-byte counters are captured before/after traffic to verify
actual ingestion distribution, not merely configuration. Existing endpoint-policy,
failover, false-receipt and redirect controls plus the new three-way configuration
test pass in the final race suite (`native-capacity-routing-unit-final-v1.log`,
20.718 s); `go vet ./...` passes.

That two-publisher routed follow-up **also fails the unchanged strict gate**:
360.348 s traffic, all exactness checks pass, cutoff backlog seven writes, and
tail peak 19 rather than the allowed 16. Native received-byte counters grow by
roughly 1.10–1.13 GB on each BE (including seed and small internal loads), proving
that the configuration is used. Routing alone is not a sufficient repair.

The final controlled arm is `native-balanced8-four-v1`: four publishers on this
same eight-CPU allocation and three ingress endpoints, still sharing the same
four foreground slots, 32-entry/32-MiB writer budget and memory limits. This is
not the earlier four-publisher/four-CPU configuration. Two-lane stage timings
show substantial serialized service per lane despite short native operations;
the test checks whether using the remaining existing slots creates enough
service headroom. The 16-write tail limit and all failure evidence stay intact.

## Six-minute result and decision

The four-publisher arm **passes** the unchanged gate: 360.183 s traffic,
5,760 acknowledged writes, 2,880 exact scalar/array/join queries, eight expansions,
every raw/revision check, reclaimed dirty keys and a valid clock. All expansions
finish by 202.192 s, before the 270 s tail. Recovery publication remains zero;
no container OOMs or restarts occur.

| Six-minute arm, eight CPUs | 2 publishers, 1 ingress | 2 publishers, 3 ingress | 4 publishers, 3 ingress |
| --- | ---: | ---: | ---: |
| Traffic including drain | 360.217 s | 360.348 s | 360.183 s |
| Cutoff write backlog | 5 | 7 | 3 |
| Tail peak write backlog, limit 16 | 20 | 19 | 16 |
| Scheduled-to-ack write p95 | 2.114 s | 4.020 s | 5.069 s |
| Scheduled query p95 | 88 ms | 95 ms | 134 ms |
| Exactness | Pass | Pass | Pass |
| Strict finite-window gate | Fail | Fail | Pass |

The final write checkpoints are 3/4/7/3; read cutoff backlog is zero and tail peak
two. **The passing peak equals the limit: there is no demonstrated headroom.**
Four publishers also worsen whole-window p95 versus two, largely around expansion;
this is not an across-the-board latency improvement. One passing six-minute arm
does not establish repeatability, a saturation curve or indefinite stability.

Added compute removes the previous sustained queue growth at this offered rate;
the existing four-slot publisher configuration passes the stricter local check.
The capacity environment records this opt-in configuration, not a production
default. Stop further tuning of this fixed-cardinality fixture unless it regresses.
Next qualify growing row/collection counts through one complete metadata/planner/
native-query path, including exact joins/aggregates and explicit unsupported-query
refusals. Broader product qualification remains **NO-GO**, not an engine rejection.

All five fresh attempts and the original baseline remain under
`tests/nativejson/testdata/measurements/`. Derived `native-compute8-short-comparison-v1.json`
and `native-compute8-long-comparison-v1.json` check matched geometry/budgets,
complete offered work, exactness and clocks without relabeling failed capacity
arms. Resource and ingress logs retain actual quotas and received-byte counters.

## Scope of the evidence

This fixture has about 128 MiB of current source JSON in four collections plus
one relationship-target collection. Payloads are distinct hash-derived strings,
not constant filler, but current record cardinality is fixed: it exercises repeated
replacement and online repartitioning, not corpus growth to terabytes. Business
fields stay invariant while raw epochs change. Scripted scalar, array and join
oracles plus exact per-write raw readbacks do not establish arbitrary LLM planning
accuracy or changing multi-table snapshot semantics.

A passing local capacity gate should end tuning of this particular fixture,
unless it regresses. The next substantive qualification is increased row/collection
cardinality and the complete metadata/relationship/planner path, with comparable
questions, added compute and exact accepted-answer/refusal oracles. Independent
machines, data larger than memory, coordinator failure, disk growth and 5/50-TB
capacity remain unqualified. No public backend cutover is authorized by this test.

## Reproduction

The non-secret capacity environment (retired source)
contains the resource and workload settings. Provision an eight-CPU/16-GiB Docker
VM separately, and pause unrelated local application services during measurement.
Do not erase their volumes. From the repository root:

```sh
DORIS_REPLICATED_VOLUME_PREFIX=json-storage-native-capacity-fresh \
docker --context colima-json-qualification compose \
  --env-file tests/nativejson/capacity.env.example \
  -f tests/nativejson/compose.replicated.yaml up -d fe be1 be2 be3
```

Verify actual CPU/memory quotas, all three healthy backends **and usable disk
reports**, and control PostgreSQL readiness before running. From `tests/nativejson`
in a subshell (so the settings do not leak into other test commands):

```sh
(
  set -a
  . ./capacity.env.example
  set +a
  export NATIVE_EXPANSION_SOAK_REPORT=testdata/measurements/native-capacity-local.json
  go test -count=1 -v -run '^TestNativeMultiScopeExpansionSoak$' -timeout 15m .
)
```

Use command-scoped sleep prevention on laptops. Each attempted run needs distinct
report/log names; preserve failed attempts. Restore original services and VM CPU
allocation afterward. This fixture is loopback-only and not a production deployment.

Handoff: restored the original four-CPU/16-GiB VM allocation and all seven
application containers healthy. Removed only this turn's five disposable native
volume sets (20 volumes), retaining JSON/log evidence; synthetic contents can be
regenerated. Pre-existing fixture volumes and application data were not deleted.
Disk returned to about 29 GiB available before the next separate discovery test.
