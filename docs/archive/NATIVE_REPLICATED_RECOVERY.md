> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native three-backend routing and recovery

2026-09-28. Follow-up to [integrated capacity](NATIVE_INTEGRATED_CAPACITY.md).
This implements a replicated correctness topology, not production approval or
horizontal-capacity qualification. No new database product or public API cutover.

Follow-up: [collection/node growth](NATIVE_COLLECTION_NODE_GROWTH.md) now separates
fresh fourth-node addition from retained-node rejoin, checks 100/1,000 collection
exactness and documents the fixed-tablet expansion limit. Its resource failures
remain failures; consult that report and the architecture authority for next work.

## Implemented contracts

- `CreateReplicatedNamespace` creates only a fresh namespace, labeled
  `jsonstorage.native.records/replicated_v1`. The physical contract keeps bounded
  VARIANT promotion, coverage indexing, eight hash buckets and revision sequencing,
  but requires **three replicas and an explicit minimum of two for writes**.
  Bootstrap validates both settings. The old `bounded_v1` contract stays separate;
  existing single-replica tables are not relabeled, altered or migrated.
- `Authority.SetLoadEndpoints` accepts a startup-only, bounded list of explicit
  administrator-selected backend addresses. Initial attempts rotate across the
  list; a failed attempt can fall through to the next configured backend. No HTTP
  redirect, record content, model output or discovered URL can expand that list.
  The worker accepts `DORIS_LOAD_URLS`; the original single URL remains the default.
- Each attempt sends the **same admitted wire bytes and content-bound label**.
  Exact native state is checked after each submission, even after an HTTP failure.
  A successful HTTP receipt or duplicate-label response alone never acknowledges
  a write. An unavailable verifier stops the turn. Failed turns retain the durable
  intent and token-fenced recovery; they do not skip the record or manufacture a
  new revision. A turn has a 75-second upper deadline, subject to caller cancellation.
  That is a shared budget: a stalled endpoint can exhaust it before another is
  tried. Subsequent recovery turns rotate their starting endpoint. Blackhole/
  partition latency and in-flight failover availability are not qualified here.
- `compose.replicated.yaml` runs one coordinator (FE) and three separate storage/
  execution backends (BEs), with persistent volumes, stable private addresses and
  loopback-bound host ports. It reuses the existing pinned image and PostgreSQL
  authority. There is **no coordinator or PostgreSQL HA** in this fixture.

The image's role contract was checked against its installed entrypoint and the
[upstream topology documentation](https://doris.apache.org/community/developer-guide/all-in-one-image/).
The latter describes separate FE/BE roles; this implementation deliberately uses
only one FE to keep the local fault fixture within the VM's memory budget.

## Executable acceptance test

`TestNativeReplicatedCluster` is a host-side Go fault orchestrator. It validates
the dedicated Compose project/service labels before killing BE1/BE2. No Docker
socket is mounted in a database or model container. Failure cleanup restarts killed
nodes; the outer qualification workflow stops the test topology afterward.

1. Seed 192 records across four tenants: 128 entities and 64 related owner records.
   Verify eight tablets, each with three replicas on distinct BEs.
2. Execute scalar sums, same-element array filters, compound joins with duplicated
   targets, and cold-field queries through `NativePipeline.Ask`. The provider is
   scripted; this isolates execution/recovery, not hosted-language interpretation.
3. SIGKILL BE1. After membership detects the failure, require exact answers and
   an acknowledged replacement that changes an aggregate operand. Put the dead
   address first in the allowlist, forcing actual failover.
4. SIGKILL BE2. With only one backend alive, a replacement must not acknowledge.
   Require the original authority head and immutable pending payload to remain.
   In the final harness, a minority read must either refuse explicitly or return
   the exact old aggregate; no wrong accepted answer is permitted.
5. Restart both nodes with existing volumes. Reopen the authority with a different
   endpoint list, confirm the pending wire digest is unchanged, and recover using
   production leases. Verify changed aggregate answers, all 128 raw entity records
   and revisions, an empty outbox, and convergence of all 24 replica versions.

Healthy supported answers in the four primary phases cannot be retried into a pass.
Membership/replica readiness and durable recovery poll within explicit deadlines.
The test waits for failure detection before its steady degraded-state assertions;
it is not an uninterrupted-read or subsecond failover SLO.

## Evidence and resource changes

The initial [v1 report](../../tests/nativejson/testdata/measurements/native-replicated-v1.json)
and [failure log](../../tests/nativejson/testdata/measurements/native-replicated-v1.log)
remain failures: with 1-GiB process / 1.5-GiB container budgets per BE, seeding hits
the process memory guard. A subsequent idle profile is already about 1.00 GiB RSS,
including roughly 644 MiB untracked and 231 MiB allocator memory. This fixture was
too constrained to reach the fault test; it is not a passed capacity measurement.

The revised correctness profile uses a 1.5-GiB process limit inside a 2-GiB
container per BE, each capped at one CPU. The FE uses one CPU, a 768-MiB heap and
1,280-MiB container limit. With the existing 512-MiB PostgreSQL container, combined
container ceilings are 7.75 GiB; the Go orchestrator runs on the host. Other heavy
test stacks must be stopped. This leaves little worst-case VM headroom and is not
a production sizing recommendation. Disk/memory safety guards are not disabled.

The [v2 report](../../tests/nativejson/testdata/measurements/native-replicated-v2.json)
and [log](../../tests/nativejson/testdata/measurements/native-replicated-v2.log) pass in
103.10 seconds: 64 exact primary query checks, one-backend-loss acknowledgment,
minority refusal with durable intent, full raw/revision recovery and replica
convergence. It records two SQL timeouts during membership detection. The harness
subsequently uses FE-local `SHOW BACKENDS` instead of dispatching `SELECT` over
`backends()` through a potentially failed BE. The old observations are not erased.

The [v3 warm repeat](../../tests/nativejson/testdata/measurements/native-replicated-v3.json)
and [log](../../tests/nativejson/testdata/measurements/native-replicated-v3.log) pass in
80.36 seconds with the revised membership probe, another 64 exact primary queries,
the explicit pending-wire check across reopen, raw/revision verification and all
24 replicas converged. There is no pre-run restart between v2 and v3; the intentional
node deaths/restarts inside each fault cycle are, of course, part of the test.
The extra minority-phase read returns the exact old aggregate rather than a refusal;
it is additional to the reported 64 primary query checks.

The subsequent full race-enabled compatibility run is **not an overall pass**:
[retained failure and diagnostics](../../tests/nativejson/testdata/measurements/native-replicated-regression-first.txt).
Authority race/death/receipt checks, bounded lifecycle and both question suites pass,
but one 10,000-field population write returns pending. Its immutable 19,550-byte
intent remains queued, its authority head stays at revision zero and no missing
native data is acknowledged. The generic old error does not establish the cause.
The code now distinguishes an unavailable synchronous claim from a receipt without
exact visibility, and field-test failures record queue timestamps/token presence.
Neither acknowledgment rules nor retries/leases were relaxed.

A fresh [instrumented wide-field diagnostic](../../tests/nativejson/testdata/measurements/native-replicated-wide-diagnostic.log)
passes all 10,000-field and edge cases in 12.40 seconds without a restart. This is
not a fix or reclassification of the first failure. The intermittent pending-write
availability issue remains open, and the original failed namespace is preserved
without replay. The non-live Go race suite and `go vet ./...` pass. Investigate
that boundary before calling integrated availability qualified; successful replica
recovery is a narrower result.

Both local artifacts were rebuilt from the final code (not deployed): authority
image manifest `sha256:d26111586a9d6601baa54cf5233372de901bf30bd84c6791e326bdbe9f5693fd`
and qualification image manifest
`sha256:c7992132635c9b847ad2073031257d4ab464c67520a9d019175e198fb985f099`.
Final backend cgroup snapshots show no OOM events. The replicated topology is
stopped with volumes intact after testing; original services are restored.

## Reproduce locally

Keep the existing distributed PostgreSQL running, and pause the other heavyweight
qualification stacks. Do not run the old native all-in-one container concurrently.

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.replicated.yaml up -d --wait --wait-timeout 180

cd tests/nativejson
DORIS_REPLICATED=1 NATIVE_REPLICATED_REPORT=/tmp/native-replicated-new.json \
  go test . -run '^TestNativeReplicatedCluster$' -count=1 -v -timeout=15m
```

The destructive fault target names and context are intentionally fixed to this
dedicated local fixture. The test restores killed nodes; stop this Compose project
without deleting volumes before restoring other stacks. Use fresh report names.

## What is still unproven

Three BEs with replication factor three hold a copy of every tablet on every BE.
That demonstrates replicated placement/recovery, **not increased usable storage
capacity, balanced distributed query execution, or sharded scale-out**. All nodes
also share one physical VM and disk, not independent failure domains.

Next: coordinator/client failover, then more BEs than the replication factor and
explicit placement/rebalance/query-work evidence, with adequate resources for
meaningful measurements. Include node loss during in-flight writes/queries, not
only after membership settles. PostgreSQL authority throughput/HA/sharding,
large-byte sustained growth, overload behavior, held-out hosted LLM accuracy and
broader query support remain required gates. Do not extend a local replication
pass into a claim of 50-TB readiness or arbitrary-scale accurate language queries.
