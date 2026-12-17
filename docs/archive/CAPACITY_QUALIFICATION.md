> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Local capacity: publication windows and reusable readers

Follow-up: [automatic merging](AUTOMATIC_COMPACTION.md) adds a separate maintenance
qualification mode and an explicit authority-v3 migration. The evidence below
predates that follow-up and remains the preserved capacity baseline.

This changes the isolated replacement backend, not the running `/v1` deployment.
No service, broker, dependency, embedding index or model was added. The workload
remains two tenants, 64 mutable records plus an anchor each, four admitted readers,
8 offered queries/s and 12 offered 16-record write batches/s for 60 seconds. Queue
limits, request deadlines, outbox caps and exact-answer checks are unchanged.

## What changed

### Bounded publication windows

[`Publisher.PublishWindow`](../../internal/authority/publication_window.go) reads at most
eight consecutive pending API batches from one tenant in one PostgreSQL MVCC
statement. It uses a 16-MiB envelope target; a single valid API batch is never split
or starved if it exceeds that target. The existing API's individual input limits
still apply. This is not a 16-MiB process-memory guarantee: decoding, hashing and
driver buffers also consume memory. It never waits for a window to fill.

The publisher verifies every original hash and sequence, keeps the last change per
opaque record ID in the window (including tombstones), and writes one set-based
replacement, all original batch markers, the final prefix and the ownership fence
in one lake transaction. One PostgreSQL acknowledgment verifies all outbox envelopes
again, evicts only matching final head revisions, releases the exact pending quota,
and requeues the tenant at the tail. A newer concurrently accepted head keeps its
resident payload. Supervisor `Published` still counts original batches, not commits.

After an ambiguous lake commit, recovery verifies already-committed markers and
applies only the uncommitted suffix, even if new writes enlarged the window. Damaged
markers, missing outbox sequences and hash mismatches fail closed. The storage
fence and PostgreSQL epoch checks still reject stale publishers. Five window-level
SIGKILL boundaries, enlarged-window replay, a paused stale publisher, byte/count
bounds, concurrent head replacement and tenant isolation are regression-tested.

`Publisher.Publish` retains its one-batch reference path. `Supervisor.Run` now uses
windows automatically. Fairness is bounded turns, **not equal CPU time**: a hot
tenant gets at most eight batches before another ready tenant's turn. The fairness
test now queues 20 hot batches and verifies the cold tenant runs after the first
eight, not after the hot tenant drains.

Write tokens remain minimum published-prefix barriers. Several API batches may
share one analytical snapshot; intermediate revisions superseded inside a window
are not independently published historical snapshots. Existing pinned snapshots
remain valid. Do not promise per-write historical time travel from these tokens.

### Scope metadata discovery correctly

Selecting DuckLake's `METADATA_SCHEMA` did not restrict the PostgreSQL extension's
separate catalog discovery. Workers and reopened fixture publishers now also pass
`META_SCHEMA` for the same server-controlled binding. This is a performance scope,
not a replacement for PostgreSQL permissions or tenant predicates. New catalog
creation still uses its explicit initialization path.

DuckDB documents that PostgreSQL attachment otherwise includes all schemas, and
supports a `SCHEMA` restriction; DuckLake forwards `META_` options to its metadata
backend. See [PostgreSQL attachment](https://duckdb.org/docs/current/core_extensions/postgres/overview)
and [DuckLake connection options](https://ducklake.select/docs/stable/duckdb/usage/connecting).
The retained test database contains many unrelated fixture schemas; deleting them
would hide this startup cost rather than fix it. They were preserved.

### Reuse an engine, never a query snapshot

[`ReaderPool`](../../internal/authority/reader_pool.go) is an explicit bounded alternative
to `ReaderClient`; the mixed-load harness now uses it. It keeps private, read-only
`json-reader --pooled` processes, each tied to one tenant and one committed durable
registration. A tenant switch replaces the process. Each request still executes a
new `QuerySession`, revalidates admission, pins current publication state, checks
budgets and exact values, and closes its transaction before emitting a response.
No query result, raw scope, temporary projection or LLM conversation is reused.
DuckDB's bounded engine caches may persist between requests.

This deliberately differs from the one-shot response contract: a pooled response
requires **clean query-session completion**, not process exit after every request.
The worker remains protected by its registration until confirmed termination.
`QuerySession.Close` now rolls back synchronously before canceling its transaction
context, avoiding a successful-close race with `database/sql`'s background rollback.
The original one-shot path still withholds responses until process exit and release.

Operational bounds:

- At most the configured number of local slots and the existing durable global
  admission limit. No unbounded worker map or internal request queue.
- At most 32 requests per worker, a guard lifetime deadline (30 seconds by default),
  and automatic retirement initiated after one idle second. A worker too close to expiry for
  the next request's deadline is replaced. No background service is required.
  Deadlines trigger kill/reap; they are not proof that a stalled kernel has stopped
  a process. Registration remains until confirmed exit.
- Length-prefixed, bounded JSON frames; strict shape, request hash, result-kind and
  monotonic per-worker sequence checks. Truncated, oversized, wrong-sequence or
  mismatched frames cannot produce successful results. Diagnostic stderr stays capped.
- Query failure or timeout retires the process. Parent cancellation kills/reaps a
  paused worker before releasing registration and waits for its I/O task to finish.
- Reused workers refuse new requests during retention drain. Call `Close` before
  drain/shutdown; it stops workers and waits for confirmed exit and cleanup.
- Failed registration release is explicit (`ErrReaderRelease`), retains the durable
  row and prevents further pool admission. Previously completed answers are not
  retroactively revoked. No automatic orphan deletion or repair was added.

Idle workers temporarily hold shared capacity; cross-coordinator saturation and
recovery are tested, but this is not a many-tenant fairness or distributed failover
claim. Physical reclamation is still disabled. Callers must honor the pool lifecycle.

## Evidence and rejected alternatives

The preserved [baseline](../../testdata/measurements/sustained-duckdb155-final.json)
completed 272/480 queries and 223/720 writes. Successful-query p95 was about 2.9 s;
208 queries and 497 writes were rejected.

| Step | Completed queries | Completed writes | Interpretation |
| --- | ---: | ---: | --- |
| [Publication windows only](../../testdata/measurements/window-sustained-initial.json) | 256/480 | 720/720 | Fixed write backlog; query startup still dominates |
| [Control-row inlining experiment](../../testdata/measurements/window-inline-sustained-v2.json) | 222/480 | 720/720 | Fewer files but worse queries; **not retained** |
| [Scoped metadata attachment](../../testdata/measurements/window-scoped-sustained.json) | 400/480 | 720/720 | Avoids unrelated-schema discovery; startup remains expensive |
| [Initial bounded worker reuse](../../testdata/measurements/pool-sustained-initial.json) | 480/480 | 720/720 | No rejected, expired or failed requests; p95 263–279 ms |

The first inlining attempt also failed because settings cannot be applied to
transaction-local new tables; its [report](../../testdata/measurements/window-inline-core.json)
is retained. The corrected experiment passed correctness but did not earn promotion.
All final tables remain on the non-inlined layout. There is no hidden move of raw
JSON into PostgreSQL or disabling of hash/array checks to get the result.

Worker phase samples distinguish admission, engine open, extension loading, attach,
session open, execution and close. They are diagnostics, not correctness evidence
or physical-I/O counters. Before filtering, smoke attachment took roughly 290–316 ms;
the scoped sustained sample took about 55 ms. Warm pool requests omit engine setup
and showed roughly 60-ms total medians in the first run. Versioned reports are
observations on this retained local stack, not a controlled hardware-independent A/B.

The harness now enforces a stricter **local capacity gate**: all offered requests
must complete, each tenant's successful-query p95 must be at most 1,000 ms, and write
p95 at most 100 ms. These are local regression thresholds, not customer SLOs. Exact
snapshot/ordinal/revision answers, final freshness, finite accounting, full publication
drain and zero registrations after pool close remain mandatory. Old safety-only
passes with rejections do not satisfy this new gate.

## Final verification

The [final normal-build run](../../testdata/measurements/capacity-gate-final.json) passed
the stricter gate on the same four-reader profile and 4-vCPU/8-GiB qualification
VM (probe limit: 4 CPUs, 2 GiB, 256 PIDs). No workload or admission limits were raised.

| Metric | Tenant A | Tenant B |
| --- | ---: | ---: |
| Queries completed/offered | 360/360 | 120/120 |
| Query p95 | 260.83 ms | 88.32 ms |
| Write batches completed/offered | 540/540 | 180/180 |
| Write acknowledgment p95 | 7.11 ms | 7.18 ms |

There were no queue/capacity rejections, expired requests or failures. Publication
drained in 60 ms after traffic/queue completion; write acknowledgment latency is
not analytical publication latency. All 722 batches (including two initial fixture
batches) published, with zero supervisor retries. The final sample, taken after
pool close and retention drain, has zero pending batches and zero registered readers.

Two preceding strict-gate repeats also passed:
[run 1](../../testdata/measurements/capacity-gate-run1.json) and
[run 2](../../testdata/measurements/capacity-gate-run2.json), both completing all 480 queries
and 720 write batches. These repeats are regression evidence, not a maximum-throughput
measurement or a long-duration soak.

Final native race-instrumented suites passed
[31 core tests](../../testdata/measurements/capacity-race-core-final.json) and
[7 fault tests](../../testdata/measurements/capacity-race-faults-final.json), with no reported
data races. Both the parent and dedicated reader use `GORACE=halt_on_error=1`;
explicit worker failure exits remain errors even when retirement cancellation races
them. Race builds are separate from performance measurements. Host
`go test -race ./...` and `go vet ./...` also passed; native qualification comes from
the isolated VM reports, not host tests that skip unavailable integration fixtures.

Final normal image: `sha256:4e53371b6aec0821c79a3278eecd2903af83f79baea09802c13e8616724e6412`.
Final race image: `sha256:cbcbfde8bdfa8dcc424fd3c11e5489d75437cb9807b7d5638720ad2a175c7d62`.
Each report records its runtime, image, profile and cleanup outcome.

The final probe-cgroup peak was 431,611,904 bytes (about 412 MiB), with no recorded
OOM. However, registered data files grew from 10 to 2,774, plus 24 delete files;
registered file bytes reached 2,865,532. Authority relations reached 1,441,792 bytes
and catalog relations 2,613,248 bytes. This is direct evidence that small-file and
history growth remain unresolved despite improved request capacity. The
[resource-accounting exclusions](SUSTAINED_LOAD.md) still apply: probe memory does
not include PostgreSQL/MinIO, and catalog file bytes are not a complete storage bill.

Reproduce the normal local gate with the existing isolated stack running:

```sh
docker --context colima-json-qualification compose --env-file /dev/null -f tests/architecture/compose.yaml build probe
go run ./cmd/runtime-qualify -context colima-json-qualification -mode sustained -workers 4 -timeout 4m -disposable -output /tmp/json-capacity-repeat.json
```

For race qualification, build a separate image with
`--build-arg QUALIFICATION_RACE=-race -f tests/architecture/Dockerfile`, then pass
its tag using `runtime-qualify -image` with modes `core` and `faults`. Do not use a
race-instrumented image to compare latency against normal-build measurements.
The watchdog removes only its diagnostic container; data volumes and fixtures remain.

## Remaining production gates

This does not prove 50-TB economics, unbounded scans, thousands of tenants, large
joins, or LLM answer accuracy. Raw selector execution is still explicitly bounded.
Next work needs larger/cold datasets, varied query shapes, offered-load sweeps and
stable latency across history growth. Tiny-file amplification, finite snapshot/file
retention, retained receipt/marker cleanup, independent service resource accounting,
orphan recovery and deployment/authentication remain open. Do not port the API or
declare production capacity solely from this one-minute small-data workload.

The application's containers, credentials and data were not changed. Experiments
used only the isolated VM and synthetic credentials, preserved failed fixtures, and
removed only their supervised diagnostic containers.
