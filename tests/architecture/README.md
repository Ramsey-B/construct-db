# Isolated architecture qualification

**Frozen reference experiment.** These operating instructions and safety gates
remain useful, but current product priorities live in [the roadmap](../../ROADMAP.md).
Do not treat old passing probes as qualification of the current native candidate.

The [capability/broker follow-up](../../docs/archive/DEPLOYMENT_CAPABILITIES.md) adds fresh-domain
permission-denial and bucket-policy cases to `core`, and separate API/broker process
tests to `faults`. Run `bucket-init` once to provision the synthetic non-deleting
publisher account. Optional broker/API-probe overlays exercise non-root containers;
neither gets the qualification administrator's credentials.

The [reader-boundary tests](../../docs/archive/READER_PATH_ENFORCEMENT.md) add guarded point reads
and corruption/drain checks to `faults`. The Dockerfile compiles only the reference
test harness with `authority_reference`; `json-reader` is built without it. Never
apply that tag to deployed workers or interpret reference reads as protected by GC.

The [maintenance recovery tests](../../docs/archive/MAINTENANCE_RECOVERY.md) add real crash,
completed-proof handoff, live former-owner, concurrent-recovery, failed-release and
read-only cleanup-preview cases to the core suite. `sustained-compaction` now also
qualifies the completion journal and requires its final phase to be released.

The [compaction follow-up](../../docs/archive/AUTOMATIC_COMPACTION.md) adds automatic merging,
authority-v3 migration, historical/pinned reads, and maintenance crash-gate tests
to the core group. `runtime-qualify -mode sustained-compaction` exercises merging
alongside the unchanged mixed-load capacity gate. Physical deletion stays disabled.

These are backend component probes and an isolated Go write/publication slice for
[the architecture reset](../../docs/archive/PRODUCTION_ARCHITECTURE.md), not a second production
application or a new HTTP API. See [the slice contract](../../docs/archive/WRITE_PUBLICATION_SLICE.md).

Run from the repository root:

**Runtime safety restriction:** the expanded dedicated-reader concurrency test
reproduced a LinuxKit RCU stall and Docker could not confirm its exit after SIGKILL.
See [evidence](../../docs/archive/DEDICATED_READER.md). The full runner now exits without starting
anything unless `ARCHITECTURE_RUNTIME_QUALIFICATION_ACK=1` is explicitly set after
choosing a disposable qualification runtime. Do not simply replay it on the shared
Docker VM. This is a safety gate, not removal of a failing test or a passing result.

Start with the [host-supervised runtime reductions](../../docs/archive/RUNTIME_ISOLATION.md)
for investigation. They add no service, keep their watchdog outside Docker, and
block native modes on the known-stalling kernel. The passing process-only baseline
does not qualify the native suite below.

The approved [local qualification VM](../../docs/archive/LOCAL_QUALIFICATION_VM.md) now uses
context `colima-json-qualification`. Always select it explicitly. The host runner's
`core` and `faults` modes execute both groups below with outer deadlines and saved
reports; never silently fall back to the active Docker Desktop context.

For independent offered writes and actual guarded reader processes, use the
[sustained workload](../../docs/archive/SUSTAINED_LOAD.md), with the host runner's
`sustained-smoke` and `sustained` modes. They are not part of a core-only test run.
The [capacity follow-up](../../docs/archive/CAPACITY_QUALIFICATION.md) now uses bounded reader
reuse and publication windows and requires all offered local traffic to complete
within explicit p95 targets. Pool fault tests remain in the separate `faults` group.

```sh
docker compose -f tests/architecture/compose.yaml build probe
sh tests/architecture/run-qualification.sh
docker compose -f tests/architecture/compose.yaml stop
```

The runner executes **both** core regressions and reader-guard fault injection in
separate native processes. A bare `run --rm probe` now runs core tests only; it is
not the full qualification. Combining both groups in one long-lived test process
reproduced Docker/LinuxKit kernel RCU stalls on this host. Process separation is a
qualification workaround, not a root-cause fix or proof of production resilience.
See [the guard's verification record](../../docs/archive/READER_RETENTION_GUARD.md#verification).

[Creation-time resource limits and diagnostics](../../docs/archive/RUNTIME_RESOURCE_LIMITS.md)
apply two native threads and 256 decimal MB before engine creation, with
`GOMAXPROCS=4` matching the probe's four-CPU quota. The core group now includes
`TestAuthorityLakeRuntimeLifecycle`; guard faults emit phase-specific process
counters. These are bounded lifecycle checks, not a kernel-stall fix or capacity
benchmark. Ensure Docker has adequate disk headroom before building/running.
The runner requires at least 1 GiB available on the test volume's filesystem and
fails early without deleting anything if that check fails.

The guard group also includes `TestAuthorityReaderGuardQueryBoundary`, exercising
[typed guarded query batches](../../docs/archive/GUARDED_QUERY_WORKER.md), exact array/compound
evidence, and fail-closed request/response handling. The core and guard groups must
still run in separate processes; this is not a fix for the earlier kernel stall.

The project `json-storage-architecture` has its own PostgreSQL and MinIO volumes,
network, and synthetic bucket. It publishes no host ports, does not read the app's
credentials, and does not touch the main application volumes. The fixed credentials
are local probe defaults only. Each test run creates its own catalog schema and
object prefix; fixtures are retained for inspection. `stop` keeps those volumes.

The Go driver is pinned in `go.mod` to v2.10505.0 (DuckDB 1.5.5), following the
[churn failure and upgrade qualification](../../docs/archive/SUSTAINED_LOAD.md#engine-upgrade-qualification-2026-09-09).
Image construction downloads official DuckDB `ducklake`, `postgres`, and `httpfs`
extensions; runtime loads the bundled artifacts. Build and core tests reject
versions differing from the qualified bundle in `checkQualifiedEngine`. Upstream
artifact drift requires explicit requalification, not removal of that check. Freeze
the resulting image digest for repeatable qualification. The PostgreSQL
image is pinned to an existing local artifact, not a recommended production patch
version. The authority slice adds the pinned pgx PostgreSQL Go driver and its
dependencies; existing running application images are not rebuilt or replaced.

## Durable write/publication tests

The core command includes the authority tests other than the separately run reader-guard group: transactional lifecycle/retries,
atomic rollback, concurrent same-key requests, bounded per-tenant outbox admission,
automatic publication and freshness waiting, stale-writer fencing, takeover after
commit, evidence corruption rejection, and seven signal-kill recovery boundaries.
It also verifies that current point reads do not require retaining a head's original
publication snapshot indefinitely. See [details and limitations](../../docs/archive/WRITE_PUBLICATION_SLICE.md).

These tests exercise `internal/authority`; the process probe below remains a
separate engine/snapshot test. The entire suite is synthetic and isolated.

`TestAuthoritySupervisor*` additionally covers automatic/fair tenant dispatch,
durable retries, standby takeover, schema migration, and fail-closed worker health.
See [the supervision contract](../../docs/archive/PUBLICATION_SUPERVISION.md) and
[its separate qualification record](../../testdata/measurements/publication-supervision.json).

The opt-in [mixed-query harness](../../docs/archive/ARCHITECTURE_QUERY_QUALIFICATION.md) adds
clock-driven 1/2/4/8-reader sweeps, exact Go-oracle answer checks, and file/metadata
measurements. It uses the same image/stack; see that document for profile commands.
The [integration cross-reference pack](../../docs/archive/INTEGRATION_CROSS_REFERENCE_TESTS.md)
adds provider-shaped pages and multi-hop software/identity questions. Its backend
test is included in the default authority suite; generator and replication commands
are documented separately.
`TestAuthorityExactNumbers` qualifies the [bounded exact-number fallback](../../docs/archive/EXACT_NUMBER_FALLBACK.md):
lossless selected paths, complete nested-array ancestry, explicit range/budget
rejection, and snapshot/replacement/delete behavior. The inventory test also
checks that fallback against the original problematic laboratory decimal while
continuing to report the unsafe raw-extraction capability separately.

`TestAuthorityQuerySession*` additionally qualifies [evidence-aware reader sessions](../../docs/archive/SMART_METADATA_AND_PROJECTIONS.md):
automatic sample field metadata, explicit scalar compound-key evidence, query-local
typed projection reuse, shared budgets, snapshot/tenant isolation and cleanup.
Relationship candidates are never executable joins. Durable projection promotion
and catalog/planner publication are not included in this slice.

`TestAuthorityDurableProjectionLearning` and `TestAuthorityProjection*` now qualify
the [opt-in durable learner](../../docs/archive/DURABLE_PROJECTION_LEARNING.md): automatic
cross-session promotion, exact revision coverage, replacement fallback/rebuild,
stale feedback protection, idle retirement, capacity admission, and recovery after
lake commit but before demand acknowledgment. The new recovery test uses
cancellation/takeover; it does not add another signal-kill claim.

`TestAuthoritySelectorProjectionCatalog` and `TestAuthorityProjectionCatalogMigration`
qualify [metadata selectors and catalog reuse](../../docs/archive/SELECTOR_CATALOG_REUSE.md):
literal-key/type-safe selection, stable demand across membership changes, cached
profiling without reader raw payload loads, budget enforcement, snapshot isolation,
and additive v1-to-v2 migration preserving existing typed artifacts.

`TestAuthorityReaderGuard*` qualifies the [reader retention guard](../../docs/archive/READER_RETENTION_GUARD.md):
durable admission/drain state, paused-reader kill/reap before release, automatic
expiry handling, stale drain fencing, metadata failure, and a real supervisor
SIGKILL leaving an overdue reader registration blocking. This adds no physical
file deletion and does not migrate existing reader entry points.

The final write/publication suite passed once plus three consecutive repeat runs,
including seven signal-kill boundaries in each run. See the
[record](../../testdata/measurements/write-publication-slice.json) and
[single-run log](../../testdata/measurements/write-publication-slice.log).

## What the original process probe checks

- Three independent OS processes with their own in-memory DuckDB instances; no
  shared native database file or Go gate. PostgreSQL holds the lake metadata and
  MinIO holds Parquet; data inlining is disabled.
- One reader keeps a transaction open at the initial snapshot, another continually
  queries current state, and the parent publishes 12 atomic replacement/deletion
  transactions. Both readers issue queries without an intentional idle window.
- Each publication changes a separate progress table in the same transaction.
  Readers check that count, record revision, and progress agree in one statement.
- Equal record IDs in different tenants remain separate. Exact decimal/text and
  correlated array predicates are verified at both old and current snapshots.
- Three rewrite-then-merge maintenance passes run while the readers are active;
  the test requires at least one pass to create a new maintenance snapshot
  (all-no-op maintenance fails). The rewrite threshold is explicitly 50% deletes.
- The retained snapshot remains queryable after publication/merge. A fresh engine
  connection sees current state, and a rolled-back delete remains invisible.

Ordinary `go test ./...` compiles this package but skips all external operations.
Only the dedicated Compose environment sets `ARCHITECTURE_PROBE=1`. No models or
provider credentials are involved.

## Original process-probe result: 2026-09-09

Three consecutive corrected runs passed, each with 12 publication commits and
three maintenance passes that advanced the snapshot. Both reader processes
continued checking consistent results; the pinned reader retained the original
three-record state while current readers saw the replacement/delete generations.
The elapsed writer-through-final-checks intervals were 714–804 ms. This fixture is
far too small to infer throughput or production latency.

[Machine-readable measurements](../../testdata/measurements/architecture-process-isolation.json)
record the tested image, actual extension versions, run identifiers, and limits.
The installed engine is DuckDB v1.4.5; the DuckLake extension reports `41255d47`.
Do not infer the current documentation's latest feature set from those artifacts.

An earlier merge-only run failed the strengthened maintenance assertion: all
merge calls were no-ops. The corrected test rewrites delete-heavy files first and
requires actual maintenance commits. No data deletion/expiration claim follows
from this test. Host package compilation/race-build and vet are separate checks;
the actual Docker integration binary is not race-instrumented.

## What the original process probe does not establish

This tiny fixture does not measure sustained/saturated throughput, inference,
arbitrary number domains, nested-array variants, full API contract compatibility,
publisher concurrency/fencing, PostgreSQL outbox correctness, physical reclamation,
reader-safe snapshot expiration, failover, host-loss recovery, or 50-TB economics.
Publisher and merge work alternate in the parent process; their mutual conflict
behavior is not tested. A stable old transaction is not evidence of safe file
deletion while readers hold snapshots. These remain explicit architecture gates.

Read-only worker credentials and production resource isolation are not implemented
by this probe. All three processes share one test container with a 2-GiB memory
and four-CPU limit; each engine is configured for two threads and 256 MiB engine
memory. Engine memory limits are not whole-process RSS limits.
