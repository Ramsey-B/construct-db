> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Reader lifetime and retention admission guard

The [reader-path follow-up](READER_PATH_ENFORCEMENT.md) now enforces guarded point
reads and disables direct read APIs in normal builds. It does not yet enforce all
deployment credentials or authorize physical cleanup.

Follow-ups: [bounded reader reuse](CAPACITY_QUALIFICATION.md) and
[authority-v3 maintenance gating](AUTOMATIC_COMPACTION.md). Dedicated workers now
require authority v3. Non-destructive merging is opt-in; snapshot expiration and
physical cleanup are still disabled. Historical verification below is unchanged.

Date: 2026-09-09

Implemented as an opt-in prerequisite in the isolated backend. No new service,
dependency, live model call or public endpoint. **No snapshot expiration or physical
file deletion is enabled by this change.** The existing `/v1` app is unchanged.

## Safety contract

A deadline is a reason to terminate a reader, not proof that it has terminated.
A paused native engine can still hold references to old files. Likewise, losing
a supervisor's connection does not prove its child process has died.

The new PostgreSQL guard therefore protects the entire ownership domain, starting
before child launch, rather than trying to calculate a per-snapshot watermark yet:

1. Admission locks the domain's guard row, checks that no drain is active, enforces
   persisted capacity, and commits a unique registration before starting a reader.
2. A trusted child process owns its private native database engine. The supervisor
   polls the registration and enforces a finite lifetime. Cancellation, overdue
   status, a missing registration or metadata-query failure triggers process kill.
3. The registration is removed only after `Wait` confirms the direct child exited,
   or startup failed without creating a process. Sending a signal alone never
   releases protection. Failed or uncertain cleanup may leave a conservative blocker;
   even an unknown successful deletion follows confirmed process exit.

A drain uses the same row lock as admission, so there is no gap between launching
a reader and making it visible to the drain. Once admitted, a reader may still
start after the drain begins, but its existing registration prevents quiescence.
No lock or PostgreSQL transaction is held for the reader's query lifetime.

`Quiescent` means zero registrations under this closed guard, **not** that all
database clients, backup jobs or publication activity are globally quiescent.
Expired registrations count as active blockers. The guard never automatically
reaps registrations using only wall clock, PID lookup or connection loss.

## Internal Go interface

| Operation | Contract |
| --- | --- |
| `InitializeReaderGuard(ctx, store, maxReaders)` | Explicit additive PostgreSQL migration; 1–64 reader slots per ownership domain. Existing tables cause failure rather than silent reconstruction. |
| `OpenReaderGuard(ctx, store, config)` | Validates feature version and binding. Does not reset existing drains or registrations. |
| `RunProcess(ctx, tenant, ReaderProcess)` | Admission, trusted child launch, autonomous lifetime/poll monitoring, kill/reap, then registration release. No manual expiry trigger. |
| `RunQuery(ctx, tenant, process, query)` | Bounded typed batch over `RunProcess`; returns evidence only after successful exit/release and protocol validation. See [worker contract](GUARDED_QUERY_WORKER.md). |
| `BeginDrain(ctx)` | Durably blocks new admissions and returns a private drain capability. An existing drain cannot be stolen after a timeout. |
| `DrainStatus(ctx, drain)` | Counts registered and overdue readers, including orphan registrations. Validates the drain capability. |
| `EndDrain(ctx, drain)` | Reopens admission only for the current capability; does not delete registrations. Maintenance must already have finished or stopped. |

Defaults are a 30-second maximum lifetime, 100-ms metadata poll and one-second
metadata-operation timeout. Lifetime can be configured from 1 ms to 60 seconds;
poll and metadata-operation timeouts from 1 ms to one second. Capacity lives in
PostgreSQL rather than independently configured per supervisor. Deadlines use
PostgreSQL time; the supervisor also has a local deadline starting before admission.
There is no renewable lease allowing a query to live indefinitely.

This adds optional guard format v1; base authority v2 and optional lake projection
v2 remain unchanged. No lake migration is required. Record tenants are retained
for internal accounting, but the guard does not replace authenticated authorization.

## Failure behavior and operational limits

- Normal exit, cancellation, and deadline expiry clean up automatically after
  confirmed process termination. A killed/paused child cannot keep native threads
  alive after its direct process has been reaped.
- Supervisor SIGKILL can leave a running child and a registration. On reopening,
  even an overdue registration blocks drain completion. This favors safety over
  maintenance availability; automatic orphan recovery is **not implemented**.
- A failed registration commit may have succeeded remotely. No child is launched
  on that error, but an orphan registration may remain. No blind retry clears it.
- Failure to delete a registration after exit can leave protection in place.
  A metadata outage triggers kill/reap; an unavailable registry is not permission
  to drop its rows or recreate it empty.
- A crash or unknown commit during `BeginDrain` can leave admission closed without
  a returned capability. There is intentionally no timer-based takeover. Safe
  administrative recovery needs proof that the old supervisor/maintenance process
  cannot resume, followed by a separately designed, audited recovery operation.
- The child executable, arguments and environment are trusted server configuration,
  never LLM-supplied commands. The child must not spawn descendant data readers.
  Parent exit alone would not prove those descendants exited. Output writers must
  be bounded and nonblocking; this guard is not an output/memory/CPU sandbox.
- Kill/reap is deliberately not abandoned after another timeout. If the operating
  system cannot confirm termination, protection remains. Host-level process or
  container fencing is needed to recover that situation safely.
- Each test request uses its own process/native engine. Startup, per-reader polling,
  and the serialized admission row have costs. A production worker-pool lifecycle
  and large-client-count capacity are not qualified by these tests.

## Why physical cleanup remains disabled

This is the first safety layer, not a complete production retention system. Before
enabling expiration or deletion:

1. Route **every** data-reading entry point through an enforced guarded worker
   boundary, including point reads, profiling, follow-ups, and maintenance readers.
   Current plain `OpenQuerySession`, `Read`, test engines and `/v1` can bypass it.
   Deployment credentials must prevent uncontrolled lake access.
   The opt-in [typed query worker](GUARDED_QUERY_WORKER.md) now supplies a reusable
   guarded route, but does not remove those bypasses or migrate the existing API.
2. Coordinate the closed reader gate with the fenced publisher and all in-flight
   publication, retry, restore and backup evidence. A guard status read is not an
   atomic lake-maintenance fence. Resolve unknown maintenance outcomes before
   reopening admission or handing ownership to a successor.
3. Add durable, generation-bound process/container termination evidence and an
   audited orphan/drain recovery protocol. Never infer identity from reusable PIDs
   or treat a disconnected/overdue supervisor as dead.
4. Choose a conservative retained-history window and protect recovery watermarks.
   Implement bounded snapshot expiration separately from physical file deletion,
   with orphan grace periods and resumable, idempotent maintenance state.
5. Prove repeated churn/compaction/expiration/reclamation, reader/process failures,
   publication crashes, restores and real physical byte bounds. Extend from this
   stop-admission drain to snapshot-specific protection only if workload evidence
   justifies its added complexity.

Until those gates pass, historical files continue to accumulate. Do not interpret
this feature as a 50-TB readiness claim or a completed autonomous cleanup worker.

## Verification

Current result: host `go test -race ./...`, changed-package vet, and **both Docker
test groups passed in separate fresh processes**. The core group includes all
seven existing publication crash boundaries and fifteen integration questions.
The fault group includes all three reader-guard tests, including metadata failure.
The combined single-process suite remains unqualified: it reproduced the outage
at the supervisor-crash case after Docker had been restarted with user approval.

During the reproduced outage, container listing returned HTTP 500 and the VM's
`6.10.14-linuxkit` kernel recorded RCU scheduler/expedited stalls across CPUs
running `architecture-te`. This establishes a kernel-stall observation, **not**
its root cause or a claim that the application is faultless. After another approved
recovery, running the core and fault groups separately passed. No assertions or
fault scenarios were removed. The split is an operational qualification workaround,
not a kernel fix or production resilience proof. A Linux/Docker version matrix
and investigation of the accumulated native-process/runtime state remain open.

The [creation-time resource-limit follow-up](RUNTIME_RESOURCE_LIMITS.md) now applies
native engine limits before opening DuckDB, explicitly bounds the probe's Go
scheduler, and adds lifecycle counters and fault-phase markers. These close a
resource-control gap; they do not identify or fix the kernel stall's root cause.

See the [qualification record](../../testdata/measurements/reader-retention-guard.json),
[core pass log](../../testdata/measurements/reader-retention-guard-core.log),
[fault-group pass log](../../testdata/measurements/reader-retention-guard-faults.log),
[reproduced interrupted log](../../testdata/measurements/reader-retention-guard-post-restart-interrupted.log),
and [kernel excerpt](../../testdata/measurements/reader-retention-guard-kernel-excerpt.log).
The earlier incomplete run and its evidence are preserved as well. Docker was
recovered twice in this follow-up; the existing app and MinIO were restored with
their original configuration and volumes and verified healthy. No volumes were
deleted. Physical GC remains disabled.

`TestAuthorityReaderGuardDrainAndExit` uses a real DuckDB reader process and checks
capacity, closed admission, publication during a drain, stale drain fencing, failed launch, normal exit,
SIGSTOP followed by cancellation, and overdue-triggered kill/reap.
`TestAuthorityReaderGuardSupervisorCrash` sends real SIGKILL to the supervising
process and proves its surviving reader's overdue registration blocks a reopened
guard. The fixture then kills that orphan without falsely releasing its row.
`TestAuthorityReaderGuardMetadataFailure` hides only the fixture's registry table,
proves the reader is killed/reaped, restores the table, and verifies failed release
left the registration intact. Host unit tests check configuration bounds.

```sh
go test -race ./...
go vet ./internal/authority ./tests/architecture
docker compose -f tests/architecture/compose.yaml build probe
sh tests/architecture/run-qualification.sh
```

The host suite skips external Compose tests; the Docker integration binary is not
race-instrumented. Tests use only synthetic local data and private test processes.
The runner requires both groups and exits on either failure. A bare Compose probe
now defaults to the core group only, to avoid accidentally repeating the known
single-process stall; it is not sufficient on its own for full case coverage.
