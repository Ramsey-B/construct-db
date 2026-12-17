> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Creation-time native limits and runtime diagnostics

Date: 2026-09-09

This follow-up hardens the isolated backend's engine lifecycle. It does not
enable physical GC, port the public API, or establish the root cause of the
[previous LinuxKit RCU stalls](READER_RETENTION_GUARD.md#verification).

## Implemented changes

`authority.OpenPrivateLakeEngine(LakeEngineLimits)` creates a private in-memory
DuckDB engine with limits in its driver DSN. The pinned driver applies those
options before opening the native database. Previously, the architecture helper
opened a default engine and only then executed `SET threads` and `SET memory_limit`.
That left creation-time resource selection outside the intended limits.

Defaults remain two DuckDB threads and 256 decimal MB of DuckDB-managed memory.
Validated server configuration permits 1–8 threads and 16–512 MB. Invalid settings
are rejected before native creation. Each engine has at most one SQL connection;
attaching DuckLake and providing credentials remain separate caller operations.
All architecture lake helpers, including extension installation, use this factory.
Close errors are checked rather than silently ignored by the fixture helper.

The Compose probe now sets `GOMAXPROCS=4` in addition to its existing four-CPU
cgroup quota. Native DuckDB limits and Go scheduler limits are distinct controls.
Neither a Go scheduler setting nor DuckDB's memory setting replaces container
CPU/RSS limits, spill limits, or global admission across workers. No dependency
or database/feature schema was added or upgraded.

## New evidence

The host unit test checks DSN construction, rejected bounds, and effective native
settings from the first SQL statement, without intervening `SET` commands.
`TestAuthorityLakeRuntimeLifecycle` checks the Linux cgroup quota and Go scheduler
setting, warms up three engines, then repeats twelve cycles with two engines open
at once. It runs a small exact sum, closes both engines, and checks that closed
handles are unusable and file descriptors do not accumulate.

`NATIVE_RUNTIME_RESULT` reports OS threads, open descriptors, RSS/high-water RSS,
Go goroutines and scheduler setting. These are process measurements, not authority
records, credentials or environment dumps. Three consecutive focused runs passed:
descriptors stayed at six, closed-engine thread count settled at seven, and RSS
after each twelve-cycle run was 50,904 / 50,824 / 50,928 KiB. High-water RSS was
51,344 KiB. These are small, unattached engine-lifecycle observations; they do not
prove absence of leaks in loaded catalogs, large scans, or long-lived workloads.

The supervisor-crash test now emits `GUARD_RUNTIME_STAGE` counters before fixture
creation, before supervisor launch, after reader readiness, after confirmed
supervisor exit, and after sending the orphan kill. The last marker deliberately
does not claim the orphan has been reaped by this process. Future interrupted
runs can identify a narrower failure boundary without discarding reader protection.

## Separate disk-capacity incident

During this follow-up, the isolated PostgreSQL container failed to start because
it could not write `postmaster.pid`: `No space left on device`. Docker's filesystem
reported 59 GiB total, 56 GiB used and zero available; inode capacity was not the
problem. Recreating the container without deleting its volume did not resolve it.
Only the verified `json-storage-architecture` PostgreSQL and object-store volumes
were then removed, under the user's prior approval to wipe synthetic fixtures.
Their old contents are not recoverable through this workspace; recorded test logs
remain. Application volumes were untouched. The test stack was recreated fresh.

This recovered approximately 611 MiB of available space before reinitialization,
enough for the focused lifecycle check but inadequate comfortable headroom for
repeated full qualification/build cycles. With explicit user approval, a subsequent
`docker builder prune --force` reclaimed a reported 14.42 GB of rebuildable cache,
leaving 17,385,820 KiB available before qualification. No images, containers or
volumes were deleted by that cleanup. This observed ENOSPC explains this startup failure; it does
**not** establish the cause of the earlier kernel RCU stalls.

The two-group qualification runner now checks the test volume's actual Docker
filesystem before PostgreSQL startup or the write-heavy suite. Less than 1 GiB
available fails early with an explicit message; malformed disk output also fails.
This is a conservative fixture admission threshold, not a production capacity
model. The runner never deletes caches, images or volumes automatically.

## Remaining gates

Verification status: host race tests and changed-package vet passed, as did all
three focused lifecycle repetitions and all reader-guard fault cases. The new
disk preflight was checked against the real low-space condition and correctly
stopped before the core suite, reporting 574,756 KiB available. After the approved
cache cleanup, the full two-process qualification runner passed on the same image:
all 32 matching top-level tests were selected, with 30 passing and two subprocess
helpers intentionally skipping at top level. Both groups exited successfully;
crash-boundary and reader-guard parent tests exercise those helpers as children.
The run includes all 15 deterministic inventory question contracts, exact numeric
and nested-array checks, projection learning, and fault recovery. These are database
oracle checks, not live-model accuracy measurements.

Host race tests and changed-package vet were reconfirmed successfully (the host
race results were cached). Docker integration tests are not race-instrumented.
The isolated stack was stopped with its fresh synthetic volumes retained; the
original application and MinIO remained running and healthy. Docker still had
17,336,204 KiB available after qualification. See the
[full qualification log](../../testdata/measurements/runtime-resource-limits-qualification.log),
[record](../../testdata/measurements/runtime-resource-limits.json),
[lifecycle log](../../testdata/measurements/runtime-resource-limits-lifecycle.log), and
[fault log](../../testdata/measurements/runtime-resource-limits-faults.log).

- Retain the two-process qualification runner. No monolithic replay is approved
  merely because creation-time limits are now correct; use a disposable dedicated
  runtime for old/new configuration and Linux/Docker version comparisons.
- Measure attached catalogs, repeated reader death, large scans, native allocations,
  cgroup throttling and spill under representative concurrency. Keep low-memory and
  low-disk failures separate from correctness failures in the results.
- Enforce guarded entry points and durable generation-bound orphan/recovery
  evidence before permitting snapshot expiration or file reclamation.
- Keep the existing app and its production-facing contract unchanged until those
  qualification gates pass. This is not a 50-TB or thousand-user capacity result.

```sh
go test -race ./...
go vet ./internal/authority ./tests/architecture
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm probe \
  '-test.run=^TestAuthorityLakeRuntimeLifecycle$' -test.count=3 -test.v
sh tests/architecture/run-qualification.sh
```
