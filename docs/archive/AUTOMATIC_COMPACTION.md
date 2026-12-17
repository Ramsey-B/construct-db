> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Automatic small-file merging and the maintenance ownership gate

Follow-up: [durable completion recovery and cleanup preview](MAINTENANCE_RECOVERY.md)
can automatically recover confirmed-finished compaction handoffs. Unknown native
outcomes remain blocked, and physical deletion remains disabled. The original
gate-only qualification below is retained as historical evidence.

This is an opt-in feature of the isolated replacement backend, not the deployed
`/v1` application. It adds no service or dependency. It does **not** enable snapshot
expiration, delete-file rewriting, object deletion, or finite physical retention.

## Why the ownership design changed

The first native experiment failed: DuckLake rejects a transaction that both
updates our publication fence and performs compaction. The failed
[qualification report](../../testdata/measurements/compaction-core-initial.json) is retained.
The publication fence was not silently removed in favor of a connection lock.

Authority schema v3 adds a durable `control.maintenance_token`. An eligible merge:

1. Serializes with the owner's other operations and checks its native lake epoch.
2. Locks PostgreSQL's control row, verifies the current epoch and absence of other
   maintenance, then durably commits a fresh private token before starting the merge.
3. Executes a compaction-only native transaction. No logical record, marker,
   published prefix, receipt, or tenant metadata is changed.
4. Clears the token using its exact capability and epoch only after confirmed native
   commit, or confirmed rollback of a no-op operation.

`Store.Claim` locks the same control row and refuses ownership while a token exists.
Therefore a successor cannot activate during an in-flight merge, even if the old
supervisor loses its advisory-lock connection. Ordinary publication still uses its
existing lake conflict-row fence; compaction does not weaken that path.

Any compaction error invalidates the local publisher's epoch and stops the supervisor.
An unknown token commit, native outcome, or gate-release outcome is not retried blindly.
A retained token blocks new owners with `ErrMaintenanceBlocked`, even after restart.
There is no timer takeover, automatic token reset, or unsafe PID-based recovery.
Turning compaction off does not bypass the gate. Ingestion can continue within its
existing finite outbox limits, and retained published snapshots remain readable.

This is deliberately a safety-over-availability tradeoff. Audited, generation-bound
process fencing and maintenance recovery remain prerequisites for unattended HA.
Do not delete a gate merely because its worker appears overdue or disconnected.

## Automatic scheduling and budgets

Set `SupervisorConfig.Compaction` to a `CompactionConfig` before constructing the
supervisor. The constructor copies it; caller mutation cannot change live policy.
`nil` preserves the previous behavior. The same option works with the learning
supervisor; maintenance is serialized with publication and projection work.

```go
cfg := authority.DefaultSupervisorConfig()
merging := authority.DefaultCompactionConfig()
cfg.Compaction = &merging
worker, err := authority.NewSupervisor(publisher, cfg)
// Handle err, then run worker.Run(ctx) as the existing service lifecycle requires.
```

After a publication page, the owner checks whether maintenance is due. It processes
one table, alternating between `applied_batches` and `current_records`. Defaults:

- At least 5 seconds between checks, measured after completion; no catch-up burst.
- At least 16 candidate files; at most 2,048 candidate files and 64 MiB of compressed
  candidate data. Configuration permits at most 4,096 files and 64 MiB.
- Only active files smaller than 1 MiB are candidates. The preflight conservatively
  counts even files the native merge may reject because they contain deletions.
- At most one native output group per call. `max_compacted_files` limits groups,
  **not input files**; the separate candidate preflight is essential.
- Over-budget work is skipped and exposed in status, not executed without limits.
  This is not a backlog-draining solution for an already huge fragmented table.

The preflight limits materialized candidate metadata and compressed data, not native
decoded memory, metadata scan cost, or a hard deadline. Existing engine/container
limits still apply. All lake writers must follow ownership; external imports or
direct administrative mutation invalidate this contract. Metadata schema names are
quoted as identifiers; the two table choices are fixed server-side, never LLM SQL.

`Supervisor.Status()` adds `CompactionChecks`, `Compactions`,
`CompactionBudgetSkips`, and `LastCompaction` with candidate/input/output counts and
a fixed disposition. Counts reset on `Run`; the safety token is durable. A successful
no-op does not create an empty lake snapshot. Work time is charged to the existing
supervisor deadline; publication and merge do not run concurrently on one owner.

DuckLake documents merges as history-preserving and says old objects are not deleted
by the merge itself. Size/output controls and this distinction are described in its
[merge documentation](https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files).
The [pinned implementation](https://github.com/duckdb/ducklake/blob/d8a1881e/src/functions/ducklake_compaction_functions.cpp)
also shows that candidate enumeration precedes the output-group limit and that files
with deletes are excluded. We qualify the installed build rather than assuming that
all current documentation applies identically to it.

## Migration

Fresh `Create` namespaces use authority v3. `Open` and dedicated reader admission
require v3. Lake tables and optional projection/reader-guard formats are unchanged.
The running application uses its old backend and needs no migration for this slice.

For retained authority v2 namespaces, stop **all** feature writers, readers,
publishers and supervisors, then call
`MigrateCompactionGate(ctx, db, namespace, binding)`. It checks binding/version and
atomically adds the empty gate column and promotes the version. Repeating against
v3 does not clear a gate. A v1 namespace first needs `MigrateSupervision` to v2.
Restart all feature processes on the new binary. Mixed-version rolling operation
is unsupported: old binaries do not enforce the maintenance gate.

No existing fixture schema is migrated or reconstructed on startup. Older evidence
and failed fixture data remain retained; tests create isolated new namespaces.

## Qualification

The gated implementation's [initial core run](../../testdata/measurements/compaction-gated-core.json)
passed. The direct test reduced both raw-record and marker tables from 20 active
files to one while verifying all 20 acknowledged snapshots, exact JSON, a live pinned
transaction, and subsequent deletion/recreation. Automatic scheduling and ownership
exclusion also passed. Expanded tests add real SIGKILL after token acquisition,
before native commit, and after native commit; they require conservative gate
retention across reopen. A PostgreSQL trigger tests failed gate release after a
successful merge, without allowing the failed owner to resume publication.

The load runner offers a separate `sustained-compaction` mode. It keeps the same
workload, admission limits, strict capacity thresholds, and independent exact-answer
oracle as `sustained`, and additionally requires automatic merge progress without
budget skips. `ActiveDataFiles` distinguishes current catalog file references from
all historical registered files. Neither metric is an object-store inventory.

```sh
docker --context colima-json-qualification compose --env-file /dev/null -f tests/architecture/compose.yaml build probe
go run ./cmd/runtime-qualify -context colima-json-qualification -mode sustained-compaction -workers 4 -timeout 4m -disposable -output /tmp/json-compaction-repeat.json
```

### Matched local load results

Both the [control](../../testdata/measurements/compaction-control-load.json) and
[automatic-merge](../../testdata/measurements/compaction-auto-load.json) runs passed on
the same normal image, `sha256:25b20fbb92020afafe881d1940e23bc8495b55b05d08b54efc5b28c203017c90`.
Same 60-second workload, four readers, 4-CPU/2-GiB probe limit, retained isolated
4-vCPU/8-GiB VM. No native build or other qualification workload ran alongside them.

| Measurement | Merging disabled | Automatic merging |
| --- | ---: | ---: |
| Completed queries | 480/480 | 480/480 |
| Completed write batches | 720/720 | 720/720 |
| Query p95, tenant A / B | 277 / 281 ms | 270 / 114 ms |
| Write acknowledgment p95, A / B | 8.43 / 7.32 ms | 7.84 / 10.18 ms |
| Final active data-file references | 691 | 98 |
| Final catalog-registered file bytes, including history | 2,833,178 | 2,403,872 |
| Actual object payload bytes in fixture prefix | 2,836,948 | 2,962,165 |
| Actual objects in fixture prefix | 2,761 | 2,744 |
| Probe-cgroup peak memory | 439,353,344 bytes | 473,448,448 bytes |

Both had zero rejections, expired requests, failures, supervisor publication retries,
or recorded OOM events. Both fully drained accepted publication and ended with zero
reader registrations. The automatic run made 12 maintenance checks, with five
successful merges and zero budget skips. All five merges were on `applied_batches`;
`current_records` had too few active candidates in this replacement-heavy workload.
Active file references fell about 86%, but this is not a raw-record scan speedup
claim. Latency differences between these small runs are observations, not a broad
performance guarantee or maximum-throughput measurement.

The [separate object inventory](../../testdata/measurements/compaction-object-inventory.json)
is especially important: actual object payload bytes were about 4.4% **higher** with
merging, even though registered file bytes were lower. Superseded objects remain.
The extra memory is also measured, not ignored. Prefix inventories exclude versioned
objects, filesystem allocation and replication; probe memory excludes PostgreSQL and
MinIO. These are not a full production storage bill.

The expanded normal-build suites passed [36 core tests](../../testdata/measurements/compaction-core-final.json)
and [7 reader fault tests](../../testdata/measurements/compaction-faults-final.json). Host
`go test -race ./...` and `go vet ./...` also passed. Native race verification uses a
separate image and is not included in the latency comparison.

Native race-instrumented verification also passed all
[36 core tests](../../testdata/measurements/compaction-race-core.json) and
[7 reader fault tests](../../testdata/measurements/compaction-race-faults.json), with no
reported data races, on image
`sha256:fea62dc275feeeed49fc7df267f135c970cb0952f78df5f9356fd9254829a64d`.
All supervised diagnostic containers were removed; data volumes, including failed
fixtures and intentionally blocked crash-test gates, remain intact. The original
application still reports ready and was not migrated or reconfigured.

## Next production gates

History and superseded objects still accumulate; merging may initially increase
physical usage. Replay markers and idempotency receipts remain unbounded. Finite
retention needs guarded access on every reader route, safe maintenance recovery,
explicit retained-history/retry contracts, and separately qualified expiration and
physical deletion. Larger/cold datasets, long soaks, many-tenant fairness, sustained
mutation of large files, and complete storage/service accounting remain open.
This work does not establish a 50-TB capacity or cost envelope.
