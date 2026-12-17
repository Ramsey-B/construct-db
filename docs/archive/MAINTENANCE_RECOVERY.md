> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Completed-maintenance recovery and cleanup preview

Follow-up: [deployment capability roles and the reader broker](DEPLOYMENT_CAPABILITIES.md)
now remove lake credentials from the isolated API transport. Unknown native work,
orphan generations, privileged-reader lifecycle and physical deletion remain open.

Implemented in the isolated replacement backend. No new service, model, dependency,
public endpoint, or change to the running `/v1` application. This is a partial
retention milestone: completed compaction handoffs can recover automatically;
unknown native outcomes and unguarded-reader access still block physical cleanup.
**No objects or snapshots are deleted by this implementation.**

## What can recover automatically

A process timeout or apparent death is not enough evidence to clear a maintenance
gate. The owner may have native or remote work still in flight. Rather than guessing,
the new opt-in `MaintenanceRecovery` records confirmed native completion separately
from releasing the existing maintenance gate.

The single-row journal follows:

```text
executing → completed → released
                └────→ recovered (authority epoch advanced)
```

`beginMaintenance` commits the gate and `executing` journal state in the same
PostgreSQL transaction, bound to the same random token, binding, and owner epoch.
After native commit succeeds, or a no-op rollback succeeds, the owner durably marks
the journal `completed`. Only then does it attempt the existing gate release, now
atomic with marking the journal `released`.

If the process dies after recording completion, or release fails, a new configured
supervisor runs `RecoverCompleted` automatically after acquiring leadership and
before claiming a native ownership epoch. Recovery locks the same control row,
requires an exact journal/gate match and completion timestamp, and atomically:

- Clears that gate only.
- Advances the PostgreSQL authority epoch to invalidate the old owner.
- Marks the journal recovered and increments its recovery counter.

Normal `Publisher.Acquire` must still activate the new native fence before publication.
A paused old owner cannot release a newer gate when it resumes. Two concurrent
recovery attempts cannot both succeed. Repeating after recovery is a no-op. Unknown
recovery-commit responses can be resolved by rereading durable state.

The proof concerns **finished compaction**, not termination of its entire process.
An old process may still be alive; after this completion point its only remaining
maintenance action is capability-checked release. This does not authorize recovery
of unknown work, reader registrations, reader drains, or destructive cleanup.

## What remains blocked

SIGKILL before the completion record commits—including immediately after native
commit but before recording it—leaves an `executing` journal and a closed gate.
An uncertain completion-record write may or may not have committed: only a matching
durable `completed` state permits recovery. Missing/mismatched proof fails closed.
Legacy gates with no journal are not adopted. Installing the feature cannot reset
an existing gate or recreate a lost journal. Database errors never become evidence
that work finished.

Generic recovery of unknown native operations still needs generation-bound
process/container fencing **and** resolution of catalog-side operations that may
outlive the client connection. A PID lookup, disconnected session, elapsed grace
period, or user-supplied `terminated=true` is not that protocol. No such bypass was
added. A journal write/release failure stops the current supervisor; its normal
service lifecycle must restart it after transient faults. This feature does not
add a deployment restart controller.

## Installation and interface

The base authority remains v3. This is an explicit additive journal installation,
not another base schema migration. Stop the domain's feature workers first:

```go
err := authority.InitializeMaintenanceRecovery(ctx, store) // once; fails if already installed
// Handle err before proceeding.
recovery, err := authority.OpenMaintenanceRecovery(ctx, store)
// Handle err, then configure the publisher before any operations start:
publisher.Recovery = recovery
worker, err := authority.NewSupervisor(publisher, cfg)
// Handle err, then worker.Run(ctx) uses startup recovery automatically.
```

Configure all maintenance-owning processes consistently. A nil `Publisher.Recovery`
retains the previous conservative gate behavior. `Open` validates the journal version
and binding. No startup path installs, migrates, or repairs authoritative state.
The recovery object must belong to the same `Store` as its publisher.

`Status(ctx)` exposes the current phase/epoch, completion timestamp, aggregate recovery
count and last recovery timestamp—never the private token. One row is reused per
domain, so journal rows do not grow per merge. This is durable latest-state evidence
and a counter, **not a complete historical audit log**. Native-engine usability still
has to be established independently; the journal is not permission to reuse a poisoned
engine after an unknown native error.

## Bounded, read-only cleanup preview

`Store.PreviewCleanup(ctx, config)` reports old catalog-scheduled files plus reader
and maintenance state in one read-only PostgreSQL repeatable-read snapshot.
Defaults are a 48-hour minimum age and 256 returned files. Configuration permits
1 hour–365 days and 1–1,024 files. A one-row lookahead reports truncation; each
returned path is limited to 4,096 bytes, with oversized/malformed values rejected.
These bounds limit returned data, not PostgreSQL scan/sort cost.

The preview neither invokes native cleanup nor inventories the bucket. The pinned
[native cleanup implementation](https://github.com/duckdb/ducklake/blob/d8a1881e/src/functions/ducklake_cleanup_files.cpp)
collects all matching files during binding; applying an outer `LIMIT` does not bound
that allocation. Its destructive path also removes objects before removing their
scheduled metadata. It cannot be treated as an ordinary rollback-safe transaction.

Returned relative/absolute paths are catalog evidence only: they are not resolved,
converted to shell commands, or handed to an object-delete API. The preview includes
the cutoff, truncated flag, reader-gate state, registered-reader count, and whether
maintenance is active. Overdue registrations still count. It requires a valid installed
reader guard; missing guard metadata is an error, not an empty reader population.

`DeletionAllowed` is **always false**, including when the reader gate is closed and
there are no registrations. The result is observational, not a lease or a deletion
capability. The subsequent [reader-boundary work](READER_PATH_ENFORCEMENT.md) routes
`Read` through registered workers and disables direct session APIs in normal builds.
Reference-test engines, generic native access and external credentials remain outside
that library boundary. Before cleanup, all data-reading routes must be enforced
behind a guarded boundary. DuckLake itself delays retired-file deletion
because active readers can still refer to old objects; see its
[cleanup documentation](https://ducklake.select/docs/stable/duckdb/maintenance/cleanup_old_files).

## Verification and next steps

Tests exercise real SIGKILL before native commit, after native commit, and after
durable completion; automatic supervisor recovery; a live paused former owner;
concurrent recovery; failed release and failed recovery; mismatched journal evidence;
and repeated journal reuse. Preview tests cover age filtering, truncation, open/closed
reader admission, overdue registrations, and refusal to authorize deletion.

The `sustained-compaction` qualification now installs this journal and records a
released final phase, while retaining the same 480-query/720-write workload, exact
answer oracle, and strict capacity gate. Older reports predate this installation.
The expanded [normal core run](../../testdata/measurements/recovery-preview-core-final.json)
passed all 41 top-level tests, including failed/concurrent recovery and mismatched
proof. The earlier [initial core run](../../testdata/measurements/recovery-preview-core-initial.json)
also passed its initial subset.

The first [reader-fault run](../../testdata/measurements/recovery-preview-faults.json)
exposed an existing harness race: the parent read the readiness file between its
creation and the PID write. The harness now writes a private temporary file and
renames it into place after close. It does not ignore malformed readiness data or
weaken admission assertions. The [corrected fault suite](../../testdata/measurements/recovery-preview-faults-fixed.json)
passed all seven tests. The failed report and its fixture remain retained.
Host `go test -race ./...` and `go vet ./...` passed, including the atomic-ready helper.

The [journal-enabled sustained run](../../testdata/measurements/recovery-compaction-load.json)
passed the unchanged local gate: all 480 queries and 720 write batches completed,
with no queue/capacity rejections, expired requests or failures. Query p95 was
272.10 ms for tenant A and 94.91 ms for tenant B; write acknowledgment p95 was
8.15 / 8.12 ms. It made five merges in 12 checks, with zero budget skips, zero
publication retries and final journal phase `released`. The fixture's 722 total
batches (including two seed batches) fully published, with no pending backlog and
zero remaining reader registrations. Final active data-file references were 96.

That normal image is
`sha256:fafabf19d480488edbc128f6b6680203d17faccd790e9e2a84c8718d71525f3f`.
Probe-cgroup peak memory was 490,528,768 bytes (about 468 MiB); PostgreSQL/MinIO
memory is excluded. This is another small local regression run, not a long soak,
50-TB qualification, physical reclamation result, or full service-cost measurement.

Final native race-instrumented verification passed
[41 core tests](../../testdata/measurements/recovery-race-core.json) and
[7 reader-fault tests](../../testdata/measurements/recovery-race-faults.json), with no
reported races. Both used image
`sha256:057bd418807b93c83a7428b736ddb8b72259d2415a6eb34d2874e067220fa400`.
The separate race image was not used for the latency measurement. All probe reports
record their runtime/image identity and diagnostic-container cleanup. Fixture data,
including deliberately blocked gates and damaged-proof cases, was retained. The
original application's readiness endpoint still reports ready; it was not migrated.

Remaining work before physical reclamation:

1. Enforce guarded access for every data reader, including point reads, profiling,
   maintenance readers, backups and restores; eliminate bypass credentials.
2. Design and qualify fencing/recovery for unknown native operations and orphaned
   readers. Do not substitute this completed-handoff protocol for termination proof.
3. Bind reader drain, maintenance ownership, exact candidate paths and deletion
   progress into a resumable bounded cleanup operation. Revalidate candidates; a
   preview is not a durable execution plan. Test partial object deletion and retry.
4. Separately define finite snapshot history and receipt/marker retention, preserve
   publication/recovery watermarks, and prove physical byte bounds over long churn.

Until those gates pass, merging still retains superseded objects. This milestone
does not solve 50-TB storage economics or claim that garbage collection is enabled.
