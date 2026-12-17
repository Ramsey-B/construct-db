> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Managed catalog generations and automatic reclamation

## Implemented scope

The app now opens storage through `records.OpenManagedCatalog`. It holds an exclusive
local owner lock throughout startup, HTTP serving, workers, and database close. On
Linux/macOS this uses a nonblocking OS file lock: competing managed processes fail
startup. Parent-directory symlink aliases are canonicalized; the lock inode is never
unlinked. This is a cooperative single-host protocol, not a distributed lease, an
NFS guarantee, or protection against programs that bypass the owner wrapper.

`CATALOG_REBUILD_ON_START=false` is the default. With `true`, startup recovers and
cleanly closes the selected source, builds a verified copy, reopens/closes that copy
using the same read-mode/bucket options, durably selects it, and only then exposes
the store to requests/workers. No manual endpoint/command is required once enabled.
That flag runs only on startup and is distinct from periodic reclamation below.

`CATALOG_RECLAMATION_ENABLED=true` is now the app/Compose default, with
`CATALOG_RECLAMATION_INTERVAL=15m`. Each idle-admitted pass considers catalogs from
16 MiB through the existing 256-MiB copy cap. A candidate must save both at least
1 MiB and 20% of the closed source file length. A one-hour attempt cooldown is
persisted in the catalog, including declined attempts, and survives restart.
These policy thresholds are constants in `DefaultReclamationConfig`, not another
set of app tuning knobs. Embedded callers can supply a validated policy.

The existing store gate gives foreground work priority at admission, then excludes
all reads, writes, queries, and other workers throughout the swap. Existing handlers
keep the same Store pointer and gate. New requests queue, cancel, or hit the existing
queue limit; they cannot touch the temporarily closed database. The worker has a
30-second work context plus a separate bounded 30-second reopen/recovery context.
These are not hard wall-time guarantees for native I/O. Requests and readiness may
time out during reclamation; this is not a zero-downtime multi-reader protocol.

Every path after source close resolves and reopens exactly `CURRENT` before
releasing the gate, including cancellation and errors. If reopening fails, the app
stops rather than serving a stale generation. Runtime read/bucket configuration,
optimizer configuration, and process telemetry are preserved. A failed recovery
may require external disk headroom before restart; disk admission is not bypassed.

The lower-level `RebuildCatalogCopy` remains copy-only. The new owner wrapper is
the only code here that activates its output. Embedded `Open`/`OpenWithOptions`
remain unmanaged for compatibility: never use them against a managed catalog or
one of its retired generations while a managed owner is running. Do not run older
application binaries against the legacy path after activation.

## Durable layout

`CATALOG_PATH` is now a logical identity, not necessarily the active physical file.
For a configured path `/volume/catalog.duckdb`:

```text
catalog.duckdb                      initial database; deleted after journaled retirement
catalog.duckdb.owner.lock           stable lock inode + initialized-format marker
catalog.duckdb.generations/
  CURRENT                          versioned JSON selecting exactly one generation
  RETIRE                           pending exact source/successor cleanup transition
  catalog-copy-<unique>/
    catalog.duckdb                 verified/reopened candidate or selected generation
  selector-pending-<unique>         ignored if an attempt did not finish
```

Initial adoption opens/closes the existing legacy catalog (or creates the first
catalog), syncs it, creates the generation directory, and durably writes `CURRENT`
with `{"version":1,"generation":"legacy"}`. An initialized marker in the stable
lock file prevents a missing generation directory from being mistaken for a fresh
legacy installation. An interrupted first initialization can deliberately fail
closed if it leaves the directory without a valid selector or a partial marker;
there is no automatic repair that guesses which data is authoritative.

The selector reader is limited to 4096 bytes, rejects unsupported versions/fields,
trailing JSON and unsafe generation paths, and requires an existing regular target.
The root, selected generation directory, selector, and selected database cannot be
symlinks. It does not create a missing selected database. Local catalog directories
must remain trusted: hardlink aliases, external renames, direct file edits, and
unmanaged writers are outside the coordination contract.

## Activation and restart rules

1. Acquire ownership; resolve and sync the currently observed selector directory
   before allowing writes. Recover the authoritative WAL through normal startup.
2. Close the source, build the bounded verified copy, and check reopening with the
   same storage options. Sync the candidate and its directory. Requests/workers
   have not started at startup, or are excluded by the store gate during a pass.
   A synced `RETIRE` journal records the exact source and successor before selection.
3. Write a unique pending selector, sync and close it, atomically rename it over
   `CURRENT`, then sync the containing directory. Only after this succeeds can the
   new store be returned to the application. Cancellation is checked before this
   selector transaction; once begun it finishes or returns an error, not rollback.
4. If any activation/startup step fails, return an error rather than serving a
   possibly ambiguous store. After the rename, never restore the previous pointer.
   On restart, use exactly the observed `CURRENT`, sync its directory, and recover
   that generation's WAL before serving. A process exit after rename but before
   directory sync is tested; actual power-loss durability depends on the filesystem.
5. Missing/corrupt selection metadata or a missing selected file stops startup,
   even when a plausible legacy file or newer-looking candidate exists. There is
   no newest-file scan and no stale fallback after writes to the selected catalog.

Successful journaled switches now delete the retired source automatically after the
selected database opens. They share bucket pointers; only the selected generation
may run maintenance. Retired catalogs are not independent backups: later archive
retention can remove their referenced data.
Reopening a candidate checks startup compatibility, not every remote archive.
Normal query/archive integrity checks still apply after activation.

## Bounds and operating cautions

The existing copy limits apply: 256-MiB source, 128 tables, supported main-schema
objects only, and an output-filesystem admission heuristic of twice the source
length plus 64 MiB. Normal startup disk admission applies as well. These are not
reservations, hard memory/temporary-space limits, or a production-scale strategy.

Four `catalog-copy-*` entries block another copy attempt. The active generation,
unknown old copies, and partial candidates all count. Normal completed transitions
remove their predecessor, so they do not accumulate indefinitely. Unjournaled
outputs from a failed copy and generations left by older versions are intentionally
not deleted by name scanning. They can exhaust the guard and require explicit
offline inspection; neither periodic maintenance nor startup guesses ownership.
Disabling copying does not roll back selection and does not disable resolution of
an existing cleanup journal. Selector/journal temporary files from crashes still
need a separate bounded orphan policy. No hard total-disk bound is claimed.

The savings gate applies to periodic work, not the explicit startup rebuild flag.
Copying temporarily needs both generations and working space. Successful retirement
unlinks only the exact old local database and an optional empty WAL; normal bucket
retention remains independent. Permanent unlink has no automatic undo or stale-file
rollback. This is still a small-catalog prototype, not a 50-TB reclamation strategy.

## Restartable retirement and declined copies

`RETIRE` names exactly one source and successor; no second transition starts while
it remains unresolved. After opening the selected generation, cleanup rereads
`CURRENT` and requires agreement with the opened database. If source is still
selected, the successor was not committed (or failed the savings gate) and only that
candidate is removed. If successor is selected, only the old source is removed.
Any third selection, malformed journal, symlink, unexpected directory entry, or
nonempty target WAL stops cleanup. Unknown files are preserved, not recursively
removed. An interrupted candidate that could not close cleanly may require inspection.

Cleanup validates targets, removes only the catalog and optional empty WAL, removes
the now-empty generated directory (never the legacy parent), syncs the relevant
directory, then removes and syncs the journal. Missing already-deleted targets are
accepted so restart can finish an interrupted deletion. No archive object is
deleted by this protocol. A current target is never eligible. Failures before a
retirement journal is durable may leave an untracked candidate; it is not guessed
safe merely because its name begins with `catalog-copy-`.

Backups/moves must preserve the selected catalog and any WAL, the selector directory,
the ownership marker, and required bucket data consistently while offline. Do not
copy only the old `CATALOG_PATH` file, remove lock/selector sidecars to force startup,
edit `CURRENT`, or activate a retired file as an ad hoc rollback. Damaged sidecars
require explicit offline recovery with known authority; an automated recovery tool
is not implemented. Close failures retain the owner lock until process exit.

`GET /v1/storage/status` continues to report sizes for the actually opened catalog.
No new endpoint, response field, external service, or model dependency was added.

## Verification

On 2026-09-09, the full host race suite, focused managed-catalog race tests, and
`go vet -tags=livemodel ./...` passed. The full Linux Compose suite also passed
against a freshly compiled binary using the optional tmpfs overlay, including
both ordinary process restart and MinIO-backed catalog activation/restart tests.
The existing application container/volume was not migrated or replaced in this run.

The subsequent automatic-maintenance implementation passed the full host race suite
and final focused race/static checks. Linux record/API/planner suites passed, and
all process/MinIO tests passed after correcting the timer fixture to retain interior
free space across startup and compare exact canonical JSON rather than a particular
decimal spelling. Final Linux periodic-reclamation/history tests also passed.
`TestProcessPeriodicCatalogReclamation` uses the real timer, default size/savings
thresholds, a 50-ms test interval, and no manual reclamation call; it verifies
automatic activation, deletion of the retired source, exact payload reads, and
cooldown across multiple ticks.

Additional tests cover a foreground request timing out safely while the database
is closed under the gate, stable Store identity, runtime routing preservation,
declined-copy cleanup, post-rename errors, fatal recovery without stale reads, and
subprocess exits during deletion and directory syncing. Bookkeeping tests verify
rollback/idempotent totals, retry preservation, unsafe-history retention, and
150 acknowledged synthetic jobs shrinking to 134 then 128 on automatic bounded
passes without changing cumulative totals. Temporary test catalogs were deleted
by retirement tests; existing application data was not deleted or redeployed.

`TestManagedCatalog*` covers activation with cold/pending records, exact decimals,
correlated arrays and retries; ownership conflicts and parent aliases; repeated
restart; missing selected files/directories; malformed selectors; canceled startup;
interrupted initialization; and retained-candidate admission limits.

Subprocess tests exit after source close, verified copy, candidate reopening,
selector sync, selector rename, and selector directory sync. They check the selected
generation after restart and subsequent writes. Another exits after a new-generation
write without closing DuckDB, then checks that restart recovers the acknowledged
write from the selected generation's WAL. These are process-exit tests, not a
simulation of every filesystem/device failure or power loss.

`TestProcessCatalogActivationAndRestart` runs the actual app, publishes/evicts via
MinIO, enables one startup activation, then disables rebuilding for later restarts.
It checks cold reads, replay, field retrieval, exact/correlated arrays, counts,
and learned index summaries across those restarts.

```sh
go test -race ./internal/records -run '^TestManagedCatalog' -count=1
docker compose --profile test build test
docker compose --profile test run --rm --no-deps test
```

`tests/compose.tmpfs.yaml` is an optional test-only overlay for constrained Docker
backing disks (`-f compose.yaml -f tests/compose.tmpfs.yaml`). It puts temporary
test/build files on a 1-GiB tmpfs; it does not test named-volume crash durability or
change the application volume. For tests from source without another image build,
mount the repository read-only at `/src`, build `/tmp/json-query`, and set
`TEST_APP_BINARY=/tmp/json-query` when invoking the tests in that container.

## Completed maintenance bookkeeping

Archive maintenance now retains the most recent 128 completed jobs and prunes at
most 16 older eligible jobs per pass, including passes with no new archive job.
This is a recent-history target, not a global metadata quota: pending, referenced,
or insufficiently acknowledged jobs remain, and a newly completed job can remain
until the next pass. The 128-job window is global, not per tenant.

Eligibility requires terminal status, no staged maintenance rows, all expected
three-object GC acknowledgements, and no referenced revision, live publication, or
pending-job dependency on GC targets. The transaction folds cumulative completed,
expired-row/byte, and deleted-object totals into `maintenance_status`, removes the
job/input/acknowledgement details, and removes unreferenced retired publication
rows plus their stale derived summaries/sizes. Current publications, exact retry
responses, tombstones, records, and query-workload learning are unchanged. Counters
and deletions commit together, preventing loss or double counting on retry.

Pruning performs no object deletion and is skipped when disk admission is already
under pressure, so archive recovery remains runnable. Mid-transaction admission
failure rolls pruning back. Retry ledgers are deliberately not expired: bounding
them requires a separately agreed retry-window contract. Tenant/schema/profile
growth also remains independent of completed-job retention.

## Next correctness gates

The app is now deployed and [named-volume validation](NAMED_VOLUME_VALIDATION.md)
checks bursty concurrent traffic, automatic activation, SIGKILL/restarts and a
fresh container reading the same volume. It also exposed a limitation: background
reclamation can remain deferred under continuous foreground saturation. The
successful run includes an explicit idle window and is not a bounded-progress or
power-loss proof.

- Fault-injected sync/rename/open failures and stronger durability testing on the
  actual named-volume storage class; explicit recovery tooling for first-init
  interruptions or damaged selection metadata.
- Bounded orphan recovery for unjournaled outputs and crash-left temporary metadata;
  hard workspace reservations and larger-scale/high-water testing.
- Longer availability/latency soaks and a bounded-progress scheduling policy under
  sustained foreground load, beyond idle admission and a fixed cooldown.
- An explicit retry-window policy before expiring retry history, plus independent
  bounds for schema/profile/tenant growth.
