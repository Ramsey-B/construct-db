> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Repeated updates and verified offline catalog copies

## Outcome

The twelve-cycle experiment extends [DISK_GROWTH.md](DISK_GROWTH.md): physical
catalog sizes fluctuate within a range in these small fixtures, rather than growing
on every cycle. A fresh, verified copy is smaller while retaining every persisted
row. Neither result establishes long-term bounded storage or 50-TB readiness.

The implementation adds an experimental Go `records.RebuildCatalogCopy` helper.
It does not replace the running catalog, delete source files, change retention,
add a service, or schedule automatic rebuilding. No new HTTP endpoint or app
configuration is needed. Existing automatic archive eviction/retention is unchanged.

Follow-up: [managed catalog generations](CATALOG_GENERATIONS.md) now add exclusive
ownership, durable selection, and opt-in **startup-only** activation around this
helper. The helper itself remains copy-only; the initial activation version retained prior generations.
The measurements below predate that activation layer and remain unchanged.

Subsequent work adds periodic gate-protected activation and journaled exact-target
retirement in the managed owner, plus completed-maintenance-history pruning. See
[the current protocol](CATALOG_GENERATIONS.md). The lower-level copy helper and
these historical measurement observations are unchanged.

## Experiment and reproduction

Two fixtures each contain 128 current records with seeded pseudo-random blobs
(256 or 4096 base64 characters), a precise decimal, and correlated object-array fields.
Each of twelve cycles replaces all records, archives and evicts the raw payloads,
retires prior revisions with zero retention, explicitly checkpoints, and records
physical sizes and every persistent table's row count. Every fourth cycle closes
and reopens the catalog. Finally, a separate catalog copy is built and reopened.

```sh
JSON_STORAGE_DISK_STEADY=1 go test ./internal/records -run '^TestDiskSteadyStateAndRebuild$' -count=1 -v
docker compose --profile test build test
docker compose --profile test run --rm --no-deps -e JSON_STORAGE_DISK_STEADY=1 test go test ./internal/records -run '^TestDiskSteadyStateAndRebuild$' -count=1 -v
go test ./internal/records -run '^TestReclaimedCopy' -count=1
```

Tests use disposable temporary catalogs and local archive files, not application
or MinIO volumes. They need no credentials or model calls. `DISK_STEADY` JSON lines
record checkpoint/reopen/copy samples; the flag enables only this test, not an app
policy. Measurements are observations, not byte-exact golden expectations.

## Recorded measurements (2026-09-09)

Each row compares the cycle-12 reopened source with the reopened candidate.
MiB means 1,048,576 bytes. The range covers checkpoint samples for cycles 3–12,
not transient peaks. All recorded phase samples have zero resident payload bytes
and zero WAL length.

| Platform | Blob characters | Cycles 3–12 DB range (MiB) | Final source (MiB) | Copy (MiB) | Reduction |
| --- | ---: | ---: | ---: | ---: | ---: |
| darwin/arm64 | 256 | 15.012–17.012 | 16.262 | 9.012 | 44.6% |
| darwin/arm64 | 4096 | 15.012–17.512 | 15.512 | 9.012 | 41.9% |
| linux/arm64 | 256 | 15.012–17.012 | 15.012 | 9.012 | 40.0% |
| linux/arm64 | 4096 | 15.262–16.762 | 16.512 | 9.012 | 45.4% |

Both platforms used DuckDB v1.4.5; host Go was 1.24.1 and Linux Go was
1.24.13. All 64 phase samples, including allocated bytes, internal block counts,
and table row counts, are in
[disk-steady-state-baseline.json](../../testdata/measurements/disk-steady-state-baseline.json).

These sizes reflect a small catalog with substantial fixed/table-level overhead.
They must not be extrapolated into a per-record 50-TB cost estimate. The copied
catalog has zero reported free blocks but still contains all retained bookkeeping.

Verification also passed the host race suite and Go vet, and the Linux record/API/
planner unit suites. Running Linux process tests concurrently with the measurement
temporarily crossed the configured 512-MiB free-space floor; the guard rejected
startup/optimizer work as designed. Process integration tests then passed separately
after temporary measurement storage was released, without lowering the guard.

## What verification covers

Before declaring success, the builder compares both directions using `EXCEPT ALL`
for every table, preserving duplicate multiplicity and nulls. It also compares
table definitions, ordered columns/defaults/nullability/types, constraints, and
indexes. Physical allocation and catalog object identifiers are deliberately not
compared. All service metadata remains: pointers, revisions, profiles, summaries,
retry responses, optimizer state, and maintenance bookkeeping. This is not a
selective export of current heads.

Tests check source-file hashes before/after copying, point reads, exact decimal
predicates, correlated array filtering, grouped array counts, deleted-record
absence, retry replay, field catalogs, payload accounting, and subsequent writes.
The larger fixture compares all 128 current canonical payloads after reopening.
Fault cases remove/change rows, change duplicate multiplicity, remove an index,
cancel, and terminate a subprocess after copying. These cases cannot produce a
successful verified result; interruption at that tested point leaves no completed
filename, and a fresh retry succeeds without changing the source.

Reopening a copied indexed catalog exposed a startup migration that redundantly
altered an already-nullable payload column. Startup now inspects nullability first,
avoiding DuckDB's dependent-index error without dropping the index.

## Offline builder contract and limits

The caller must stop the source owner cleanly first. The builder requires a regular,
non-symlink source, rejects a nonempty WAL, and attaches the source read-only. This
is not a cross-process maintenance lease or a safe online snapshot protocol.

Sources are capped at 256 MiB and 128 tables. The supported catalog contains only
main-schema tables/indexes; additional schemas, views, sequences, user-defined
types, and macros are rejected rather than silently excluded from verification.
The output parent must exist and have at least twice the source file length plus
64 MiB available. This is an admission heuristic, not reserved space, a memory
bound, or an estimate of all temporary/decompressed work.

The helper creates a private `catalog-copy-*` directory, copies into
`candidate.partial.duckdb`, verifies it, checkpoints/closes it, syncs the file,
renames it to `catalog.duckdb`, and syncs the private directory and parent. It
never overwrites a caller-supplied destination. Errors leave any partial output
for inspection; there is no automatic deletion. An error after the rename can
leave the final filename too: filename presence alone is never a success signal.
Callers must require a nil error and `Verified=true` from the completed call.

`Verified` means catalog equivalence at comparison, not archive availability,
future freshness, or permission to activate. The helper does not read the bucket.
Both catalogs point to the same archives, so do not run independent maintenance
against both. A copy is not bucket-only recovery, a self-contained backup, or a
rollback target after the active generation receives new writes. Copies can be
larger; no minimum-savings gate is implemented.

DuckDB documents fresh database copying as one reclamation option; `VACUUM` is not
a file-shrink solution. See its [reclamation documentation](https://duckdb.org/docs/current/operations_manual/footprint_of_duckdb/reclaiming_space)
and [COPY FROM DATABASE semantics](https://duckdb.org/docs/lts/sql/statements/copy).
Tests exercise the repository's actual DuckDB v1.4.5 runtime, not an assumption
that every behavior of the latest documentation applies to this version.

## Activation design and remaining work

The [managed activation implementation](CATALOG_GENERATIONS.md) now covers exclusive
ownership, durable selection, process-interruption checks, periodic store-gated
switching, and exact journaled retirement. The design below is retained for context;
the linked document describes current limits and remaining storage-class validation.

1. Introduce an explicit durable active-generation pointer and startup resolver.
   Quiesce foreground mutations and background workers under exclusive ownership;
   close the source cleanly and keep it frozen throughout copy and activation.
2. Admit workspace, build/verify a private candidate, and validate reopening with
   the same archive configuration. Require a meaningful savings threshold and
   bounded work/retry/cooldown policies before scheduling repeated copies.
3. Sync candidate and generation metadata, then durably switch authority exactly
   once. Startup must resolve only committed generations, never the newest filename
   or an abandoned partial directory. Fault-test every durability boundary.
4. Retain the prior generation until activation is confirmed. Rollback is permissible
   only before new writes on the new generation; afterward the old one is stale and
   cannot be an automatic fallback. Ensure only one generation runs maintenance.
5. Delete only an explicitly retired, unreferenced generation under exclusive
   ownership. Test restart, cancellation, low space, and failures during cleanup.

Autonomous maintenance is now implemented by the managed owner; this lower-level
copy-only helper still does not activate or delete catalogs on its own.

## Separate scale work

Copying preserves logical bookkeeping growth. After twelve cycles the fixture has
128 heads/revisions/profiles and one current archive, but 23 flush-batch rows,
11 maintenance jobs, 22 maintenance inputs, and 66 maintenance-GC rows. These rows
survive copying. The later bounded-history implementation now checks terminal jobs,
GC acknowledgements, and active references before pruning old completed detail,
while preserving retry barriers and cumulative counters. Its 128-job recent window
does not change these earlier twelve-cycle observations.

Twelve cycles are not a steady-state proof. These fixtures omit meaningful tenant,
schema, retry-key, description, and workload diversity. Phase samples miss peak
WAL/spill/output space; the Docker run uses a disposable container writable layer,
not the application's named volume. Longer soak tests, realistic mixed workloads,
high-water measurements, interruption at each activation boundary, and named-volume
storage tests remain necessary. Fresh copying temporarily requires both catalogs
and does not reclaim retained logical rows or bucket data.
