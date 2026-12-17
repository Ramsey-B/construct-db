> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Fenced native maintenance adoption

The [native compaction primitive](DISTRIBUTED_NATIVE_MAINTENANCE.md) now has a
passing **local staged-adoption implementation**. Trino still cannot commit
directly to guarded authoritative tables. Go adopts completed native output
through the existing catalog guard and publishes both table snapshots in one
PostgreSQL transaction. No new service or table-format fork is introduced.

This is implemented in the isolated `tests/fileplane` module, not wired into the
API writer or an automatic scheduler. `catalog_fenced_maintenance: true` in this
probe describes the tested protocol; `scale_qualified`, `retention_qualified` and
`automatic_maintenance` remain false.

## Protocol

1. Bind a maintenance plan to namespace, operation, tenant, and the exact raw and
   array metadata locations. Use a separate protocol digest from ingest plans.
   Require a single identity-tenant partition spec, disabled implicit manifest
   merging, and no delete-after-commit metadata cleanup.
2. Record a durable attempt and create private `fs_*` catalog aliases pointing at
   those exact base metadata objects. The aliases retain the original Iceberg
   table UUID/location; native output goes into the existing object-storage
   location. The guarded `fp_*` catalog pointers do not move during staging.
3. Submit native partition optimize once per alias/stage and durably record the
   query ID. On completion, validate and freeze the resulting metadata location,
   SHA-256, snapshot ID, query ID, plan digest, original base and owner epoch.
   Preserve schema/spec/sort definitions, properties, previous snapshots and
   references. Require one `replace` snapshot directly descended from the base,
   with the expected sequence number and recorded Trino query identity.
4. Before adoption, re-read the frozen candidates and verify their content and
   lineage. Then, in one short PostgreSQL transaction, lock the authoritative
   raw and array catalog rows followed by the domain row. Require both original
   catalog bases, both published bases, the same owner epoch, and no active
   competing operation. Set transaction-local operation/epoch/digest bindings.
5. Update both catalog pointers through the **unchanged** catalog trigger, which
   creates both commit receipts. Insert an immutable maintenance-publication
   receipt and update the published raw/array snapshot pair in that same
   transaction. Any failure rolls back all of these effects.
6. Reconcile uncertain commit outcomes by `(namespace, operation, digest)` receipt
   lookup, never by choosing the latest snapshot or scanning engine history.
   Later ingest does not alter the recovered result of an earlier operation.

Readers must continue to select and pin the pair from the publication registry.
Two arbitrary independent unpinned SQL reads can straddle a commit; this protocol
does not magically make them one snapshot.

The JDBC adapter installs existing engine-produced Iceberg metadata pointers;
it does not invent or reconstruct manifests, delete semantics or a table format.
Its transaction ordering follows the existing catalog-writer lock order, and no
object IO or native query runs while adoption holds database locks.

## Bounds and trust boundary

- Each metadata JSON read rejects beyond 1 MiB, before parsing. Validation of
  retained snapshots is linear in the metadata size, not a repeated history walk.
- Candidate planning rejects a 33rd FileIO open, Parquet access during planning,
  and aggregate opened metadata sizes beyond 1 MiB. These FileIO counters are
  not interchangeable with total S3 request/download counters.
- Selected inputs are limited to eight data/delete files and 4 MiB compressed;
  mixed/global and unsupported positional/vector delete coverage is rejected.
  These are qualification limits, not universal production sizing decisions.
- Alias creation, attempts and query submissions are non-retrying. Ambiguous
  staging is retained, not automatically resubmitted. A fresh attempt uses a new
  operation; if an old owner might still run, take ownership through the epoch
  fence first. No autonomous retry/reconciliation dispatcher is added here.
- Catalog access and object immutability are trusted service assumptions. This
  is not authorization against a malicious administrator or a replacement for
  restricting users/models from executing arbitrary SQL on private aliases.

The native engine retains responsibility for compaction's file-level semantics.
This adapter's checks bind its output to a specific operation/base; they are not
a general adversarial proof that arbitrary supplied Parquet equals its inputs.
The prior native probe verifies scoped IO and exactness; this fault fixture
verifies their integration with authoritative publication. Neither qualifies
schema/spec evolution, arbitrary table formats, or decoded-memory amplification.

## Passed fault tests

The [first fault run](../../testdata/measurements/fileplane-maintenance-adoption-faults.json)
passes ten integration checks. The
[strengthened repeat](../../testdata/measurements/fileplane-maintenance-adoption-repeat.json)
passes eleven, adding negative candidate bindings and a separate recovery child:

- Private staging leaves authoritative pointers and the published pair unchanged.
- Changed tenant scope, query identity, base, table definition or content hash is
  rejected without committing.
- While paused after the real raw-pointer UPDATE, other readers still see the
  old pair. An injected abort removes both pointer changes and all receipts.
- Owner takeover wins while an adopter is waiting inside its real database lock;
  the old epoch cannot subsequently commit.
- A real ingest replacement and explicit delete after staging invalidate the
  maintenance base. Old compacted data cannot resurrect the previous records.
- Direct native optimize against a guarded authoritative table remains rejected.
- A child commits adoption and exits before acknowledging success. A separate
  new recovery process returns the exact durable pair; replay is rejected.
- Original pinned raw/array snapshots remain exact.
- A later real Trino INSERT into the private alias does not move the authoritative
  pointer or change published query results.
- Subsequent normal ingest still works, and recovery of the older maintenance
  operation remains stable rather than drifting to that newer publication.

The repeat takes 3.40 seconds inside the job, with a 53,112,832-byte Go cgroup
peak under the unchanged 3-GiB cap. All engine identity/resource/no-restart gates
pass. This is a small fault-test fixture, not a throughput benchmark or sustained
mixed-traffic result. The initial failed report is retained: it caught comparison
of schema cache internals, corrected to semantic schema/spec equality.

Root `go test ./...` and `go vet ./...` pass. Nested-module
`go test -race -mod=readonly ./...` and `go vet -mod=readonly ./...` pass. Live
Compose tests use the regular binary; these are not live race-instrumented runs.
No existing dataset, image, volume or prior report was deleted in this change.

## Next scale gate: bounded history and repeated cycles

The [lifecycle follow-up](DISTRIBUTED_FILEPLANE_LIFECYCLE.md) now passes 20
replacement/compaction/expiration cycles with reader and unresolved-operation
protection, four retained snapshots per table, and retirement of 40 private
table-alias rows. Its 40-cycle extension fails at cycle 34 on array-manifest
growth. Logical history is bounded in that fixture; sustainable manifest and
physical-object lifecycle remain open. The guard is strengthened to reject
closed operations; no bypass is added.

Do not enable an unbounded maintenance loop merely because adoption is safe.
Private aliases and failed attempts also retain objects and catalog entries.
The next implementation must:

1. Bound retained snapshots/metadata bytes while protecting published pairs,
   pinned readers, staged candidates and unresolved commit outcomes.
2. Retire private aliases only after their writers are terminal or fenced from
   authoritative adoption. Never purge shared files through alias deletion:
   aliases and authoritative tables share UUIDs, locations and historical files.
   Fencing adoption alone does not stop object uploads. Physical reclamation
   additionally needs writer-completion and object-reachability proofs.
3. Admit separately bounded manifest consolidation and physical reclamation,
   preserving partition pruning. Disabling implicit merging forever is not a
   metadata lifecycle policy.
4. Run many maintenance/retention cycles alongside ingest and exact joins and
   aggregates under fixed resources; measure metadata bytes, latency, write
   amplification, backlog and cleanup liveness. Only then add autonomous dispatch.

Current limits fail closed rather than expanding automatically. They establish
safe rejection, not indefinite progress: lifecycle work is required before
claiming huge-environment operation. The generic JSON ingestion and LLM query
contracts are unchanged, and no new LLM accuracy claim is made by these tests.

## Reproduce

With the isolated distributed Compose cluster running, from the repository root:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-maintenance-adoption -disposable -output testdata/measurements/maintenance-adoption-new-run.json
```

Use a new output path. The host runner enforces the existing engine resource and
identity gates. The test uses fresh guarded fixtures and retains them as evidence.
