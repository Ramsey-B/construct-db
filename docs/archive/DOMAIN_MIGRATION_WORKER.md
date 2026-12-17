> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded physical-domain copy and catch-up worker

Status: implemented and locally qualified in the distributed candidate. The Go
worker copies live records into two private physical domains, survives an
interrupted publication, and continuously catches source changes. **It does not
activate children in copy-only mode or automatically choose/provision a split.**
The optional [verified activation controller](DOMAIN_ACTIVATION.md) now adds
automatic child profiling and an atomic ownership switch. No public HTTP
endpoints changed, no model is called, and no new storage/queue service was added.

## Implementation

`BeginDomainMigration` locks the source and fresh targets, verifies a complete
current ownership map and two exact child ranges, and compares their bounded
collection/projection registries. It enrolls immutable child claims without
making them current members. Ordinary Go writes and legacy database head writes
cannot publish into these private targets.

A PostgreSQL trigger coalesces each source head change into `(job, record hash,
latest revision)` in the same transaction as publication. This covers inserts,
replacements, explicit deletes, absent-record tombstones and unchanged-body
logical revision advances. It stores no raw payload or unbounded per-key history.
Tracking starts under the source publication lock, before the initial copy.

The initial copy advances an indexed head-hash cursor. Each step captures at most
64 authoritative heads and a source snapshot/route pin under that same lock.
The raw-body-plus-identity budget is 1 MiB. Each batch has its own consistent pin;
this is not a long-lived, globally frozen dataset. Changes and inserts behind the
cursor remain represented in the dirty queue. After the initial cursor reaches
the end, the same worker drains changed keys and continues polling for new ones.

Raw hydration uses historical routes and existing file admission before querying.
The worker compares raw byte lengths and content hashes against captured heads,
groups mutations by child, and persists exact operation IDs, bases and digests
before issuing target writes. Checkpoints contain metadata, not bodies. Payload
revisions in rewritten target files may differ; caller-visible logical revisions,
scoped identities, tombstones and exact raw bytes are preserved.

Worker sessions serialize per job. Durable worker tokens and fresh target writer
epochs fence stale attempts. Only the worker's internal context plus the exact
persisted operation/digest may publish to a private child. The authorization is
checked again in the final head-publication transaction. On restart, the existing
write receipts recover committed stages without rebasing or guessing success.

After every child publication, the worker verifies copied head metadata. A final
transaction advances the cursor, acknowledges dirty entries **only through their
copied revisions**, clears the batch and releases its source pin. A newer source
revision cannot be erased by an older copy's acknowledgement. A foreign key
prevents ordinary reader-pin release while a migration batch still references it.

Engine read submissions are recorded before submission and their query IDs are
persisted when observed. After interruption, a known terminal query permits a
retry. Missing/expired query history is **not** proof of termination: an uncertain
read retains its checkpoint and source pin instead of blindly resubmitting and
releasing data that another read might still use.

## Running locally

Candidate methods in `tests/fileplane`:

| Method | Purpose |
| --- | --- |
| `BeginDomainMigration` | Reserve a source and two already-created, compatible fresh children |
| `DomainMigrationStep` | Run/recover one bounded copy or catch-up batch |
| `RunDomainMigration` | Automatically poll and process work, including later source changes |
| `ReadDomainMigrationStatus` | Report phase, completed batches, pending changes and unresolved reads |
| `ActivateDomainMigration` | Verify readiness and atomically activate children; retries return the durable receipt |
| `RunDomainMigrationWithActivation` | Automatically copy, catch up, profile children and attempt verified activation |

After enrollment, run the existing-image Compose worker:

```sh
FILEPLANE_MIGRATION=your-enrolled-job-id \
  docker --context colima-json-qualification compose \
  -f tests/fileplane/compose.yaml --profile migration up -d migration-worker
```

Set `FILEPLANE_MIGRATION_ACTIVATE=1` to enable the verified activation controller;
the default `0` retains copy-only behavior. The service restarts unless stopped.
`FILEPLANE_MIGRATION_INTERVAL` defaults to
`5s` and accepts 25 ms through one minute. Idle polling performs a bounded,
read-only status probe; it does not continually advance authority epochs or query
the engine. Workers do not bootstrap schemas, enroll arbitrary existing data, or
silently scan all domains to choose jobs.

`caught_up_at_observation` means initial copying finished and no batch/change was
pending at that observation. A later write makes it false again. It does **not**
mean child catalogs are query-ready or grant permission to switch ownership.

## Qualification and boundaries

```sh
go run ./cmd/distributed-qualify -mode fileplane-migration -disposable \
  -output testdata/measurements/new-migration-run.json
```

[fileplane-migration-final.json](../../testdata/measurements/fileplane-migration-final.json)
passes ten live check groups. Seventy-three record identities across two
collections finish in four batches and five child publications in this run.
The independently checked final state includes exact raw JSON bytes, logical
revisions, deletes, absent-record tombstones, opaque IDs and collection isolation.
The fixture kills a real worker process after the first raw catalog commit,
recovers that exact receipt, and writes a newer revision during acknowledgement.
A separate background binary finishes copying and handles another source write
without a manually triggered step. Budget refusal, unknown-read pin retention,
private-target write refusal, busy-worker exclusion, idle polling and pin cleanup
also pass. The earlier successful report remains preserved.

Compatibility regressions pass: eight ownership-pin checks in
[fileplane-migration-ownership-regression.json](../../testdata/measurements/fileplane-migration-ownership-regression.json),
nine admission/recovery checks in
[fileplane-migration-admission-regression.json](../../testdata/measurements/fileplane-migration-admission-regression.json),
seven federation checks in
[fileplane-migration-federated-regression.json](../../testdata/measurements/fileplane-migration-federated-regression.json),
and thirteen projected-query checks in
[fileplane-migration-projected-regression.json](../../testdata/measurements/fileplane-migration-projected-regression.json).
Root tests/vet and nested race tests/vet pass. Engines were not restarted and the
unrestarted lifetime memory peak stays at 91.71%, below the unchanged 95% gate.
Only obsolete, rebuildable runner cache was reclaimed for disk space; stored data
and previous reports were retained.

The subsequent [activation and file-growth probe](DOMAIN_ACTIVATION.md) found
copy-induced file-budget refusal at 512 records / 34,596 raw bytes without
compaction. [Automatic target packing](MIGRATION_PACKING.md) now passes raw growth
through 4,096 records. [Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md)
now also passes complete child catalogs, activation and exact cross-child queries
at that rung. Profile scan cost/freshness under writes remains a scale gate.
This is a correctness test, not a throughput or 50-TB benchmark. Current limits:

- Two fresh, explicitly provisioned projected children; at most 32 matching
  scoped projection definitions, within the existing 64-domain query-space cap.
- At most 64 heads and 1 MiB of body/identity data per batch; emitted checkpoint
  JSON at most 256 KiB, with a separate 512 KiB PostgreSQL JSONB representation
  guard. No claim of support for every existing 4-MiB write through this worker.
- Existing raw inventory/per-slice limits remain, with combined batch hydration
  admission at 32 files / 8 MiB. Large or widely scattered source layouts may
  refuse; predicates/row limits do not bypass scan admission.
- Source retention, target file/manifest growth, copy IO amplification and
  catch-up throughput versus ingestion are **not scale-qualified**. A bounded
  loop does not itself remove those ceilings. The larger file-count/volume ladder
  must measure them before capacity claims, and may require file-oriented copy
  units and target compaction rather than repeated small publications.
- Dirty keys coalesce but total queue size still grows with the changed working
  set. Queue lag/backpressure, scheduling across many jobs and automatic split
  selection/provisioning remain unfinished.
- Unknown reads with no provable terminal outcome deliberately retain pins.
  Automatic recovery of that ambiguity, job cancellation and abandoned-job/pin
  reclamation are not implemented. No age-based unsafe expiry is introduced.
- Child projection/catalog readiness and atomic activation are now checked by
  the [optional activation controller](DOMAIN_ACTIVATION.md). Parent data is
  retained after cutover; safe parent reclamation remains unfinished.

No additional LLM accuracy or production-capacity claim follows from these tests.
