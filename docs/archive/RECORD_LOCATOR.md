> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Snapshot-bound record location

Status: isolated implementation and local qualification, **not wired to `/v1`**.
The [locator-backed publication follow-up](LOCATED_INDEX_PUBLICATION.md) now
connects this mechanism to the selective qualification publisher, including
raw/typed/index changes and automatic pending-delta reconciliation. The original
measurements below precede that integration. This addresses finding a small set of
changed parents without scanning an ever-growing source. It does not solve broad
analytical queries, arbitrary LLM accuracy, or qualify the system at 50 TB.

## Mechanism

Use the existing PostgreSQL service for a versioned B-tree lookup:
`(source, tenant, opaque record ID, publication revision) -> placement key`.
Keep an explicit `BIGINT` placement column in the lake source. A fenced publisher
must allocate non-reused placement ranges to write batches, with a new key for
each replacement. The qualification assigns disjoint ranges to serialized batches;
a durable, fenced range allocator is **not implemented by this locator**.

The placement column is physical metadata, not a user schema requirement and not
something the LLM needs to discover. Values, arrays and relationships remain in
the existing logical query layer. This does not introduce embeddings, a graph
database, or another service.

Do not use DuckLake's virtual `rowid` as the pruning key in the pinned bundle.
The first experiment returned correct rows but read all 50 files for eight nearby
or eight dispersed row IDs, around one second per query. Its change-feed function
also did not expose the expected virtual row-ID column. The failed evidence is
retained in `testdata/measurements/scale-locator-primitive.json`.

[DuckLake documents stable row lineage](https://ducklake.select/docs/stable/duckdb/advanced_features/row_lineage)
and [snapshot change feeds](https://ducklake.select/docs/stable/duckdb/advanced_features/data_change_feed),
but stable identity is not evidence of file pruning or API compatibility with our
pinned extension. The stored placement column works as an ordinary change-feed
column in the tested bundle. Reads stay through DuckLake; direct Parquet reads
that bypass snapshots/deletes are not used.

## Publication and read protocol

1. Pin the lake snapshot and read its source publication revision.
2. Resolve only the requested IDs, at that **exact** revision, in PostgreSQL.
   A repeatable-read transaction checks a completed-generation marker and resolves
   version intervals. Requests/pages are capped at 1,024 IDs.
3. Apply tenant and placement predicates to the lake table in the pinned read.
   Verify all returned IDs/keys against the lookup and reject missing, duplicated,
   or mismatched located rows. A missing mapping means absent only when coverage
   for that exact source/tenant/revision is complete.
4. The writer commits source changes and the source revision together in the lake.
   It then atomically closes prior locator intervals, inserts new live mappings,
   and publishes the completed-generation marker in PostgreSQL.
5. Between those commits, readers of the new revision receive
   `ErrLocatorUnavailable`: use a snapshot-correct bounded fallback or refuse.
   Never convert that error into a zero count or "record not found."
6. Old pinned readers resolve old locator intervals even after a replacement or
   deletion. Compaction must preserve placement values. GC of old intervals/files
   must follow reader leases, not a guessed retention interval.

This is **not a distributed transaction**. The locator rejects stale previous
revisions and rolls back a failed delta. A production coordinator must durably
reconcile the lake commit with its pending locator delta before publishing the
next generation, including ambiguous commit acknowledgments. Automatic crash
recovery and lease-aware locator GC are not yet implemented here. Arbitrary writes
outside the publication protocol invalidate its completeness guarantee.

`internal/authority/locator.go` provides explicit creation/opening, initial bounded-
page backfill, bounded delta publication and exact-revision resolution. Opening
checks the immutable table binding. Initial backfill checks its expected count,
rejects duplicate IDs/placement keys, rolls back failed streams, and collects
PostgreSQL planner statistics automatically before publishing coverage. Its
callback must stream the entire pinned source and obtain the expected count from
that same snapshot; count equality alone cannot prove an untrusted stream complete.

Initial backfill is still one PostgreSQL transaction. Long-running 50-TB builds
need resumable staging and an atomic final generation switch. Do not extrapolate
the one-million-entry transaction into a production backfill strategy.

## Initial measurements

Fixed local limits: four CPUs, 2-GiB probe container, two native threads and 256-MB
managed memory per engine. The latter is not an RSS limit. PostgreSQL and MinIO
are outside the probe container limit. Fixture: one million roughly 1-KiB JSON
records, 50 source files, 20,000 records per ingestion batch, one populated tenant.
Data are within VM/cache scale; this is not a beyond-cache test.

`scale-locator-stored-key.json` first demonstrated one file for eight nearby IDs
and eight files for eight dispersed IDs. `scale-locator-versioned.json` adds the
actual million-entry PostgreSQL lookup and lifecycle tests:

| Request | Direct opaque ID filter | Stored placement filter |
| --- | ---: | ---: |
| 64 nearby IDs | 32 files; 822.5 ms | 1 file; 62.9 ms |
| 8 dispersed IDs | 12 files; 234.9 ms | 8 files; 152.9 ms |

These are single, ordered observations, not latency percentiles or cold-cache
comparisons. A location key narrows file selection, **not necessarily row decoding**:
the eight dispersed lookups still read roughly 171 MB in that profile. The direct
ID and locator paths returned identical identities; later qualification also
compares complete payload bytes.

Initial backfill took 8.9 seconds and its locations table plus three indexes used
267,419,648 bytes, approximately 267 bytes per short-ID record before churn. This
excludes WAL, replication, backups, auxiliary tables and old locator versions.
Record count and identifier sizes matter more than a headline raw-data TB figure.
At a billion comparable records, linear metadata sizing alone would be roughly
267 GB, **not** a throughput/capacity prediction. The current layout is not a cheap,
unbounded single-PostgreSQL-node solution for tens of billions of small records.
Long composite text keys also need a bounded key representation before general
production use; PostgreSQL index tuple limits can reject large combinations.

The initial post-build lookups took 241/321 ms without explicit backfill statistics.
The follow-up adds automatic `ANALYZE` and an actual indexed-plan qualification;
do not attribute those initial timings to a particular scan plan without a profile.

## Final local qualification (2026-09-15)

`testdata/measurements/scale-locator-bounded-retry.json` passed in 28.6 seconds,
with image `sha256:dd2099aec949e330ed5446d06855bae0ffa3f32ecef6442e783031ad934d51ea`.
Peak probe cgroup memory was 907,071,488 bytes. This includes engines/Go/cache in
that container, not PostgreSQL or MinIO. The managed per-engine limit stayed 256 MB.

| Request | PostgreSQL resolve | Direct ID lake read | Placement lake read |
| --- | ---: | ---: | ---: |
| 64 nearby records | 1.919 ms | 32 files; 936.9 ms | 1 file; 49.0 ms |
| 8 dispersed records | 0.751 ms | 12 files; 240.9 ms | 8 files; 146.8 ms |

Actual PostgreSQL plans use `locations_pkey` index scans, without disabling
sequential scans or forcing an index. Full JSON payloads match the direct-ID
baseline. These lookup/scan timings are separately measured, ordered warm-fixture
observations, not request percentiles or sustained capacity results. Backfill
including automatic statistics took 8.9 seconds; metadata size remained 267.4 MB.

The test also passes old-snapshot reads after publication, exact replacement
payloads, deletion, missing-ID lookup, unknown-tenant refusal, wrong physical binding
rejection, stale previous-revision rejection, and rollback of a deliberately failed
delta. A failed backfill callback cannot publish coverage, even if the callback
ignores its rejected page. The gap between lake commit and locator publication
refuses the new revision; it does not claim absence.

Default unbounded compaction failed the prior run
`scale-locator-qualified.json` with native managed-memory exhaustion. The final
candidate uses a 48-MB target, 2,048-row row groups, one output group, and excludes
input files at or above 24,000,000 bytes. It actually merged three files into one
(not a no-op), preserved old pinned rows and the exact current placement-key set,
kept the replacement payload, and did not resurrect deleted versions.

[DuckLake's compaction options](https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files)
limit output groups, not a hard input-byte budget. The target size is also not a
hard RSS bound. The existing publisher has a separate candidate-budget/maintenance
fence; this isolated source is not added to its allowlist. Production integration
must reuse that gate and qualify decoded-memory budgets, repeated compaction and
placement pruning after long churn. This single merge is not that qualification.

`scale-locator-bounded-compaction.json` is a separate failed attempt: retained
fixtures filled the qualification VM's disk during ingestion, before compaction.
Only disposable Docker build cache was removed (5.931 GB); images, data volumes and
reports were preserved. The successful retry used the same image/settings. Reports
are retained even when their filename contains "qualified" but their status is failed.

`go test ./...`, targeted race-enabled tests and `go vet` passed. Native tests are
opt-in and are evidenced separately by the reports, not by default Go test success.

## Remaining gates, in order

The first integration step below is now implemented in the selective harness;
see [its evidence and remaining constraints](LOCATED_INDEX_PUBLICATION.md).
Production fenced-publisher integration and later gates remain open.

1. Integrate placement keys and their durable allocation into the existing fenced
   publisher and selective element-index maintenance. Verify typed projections,
   array element sets and compound joins using the independent oracle. The current
   production and mixed-load publication paths are unchanged.
2. Qualify many dispersed replacements/deletes concurrently with reads, including
   crash recovery and repeated compaction. Measure native bytes/rows decoded,
   metadata I/O, request latency, write amplification and rejection rate separately.
3. Bound metadata cost: reduce redundant key material, define ownership/sharding
   limits, stage large backfills, and reclaim old versions only after reader leases.
   Qualify skew, long IDs, many tenants and data larger than cache.
4. Preserve general LLM evaluation gates. A faster correct access primitive does
   not make a mistaken relationship or ambiguous natural-language question correct.

## Reproduce

Use the already-running local qualification dependencies, not the default Docker
context. The host watchdog refuses to overwrite a report and removes only its own
labeled probe container. Data and previous failed/successful reports are retained.

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-locator -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-locator-new.json
```
