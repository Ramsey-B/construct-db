> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Stable selector scopes and cached inferred catalogs

Date: 2026-09-09

Implemented in the isolated Go backend, using the existing PostgreSQL, DuckLake,
MinIO and publisher supervisor. No new service, dependency, live model call or
public endpoint. The running `/v1` application remains unchanged.

## Selection contract

`QuerySession.InspectSelector(authority.MetadataSelector{...})` accepts an AND of
1–8 exact string matches against caller-supplied, top-level record metadata.
For example, `{"collection":"assets","account":"a"}` selects a stored subset
without enumerating its record IDs. No integration names or object schemas are
built in. This selector is a scope, never a substitute for tenant authorization.

Keys are literal, including `/`, `~`, dots, quotes and empty keys. Escaped JSON
pointers and values are SQL parameters. JSON booleans, numbers, null and missing
keys cannot match strings through coercion. Values are at most 2,048 bytes, keys
256 bytes, and the selector's JSON representation 8 KiB; UTF-8 must be valid.

At the pinned publication snapshot, the reader selects only ID, revision and
stored content hash, with a limit of remaining record allowance plus one. An
oversized result fails with `ErrQueryBudget`; it is never silently truncated into
an answer. The publisher similarly rejects more than 1,000 matching records
before reading their raw data column. Cold profiling and builds remain bounded
to 8 MiB of raw JSON. These are qualification caps, not a paging mechanism for
answering arbitrarily large questions.

`published_selection_complete=true` means all matching, nondeleted records in
that tenant's published snapshot were selected. `collection_coverage_known=false`
still means upstream ingestion completeness is unknown. Pending writes require
the existing publication wait for read-your-writes. Empty stored selections are
reported as empty, not interpreted as a claim about an upstream integration.

The durable demand key includes tenant, selector and requested field path, not
the current member IDs. Adding, replacing, moving or deleting a member changes
coverage and resets stable-demand learning without creating a new selector key.
Existing explicit-ID scopes continue to work.

## Catalog reuse and exactness

Promotion infers the structural catalog with the same Go profiler as a cold
query. Catalog JSON, its hash, source-byte count, stable scope key, exact member
fingerprint, typed values and per-record coverage commit together. No example
values or guessed relationships are added. Catalog size is capped at 2 MiB and
counts toward the artifact's 8-MiB representation and active-capacity admission.

A fresh learning-enabled session can reuse a catalog only when the exact current
ID/revision/hash set matches. The catalog hash, record count, completeness and
representation bounds must validate. Field IDs and array-parent IDs are rebound
to the current query scope. Catalogs can be reused across promoted paths of the
same scope; typed values still need their own exact coverage checks.

Covered warm numeric queries never select the raw `data` column: schema discovery
uses the cached catalog and execution uses validated exact typed values. Raw data
is loaded lazily for a stale/missing catalog, an uncached numeric path, or a key
relationship assessment. The existing cumulative raw/work budgets still apply.
`QueryUsage.CatalogHits` distinguishes schema reuse from `DurableProjectionHits`.
Returned evidence is copied so callers cannot mutate safety decisions or demand.

Replacement, deletion and metadata-only membership changes cannot reuse stale
coverage. An already pinned reader retains its previous consistent view. This
continues to require historical files to remain present; a snapshot ID is not
a garbage-collection lease.

## Format upgrade

Fresh `InitializeLakeProjections` creates optional lake format v2. PostgreSQL's
optional learning format stays v1 and base authority schema stays v2.

For an existing optional lake v1 installation:

1. Stop feature readers and publisher supervisors.
2. Call `MigrateLakeProjectionCatalog(ctx, db, binding)` on its private lake engine.
3. Restart current feature workers; the upgrade is idempotent for v2.

The transactional upgrade checks catalog binding, conflicts through the writer's
fence row, adds nullable catalog columns, and advances the optional format. It
preserves typed artifacts. Legacy artifacts have no cached catalog, so readers
profile raw data while still reusing valid typed values. Successful queries
accumulate demand for automatic enrichment. No manual per-field rebuild is needed.
New feature readers reject an unmigrated format; do not mix old and new binaries.

## Remaining production gates

- Metadata predicates still need measured partition/row-group pruning. Avoiding
  the `data` column does not bound identity/metadata scan I/O on a huge tenant.
- Large collections need bounded incremental catalogs/projections and a query
  executor with explicit coverage over partitions, not higher per-query caps.
- Catalogs are currently duplicated across promoted paths; representation size
  is accounted for, but normalization may be worthwhile after measuring overhead.
- Identity validation is linear in the bounded scope size. Global admission,
  publication lag, skew, churn and concurrent-user capacity remain unqualified.
- Logical retirement is automatic, but physical historical-file reclamation
  remains disabled. A timeout alone cannot prove a paused/crashed native reader
  has stopped using a file. Before enabling deletion, implement durable snapshot
  leases, renewal/admission fencing, confirmed native worker termination, recovery
  protection, a conservative retention watermark, and fault-tested expiration.
  Historical storage can still grow; this is not yet production bounded storage.
  The [reader retention guard](READER_RETENTION_GUARD.md) now provides an opt-in
  domain-wide admission/process-exit foundation, but not full lease/GC coverage.
- Relationship evidence remains non-executable. This work adds no model-driven
  joins, automatic semantic truth, or claim of 50-TB readiness.

## Verification

Docker regression cases cover selector matching, cross-tenant emptiness, complete
bounded membership, automatic promotion, raw-free warm queries, uncached-path and
relationship budget enforcement, replacement/membership/deletion invalidation,
pinned snapshots, stable demand, and preservation/enrichment through migration.
The existing precision, array ancestry and publication-recovery tests remain
required. The full Docker architecture suite, host Go race suite and changed-package
vet passed. This includes all seven existing publication signal-kill boundaries
and fifteen integration question contracts, plus damaged cached-catalog rejection.
See the [qualification record](../../testdata/measurements/selector-catalog-reuse.json)
and [full regression log](../../testdata/measurements/selector-catalog-reuse.log).

For the eight-record selector fixture, cold admitted raw bytes were 9,064 and
parsing-work bytes 18,128; the covered warm query used zero of either, with one
catalog hit and one durable projection hit. Its accounted projection representation
was 5,450 bytes. These are work-accounting observations, not a latency benchmark.

```sh
go test -race ./...
go vet ./internal/authority ./tests/architecture
docker compose -f tests/architecture/compose.yaml build probe
sh tests/architecture/run-qualification.sh
```

The host suite skips Compose integration tests; the Docker integration binary is
not race-instrumented. Work counters describe admitted raw payload/parse work,
not measured disk/network reads, total CPU, RSS, latency or throughput.
