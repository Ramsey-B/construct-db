> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Durable, automatic selective projection learning

Build-boundary update: direct learning sessions now require the explicit
`authority_reference` test build. [Reader-path enforcement](READER_PATH_ENFORCEMENT.md)
disables that bypass in normal builds; dedicated-worker telemetry integration remains
unfinished. The reference implementation and tests described below are retained.

Date: 2026-09-09

Status: implemented and qualified as an opt-in slice of the isolated backend.
The existing PostgreSQL, DuckLake and MinIO services are reused. No model calls,
new dependencies or new public HTTP endpoints were added. The running `/v1` app
has not been migrated.

## What now happens automatically

After explicit feature initialization, learning-enabled query sessions report a
successful numeric scope/path at most once per session. PostgreSQL retains bounded
demand across process/reader restarts. The existing publisher supervisor discovers
eligible work, builds one bounded artifact per scheduling turn, and retires idle
artifacts. Users do not have to trigger individual builds or cleanups.

Durable scopes support either a sorted explicit record-ID set or a stable metadata
selector, plus structural field path and tenant. Revisions and selector membership
change coverage, not the demand key. Selectors remain bounded to 1,000 matches;
this is not an unbounded collection index. See
[selector scopes and cached catalogs](SELECTOR_CATALOG_REUSE.md) for semantics,
the optional lake-format upgrade, and remaining scale gates.

Repeated use of a field can justify an accelerator. It cannot make an inferred
relationship executable, establish an identity namespace, or override any query
safety rule. Relationship and description evidence classes remain separate as
specified in [the metadata plan](SMART_METADATA_AND_PROJECTIONS.md).

## Demand and admission policy

Only a successfully validated/executed numeric operation contributes demand.
“Successful” refers to deterministic execution, not proof that an LLM correctly
interpreted a natural-language question. Failed/proposed plans and repeated filters
of the same scope/path inside one session do not increase the count. Query literals,
operators, result values and raw documents are not persisted in the workload table.
Opaque record IDs and field paths are part of its scope descriptor and remain
tenant-sensitive internal metadata, not public planner examples.

Defaults:

| Policy | Default |
| --- | --- |
| Distinct query sessions before promotion | 3 |
| Stable source-revision window | 1 minute |
| Rebuild/failed-build cooldown | 1 minute |
| Idle retirement | 1 hour |
| Minimum selected source payload | 1 KiB |
| Tracked descriptors | 64 per ownership domain, at most 16 per tenant |
| Descriptor size | 64 KiB |
| Per-build source records / raw bytes / occurrences | 1,000 / 8 MiB / 100,000 |
| Per-artifact serialized envelope | 8 MiB |
| Active serialized-envelope accounting across artifacts | 32 MiB per domain |
| Per-observation telemetry deadline | 100 ms |

The candidate must also have at least one supported numeric value, an envelope
no larger than twice its selected source payload, and repeat parsing demand
(`source bytes × observed uses`) sufficient to cover twice that envelope size.
This is an explicit conservative benefit **proxy**, not a measured cost model or
proof of lower latency. Measured CPU, selectivity, physical I/O and update-cost
ranking remain future improvements.

Source revision/hash changes reset demand and the stability window. An observation
from an older published prefix cannot overwrite newer demand. Unrelated writes do
not invalidate an otherwise unchanged record set. A failed build consumes only
the observed demand and sets cooldown; fresh successful demand is required to
qualify again. No hot per-field retry loop or per-field goroutine is created.

Tracker capacity or telemetry errors do not fail an otherwise correct query;
`QueryUsage.TelemetryFailures` reports that demand was not confirmed. Telemetry
commits with unknown outcomes are not retried, avoiding duplicate observations.
Under-counting optional demand is acceptable. Data correctness never depends on
successful telemetry.

## Durable format and publication

Explicit PostgreSQL extension tables hold feature version and bounded workload.
Four additive lake tables hold format/binding, manifests, source-record coverage,
and typed values. The value table contains rows **only for promoted paths**, not
one row for every JSON leaf. Values include record revision and complete array
ordinals; numeric values are `DECIMAL(38,18)` built from lossless Go tokens.

The existing publisher owns builds. Its mutex and the same lake fence row protect
raw publication, promotion and retirement against competing/stale owners. Coverage
records, typed values and the manifest commit atomically in one lake transaction.
Set-based inserts avoid an INSERT/file per record. An artifact whose committed
fingerprint already matches is validated and reused after an unknown acknowledgment
outcome, rather than rewritten. The optional PostgreSQL demand acknowledgment can
lag a committed artifact without making reader results incorrect.

Ordinary replacement/delete publication does not synchronously rebuild caches.
Instead, a reader admits a durable hit only when its pinned raw snapshot has the
same exact ID/revision/content-hash fingerprint. Per-record coverage, occurrence
counts, unique ordinal lists, total counts, tenant, descriptor and format must
also match. Missing artifacts or stale revisions use the bounded local exact
route. Damaged matching coverage fails with an invariant error, never a partial
numeric answer. Existing missing-record and unsupported-number guards still apply.

After validation, typed values are copied into the reader's local temporary
relation and can be reused by later filters. A pinned reader can use its old
artifact after a replacement or retirement commits; fresh readers cannot revive
deleted/stale values from it. Retirement deletes the current artifact and expires
idle demand conditionally, preserving concurrent newer observations. Unknown
retirement outcomes are safe to retry, and a fresh fallback can restore demand.

This is ordinary trusted-database integrity, not Byzantine protection against an
administrator rewriting valid-looking typed values and manifests. Storage checksums,
access control and the sole supported writer remain important.

## Setup and automatic runtime

The one-time initialization functions are additive and intentionally fail if the
tables already exist:

1. `InitializeProjectionLearning(ctx, store)` initializes PostgreSQL metadata.
2. `InitializeLakeProjections(ctx, privateLakeDB, binding)` initializes lake tables.
3. `OpenProjectionLearning(ctx, store, config)` validates the PostgreSQL feature.
4. `NewLearningSupervisor(ctx, publisher, supervisorConfig, learning)` validates
   the lake feature and runs ordinary publication plus automatic reconciliation.
5. `OpenLearningQuerySession(ctx, readerDB, tenant, budget, learning)` enables
   durable reads and automatic demand reporting for that query session.

Stop feature workers for migration. These are separate transactions, not a
cross-database atomic migration; if initialization partially succeeds, inspect
which side completed and initialize only the missing side. Runtime never silently
recreates feature tables or authoritative state. Base authority schema v2 remains
unchanged; the PostgreSQL feature format stays v1 and the optional lake format is
now v2. Existing lake v1 installations require the explicit
`MigrateLakeProjectionCatalog` upgrade with feature workers stopped. Plain query sessions/supervisors
continue working without the feature tables.

The qualification Compose harness wires these functions together. A deployed
new-backend worker/API command and full planner integration remain separate work.

## Important scale and operational limits

- Covered warm sessions now reuse the inferred catalog as well as typed values.
  They validate bounded ID/revision/stored-hash membership without selecting raw
  `data`. Cold or stale catalogs still require raw profiling; uncached paths and
  relationship assessment load raw data lazily under the same budgets. Identity
  filtering and coverage checks still have costs. Work-byte counters are admission
  proxies, not measurements of all CPU passes or physical reads.
- Active envelope accounting is not actual Parquet/RSS/metadata/WAL/disk usage.
  Logical retirement does not expire old snapshots or reclaim their physical
  files. Historical projection generations can still accumulate. Reader leases,
  safe snapshot expiration, compaction and physical capacity enforcement remain
  mandatory before claiming production-scale bounded storage.
- The tracker serializes small metadata transactions through its own control
  row. It does not lock raw ingestion's authority control row, but this is not
  qualification for thousands of query clients or many ownership domains.
- Builds share the publisher's bounded work turns. Ingestion and readers are
  separate, but a build can delay that domain's next publication. Large-build
  publication-lag SLOs, scheduling fairness under sustained load, sharding and
  global worker/scan/spill admission are not qualified here.
- Cache capacity/ordinary build failures defer optimization and allow publication
  to continue. Fence/manifest invariant failures or metadata scheduling failures
  are terminal supervisor errors and need operational recovery. Broader fault
  isolation of optional acceleration is still an operational qualification item.
- This neither validates inferred joins nor changes the exact decimal domain.
  Array relationship contracts, aggregates, broad incremental catalogs and model evals
  still require their own coverage and correctness work.

## Verification

Tests cover automatic promotion, stable demand after reopening authority/learning,
cross-session reuse, tenant isolation, unchanged query results, replacement
fallback/rebuild, stale-snapshot feedback, deletion guards, active/tracker capacity,
continued publication under cache pressure, automatic idle retirement and pinned
readers. A canceled owner immediately after lake commit tests recovery before
PostgreSQL acknowledgment, checking that replay does not rewrite value files.
This is cancellation/takeover qualification, **not a new signal-kill boundary**;
the existing seven signal-kill publication tests remain separate regressions.

The synthetic fixture has eight approximately 1-KiB records. The first focused
run reported 17,952 admitted parsing-work bytes without a durable hit and 8,976
with one. These counts are not throughput, latency, physical I/O or 50-TB evidence.

Final validation: the full architecture suite, full host Go race suite and
changed-package vet passed. The architecture run includes all four durable
projection tests, existing query-session tests, fifteen integration questions,
and the original seven signal-kill recovery boundaries. See the
[qualification record](../../testdata/measurements/durable-projection-learning.json) and
[full regression log](../../testdata/measurements/durable-projection-learning.log).
The Docker integration binary is not race-instrumented; host tests skip external
Compose cases.

```sh
go test ./internal/authority -run '^TestProjection' -count=1
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm probe \
  '-test.run=^TestAuthority(DurableProjectionLearning|Projection)' \
  -test.v -test.timeout=180s
```
