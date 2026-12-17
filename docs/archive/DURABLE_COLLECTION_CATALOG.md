> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Durable collection catalog and bounded retrieval

Date: 2026-09-22

Discovery update (2026-09-24): [indexed structural collection search](INDEXED_COLLECTION_DISCOVERY.md)
adds bounded term probes and automatic transactional index maintenance using the
existing PostgreSQL catalog. Natural-language probe selection, relationships,
collection-level ACLs and continuous-write discovery availability remain open.

[Published schema views](PUBLISHED_DISCOVERY_PLANNING.md) now preserve discovery
availability through pending updates with explicit freshness flags. Exact query
admission still requires current coverage and checks the published version under
the data-pin lock. This does not yet qualify sustained exact-query availability.

Implemented in the isolated distributed candidate: automatic collection-scoped
catalog materialization, durable split migration, generation-fenced parent
publication, and bounded Go retrieval methods. This extends
[mergeable profile evidence](COLLECTION_PROFILE_AGGREGATION.md). It uses the
existing PostgreSQL database and Go profiler worker, not a new product/service.

This is **not** a public HTTP API, an end-to-end natural-language query compiler,
or production-scale qualification. The legacy `/v1` backend is unchanged.

## Automatic scheduling and publication

Fresh collection domains enroll in the catalog at the same transaction boundary
as their write-authority enrollment. Existing populated domains are not silently
adopted: they require an explicit bounded backfill protocol, still unimplemented.

A physical record change updates the collection's leaf and ancestor catalog
generations in the same transaction as publication/profile invalidation. Work is
deduplicated by collection/prefix and sent in batches of 128 nodes; collection
identity registration uses batches of 64. Keys use fixed-width hashes, with full
tenant/collection equality checks. No per-collection tables or record-value index
is introduced. Unchanged-payload replacements do not invalidate the catalog.

The tree is sparse, including split migrations. Because every physical write in an
enrolled domain creates its path, a missing child node can represent an empty
subtree. A present pending/refused node can **never** be treated as empty. A
registered but unwritten collection returns `unknown`, not proven empty evidence.

The existing `RunCollectionProfiler` loop now performs up to 16 catalog steps
after each leaf-profile step, with a 30-second batch deadline. No per-write
trigger is needed. The default Compose worker still polls every five seconds;
qualification uses a shorter interval. Worker/domain assignment is unchanged.

Each step:

1. Captures a pending node and its dependencies in a read-only repeatable snapshot.
   A leaf uses one bounded persisted slice profile. A parent reads at most 16
   immediate nodes, never all leaves or raw records.
2. Ends the read transaction, then decodes/merges outside the publication lock.
3. Under the domain lock, publishes only if the desired node generation,
   incarnation UUID and routing version still match. All descendant writes
   invalidate every ancestor,
   so a write to any dependency fences an already-prepared parent.

Pure catalog computation creates no remote database query, reader pin or lease.
Work stays pending until committed. Process death before publication can replay
the calculation safely; after commit the ready node is no longer pending. Two
workers may duplicate computation, but the pending/generation compare-and-set
allows only an eligible publication. This does not fix the upstream profiler's
unknown remote-submission window.

Pending dependencies yield their queue position. Incomplete evidence retains its
coverage flag. Oversized/incompatible unions become `refused`, with no truncated
summary. Recoverable leaf dependency refusals are reconsidered through a partial
index, one candidate at a time after five seconds; a rebuilt source profile can
unblock them without a new user write. Merge/field-budget refusals are not treated
as transient. Continuous-write freshness and fairness need load qualification.

## Splits and consistency

Splitting a physical slice can affect many collections. Its publication atomically
adds a catalog migration marker. While that marker exists, retrieval for that
tenant reports pending and returns no field cards from its old roots. Other
tenants remain unaffected. This is a conservative **tenant-wide catalog barrier**,
not a claim that unaffected collections within that tenant remain queryable.

A durable keyset cursor migrates at most eight collection memberships per step.
Preparation reads the 16 immediate child profile headers. Active pending profiles
defer that page; completed profiles can prove that a collection is absent from
a child, avoiding an empty work node. Refused, incomplete, retired or legacy
profiles cannot prove absence, so those children are conservatively scheduled.
At most sixteen 1-MiB public profiles are read per page; decoding occurs after
the read transaction ends, outside the publication lock. Private sketches are
not fetched for this membership check.

Under the domain lock, publication rechecks routing version, migration cursor,
and all child profile generations/statuses. A concurrent write invalidates the
absence proof and forces retry. Selected children and all ancestors are
invalidated in the same transaction as cursor advancement. The cursor survives
worker restarts.
Writes during migration use the new routing directory and invalidate their new
paths. Completed migration removes its marker; affected roots remain pending
until their children have rebuilt. Nested splits follow the same protocol.

The split lookup has a `(namespace, tenant_hash, prefix, collection_hash)` index.
It does not enumerate other tenants' memberships or perform an unbounded
collection update inside the split-publication transaction.

Completed empty non-root nodes are removed in their publication transaction,
only when they have no immediate children. An indexed background step also
reclaims older ready/empty checkpoints, one deepest candidate at a time. Roots
are retained, preserving collection identity and monotonically advancing root
views. Incomplete evidence with zero profiled records is **not** empty evidence.
Every recreated node receives a new incarnation UUID: an old worker cannot
publish or delete a replacement node even when its numeric generation repeats.
This reclaims catalog rows only, not raw files, tombstones or collection roots.

Catalog generations are discovery/view identities, not relabeled raw-table
snapshots. Unchanged children can originate from different physical snapshots.
Retrieval is consistent at its read snapshot; a later write can invalidate it.
The future query-admission layer must bind/validate its catalog and execution
views. A catalog `ready` flag alone is not authorization to run an exact query
against arbitrarily newer data.

## Go retrieval contracts

These methods are internal planner boundaries on `fileplane.Plane`. The eventual
HTTP layer must supply authorized tenant/collection scope; the LLM must not grant
itself scope. Public HTTP paths/OpenAPI are not advertised as implemented here.

### `ListCatalogCollections(ctx, namespace, tenant, afterKey, limit)`

- Lists tracked collection identities using keyset pagination, not every registered
  empty collection. Maximum 32 entries and 32 KiB encoded response.
- Reads at most `limit + 1` candidate rows through the tenant/key index.
- Returns `collections`, `more`, and `after_key`.
- This is discovery paging, not a pinned registry enumeration: concurrent inserted
  keys behind the cursor require restarting discovery. It is not absence proof.
- An unenrolled domain is refused rather than returned as an empty catalog.

### `ReadCatalog(ctx, namespace, CatalogRequest)`

Request fields:

- `Tenant`, and one to four explicit `Collections`.
- `Match`: optional case-insensitive AND matching of at most eight structural-path
  terms, limited to 128 bytes. This is lexical filtering, not SQL or embeddings.
- `Limit`: one to 16 fields.
- `AfterFieldID` plus `View`: continuation within the same catalog view.

The method fetches only the selected materialized roots, never raw JSON/private
sketches/all leaf summaries. Each current root is bounded by the existing profiler
field/metadata limits. At most 256 candidate field cards are examined across four
roots. The final encoded response is capped at 32 KiB, including scope information
and continuation overhead; field count alone is not the size gate.

Response fields:

- `view`: digest binding namespace, tenant, selected collections, match expression,
  root generations, statuses and public evidence.
- `scopes`: collection identity, generation, status, structural coverage, profiled
  record count and refusal/incomplete reasons.
- `fields`: stable field IDs, paths, complete array ancestry, counts, type/format
  evidence, approximate distinct estimates and scalar-value coverage. No scalar
  samples or private hashes.
- `more`, `after_field_id`: continuation for the selected matching field cards.

A changed view refuses an old continuation; pages are not silently stitched across
writes. `more=false` means no more matching cards in this view, not that pending,
unknown, refused or incomplete scopes contain no data. Callers must inspect scope
and field coverage. Metadata counts/estimates are not substitutes for query results.

This is bounded retrieval **within selected collections**. The new structural
posting index adds bounded lexical collection discovery; semantic ranking,
user-description retrieval and million-collection qualification remain open.
Repeatedly listing
the whole catalog into model context is not the intended substitute.

## Bounds and unresolved scale work

- One current row per retained collection/prefix, not per record or revision.
  Proven-empty non-root nodes are pruned; collection memberships and roots remain
  for ever-touched collections. PostgreSQL still needs ordinary vacuum/reuse;
  deleting rows is not a claim that relation files shrink immediately.
- Split work is proportional to affected memberships and occupied/unknown child
  paths. Pending profiles can extend the tenant-wide catalog barrier; repeated
  header polling and up to 16 MiB of public profile input per page still cost work.
- Each changed path invalidates up to 65 nodes. Total publication work grows with
  distinct changed paths and routing depth, even though SQL batches are bounded.
  Worst-case batch/depth latency and domain-lock contention remain unqualified.
- Public/private node serialization is capped at 1 MiB each; normal limits are
  much smaller. Leaf jobs retain the earlier 32-collection, 1,024-row and selected
  file/byte limits. Parent aggregation does not remove those upstream gates.
- A wide collection union can exceed the 32 KiB charged metadata limit even when
  each leaf fits. Such a root refuses evidence while raw writes remain accepted.
  Field-sharded schema aggregation is still needed for very wide schemas; paging
  the response does not itself remove this inference limit.
- No fixed-arrival throughput, thousands-user retrieval concurrency, 50-TB load,
  sustained metadata churn/vacuum or split-barrier duration is qualified here.
  Adding UUIDs to old nodes is a candidate schema migration, not a qualified
  nonblocking production migration.

The [first generic relational slice](COLLECTION_RELATIONAL_QUERY.md) now passes
scoped equality, same-element array predicates, exact counts and raw related-record
results with IT and commerce fixtures, including a small live-model evaluation.
It uses a capped raw scan, so typed projection execution and combined profiling/query
load are next. Field-sharded metadata and indexed broad discovery should advance
alongside semantics, not replace them with an unbounded model catalog scan.

## Reproduction and evidence

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-catalog -disposable -output testdata/measurements/catalog-new-run.json
```

Use an unused report path. The qualification covers automatic materialization,
cross-tenant and cross-use-case scopes, bounded paging/lexical matching, no-op and
unrelated-write stability, root and child-write races, actual process death before
publication, rollback, bounded/resumable split migration, nested splits, array
ancestry, overlap cardinality, deletion, explicit incompleteness, dependency retry
and oversized-union refusal. A separate Go component test forces byte-limited
pages with long field paths/identities and checks continuation without omission.

`fileplane-catalog-initial.json` preserves the first run's eight-file split-input
refusal after repeated writes. The fixture now compacts before that boundary;
the limit was not raised. `fileplane-catalog-retry.json` passes 12 check groups;
its collection-count reporting used an incorrect fixed expression, replaced by
an actual SQL count in the final run. Do not use that preliminary count for sizing.

`fileplane-catalog-final.json` passes all 12 groups in 15.21 s. The fixture has
18 tracked collections, 470 catalog nodes after root/nested splitting, and
375,155 encoded private-state bytes. That byte sum excludes public summaries,
row/index/TOAST overhead, WAL and replicas; it is not total PostgreSQL storage or
a per-record capacity forecast. The relatively large node count for sparse data
motivated the sparse split/pruning changes above. Keep this report as the
pre-change baseline, not the current node count.

`fileplane-catalog-sparse-initial.json` passes 16 groups in 25.42 s: the same
18 collection identities and logical data shapes retain **38 nodes**, with zero
ready/empty non-root nodes and 94,916 private-state bytes (about 92% fewer nodes
and 75% fewer private bytes than the baseline). The first eight-membership split
page skips 120 proven-empty children. An additional whitespace-only physical
replacement exercises the stale absence-proof race without changing JSON values.
Delete/recreate tests additionally verify that old publishers and old pruners
cannot mutate the replacement node. Synthetic lifecycle states use a separate
empty domain and are not credited as raw ingestion.

`fileplane-catalog-sparse-growth.json` preserves a failed repeat: the test mistook
a false `profileStep` result for an empty queue. That result can also mean a busy
advisory lock while a prior dedicated session closes. The fixture now waits for
the durable pending queue to drain, with a deadline, instead of assuming that one
unsuccessful claim means completion. The automatic worker already polls again.

`fileplane-catalog-sparse-growth-retry.json` preserves a second failure, this
time from the benchmark's simplified filtered UPDATE. At 100,000 unrelated
collections plus 100,000 extra nodes in the selected collection, it returned the
correct three rows but sequentially scanned 200,002 rows and touched 6,091
buffers. This is not the runtime invalidation statement: runtime already uses
an exact-key `INSERT ... ON CONFLICT DO UPDATE`. The probe now shares that SQL
constant with the implementation, retaining the filtered UPDATE as a labeled
negative comparison rather than claiming it is a scalable path. Failed partial
plans are now saved into the report before assertion checks.

`fileplane-catalog-sparse-growth-runtime.json` passes all **17 groups in 21.31 s**,
with the same 38 retained nodes and 94,916 private bytes. Its metadata-only
experiment uses temporary tables with the actual catalog columns/indexes and
the shared runtime invalidation statement. Fixed-answer roots and child reads
use the runtime query shapes; their answers remain unchanged at every stage.

| Collections | Extra nodes in selected collection | Four-root buffer accesses | Immediate-child buffer accesses | Three-node keyed invalidation buffer accesses |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 0 | 21 | 4 | 46 |
| 10,000 | 0 | 29 | 4 | 52 |
| 100,000 | 0 | 29 | 4 | 54 |
| 100,000 | 1,000 | 29 | 49 | 59 |
| 100,000 | 10,000 | 29 | 49 | 54 |
| 100,000 | 100,000 | 29 | 49 | 54 |

These are local-buffer hits plus reads from EXPLAIN ANALYZE, not unique pages,
disk bytes or service latency. Plans and shared-buffer counters are saved too.
Runtime-shaped probes pass gates of no sequential scan, at most 64 rows returned
or removed per plan node and at most 512 total local/shared buffer accesses.
The deliberately retained filtered-update control uses 6,067 buffer accesses at
the final stage; it is excluded from runtime-path acceptance, not presented as a
passing implementation. No planner switch or index hint was used to force results.

The final temporary fixture contains 100,000 collection rows and 200,002 node
rows, occupying 176,644,096 bytes including its indexes. Public summaries contain
only a tiny fixed object, without raw/private payload. Extra prefixes are synthetic
index rows, not an ingested, valid routing tree. This qualifies selected access
paths under these distributions, **not** full table sizing, WAL/replication,
metadata freshness, lock contention, cold-cache latency or concurrency. Temp
tables are dropped after the component test; no synthetic collection claims are
mixed into the 18-collection raw-data fixture.

Root and candidate-module tests and vet pass; candidate race checks pass. These
checks include the response-byte pagination component, separate from the Docker
integration timings above.

Earlier catalog regression reports also pass:

- `fileplane-catalog-profiles-regression.json`: 11 automatic-profile, private-state,
  split and process-recovery groups in 9.04 s.
- `fileplane-catalog-admission-regression.json`: nine revision, deduplication,
  rollback, pinned-read and authority-index groups in 2.63 s.
- `fileplane-catalog-collections-regression.json`: five raw-JSON, scope, historical
  retrieval and split groups in 2.15 s.

After the sparse/pruning changes, the same suites pass again:

- `fileplane-sparse-profiles-regression.json`: 11 groups in 10.09 s.
- `fileplane-sparse-admission-regression.json`: nine groups in 2.45 s.
- `fileplane-sparse-collections-regression.json`: five groups in 2.58 s.

No model calls or distributed natural-language accuracy results are credited to
these tests. Existing engine resource and memory gates remain unchanged.
