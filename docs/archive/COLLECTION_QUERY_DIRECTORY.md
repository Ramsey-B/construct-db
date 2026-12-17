> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Snapshot-bound collection query directory

The directory reuses the existing exact collection catalog and PostgreSQL
authority. The first stage implemented collection membership; the subsequent
[private value-range stage](COLLECTION_VALUE_RANGE_DIRECTORY.md) now prunes
branches before the 16-slice limit. The subsequent
[physical query spaces](PHYSICAL_QUERY_SPACES.md) implement a bounded multi-domain
executor; automatic physical-domain growth and larger jobs remain unfinished.
No new service, dependency, per-record index or background worker was added.

Membership-stage evidence: the final live qualification passes in
`testdata/measurements/fileplane-collection-directory-final.json` (12 check
groups). The unchanged raw path passes five groups in
`fileplane-collection-directory-raw-regression.json`. Root tests/vet and nested
race tests/vet pass. The unrestarted engine lifetime peak remains 91.71%, below
the unchanged 95% gate. These are local candidate results, not production scale.

## What changes

Previously even a query touching one small collection was refused when its tenant
had more than 16 physical routes: preparation enumerated the tenant's routes
before identifying relevant data. Fresh projection-enrolled queries now walk
only the two selected collections' catalog trees, capturing at most 16 distinct
member slices. Other collections and empty tenant routes are not enumerated.
The legacy unenrolled path retains its original admission behavior.

The directory makes at most 256 exact prefix-key probes, in batches of at most
16 immediate children. These are indexed namespace/collection/prefix lookups,
with exact-prefix route lookups at the pinned routing version. It does not load
field samples, private sketches, raw JSON or every leaf summary into Go. PostgreSQL
still evaluates scalar fields from the stored JSONB summaries; avoiding those
reads entirely would require separately maintained scalar headers.

`key_probes` counts requested catalog prefix keys, not SQL round trips or actual
database blocks. Route lookups are additional indexed work. Those physical costs
and publication-lock time still need larger-load measurement.

The union remains capped at **16 after catalog value-range pruning**. Existing
Iceberg metric pruning then operates on that bounded set and can reduce it
further. The 32-file/8-MiB combined query admission, per-slice limits and eight
reader pins are unchanged. Large collections can now pass selective queries;
broad queries, unknown/overlapping ranges and large right-side joins can refuse.

## Why exclusion is safe

The directory is built inside the same transaction and domain publication lock
as catalog-view validation, snapshot pinning and projection completeness proofs:

- Both selected catalog roots must be ready and structurally complete; pending
  routing migration or stale catalog views refuse preparation.
- Each root's exact record count must equal its collection's transactional live
  count captured by the projection proof. Cardinality estimates cannot supply
  this check.
- Every visited node must be ready, complete and in the expected tenant and
  collection. Seen/profiled counts must agree and be nonnegative.
- All 16 immediate child keys are probed for an internal node. Their counts must
  sum exactly to the parent. A missing child is absence only within this complete,
  reconciled sparse tree. Missing roots, missing nonempty subtrees, inconsistent
  counts, duplicate routes/nodes and exceeded budgets refuse the entire query.
- Existing publication invalidates affected catalog ancestors transactionally.
  Background catalog completion and empty-node pruning use the same domain lock.
  Writes introducing a new member cannot leave an old ready root authoritative.

The bounded result—not the whole tree—is copied into the durable reader pin:
scope, view, routing version, root counts, sorted member slices and work counters.
Execution checks those bytes together with the already-bound raw/items snapshots
and completeness proof before entering the SQL executor. Subsequent writes,
catalog rebuilding or route splits cannot change this reader's selected slices.
Pin release removes the proof; no permanent history table or all-tree snapshot
copy is introduced. Lifecycle schema initialization adds one nullable BYTEA column
to existing reader pins; old pins without a directory stay on their original path.

## Tests and evidence

Unit tests exercise sparse trees at depths 1/2/3 with 10,000 unrelated collection
nodes. Traversal probes 34/66/98 keys and reads 4/6/8 existing nodes respectively,
retaining one selected slice. This is an in-memory algorithm test, not populated
16/256/4,096-route qualification or a database-index throughput benchmark.
Missing roots/children, coverage-count mismatch, duplicate/foreign nodes, deep
traversal budget exhaustion, more than 16 selected slices and modified/missing
pin proofs all refuse.

A ten-second, two-worker fuzz run completes 23,350 executions without an admitted
directory omitting or adding a member slice. Safe budget refusals are allowed by
that property; it is not evidence that every generated query can be admitted.

The live `fileplane-relational-projected` suite now performs two online splits,
creating 31 tenant routes while preserving exact historical results. The initial
implementation passes in `fileplane-collection-directory-initial.json`: six
member slices, 66 directory key probes and 10 existing catalog nodes. Subsequent
file-metric pruning admits two files for the fixed count query. That first report
predates the additional transactional root-count comparison.

The final fixture also writes one real unrelated record into **every** active
route, then queries the unchanged selected collections before those unrelated
profiles settle. The expected directory work and member set are unchanged. It
introduces a matching device into a previously excluded slice, checks a fresh
count and cross-slice raw-record join, deletes it, and checks that historical pins
still return the original answer. Removing a durable directory proof must refuse
before executor entry. These are small deterministic correctness/admission tests,
not a throughput or 50-TB qualification; no model calls are used.

In the final populated control the directory remains at **66 catalog key probes,
10 existing nodes and six member slices**, with root counts of four devices and
two users matching their transactional counters. Directory work is unchanged,
but selected physical input grows from two files / 6,487 bytes to six files /
21,279 bytes because unrelated writes share the selected physical slices and all
applicable equality deletes remain admitted. Manifest planning grows from four
opens / 31,965 bytes to six / 46,368. This is not constant total query cost.

## Next architecture gates

1. Populate substantially larger route/collection sets and measure directory
   probes, actual PostgreSQL blocks, publication-lock time, catalog freshness,
   manifest bytes and total query work independently. Do not use these small
   fixtures or the in-memory depth test as capacity evidence.
2. The first conservative publication-bound **value-range** summaries are now
   implemented and tested with 31 populated queried-collection routes. Broaden
   distribution, overlap and field-size qualification; unknown bounds retain
   branches, and independent array ranges are never same-element proofs.
3. Address global manifest-list/header work: this directory does not remove the
   existing pinned Iceberg metadata read or its shared 32-open/1-MiB planning cap.
   Route population alone can still grow native metadata. Qualify snapshot-bound
   selected-file lookup/metadata placement rather than increasing that cap.
4. Extend the now-implemented bounded cross-domain unit with automatic physical
   growth and larger costed jobs, preserving explicit source-vector freshness
   and ownership semantics. Broad joins and distinct aggregates cannot be made
   exact by summing independently joined local results. Preserve bounded model
context, engine-side intermediate data, raw hydration and honest refusals.

See [the delivery plan](COLLECTION_QUERY_DELIVERY_PLAN.md) and
[bounded profiling](BOUNDED_PROFILE_PAGING.md) for the other outstanding scale
axes. The 16-route *tenant-wide rejection* is addressed for sparse selected
collections; unrestricted large-collection/multi-domain queries are not.
