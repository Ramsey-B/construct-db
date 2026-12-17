> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Selected-field projections for collection queries

Date: 2026-09-22

The isolated file-plane candidate now has an opt-in projection-backed execution
path for the exact string predicates and record semi-joins described in
[the relational contract](COLLECTION_RELATIONAL_QUERY.md). This is an implemented
semantic slice, **not** a 50-TB, general SQL, or production API qualification.

## Storage and publication

`CreateProjectedCollectionDomain` creates a fresh domain with the same two-table
atomic publication boundary. Raw keeps the original bytes. The formerly empty
`items` stage stores selected string columns, not a second copy of the document.
Existing collection domains retain their original layout; nothing reinterprets or
migrates their snapshots implicitly.

Definitions are collection/tenant scoped, immutable in this slice, and enrolled
at fresh domain creation. A definition selects up to eight structural paths and
at most one array group. Shared nullable varchar slots avoid a table per collection
or a global field/value index. Each row includes the definition fingerprint,
record identity, payload revision and route key. Root rows have ordinal -1;
array rows preserve zero-based position, including null positions. Root selected
values are repeated on array rows so same-element filters and root joins need
no per-field self-joins. This introduces measurable storage amplification; it
does not make large arrays free.

Replacement equality-deletes the old raw row and all selected rows for that
record, then publishes both new snapshots together. Explicit deletion removes
both. Existing no-change admission suppresses identical payload rewrites. Query
pins now verify both snapshot IDs plus the routing version. Partition rebuilds
and online splits preserve selected columns and their schema order.

## Completeness and execution

Every live record has a root coverage row, even if all selected fields are absent
or null. Ambiguous JSON, unsupported containers/types, or projection budget
failure emits only an incomplete root marker; raw acceptance does not fail.
Incomplete data cannot silently become an absent match or lower an aggregate.

The compiler keeps the original catalog/type/relationship validation. It checks
the selected definitions against that catalog, then generates column predicates.
Newly created projected domains maintain exact live/incomplete counts in the
publication transaction. A query captures both collections' definition-bound
counts in its durable snapshot pin and validates that evidence before execution.
No completeness data scan is needed on this path (`coverage_method` is
`publication-proof`, and `coverage_stats` is absent). Older domains without fresh
coverage enrollment retain the pinned coverage scan (`snapshot-scan`); they are
not silently assumed complete or enrolled over existing data. Missing or
mismatched evidence on an enrolled reader refuses execution, not a fallback.
Any remaining coverage scan cost must be included in comparisons. There is no
automatic raw fallback on refusal.

Counts and relationship matching never reference the raw table or parse JSON in
SQL. Record selection first returns at most 64 IDs (a 65th causes refusal). Only
then does the server resolve those IDs against the **pinned routing version**,
admit their raw slices, and retrieve original bytes from the paired raw snapshot.
The returned ID set must exactly match the selection; missing, duplicate or
unexpected rows refuse the answer. Empty selections issue no raw query. Scope,
IDs and physical routing remain server-owned, not model-generated SQL.

This is partition-pruned late retrieval, **not** a per-record byte-range index:
other records in the selected slices can still be scanned. Coverage, selection
and hydration engine statistics are separate and must all be counted. Projection
planning reports manifest inventory opens/bytes, not all metadata or wire traffic.

Null/missing strings do not join. Repeated array matches and duplicate relationship
values do not multiply record counts. Unmatched source records still qualify for
left selections. Numeric/string drift is refused rather than coerced.

## Bounds and limitations

- Eight selected string fields and one array group per definition; 32 definitions
  per fresh-domain enrollment call. These are slice limits, not product goals.
- Per-record projection parsing: 128 KiB JSON, 64 array elements, 4 KiB selected
  strings, 128 KiB serialized projected rows. The existing bounded JSON profiler
  validates ambiguity/Unicode/structure before object decoding; its structure
  limits can conservatively refuse a projection too.
- Per-operation selected-row budget starts at 4 MiB; once exhausted, remaining
  records emit only mandatory incomplete markers. Marker/identity overhead is
  additional and bounded by the existing 4-MiB/4,096-mutation write envelope.
- Existing query limits remain: 16 tenant slices, 32 selected files/8 MiB total,
  per-partition eight files/4 MiB, 64 returned records/1 MiB result bytes, and the
  eight-reader domain limit. Projection execution has not raised those caps.
- Counts admit projected files. Record queries initially admit projected files,
  then add only selected raw slices to the **same combined** file/byte budget.
  An over-budget second phase refuses the answer; it does not return partial
  records. A result LIMIT is not treated as a scan bound.

The definition registry holds metadata only. This slice does **not** implement
automatic field selection, definition replacement/backfill, decimal/date slots,
multiple/nested array groups, compound/transformed joins, broad schema discovery,
or large-domain distributed admission. The automatic learning vision remains:
query demand proposes bounded projections; backfill proves source-bound coverage;
publication makes the new definition queryable; drift invalidates it safely.
That rollout protocol is the next step, not something to fake with mutable paths.

## Qualification

Run after building the isolated qualification image:

```sh
go run ./cmd/distributed-qualify -mode fileplane-relational-projected \
  -disposable -output testdata/measurements/UNUSED.json
```

The same IT and commerce oracle cases used by the raw compiler run on projected
execution: exact counts, raw-record selection, owner/customer semi-joins, orphan
handling, duplicate elements and cross-tenant collisions. Further checks cover
pinned results while both sides change, stale catalog refusal, replacement/delete,
rebuild/split, mixed-type refusal and a 65-element record whose raw write succeeds
but whose incomplete projection blocks an answer until deletion restores coverage.

The initial run exposed an older split-transform assumption that `slice` was the
last column. Its failed report is retained as
`fileplane-relational-projected-initial.json`. The fix replaces the routing
expression **in place**; all seven check groups pass in
`fileplane-relational-projected-split-fix.json` with the unchanged memory gate.
Small records can cost more than the raw path because of coverage and row
amplification; these passes alone do not prove a performance advantage.

A cost experiment with a 96-KiB **repeated-text** unselected field failed its
cost-improvement assertion: the raw count reported 4,083 processed bytes versus
13,426 for projection plus coverage. Its report and failure message are retained
as `fileplane-relational-projected-wide.json`. Compressible data is a real negative
control, not a reason to hide the coverage overhead. The less-compressible fixture
uses deterministic SHA-256 hex blocks at the same field length. Its first run
reports 102,865 versus 13,426 processed bytes, but failed a later post-split catalog
readiness check (`fileplane-relational-projected-wide-entropy.json`); that report
must not be called an overall pass. Inspection found six ready/complete catalog
roots but one pending split-migration barrier. The test's settle helper checked
profile/catalog jobs but omitted that barrier, then stopped the worker early.
It now also waits for the split queue to drain; query admission correctly refused
the pre-migration catalog. These are engine-reported input counters,
not decoded payload sizes, object-store wire bytes or a general speedup claim.

The final `fileplane-relational-projected-ready-retry.json` passes all seven
correctness check groups **and** the unchanged outer memory gate. The widened
record comparison again reports 102,865 raw versus 13,426 projected-plus-coverage
processed bytes (about 87% less). Raw-query wall time was 9 ms versus 9 ms plus
4 ms for projected result and coverage, so this tiny case is **not a latency
speedup**. The preceding `fileplane-relational-projected-ready.json` failed when
the local VM ran out of disk; it is retained. Only inspected regenerable binary
build-cache layers were removed before using a fresh fixture; no data was wiped,
no uncertain write was blindly retried, and no memory peak was reset.

Root and nested-module tests/static checks pass; nested race tests pass. A
10-second, two-worker projection fuzz run completed 13,762 executions without a
failure. These are bounded extraction/correctness tests, not storage throughput
or natural-language accuracy qualification.

Automatic projection selection must account for measured query savings, coverage
checks, ingest amplification and maintenance cost—not frequency alone. A projection
that costs more should not be built just because a field is frequently mentioned.

No new model calls or additional services/dependencies are required by this path.
The earlier nine-case model result remains a raw-path development evaluation,
not a new projected-path or held-out model accuracy result.

## Populated growth and selected raw retrieval

```sh
go run ./cmd/distributed-qualify -mode fileplane-projected-growth \
  -disposable -output testdata/measurements/UNUSED-growth.json
```

`fileplane-projected-hydration-split.json` passes eight relational check groups
and the outer memory gate. In addition to the earlier fixtures, a record query
prepared before rebuild and online split still retrieves identical raw bytes
after the routing version changes. Hydration uses historical routes, not the
latest directory or current record heads.

`fileplane-projected-growth.json` passes the first populated growth ladder and
the unchanged memory gate, without an engine restart. The deliberately stable
target slice contains the matching record and its related record; unrelated
records occupy the other 15 tenant slices. All writes use the collection writer,
and ordinary bounded partition rebuilds control file amplification. No admission
limit is increased, and no new service or dependency is added.

| Background records | Tenant raw-file bytes | Projected-file bytes admitted | Selected raw-file bytes admitted |
| ---: | ---: | ---: | ---: |
| 512 | 618,021 | 75,302 | 1,810 |
| 2,048 | 2,317,428 | 144,473 | 1,810 |
| 8,192 | 9,114,536 | 421,803 | 1,810 |

Each level checks left/right counts and original-record retrieval. Background
arrays contain both requested values in **different elements**, so they must not
match. Duplicate matching elements must still count as one record. A colliding
record in another tenant must not leak into results or coverage admission.
The raw dataset exceeds the existing 8-MiB combined query budget at the final
level, but projected selection plus the one selected raw file stays within it.
These are file-size/admission counters, not measured object-store wire bytes.

Six subsequent rounds run three pinned readers concurrently with replacements
on both relationship sides, including explicit deletion and later recreation.
All 18 reads pass generation-based raw/count oracles and their client intervals
overlap writes. Empty selections perform no raw hydration. The run performs
8,207 record mutations and 83 partition rebuilds. Maintenance runs **between**
concurrency rounds; the first report's check label ending in `and_rebuild` does
not mean maintenance and reads overlap. The finalized test uses an explicit
`with_rebuild_between_rounds` label. Catalog profiling is settled before each
round, so this is not a continuous fresh-catalog availability or user-throughput
benchmark. No physical history/object reclamation is claimed.

`fileplane-projected-growth-repeat.json` passes the finalized test and outer
memory gate on the same unrestarted engines: another 8,207 mutations, 83 rebuilds
and 18 exact overlapping reads. The one-file/1,810-byte hydration remains fixed
at every level. Small compressed-file-size differences are retained in the
reports; the table above is the first run, not an average. Root tests/vet and
nested-module race tests/vet also pass. No model calls were made in these runs.

In those **pre-proof** reports, coverage and projected selection both scan growing
projected data. Left-record selection plus coverage reports 151,447 processed
bytes at 512 records and 844,449 at 8,192, plus 2,011 for raw hydration at both
levels. Preparation performs 32 manifest inventory opens per query at all three
levels, excluding metadata JSON reads. This test proves selective raw retrieval
and exact bounded concurrency, **not constant total query cost**, arbitrary
point reads, increased domain capacity, or 50-TB readiness. Same-slice background
growth can still increase raw retrieval work.

## Transactional completeness evidence

The follow-up removes the redundant completeness scan, not the selected-column
scan. It uses the existing PostgreSQL authority and publication lock:

- Fresh-domain enrollment initializes at most 32 definition-scoped counters.
  Enrollment requires an empty, idle domain; populated migration/backfill remains
  unsupported. Counters contain exact live and incomplete **record** counts.
- The items writer records bounded outcomes from the actual emitted root rows,
  including operation-wide projection budget exhaustion. These are bound to the
  same operation digest as raw/items commit receipts. Independently re-projecting
  records at publication with a fresh budget would be incorrect.
- Publication applies counter deltas and one nullable completeness bit on existing
  logical heads in the same transaction as the paired snapshot publication and
  receipt. Physical no-ops preserve the old status. Deletion removes contributions;
  a supported replacement clears an old incomplete contribution. No payload copy
  or new per-record relationship index is added.
- A database-side authority-generation guard rejects publishers that do not
  advance coverage in the same transaction, including older writer code. Pin
  creation also checks this generation. Writers must be upgraded together;
  incompatible or partially migrated evidence refuses rather than becoming a
  trusted proof. There is no populated-domain coverage migration in this slice.
- A reader copies two counters and their definition fingerprints into its durable
  pin under the publication lock. The pin binds raw/items snapshots and routing
  version. Subsequent writes cannot alter that reader's evidence. Rebuild/split
  preserve logical completeness and older pins; they do not reclassify records.
- Terminal publication consumes staged outcomes atomically. Unknown outcomes
  retain recovery evidence. Historical proofs disappear on pin release rather
  than accumulating one permanent proof per snapshot. The existing eight-reader
  domain cap is unchanged. This does not solve all existing authority-history or
  tombstone reclamation requirements.

`fileplane-projection-coverage.json` passes the relational fixtures and independent
full-root-row audits through a deliberately rolled-back publication, receipt
retry, unchanged invalid payload, invalid-to-valid replacement, delete/recreate,
65-element overflow and operation-budget exhaustion across individually valid
records. Historical incomplete pins remain incomplete after the latest data is
repaired. The normal read path has no audit scan; audits run only in qualification.
The finalized `fileplane-projection-coverage-generation-guard.json` also passes
missing-proof and wrong-snapshot refusal before executor entry, plus rejection
of an authority update that bypasses coverage. The unchanged raw relational and
revision-admission paths pass in `fileplane-coverage-raw-regression.json` and
`fileplane-coverage-guard-admission-regression.json`. Raw JSON acceptance, no-op
semantics and receipt recovery were not replaced by this metadata optimization.

`fileplane-projection-coverage-growth.json` passes the 512 / 2,048 / 8,192 ladder
and all 18 concurrent pinned reads, with **zero completeness data scans**. At the
largest level, left-record selection reports 421,953 processed bytes plus 2,011
for raw retrieval, versus 846,460 total in the original pre-proof run: about 50%
less engine-reported input for this fixture. The selected raw file remains 1,810
bytes. The unchanged outer memory gate passes with a lifetime peak of 88.26%,
without restarting the engines or resetting their peak. These input counters are
not S3 wire traffic, LLM token costs or a general latency/price guarantee. The
first growth run overlapped a short host race-test compilation; its wall timings
are development observations, not an isolated performance claim.

`fileplane-projection-coverage-growth-final.json` repeats the ladder on the final
generation-guard implementation with no concurrent build/test job. All 18
overlapping reads and the outer memory gate pass again. Independent post-workload
root-row scans agree with the counters; retained coverage state is exactly two
current counter rows, zero staged operations and zero reader pins after release.
At 8,192 background records, left-record selection plus hydration reports 424,045
processed bytes; the unchanged selected raw-file admission is 1,810 bytes. The
run performs 8,207 mutations and 83 rebuilds. Root tests/vet and nested race
tests/vet pass. No model calls, service additions, resource-limit increases or
engine restarts were needed. Obsolete unshared binary build-cache layers were
reclaimed for local VM space; stored data and current images were preserved.

The change shifts bounded metadata work to writes and pin creation. It does not
make publication free, qualify WAL/index cost at 50 TB, automatically create
projections, or lift the 16-slice/32-file/8-MiB admission limits. Projected matching
can still scan increasing data; the next section describes the first physical
pruning implementation. Multi-domain admission remains an architecture gate.

## Pinned, conservative projection pruning

The subsequent [collection directory](COLLECTION_QUERY_DIRECTORY.md) now narrows
tenant routes to exact selected-collection membership before this file-metric
step. Its bounded member set is captured in the same reader pin. The 16-slice
limit below now applies to that member set on this enrolled path, not every route
owned by the tenant; the old unenrolled path is unchanged.

Complete, definition-bound publication proofs now enable a single bounded
manifest planning pass over the pinned items snapshot. The planner derives
independent left/right slice sets from existing Iceberg string file metrics:
tenant and collection on both sides, plus validated equality predicates on the
left. No extra index, service, dependency or model call is needed. The compiler
uses exactly those slice sets; an empty set compiles to `false`, never an
unrestricted scan. Raw hydration still uses the same pin's historical routing.

This is **whole-slice pruning**, not individual-file pruning or relationship
inference. A slice is excluded only when every live data file can be excluded.
Every selected slice retains all its live data and equality-delete files in
admission accounting. Deleting a record cannot resurrect it by pruning its delete
file. Independent field bounds do not establish same-element correlation; the
exact query executor still evaluates that condition.

Missing or malformed bounds retain candidates. Truncated bounds are treated as
inclusive bounds, not exact extrema. All-null exclusion requires consistent
counts for these flat scalar slots. These rules follow the
[Iceberg data-file metrics contract](https://iceberg.apache.org/spec/#data-files).
Unenrolled or incomplete-proof domains retain the conservative full-inventory
path; pruning cannot hide missing projection coverage.

Planning reads one manifest list and each relevant manifest at most once, with
the existing 32-open/1-MiB manifest-I/O budget shared across the query and global
limits of 4,096 manifest headers and entries. Reported manifest bytes exclude
metadata JSON reads; examined file bytes are metadata totals, not data reads.
Selected inputs retain the existing 8-file/4-MiB per-slice and 32-file/8-MiB query
limits, with raw hydration counted against the combined query budget. The
16-source-slice and eight-reader domain caps are unchanged.

Qualification uses two distributions in `fileplane-projected-growth`. The
default has requested values on different array elements and must retain all
16 left slices. `FILEPLANE_PROJECTED_PRUNING=1` uses disjoint string ranges,
retaining only the matching slice. Its wider projected strings deliberately
push the full inventory past the old query byte limit at 8,192 background records.
Both modes check exact counts and raw bytes. Where admitted, a native unpruned
query on the identical snapshot checks the result and reports engine input
separately: Trino may already perform native file pruning, so admission savings
must not be presented as additional engine-I/O savings.

The positive fixture also introduces a match into a previously excluded slice,
verifies old and new pinned answers, then deletes the match before rebuilding.
This specifically tests pruning against replacement, equality deletes and
snapshot isolation. Missing/invalid/truncated bounds and cross-element negatives
have unit tests; fuzzing checks that present string values are never excluded.

Preserved qualification failures: `fileplane-projection-pruning-growth.json`
passes 512 and 2,048 records but reaches a catalog-readiness timeout at 8,192;
all 15 wide-data profile jobs report exhausted terminal-query retries. That run
did not capture the underlying read error. The subsequent
[profiling follow-up](BOUNDED_PROFILE_PAGING.md) reproduces the response-byte
failure and qualifies checkpointed reads against the original wide shape.
`fileplane-projection-pruning-growth-retry.json` then fails immediately
with PostgreSQL reporting a full local VM disk. Obsolete unshared build-cache
layers were reclaimed, without removing stored data or restarting engines.
The revised fixture keeps the 3,072-byte selected owner field but reduces a
duplicated unselected payload to 256 bytes, and now logs profiler errors. This
isolates projection-inventory growth; it does **not** qualify wider raw profiling
or remove its separate response-page/row/byte limits. Those remain scale gates.

`fileplane-projection-pruning-growth-final.json` passes the revised positive
fixture and unchanged outer memory gate:

| Background records | All projected file bytes examined | Projected bytes admitted | Raw bytes admitted | Manifest opens / bytes |
| ---: | ---: | ---: | ---: | ---: |
| 512 | 910,229 | 3,170 | 1,810 | 17 / 140,980 |
| 2,048 | 3,452,624 | 3,170 | 1,810 | 17 / 141,044 |
| 8,192 | 13,759,572 | 3,170 | 1,810 | 17 / 141,089 |

All four query shapes retain one slice and exclude the other 15. At the largest
level, full-inventory admission would exceed 8 MiB; it is reported as refused
and is **not** executed by bypassing the budget. Independent count/raw-byte
oracles still pass. Left-record selection reports 3,325 engine-processed bytes
and hydration 2,011 at every level. At the first two levels native unpruned
selection already reports the same 3,325 bytes. Thus the new demonstrated gain
is correct selective admission and bounded shared planning, not extra engine
pruning over what Trino already performs for this fixture.

The run includes 8,209 mutations, 249 partition rebuilds, a newly matching
previously excluded slice, deletion before rebuild, and 18 exact pinned reads
whose client intervals overlap both-side mutations. Counter audits again retain
two current rows, zero staged operations and zero released-reader pins. The
unrestarted engine lifetime memory peak rises to **91.71%**, below the unchanged
95% gate but with limited remaining headroom. Maintenance occurs between reader
rounds and catalog profiling settles before preparation. These are controlled
small-fixture correctness/admission results, not sustained capacity or a 50-TB
qualification. No model calls or new services were used.

`fileplane-projection-pruning-negative.json` passes the independent overlapping-
range/same-element control and memory gate on the same engines. It correctly
retains all 16 left slices at each level; selection bytes still grow from 75,457
to 421,942 engine-processed bytes. The final admitted projection is 421,787 bytes,
plus the same 1,810-byte raw file. Shared manifest planning uses 17 opens rather
than the previous 32, but it still examines every relevant manifest. This run
adds 8,207 mutations, 83 rebuilds and 18 exact overlapping reads, with matching
native unpruned left-selection input and the same 91.71% lifetime peak. The two
distributions are separate correctness controls, not a like-for-like performance
comparison. No budgets were raised to turn either report into a pass.

Final regressions also pass: `fileplane-projection-pruning-relational-final.json`
covers nine projected check groups (including coverage-fault refusal, split,
historical pins and mixed types), and
`fileplane-projection-pruning-raw-regression.json` preserves the existing raw
path. Root tests/vet and nested-module race tests/vet pass. The final ten-second
two-worker fuzz run completes 17,109 executions without excluding a present
string value. These tests exercise deterministic execution, not new LLM accuracy.

## Next scale gates

1. Extend beyond the first whole-slice string pruning path. Qualify same-slice
   growth, overlapping ranges, mutation amplification and object/file growth;
   do not equate Trino processed bytes with S3 wire traffic or raise caps to claim
   scalability. Common ranges and broad exact aggregates still require scans.
2. The preserved wide-profile refusal is now reproduced and addressed by
   [checkpointed byte-bounded profiling](BOUNDED_PROFILE_PAGING.md), tested with
   the original wide shape. Qualify its scan efficiency and larger single-record
   support. Exact collection-membership directories now pass 31 populated tenant
   routes, but value-range branch pruning and bounded multi-domain execution
   beyond the 16 selected-member limit remain open.
3. Durable automatic selection and versioned backfill/coverage activation on
   existing collections, exact decimal aggregates and richer array layouts.
4. Larger populated slice/domain growth and sustained mixed collection/profile/
   projected-query load, more precise raw record locations, finite history/object
   reclamation and held-out natural-language evaluations. Keep correctness,
   resource and refusal gates unchanged.
