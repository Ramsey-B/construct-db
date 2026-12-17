> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Resumable relationship field pages

Protocol update: [pinned parent cuts](NATIVE_PINNED_PARENT_CUTS.md) supersede the
parent restart-on-write behavior recorded below. The subsequent
[pinned leaf cuts](NATIVE_PINNED_LEAF_CUTS.md) also preserve captured leaf inputs
through later writes. Both retain their original generation and never advertise
an overtaken cut as current. The original leaf reread/restart protocol below is
implementation history, not the current newly-captured-leaf behavior.

Follow-up to [adaptive record ranges](NATIVE_ADAPTIVE_RELATIONSHIP_RANGES.md).
The opt-in summary worker now stores field entries individually and builds them
in bounded, durable pages. A range no longer has to fit all observed fields into
64 paths or one 4-MiB blob. This is metadata maintenance, **not** completion of
collection-wide relationship discovery or a production-scale qualification.

## Why the existing field catalog is not enough

The catalog provides indexed path lookup and schema navigation, but deliberately
retains historical field/type evidence. Reusing it as proof of current value
coverage would preserve deleted paths or stale conflicts. The new worker derives
current field entries from verified current native records. The catalog remains
the navigation source; a known path can now retrieve its current value summary
through an indexed point lookup without loading every field or scanning raw data.

## Storage and work protocol

Each range has a small published v3 header: scope, identity prefix, leaf/internal
kind, generation, random build ID, record/byte counts and distinct field count.
Field entries are keyed by scope, range, build ID and canonical JSON path. A
separate work row stores the private cursor, counts and (for an internal node)
the complete 16-child header manifest. The existing write-generation counters
and root/ancestor invalidation protocol are unchanged.
`Records` counts scanned current heads, including tombstones; it is not a
user-facing live-record aggregate. Null-only paths have no value observations,
so this lookup is not a substitute for the structural schema catalog.

- **Leaf turn:** verify one current record's native revision, deletion flag,
  raw byte length and hash; validate the JSON; retain at most 16 field
  observations after the saved path cursor. Merge those observations with the
  same build's existing entries. A record contributes its count/bytes once,
  even when it spans several field pages. Finished records advance the indexed
  identity cursor. Repeated values contribute their occurrence counts once.
- **Parent turn:** read at most 17 field entries from each of 16 children, merge
  the smallest 16 distinct paths, and advance a durable path cursor. Matching
  paths merge their sketches; conflicting types quarantine the path. Per-child
  consumed counts must equal the declared field counts before completion.
  Neither the complete field union nor the whole record tree is materialized.
- **Atomic progress:** a transaction checks the current lease, generation,
  zero-pending state, node kind and exact previous work row before replacing
  entries and advancing its cursor together. Parent turns additionally compare
  all child headers/build IDs. No native fetch or sketch merge holds this lock.
  Retrying an ambiguous commit reloads its saved cursor instead of adding the
  same observations again.
- **Publication:** only the completed build becomes the range's published
  pointer. A root publishes its header and partition checkpoint atomically.
  Partial field pages are never exposed as a complete summary. A concurrent
  write invalidates work, and the next attempt starts a new build rather than
  mixing entries from different data generations.
- **Restart and takeover:** work survives outside the worker process. An expired
  lease holder cannot advance the cursor after another worker claims the range.
  The tests simulate lease expiry/restart; they do not yet kill the new worker
  process at every transaction boundary.
- **Retirement:** abandoned and superseded build IDs enter a durable garbage
  queue. Worker turns delete at most 64 entries from one retired build and refuse
  to delete a live published/work pointer. MVCC preserves an already-open
  repeatable-read transaction. Logical reclamation is tested; physical disk
  reclamation still depends on PostgreSQL vacuum and retention behavior.

The same automatic record/byte splitting remains: exceeding 2,048 heads or
8 MiB of raw bytes creates 16 children in one fenced transaction. Wide fields
alone no longer cause that split. The 2026-10-09 payload sweep exposed the original
64 KiB per-record ceiling: storage accepted larger records but indexed discovery
could not refresh them. Indexed field pages and retained leaf records now share
the existing **8 MiB total leaf budget**, rather than the legacy sampler's 64 KiB
record cap. A larger record consumes more of that same budget. The 16 active-cut,
2,048-record, field-page and sketch limits do not increase.

Native capture assigns each selected key its acknowledged size plus an equal
share of the remaining byte budget; the sum of response allowances stays at or
below 8 MiB. A concurrent replacement outgrowing its allowance causes automatic
subdivision, not an N-times-larger response. Same-revision corruption still
refuses. Indexed traversal retains the duplicate-key, numeric, depth and path
checks while allowing larger bounded documents. Native typed projection keeps its
separate 1 MiB policy; this change does not silently make every large raw document
eligible for every query. The legacy prefix sampler remains separately bounded.

Bootstrap includes an idempotent migration of only the retained-raw row check
constraint; the aggregate cut limit is unchanged. Run migration before refresh
workers start. Records above the admission/leaf envelope, invalid JSON,
unsupported depth/path length or unavailable native evidence still refuse.
Array/boolean/decimal and other unsupported relationship-field kinds are still
explicitly quarantined, not silently converted into join keys.

## Bounded private read interfaces

`RelationshipFieldsPage(tenant, collection, partition, cursor, limit)` returns
up to 16 fields and a small header. Its cursor binds the full header including
scope, generation and build ID. A mutation requires restarting pagination;
missing/extra rows encountered during complete pagination refuse. Each request
uses one short repeatable-read transaction, not a transaction held across client
requests. The cursor is pagination state, not an authorization token.

`RelationshipFieldLookup(tenant, collection, partition, path)` reads a known field
by its index key. Both interfaces refuse pending, dirty or missing roots and
validate the canonical stored entry and sketch bindings. These are Go adapter
interfaces for private metadata, **not** new production HTTP endpoints or data to
send directly to the model. Hashes are not anonymized public exports.

The older all-fields `RelationshipPartitionSnapshot` refuses v3 with
`ErrCatalogWide`, including narrow v3 roots. It does not quietly return an empty
field list or materialize an unbounded result. Existing v1/v2 fault tests retain
their explicit old refresh functions; the selected worker uses v3.

## Operation and remaining costs

No new service, dependency or opt-in flag. The existing
`NATIVE_RELATIONSHIP_SKETCH_REFRESH=1` selects paged v3 with the same enrolled
scopes and idle interval. Fully tracked v2 ranges can rebuild into v3 even without
a new write; untracked legacy namespaces still require an explicit migration.
All writers/workers must use compatible versions. Do not run old and new summary
implementations simultaneously over the same namespace.

Limits now bound **work units**, not total fields: 16 observations/output paths
per turn, 17 entries per child lookahead, 64-KiB individual saved entries, 16-KiB
headers/progress, 2-MiB encoded page writes, 15-second work deadlines and
30-second leases. Tree/field storage grows with actual schema size. This is not
a claim of constant total metadata cost or measured process-RSS limits.

Important remaining work:

1. Leaf pagination currently rereads and reparses a bounded raw record for each
   of its field pages. This trades extra background I/O for bounded memory and
   simple crash recovery. Quantify that amplification and qualify batching or
   caching before claiming cheap large-scale ingestion. Parent pages use only
   persisted field metadata, and field lookups do not reread raw data.
   Also measure metadata amplification: up to 256 retained 256-bit hashes and
   counts per populated field per range can be expensive across many leaves.
   The 10,001-field fixture has one observed value per scalar field; its small
   entries do NOT qualify saturated-sketch storage economics. Report metadata
   bytes per raw-data byte, retained generations and maintenance I/O before
   choosing production precision/retention budgets. PostgreSQL compression and
   row overhead must be measured, not inferred from these JSON byte counts.
2. Garbage work currently has priority over build work. Cleanup and worker
   scheduling need fairness, backlog/age measurements and sustained-write tests;
   a continuous retirement backlog may delay refresh. Root lock contention,
   control-plane distribution and added-capacity behavior remain unqualified.
3. [Collection-wide targeted comparisons](NATIVE_COLLECTION_RELATIONSHIP_EVIDENCE.md)
   now combine the 256 identity roots using snapshot-bound manifests and indexed
   field probes. Candidate indexing/publication/refinement and cost reduction
   remain open; the saturated comparison reads ~15.2 MB of metadata. The
   small-source/large-target overlap recall gap is unchanged. No automatic
   candidate approval or new join authority here.
4. The separate schema catalog, large individual records, array relationship
   inference and unsupported types have their own coverage limits. Removing
   this summary blob ceiling does not remove all schema/query limits.
5. Complete the discovery → approval → actual-model query evaluation under
   simultaneous writes and added resources. The previously accepted wrong
   live-model answer remains unresolved; scripted passes cannot erase it.

## Verification

Enable `DORIS_RELATIONSHIP_FIELD_PAGES=1` in the native test module. Optional
`NATIVE_RELATIONSHIP_FIELD_PAGES_REPORT` and
`NATIVE_RELATIONSHIP_FIELD_GROWTH_REPORT` save synthetic-data reports. No hosted
model calls are enabled by these gates.

The initial integration run passed under the race detector in 38.126 seconds:
388-field leaf/parent coverage, exact field occurrences, persisted resume,
partial-build refusal, mutation/cursor fences, deletion/type handling,
automatic retired-build reclamation and a real 9,003,490-byte adaptive split.
Unit pagination traverses 1,009 paths including escaped/nested names, nulls and
unsupported types without exceeding the 16-field page size.

The expanded full native race suite passed in 311.888 seconds with paged fields,
adaptive v2, checkpoint, write-authority, relationship/answer-contract,
collection-discovery and field-catalog gates enabled. It includes stale lease
takeover, stale parent-page rejection, abandoned-build reclamation and missing
field-entry refusal. It was compiled before the separate growth test was added.

The growth check subsequently passed at 1,001 and 10,001 fields. Both levels
returned at most 16 fields and read at most 9,741 field-entry bytes per API page,
including its lookahead row (not a total HTTP/model-context byte measurement).
The larger build stored 5,730,053 bytes across individually indexed entries,
exceeding the old 4-MiB whole-summary limit, while the largest entry stayed 573
bytes. Building and verifying all pages took 2,141 ms and 28,589 ms respectively
on this local fixture. Those timings include full oracle checking; they do not
establish ingestion throughput, linear scaling, constant cost or TB capacity.

The final field-page/growth/unit race run passed in 75.670 seconds. Core sketch
race tests passed in 4.815 seconds; core/native `go vet` passed. The full native
race suite with the replicated batch gate passed in 44.391 seconds on the proper
one-FE/three-BE fixture, including existing write crash-recovery regressions.

A [cached page-plan check](../../tests/nativejson/testdata/measurements/native-field-pages-plan-v3.json)
on the 10,001-field fixture used the field-entry primary-key index, returned 17
rows including lookahead, and recorded 11 shared buffer hits with zero disk
reads. This checks that local query shape, not cold-disk or general scale cost.

Retained evidence:

- [Final page/fault checks](../../tests/nativejson/testdata/measurements/native-field-pages-v3-final.json)
  and [field-growth results](../../tests/nativejson/testdata/measurements/native-field-pages-growth-v3-final.json).
- [Adaptive v2 regression](../../tests/nativejson/testdata/measurements/native-field-pages-adaptive-regression.json),
  [checkpoint regression](../../tests/nativejson/testdata/measurements/native-field-pages-checkpoint-regression.json),
  [scripted answer-contract regression](../../tests/nativejson/testdata/measurements/native-field-pages-answer-regression.json),
  and [collection-discovery regression](../../tests/nativejson/testdata/measurements/native-field-pages-discovery-regression.json).
  The answer/discovery reports use the existing candidate path; they do not
  validate a new sketch-backed candidate pipeline or actual-model answers.
- [Verification scopes and commands](../../tests/nativejson/testdata/measurements/native-field-pages-verification-v3.json).

Disposable native test containers/volumes were removed. Their synthetic records
are regenerable; reports and control PostgreSQL test metadata were retained.
Existing application services and the shared replicated-test network were left
in place. No hosted model calls or production backend cutover were performed.
