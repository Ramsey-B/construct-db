> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Collection-aware raw storage: candidate implementation

Date: 2026-09-19

This implements the storage portion of step 2 in
[collection-first delivery](COLLECTION_QUERY_DELIVERY_PLAN.md). It is isolated in
`tests/fileplane`, not the public `/v1` writer. No service or product was added.

Follow-up: [automatic durable profiling](AUTOMATIC_COLLECTION_PROFILING.md) adds an
optional Go worker role, coalescing publication-triggered jobs and persisted slice
summaries. The original storage experiment and its reports below remain unchanged.

The [revision admission follow-up](COLLECTION_REVISION_ADMISSION.md) adds a metadata-
only current-head index, cross-operation revision checks and unchanged-payload
suppression. Fresh collection domains use this authority; old unindexed domains
require explicit migration. Pinned record reads now distinguish payload revision
from a captured logical revision.

## Implemented behavior

`CollectionPlan` binds namespace, operation, immutable base metadata and the full
mutation input. Record identity is `(tenant, collection, record ID)`. Caller IDs
remain unchanged; neither IDs nor raw JSON are repurposed as physical addresses.
Collection-aware preparation, receipt recovery and publication reuse the existing
catalog fence. The legacy fixture writer now explicitly refuses the new schema.

The raw table contains tenant, collection, ID, revision, original body, route key
and physical slice. Equality deletes include tenant, collection, ID and slice.
Replacement replaces the entire live document; deletion emits no replacement row.
In-batch repeated keys require increasing revisions and coalesce to the last value.
Each accepted operation is bounded to 4,096 mutations and 4 MiB of bodies/identity
bytes. Raw JSON roots may be objects, arrays, strings, numbers, booleans or null.
Whitespace and numeric spelling survive round trips. Fields such as `items`,
`owner` and `account` no longer impose the old test projection's types.

The logical collection registry uses bounded registration batches (at most 256)
and bounded indexed membership checks (at most 64 keys per query). Unregistered
collections fail before creating a write intent or data files. Registration is
internal membership validation, not a public authentication/authorization layer.
It creates registry rows, **not tables, partitions or files per collection**.

A physical tenant directory is shared across collections. Routing uses SHA-256 of
the UTF-8-byte-length-framed collection and record ID; full identity columns still
govern equality, never the hash alone. Write route lookup checks at most 65 prefix
candidates per record, in batches of 64. Splits preserve all collection columns,
validate stored hashes against the same SQL expression, and publish the new route
version with both snapshots. Unicode and quote-containing keys are tested.

The existing second `items` table is reserved and remains empty of data rows.
It still receives scoped equality deletes to exercise the established two-stage
publication/recovery protocol. This is a temporary compatibility cost, **not** a
generic array projection and not evidence that array queries are implemented.
Projection coverage must remain explicitly unavailable until its compiler exists.

`ReadCollectionRecord` resolves its route and snapshot through a durable reader
pin, filters the full identity and physical slice, and returns revision plus exact
body. Missing records return no record; duplicate live keys are an error. Readers
must retain their pins until execution completes. A two-row limit detects
duplicates and bounds returned rows; it is not a proof of bounded input scanning.

## Local qualification evidence

Reports are preserved under `testdata/measurements`:

- `fileplane-collections-initial.json`: original storage/isolation/split checks.
- `fileplane-collections-final.json`: adds actual collection-scoped profiles,
  incomplete-evidence handling and stronger receipt/pin negative checks.
- `fileplane-collections-split-regression.json`: legacy split/rollback/process-death
  recovery, nested splits, historical pins and empty-stage regressions pass.
- `fileplane-collections-routed-regression.json`: legacy routing/maintenance checks
  pass, preserving 34 unrelated data files and two necessary delete files.

The final collection test passes in 2.76 seconds; legacy split and routed tests
pass in 7.49 and 4.79 seconds. These are tiny fixture test durations, not ingestion
or query latency SLOs. Root-module tests/vet and file-plane unit/race/vet pass.

The empty-registry ladder registers 1, 16, 256 and 4,096 collections with exactly
two shared tables and two initial tenant routes at every point. This establishes
absence of per-collection infrastructure multiplication in this implementation.
It does **not** measure populated-collection growth, high-cardinality schema growth,
metadata lookup latency at massive catalog size, or throughput.

The small live fixture checks exact raw results before/after full replacement,
delete and a root split; identical IDs across collections/tenants; historical pins;
stale prepared-writer refusal; scoped receipt binding; post-split replacement and
delete; and preservation of the empty reserved derivative stage. Profile checks
use actual collection/slice/snapshot predicates and admitted partition inventory,
with a 1,024-record/4-MiB response budget. Nested arrays retain ancestry. Duplicate
JSON object keys remain stored, while inference marks their evidence incomplete.
Deleting the array record removes its evidence from the new collection profile;
the old pinned profile remains unchanged.

## Remaining boundaries, including scale

- No public collection endpoints, collection rename/drop lifecycle, resumable
  bootstrap, legacy data migration or authenticated collection authority yet.
- A durable automatic queue and source-bound summaries are now implemented in the
  follow-up. Bounded-fanout catalog aggregation and uncertain remote-submission
  recovery remain open. The original test bridge below is not that worker.
- Cross-operation current-head checks and unchanged-body suppression now pass in
  the follow-up. Finite receipt/tombstone retention, concurrent-load qualification
  and public revision/precondition semantics remain required before API exposure.
- No physical object reclamation. Equality deletes hide old rows; they do not
  make old objects disappear. Unchanged replacements and obsolete snapshots must
  not accumulate indefinitely in the final product.
- Existing automatic split admission, shared-table commit throughput, growing
  manifest/route history, SQL ledger retention and native unrelated dangling-delete
  cleanup remain scale gates. The 8-file/4-MiB selected partition budget does not
  prove bounded total native metadata work. Long opaque identity/index-width
  boundaries also need explicit qualification before the API contract is final.
- No generic typed/array query projections, relationship admission or distributed
  LLM planner port. No model call, end-to-end NL accuracy result, 50-TB capacity
  result, concurrency SLO or low-cost broad-join claim follows from these tests.

Next: aggregate the now-persisted profile evidence with bounded work and qualify
authority throughput and finite history before API exposure. Keep the first generic relational-query
acceptance path alongside the existing independent scale gates.

## Reproduce

Use the already isolated cluster; do not use the default Docker context. Report
paths must be unused.

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-collections -disposable -output testdata/measurements/collections-new-run.json
```

The host runner validates cluster identity/resources and applies the unchanged
95% lifetime engine-memory gate. Unit/race/vet checks run in `tests/fileplane`;
the root module tests the qualification CLI and shared profiler separately.
