> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Collection-wide relationship evidence

Follow-up to [paged field summaries](NATIVE_RELATIONSHIP_FIELD_PAGES.md).
Known field pairs can now be compared across a collection's complete set of
identity roots, without loading every field or rescanning raw JSON. This closes
the root-to-collection aggregation gap for **targeted comparisons**, not automatic
candidate selection, general LLM accuracy, or production-scale qualification.

## Contract

The private Go adapter exposes:

- `RelationshipCollectionManifest(tenant, collection)`: a fixed 256-slot manifest
  of published root headers. Missing slots explicitly represent roots with no
  admitted physical writes in this snapshot. Dirty, pending, legacy-format or
  untracked populations refuse; they are never silently excluded. A collection
  with no tracked roots is unknown, not a certified empty collection.
- `CompareCollectionRelationshipFields(scope, leftPath, rightPath, expected)`:
  both collection manifests and both field summaries are read inside **one short
  read-only PostgreSQL repeatable-read transaction**. Each field uses an indexed
  point probe per occupied root, streamed into a bounded sketch accumulator.
  Only disjoint identity roots are merged. No field Cartesian product, new
  service, collection write lock, raw-data query or duplicate summary store.

`expected` optionally binds both complete manifest versions. Versions include
namespace, tenant, collection, every root generation/build, and absent slots.
Inserting into a previously empty root therefore invalidates reuse just as a
replacement does. The existing opt-in background worker maintains the roots
automatically; no manual refresh operation is introduced here.

Snapshot means **as of the transaction's snapshot**, not latest at response time.
A writer can finish during a comparison and the reader can return the coherent
earlier result. The same MVCC snapshot preserves old entries if garbage cleanup
deletes them while the read is open. A subsequent request refuses an outdated
manifest, or reports incomplete evidence while rebuilding. These versions are
freshness tokens, not authorization or data-query snapshot tokens. A future
durable candidate publisher/consumer must revalidate them; merely storing the
fingerprint does not make stale evidence current forever.

Record deletion retains the root tracking row. When its refreshed field build is
empty, the root is still part of the manifest. Null-only/missing values do not
create scalar observations. A path absent across every root returns a lookup
error rather than fabricated zero-cardinality evidence.

## Evidence is not join permission

The result has explicit statuses:

- `evaluated`: compatible scalar summaries have at least eight distinct hashes
  on each side below the common cutoff. This is **not** a positive relationship
  decision or calibrated confidence level; inspect overlap and meaning.
- `insufficient_support`: too few comparable hashes. Common statuses and the
  tiny-source/large-target case must not become confident positive/negative joins.
- `unsupported_field`: at least one root quarantines this path, including a
  conflicting type. Other roots are still decoded/validated, not skipped early.
- `incompatible_types`: the two supported fields have different scalar kinds.

Overlap counts/ratios describe the common hash sample when truncated, not exact
population cardinalities. Separately reported sketch observation counts include
duplicate scalar occurrences. An untruncated hash summary still does not prove
semantic meaning or eliminate hash collisions. Existing trusted approval and
validated query execution are unchanged. These are private metadata interfaces,
not production HTTP endpoints or raw sketch payloads for model context.

## Bounded work and measured cost

One comparison reads at most 512 small headers and makes at most 512 indexed
field probes, independent of record count and unrelated schema width. Headers
are capped at 16 KiB and saved field entries at 64 KiB. It has a five-second
deadline and retains a sketch accumulator instead of all input sketches. This
is an algorithmic working-set bound, not a measured process-RSS guarantee.
There is no additional per-write control counter or lock.

The first saturated test exceeded that deadline: aggregation was decoding each
input twice and repeatedly encoding/decoding its accumulator. The implementation
now returns the validated sketch from entry decoding and serializes the merged
accumulator only once. The same deadline was retained.

The initial passing race run measured **15,219,200 field-entry bytes** plus
124,160 header bytes for two fields across all 256 roots per collection.
Each side contained 131,328 scalar occurrences with duplicated values and
truncated per-root sketches. Comparing them took 3,889 ms with race instrumentation;
the whole control-plane test took 15.54 seconds. An independently built
whole-population sketch matched the merged bytes exactly. These are synthetic
published-summary measurements, not raw-ingestion throughput or production
latency. There is no raw-data storage denominator in this fixture, so this does
not establish a metadata/raw-data storage ratio.

The retained PostgreSQL plan used the field-entry primary-key index, 256 probes,
1,024 shared-buffer hits, and no disk/temp reads on that cached fixture. EXPLAIN
does not include all client transfer, decoding or TOAST materialization costs;
its approximately one-millisecond execution time is not the API's cost.

**15 MB per candidate comparison is not cheap enough for broad per-question
discovery.** Keep this work in bounded background evidence evaluation, select
candidate field pairs before fetching full summaries, and qualify reusable
version-bound merged evidence/compact encoding before exposing it broadly.
No cache or new publisher is silently enabled by this change.

**Follow-up:** [freshness-checked reuse and bounded selection](NATIVE_RELATIONSHIP_EVIDENCE_REUSE.md)
now enables a bounded local merged-field pool for this comparison method. Every
read still validates current manifests. Warm comparisons avoid the field-entry
transfer above; cold/invalidated comparisons retain its cost. The new selector
operates on supplied field batches; the autonomous candidate publisher remains
unchanged. Measurements in this document describe the original uncached work.

## Verification and scope

`NATIVE_RELATIONSHIP_COLLECTION=1` runs the local PostgreSQL contract/cost test.
It explicitly publishes synthetic metadata and cleans its namespace afterward.
It checks absent-root/replacement fences, in-flight retirement, dirty/pending
refusal, tenant isolation, unsupported/corrupt fields, the all-root oracle and
insufficient-support cases. `NATIVE_RELATIONSHIP_COLLECTION_REPORT` retains its
report and physical query plan.

`DORIS_RELATIONSHIP_COLLECTION=1` runs actual native writes and the automatic
paged worker in a second authority instance. Its initial race run passed in
5.38 seconds: 32 occupied roots, exact 16-value overlap, common-status/boolean
controls, a real new-root write during the read, and replacement/deletion refresh
to the independent expected 15 matches. Optional
`NATIVE_RELATIONSHIP_COLLECTION_NATIVE_REPORT` records that run. Neither gate
calls a hosted model.

Still necessary for the user's mission:

1. Candidate indexing/routing and bounded autonomous publication through the
   existing approval/navigation/query path. The old prefix-sampled candidate
   publisher is **not** replaced by these targeted comparisons.
2. Targeted membership/refinement for skewed populations; returning insufficient
   evidence preserves honesty but does not provide acceptable query availability.
3. Reduce/reuse measured metadata transfer and CPU costs, then qualify refresh
   lag, GC fairness and availability under sustained simultaneous writes/reads.
   A dirty root currently makes the entire collection comparison unavailable.
4. Independently scored actual-model accuracy, including the unresolved earlier
   wrong accepted answer, and integrated added-capacity tests. No TB-scale or
   general answer-accuracy claim follows from these component tests.

Point lookup trusts the transactional field-build protocol and database integrity;
it does not count every entry to detect arbitrary out-of-band row deletion. Full
root pagination has separate entry-count checks. Neither path is a cryptographic
integrity proof. No production backend cutover or new hosted dependency is added.

## Final regression results

The full native `go test -race ./... -count=1` run passed in **199.912 seconds**
with `NATIVE_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_COLLECTION`,
`DORIS_RELATIONSHIP_FIELD_PAGES`, `DORIS_AUTHORITY`, and `DORIS_RELATIONSHIPS`
enabled. This includes wide-field growth, write/recovery and existing scripted
answer regressions. Unselected integration gates, replicated-cluster tests and
hosted-model tests were not enabled in this run. The core sketch race suite
passed in 4.816 seconds; native `go vet ./...` and formatting checks passed.

The saturated comparison in that full race run took 3,971 ms. A separate run
without race instrumentation passed the same checks in 2.29 seconds overall,
with **262 ms** spent in the comparison. Both transferred the same 15,219,200
field-entry bytes. These single-run, warm local timings are not latency
percentiles, concurrent-load benchmarks, or a production capacity claim.

Retained evidence:

- [Initial saturated snapshot run](../../tests/nativejson/testdata/measurements/native-collection-evidence-v1.json).
- [Full-suite snapshot/cost report and query plan](../../tests/nativejson/testdata/measurements/native-collection-evidence-final.json).
- [Actual write/refresh comparison report](../../tests/nativejson/testdata/measurements/native-collection-evidence-native-final.json).
- [Non-race cost check](../../tests/nativejson/testdata/measurements/native-collection-evidence-nonrace.json).

Synthetic PostgreSQL snapshot-test rows were cleaned by the test. The disposable
Doris container and its two test-data volumes were removed after verification;
they can be recreated from Compose/tests, not recovered as persisted native data.
Existing application containers and retained reports were preserved.
