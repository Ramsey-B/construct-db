> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Physical slices in the file-based writer

The qualification writer now implements atomic online physical-slice splitting.
This is not a production API change, an automatic split scheduler, or a scale pass.

## Implemented boundary

The qualification raw and array tables can now partition by a separate physical
`slice` column. Caller-owned `(tenant, record ID)` identity and raw JSON bytes
are unchanged. The Go writer resolves the slice for each changed key, carries it
onto every child-array row, and emits slice-scoped equality deletes. It still
does not look up old records or read old Parquet files to prepare replacements.

The existing PostgreSQL catalog stores a versioned, tenant-scoped hash-prefix
directory. A SHA-256 key has 65 possible hexadecimal prefixes, including the
empty prefix; lookup enumerates those primary-key candidates in batches of at
most 64 keys. It does not load an entire tenant directory. Missing or overlapping
active routes are errors, not guessed matches. Actual large-directory latency
and query-plan behavior still require growth qualification.

Operation intents bind the routing version under the existing domain lock. The
actual catalog-update trigger checks it alongside epoch, base and operation
digest. A prepared writer cannot silently commit using an obsolete routing
decision or rebind the same operation to a new version. This is an application
correctness fence, not protection against a malicious catalog administrator.

Slice maintenance uses the existing bounded private clear/restore and atomic
raw/array adoption. It keeps the same eight-file/4-MiB selected-input limits,
metadata limits, receipt binding and failure behavior. No new service is added.

Bootstrap supports a root or 16 initial slices per fixture tenant. **Sixteen is
not the proposed lifetime partition limit.** Directory prefixes can be deeper,
and the split publisher can advance one leaf into 16 deeper children.
Bootstrap is not crash-reconciled tenant onboarding.

## Atomic split publisher

`SplitPlan` binds namespace, operation, tenant, parent hash prefix, old routing
version, and both original metadata locations into a protocol-specific digest.
`StageSplit` checks both bounded inventories and verifies that the parent's rows
belong to its tenant/hash prefix. It then uses private aliases to clear only the
parent and restore its original snapshot into children. Go and Trino both use
SHA-256 of the opaque record ID's UTF-8 bytes. Only physical addresses change;
raw JSON, logical IDs, revisions, array ordinals, duplicates, nulls and decimals
are preserved. No new service or catalog is introduced.

`AdoptSplit` uses the existing catalog-before-domain lock order and one PostgreSQL
transaction to adopt both table metadata pointers, publish their snapshot pair,
retire the parent, insert 16 children, advance the route version, and record an
immutable split receipt. The route version advances **after** both catalog guards
validate the old version, but before the same transaction commits. Engine work
and object IO remain outside the publication locks. Another connection sees the
complete old publication while this transaction is partially updated.

`RecoverSplit` returns that operation's snapshot pair and route version, never
the current head. Ambiguous commit outcomes require receipt reconciliation;
private engine statements are not blindly replayed. An unsuccessful staging
attempt can leave protected aliases/intents and orphan files for later recovery/
reclamation; this change does not implement their autonomous cleanup.

`PinRoutedCurrent` captures the routing version with both snapshots under the
domain lock. `ResolvePinnedRoute` resolves at that durable pin's version using the
key's 65 possible prefixes; it rejects missing pins and missing/ambiguous routes.
Readers must retain their pin until all queries finish. Historical directory rows
are retained, not overwritten or prematurely expired.

Physically empty stages have an explicit no-op proof: bounded inventory must
contain zero data files, and the new metadata object must be the exact canonical
serialization of the original metadata. Adoption rechecks both. The snapshot is
unchanged; the metadata pointer and receipt still pass the ordinary commit fence.
This supports data without array elements and empty child slices without fake
engine queries or fake snapshots. Existing dangling delete references in an empty
stage are not reclaimed by this no-op. Never-written tables without snapshots
remain outside this qualification path.

## Failures caught by independent checks

The [initial run](../../testdata/measurements/fileplane-routed-initial.json) rejected a
change in unrelated file references. The
[classification repeat](../../testdata/measurements/fileplane-routed-file-classification.json)
showed zero removed data files, zero added files, and 32 retired obsolete delete
references. Seed equality deletes predate every data file in this fixture and
cannot hide those rows. The refined test tracks that exact seed-file set and
permits only those obsolete references to retire. It additionally creates a
replacement in an unrelated slice and requires its still-needed delete files,
and all unrelated data files, to retain their original paths.

This is **not proof of bounded native metadata work**: native cleanup affects
obsolete delete references outside the selected slice. A growth test with many
unrelated live and dangling deletes is required before calling the complete
maintenance operation bounded. Files are not physically purged.

The [live-delete control run](../../testdata/measurements/fileplane-routed-live-delete-controls.json)
then caught a projection mismatch: absent `version` became an empty string,
while an independent reconstruction from raw JSON produced null. The fixture
projection now preserves absent/null `label` and `version` as null and explicit
empty strings as empty. A unit regression covers all three cases. This does not
add the generic schema-inference compiler or make claims about all JSON fields.

## Completed local verification

The [corrected run](../../testdata/measurements/fileplane-routed-null-preserved.json)
and [fresh repeat](../../testdata/measurements/fileplane-routed-repeat.json) both pass
all correctness assertions and the unchanged outer memory gate. Each preserves
34 unrelated data files and two necessary unrelated delete files, while retiring
32 independently identified obsolete seed-delete references. The selected raw
and array slices each finish with one data file and no live delete files.

Full raw JSON/array multiset comparison, compound-owner joins, tenant isolation,
duplicate ordinals, and the pinned pre-replacement view pass. A real prepared
catalog UPDATE is rejected after a synthetic routing-generation change, with
no receipt or visible data change; rebinding the operation is also rejected.
Missing and overlapping directory routes fail closed. The synthetic generation
change is a fence test, **not a demonstrated split**.

The [existing 20-cycle lifecycle regression](../../testdata/measurements/fileplane-routed-legacy-lifecycle.json)
also passes with the shared guard changes. Root tests/vet, nested-module race
tests/vet, runner/client race tests, and the original 12-check file-writer
recovery/fencing test pass. Coordinator lifetime peak in the recorded routed and
lifecycle runs stayed at 89.24%, below the unchanged 95% gate. These are small correctness tests,
not sustained routed-write or large-directory capacity measurements.

## Split verification

The [first split run](../../testdata/measurements/fileplane-atomic-split-initial.json)
passed publication/fencing and full row checks, then failed an aggregate fixture
assertion: two newly added items had no price, but the reused fixture oracle
assumes every tenant-a item costs 1.25. The inputs were corrected without changing
the expected-query logic; the [corrected run](../../testdata/measurements/fileplane-atomic-split-corrected.json)
passes root and nested child splits. The failed report remains preserved.

The [expanded run](../../testdata/measurements/fileplane-atomic-split-empty-stages.json)
also passes empty-stage publication, external transaction visibility, every
raw/array physical address, and old-reader survival after logical retention.
It tests rollback after the raw catalog update and after all directory changes;
a real subprocess exits immediately after successful commit, and a fresh process
recovers using only the plan. A prepared old writer cannot commit afterward.
Post-split replacement/deletion, full raw/array multiset checks, exact aggregates,
compound joins, tenant isolation, unchanged unrelated data files, and historical
operation receipts all pass. Two data-moving and two empty-stage splits are tested
across two fresh namespaces. These are small fixtures, not growth measurements.

The [final repeat](../../testdata/measurements/fileplane-atomic-split-final.json) passes
all seven check groups again, including wrong-plan/epoch rejection and deletion
after a no-op pair publication. The
[routed-writer regression](../../testdata/measurements/fileplane-atomic-split-routed-regression.json)
still preserves 34 unrelated data files and two necessary delete files. Root
tests/vet, nested-module race tests/vet, and runner/client race tests pass.

The [20-cycle legacy lifecycle regression](../../testdata/measurements/fileplane-atomic-split-legacy-lifecycle.json)
passes after the shared publication/pin refactor. Recorded split/lifecycle runs
also pass the unchanged 95% outer memory gate, with coordinator lifetime peak
89.24%; no engine restart or resource increase was used for these tests.

## Next required integration

1. Add a budget-driven split trigger to the existing serialized writer/maintenance
   strand. Admission must leave headroom to split **before** the eight-file/4-MiB
   selected-input cap is exceeded. Oversized parents still refuse safely; there
   is no oversized-parent migration path here.
2. Grow a hot slice while unrelated data stays cold, under fixed-arrival writes
   and concurrent readers. Measure queue/freshness, file fanout, metadata work,
   memory and directory latency across repeated deeper splits.
3. Qualify native cleanup with growing unrelated necessary/dangling deletes.
   Selected data limits do not prove total native metadata work is bounded.

Physical object reclamation, SQL-directory/ledger retention, very large manifest
lists, and generic inference/LLM integration remain separate unsolved gates.

## Reproduce

Use the existing `colima-json-qualification` Compose environment at its unchanged
limits and allocator setting. Choose a new report filename; preserve fault-test
namespaces and old reports. The fixture deliberately leaves rejected/open
operations and an invalid directory at the end, so do not reuse it for ingestion.

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-routed -disposable -output testdata/measurements/routed-new.json
go run ./cmd/distributed-qualify -mode fileplane-split -disposable -output testdata/measurements/split-new.json
```

Four inspected obsolete binary build-cache layers (~624 MB) were removed for
build space. They are rebuildable; data volumes and reports were not deleted.
The split implementation reclaimed five additional inspected obsolete test-binary
cache layers (~782 MB), also without deleting data volumes or reports.
