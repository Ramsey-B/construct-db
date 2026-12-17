> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded collection profiling: implemented slice

Date: 2026-09-19

This implements the first slice of [collection-first delivery](COLLECTION_QUERY_DELIVERY_PLAN.md).
It adds a storage-independent Go profiler, collection-scoped identity types, and
a real Iceberg snapshot qualification bridge. It does **not** port collection
identity into the distributed writer/API, persist profile jobs, discover/admit
relationships, or enable natural-language joins.

Follow-up: [collection-aware raw storage](COLLECTION_RAW_STORAGE.md) now provides
first-class identity in the candidate writer and tests real collection predicates
with this profiler. The original `fileplane-profile` experiment below intentionally
remains a legacy-writer bridge; its historical evidence is not relabeled.

## What is implemented

`internal/jsonprofile` accepts arbitrary JSON roots without a supplied schema.
It tokenizes JSON without constructing a whole object tree and retains bounded
per-field state. The caller supplies tenant/collection identity and an immutable
source slice/snapshot. Field IDs include collection scope; record keys have a
reversible, unambiguous tenant/collection/record encoding. These are candidate
contracts, not a silent reinterpretation of legacy `/v1` IDs.

Field cards contain canonical paths, full array-container ancestry, document
presence, occurrence/type counts, string-format evidence and scalar distinct-value
estimates. Missing fields, explicit nulls, objects, arrays and mixed scalar types
remain distinguishable. Null/container values are excluded from distinct-value
sketches. Repeated array values count as repeated occurrences but not distinct
values. A field's document count is not its per-array-element presence rate.

Format evidence currently recognizes UUID-shaped strings, valid ISO dates and
RFC3339 timestamps. It does not coerce values, infer business identity or enable
date/version query operators. Original bytes are never rewritten. Numeric hashing
uses exact compact mantissa/exponent normalization: `1`, `1.0` and `1e0` match;
number `1` and string `"1"` do not. Very large exponents are not expanded into
huge integers, and integers never pass through float64 for identity comparison.

The scalar sketch retains at most K hashes per field. Its private union operation
combines record-local evidence without retaining every distinct value. The
implementation follows the standard [KMV algorithm](https://datasketches.apache.org/docs/Theta/KMVupdateVkth.html),
using the retained threshold to estimate cardinality after sampling. It is not an
Apache DataSketches wire format and adds no dependency/service. All estimates are
marked approximate; they are never an exact COUNT(DISTINCT), uniqueness proof,
relationship authorization or final query answer. The initial 128-entry sketch
is deliberately coarse: the recorded 10,000-value corpus estimate is 17.8% high.
The test's 35% fixed-corpus tolerance is a regression guard, not a confidence bound.
Persisted hierarchical sketch/profile aggregation remains a future integration.

No examples or private hashes are exposed in field cards. Samples/common-value
summaries and model disclosure policy are not implemented. Source identity,
definition version and profiling limits are included in every summary.

## Budgets and incomplete evidence

Defaults per source profiler: 256 fields, 128 retained hashes per scalar field,
1 MiB metadata charge, one million supplied records. Per record: 1 MiB input,
100,000 tokens, depth 32, 2,048-byte paths, and 1,024-byte scalar hashing limit.
Hard ceilings also constrain the product of field count and sketch size.
Metadata charging accounts for repeated ancestry strings, not only field count.

A failed record contributes no partial field evidence. Duplicate object keys,
invalid UTF-8/unpaired Unicode surrogate escapes, malformed JSON, and exceeded
record/field/path/depth/token/metadata budgets produce explicit incomplete status.
Oversized scalar values can retain complete structural evidence while separately
marking value evidence incomplete. Callers must not let optional profiling failure
reject an otherwise acceptable raw write; that integration remains to be built.

Coverage describes the supplied live source slice, not all collection records or
complete upstream ingestion. `Observe` is not an upsert and does not deduplicate
record IDs: the source owner must supply each current live record once. On mutation,
rebuild and replace the changed bounded slice's profile. Do not subtract from a
distinct sketch or merge new profiles onto obsolete versions indefinitely.

These are per-job safeguards, **not a permanent maximum collection schema size**.
Paged/partitioned field inventories and bounded-fanout profile publication still
need implementation before heterogeneous high-field-count collections can be
profiled comprehensively. A collection-wide map/rebuild is not an acceptable fix.

## Qualification and measured limits

The [initial Compose report](../../testdata/measurements/fileplane-collection-profile-initial.json)
passes three check groups:

1. Read a real pinned raw Iceberg slice through Trino, infer generic paths/formats/
   types and duplicate/null-preserving array evidence, and exclude another tenant.
2. Replace/delete records, rebuild that selected slice, remove obsolete fields and
   values, retain the old profile when reading its pinned snapshot, and compare
   current raw/projection results against the independent oracle.
3. Stream 1,000/10,000/100,000/1,000,000 generated documents through the profiler.
   This last test is a **component test, not storage ingestion throughput**.

The real slice contains 15 records initially and 14 after mutation; the qualification
bridge caps results at 1,024 records and 4 MiB decoded bodies after the existing
eight-file/4-MiB compressed-input inventory gate. It refuses overflow instead of
claiming LIMIT provides complete coverage. That bridge is test orchestration, not
a production streaming reader or collection write API. Its tenant-a namespace
scope is explicitly bound to one fixture collection; do not infer that collection
identity is already enforced by the old file writer.

Across the generated stream sizes, retained state stays at six fields, 257 hashes
and a 6,636-byte metadata charge. The initial million-record pass took 7.4 seconds
and process lifetime memory peak stayed about 60 MiB, without forced GC. It allocated
about 6 GB cumulatively (~6 KB/document); bounded residency does not eliminate CPU
or allocation cost. These figures describe this small-record corpus and fixed
2-CPU/3-GiB runner, not arbitrary document shapes or sustained ingest capacity.
Trino engines stayed under their unchanged 95% gate (coordinator lifetime peak
89.24%), without restart or resource increases.

The [final fresh repeat](../../testdata/measurements/fileplane-collection-profile-final.json)
also passes all three groups. It includes limits in the versioned summaries;
the million-record pass took 7.2 seconds, with the same retained state, a 2,005-byte
summary and about 58.5 MiB process lifetime peak. No raw values are embedded or
sent to a model in either run. Source-record and schema-field growth remain
different axes; this test does not establish unbounded collection field capacity.

Root regressions, profiler race tests, nested-module race tests/vet and runner/
client race tests pass. A 10-second fuzz run completed 14,061 executions without a
failure. Unit regressions additionally cover heterogeneous scalar/array roots,
opaque path collisions, source/collection bindings, metadata/field overflow,
lossless numeric identity, invalid Unicode and scalar-sample exclusion.

## Next work

Integrate collection identity into raw acceptance, routing/deletion and retrieval;
replace the fixture-only projection restrictions. Add durable, source-bound profile
jobs and safe replacement of summaries after data mutations. Qualify field/collection
count growth, bounded aggregation and catalog retrieval alongside these features.
Then connect evidenced/declared relationships to the first generic natural-language
join returning original JSON. Keep automatic split admission, storage/ledger
reclamation and large-metadata planning as required architecture gates.

Reproduce with the existing isolated cluster and a fresh report filename:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-profile -disposable -output testdata/measurements/collection-profile-new.json
```

Three inspected obsolete test-binary cache layers (~469 MB) were reclaimed for
build space. They are rebuildable; raw data volumes and reports were preserved.
