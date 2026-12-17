> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Field-local numeric projection

2026-09-27. Implemented in the native qualification adapter, not the public API.
No new service, dependency, hosted-model call, or production-capacity claim.

## What changed

A decimal in an unrelated field no longer disables typed execution for the entire
newly admitted document. For example, `battery: 0.95` can coexist with an exact
integer device count/sum, software-array predicates, and a compound owner join.
The existing scalar, array-subtree and semi-join strategies can read the supported
subpaths without scanning the raw column. EXPLAIN checks this on actual Doris 4.1.3.

The raw JSON is still stored and returned byte for byte. A separate `fields_v1`
projection preserves objects, array order/positions, strings, booleans, nulls and
lexical signed-64-bit integers. Other numeric tokens within the existing raw-parser
range are represented as null **only in that private typed copy**. Source-derived
version-2 type tags distinguish those excluded numbers from original JSON nulls.
Mixed integer/noninteger array paths retain both type bits; they cannot pass an
integer-only query's coverage proof. There is no float-to-integer conversion.

The metadata catalog continues to describe original values, not sanitized values.
Supported fields remain discoverable through indexed bounded catalog reads;
unsupported numeric fields cannot be resolved as typed query operands. Stale or
incorrect trusted metadata still encounters same-statement source-type checks.
Null/missing predicates and raw output retain raw parsing, not the private copy.

Extreme exponents outside the existing parser envelope, such as `1e999`, remain
raw-retrievable but query-ineligible. Duplicate keys, oversized/overcomplex documents
and other existing exclusions are not bypassed by finding an earlier decimal.
Decimal arithmetic/comparison is **not** newly supported. Even `1.0` and `1e0`
remain noninteger operands under this deliberately exact lexical contract.

## Compatibility

Pure integer/string/boolean documents keep the existing `ready` projection and
version-1 tags. New fractional-number documents use `fields_v1` and version-2 tags.
Readers accept both tag versions with the same operand-specific coverage rules.

`NewLegacyRecord` explicitly preserves the previous encoding for persisted intents
and frozen historical tests. Pending-intent decoding verifies the regenerated
projection, exact typed document and tags against the original raw bytes, but
submits the **persisted wire bytes**, never a rewritten payload. Tests include old
decimal intents, whitespace/HTML escaping and forged documents/tags/markers.

This is not an in-place migration. Unchanged-raw replacement remains a no-op and
does not upgrade an existing record's physical encoding. Historical catalog masks
and raw-fallback bits are not cleared by replacement/deletion. Recover old pending
intents under their persisted encoding; a caller rebuilding an old pending request
with a different encoding can encounter a revision conflict. Very old STRING-tag
schemas and earlier metadata migrations remain outside this compatibility claim.

## Evidence

The final local race-test run and the rebuilt Compose image each pass:

- 20 exact executions covering scalar sums beyond `2^53`, same-element arrays,
  duplicate-target compound semi joins, byte-exact raw output, null versus missing,
  replacement/deletion/resurrection and unrelated mixed numeric array fields.
- Six numeric coverage refusals, including stale integer metadata, nonmatching
  decimal replacements, mixed numeric arrays and extreme-range records.
- The reused array controls with a decimal added to every live fixture: 22 exact
  executions, eight coverage refusals, and 30 consistent reads during 20 replacements.
- Legacy pending-intent recovery with unchanged serialized bytes and no implicit
  migration on a subsequent identical-raw replacement.

These are exact database oracles, not model-graded answers. Metadata is obtained
without profiling raw records for the main cases. This is eligibility/correctness
evidence; previous integer-only physical-cost measurements are not relabeled as
decimal-workload throughput or latency measurements.

Logs under `tests/nativejson/testdata/measurements/` preserve the initial catalog
assertion failure (the small catalog intentionally omits unsupported fields), its
correction, passing native query/authority/scripted-planner regressions, the expanded
controls, and the Compose run. The correction checks excluded numeric evidence in
stored metadata and requires explicit field lookup to refuse it; it does not relax
an answer oracle. Earlier unit development caught serialized-document whitespace
comparison and legacy-factory assumptions; both were fixed before qualification.

One broader 10,000-field regression stopped with a durable pending write. The
existing autonomous worker subsequently published record `26`, revision `1`, in
`nativejson_fields_dlq7ru2lmoy8`, leaving zero pending intents. The initial attempt
is retained as a failure; the exact cause of the transient pending result is not
established. Recovery is not evidence of a synchronous-write latency guarantee.
An independent repeat passed the full 64/65/256/257/10,000-field suite, including
pagination, compound joins, concurrent schema writers and post-planning changes.

Retained results: [expanded race controls and catalog interruption](../../tests/nativejson/testdata/measurements/native-field-projection-v1-expanded.log),
[Compose execution](../../tests/nativejson/testdata/measurements/native-field-projection-v1-compose.log),
[catalog repeat](../../tests/nativejson/testdata/measurements/native-field-projection-v1-catalog-repeat.log),
[query/authority/planner regressions](../../tests/nativejson/testdata/measurements/native-field-projection-v1-regression.log).

## Reproduce

With the local native engine and control PostgreSQL running:

```sh
cd tests/nativejson
go test -race . -count=1
go vet ./...
DORIS_FIELD_PROJECTION=1 go test -race . -run '^TestNativeFieldProjection$' -count=1 -v
```

Compose also exposes `DORIS_FIELD_PROJECTION`; use the existing `qualification`
service with `-test.run '^TestNativeFieldProjection$' -test.v`. No model credentials
are needed. Qualification image manifest after this change:
`sha256:8d2de696fea6ab1ef318f1081aca51afb0fdbb5ebea5438b16aeb1a8b964f1d8`.

## Next scaling gate

Follow-up: [indexed coverage](NATIVE_INDEXED_COVERAGE.md) now qualifies an opt-in
same-statement marker index with cache-controlled physical read and mutation tests.
It removes proof-column decoding in that layout; marker write/storage economics
and horizontal capacity remain open. The row-guard baseline below is retained.

Full selected-scope coverage still scans every live record. This change makes
those scans narrower for common heterogeneous documents; it does not remove their
linear work. The next architectural experiment must reduce coverage work while
preserving a proof tied to the same native snapshot as the answer. A separately
updated PostgreSQL summary alone is not sufficient under concurrent writes.

Retain the current row guard as the correctness oracle. Any replacement must pass
nonmatching malformed-row, same-element, delete/resurrection, concurrent type-change,
and crash/recovery controls before becoming the default. Measure scanned bytes and
CPU as scope grows, then qualify mixed ingestion/query load across multiple workers.
Admission parsing currently does additional bounded passes; ingestion throughput
and catalog lifecycle/migration remain unqualified. No 50-TB claim follows here.
