> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Paged native catalog: storage and model context are separate

Follow-up: [columnar join cost](NATIVE_JOIN_COST.md) now qualifies a narrow scalar
aggregate-join strategy. Historical array/join baseline statements below describe
this checkpoint; arrays and raw output remain on that baseline.

2026-09-26. Implemented in `tests/nativejson`, the isolated native qualification
adapter, **not yet the public API**. No new service or dependency. This removes
the default path's 256 accumulated-field storage/merge ceiling; it does not
qualify production, general natural-language accuracy, or horizontal capacity.

## Implementation

Authority admission now maintains individual field/path/type/format entries in
the existing PostgreSQL control store, in the same transaction as the durable
write intent. Entries are keyed by namespace, tenant, collection, field identity
and one of 64 record-hash lanes. Unchanged values do not grow metadata history.
Sorted field updates and existing lane serialization bound concurrent contention.
Old schema blobs are still dual-written for historical qualification comparisons;
the new default query path does not merge them or depend on their completeness.

`CatalogPage` enumerates metadata with keyset pagination, at most 128 field
identities and 64 lane entries per identity. Cursor versions bind scope, selector
and structural lane epochs. Structural changes invalidate continuation; value-only
updates do not. Each read uses a short repeatable-read transaction. No transaction
is held open across a model call. Tenant scope is explicit; this internal API
assumes its caller has authorized that scope.

Small catalogs retain the existing two-interpretation flow. If the bounded probe
finds more than 64 queryable fields, one additional model call identifies required
exact leaf names or canonical paths. Indexed lookups fetch those fields and all
declared relationship keys. Unknown, ambiguous, incompatible or over-budget fields
cause refusal, never silent truncation. Every discovery-selected field must appear
in the final admitted plan. Canonical paths bypass repeated-leaf fanout.

Both final interpretations independently see the original question and retrieved
schema, not one another's proposals. Existing literal/output/typed-plan validation
and same-statement live-row coverage remain. SQL produces answer data, not the
model. A stale type interpretation is refused if native rows change incompatibly.

The OpenAI Docs skill informed the strict discovery response schema and bounded
contract. Schema validity is not proof of semantic correctness; server validation
remains necessary. See [official Structured Outputs guidance](https://developers.openai.com/api/docs/guides/structured-outputs).

## Evidence

[Hosted log](../../tests/nativejson/testdata/measurements/native-field-catalog-v1-model.log)
and [machine-readable trace](../../tests/nativejson/testdata/measurements/native-field-catalog-v1-model.json):
five synthetic questions, each explicitly naming a field and integer value.
All five returned the exact database count of one. Existing `gpt-4.1-mini`, resolved
to `gpt-4.1-mini-2025-04-14`; 14 calls, no retries, 13,564 input / 653 output tokens.
Only bounded synthetic questions/schema/relationship metadata were sent. No raw
records or tenant IDs. These are retrieval plumbing tests, not a linguistic holdout.

| Collection scalar fields | Fixture records | Field payload read | Discovery input | Final query context | Calls |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 1 | 5,567 B | none | 6,510 B | 2 |
| 65 | 1 | 5,915 B | 202 B | 669 B | 3 |
| 256 | 2 | 6,003 B | 205 B | 672 B | 3 |
| 257 | 2 | 6,003 B | 205 B | 672 B | 3 |
| 10,000 | 79 | 6,003 B | 210 B | 677 B | 3 |

Field payload includes the initial size probe and subsequent lookups, not protocol,
epoch-row or database index/CPU costs. Context sizes exclude instructions and
response schemas; token usage above includes the provider's reported input.
The 10,000-field fixture has only 140,219 raw bytes. It proves schema breadth,
**not large-data capacity**. The same run enumerated all 10,001 paths including
the root in 79 pages, without omission or duplication.

[Local regressions](../../tests/nativejson/testdata/measurements/native-field-catalog-v1-regressions.log)
pass record authority/recovery, concurrent admissions, stale type rejection,
unknown/ambiguous/unused requirements, bounded pages, cursor invalidation, and
recovery after deleting an unprofileable record. Native query tests pass 27 exact
cases plus coverage/budget/cancellation controls. Both historical scripted suites
remain separate from model scores.

The [new default catalog](../../tests/nativejson/testdata/measurements/native-field-catalog-v1-default-local.log)
also passes the 10-case and 20-case scripted suites,
including compound joins, same-element arrays, sums and raw results. A subsequent
local check covers a 1,024-field single record with more than 64 KiB of type tags;
the tag integrity comparator now has its own 1 MiB bound, independent of old
schema-blob limits. Hosted results above precede that tag-bound widening and the
stricter incompatible-sibling name check; they were not rerun or relabeled.

The [final wide-catalog regression](../../tests/nativejson/testdata/measurements/native-field-catalog-v1-wide-relations-final.log)
also combines selective array metadata retrieval with a declared two-column join,
including wrong-account and split-array-element traps. Its first test attempt
incorrectly set both collection and relation in the fixture plan; compilation
refused it. That [failure](../../tests/nativejson/testdata/measurements/native-field-catalog-v1-wide-relations.log)
is retained; correcting the fixture to the exclusive relation contract passed.
Final local `go test -race .` and `go vet .` also pass.
Hosted-run image: `sha256:cad73d2de0065632353e64004d9dde9fefd1156a1536a211460ba702531c8cda`.
Final rebuilt image: `sha256:70522f523284909f2f65dea12d75c9a4ed0ecec85380fff1799e97b28e3b581a`.

An initial startup failure is retained in
`native-field-catalog-v1-startup-failure.log`; readiness checking was added.
`native-field-catalog-v1-pre-accounting.log` is retained but its wide-query metadata
bytes omit the initial probe. Use the corrected results above, not that measurement.

## Remaining limits and accuracy risks

- Discovery currently requires recognizable exact names/paths. It is **not**
  semantic catalog search or an agent that explores an unfamiliar schema. A
  missing requirement in discovery can still bias both subsequent interpretations.
  Requiring use of selected fields does not prove every natural-language condition
  was selected, nor does agreement eliminate correlated errors.
- Two explicitly selected collections, at most 64 retrieved fields, 16 requested
  operands, eight declared relationships, 64 lookups, and 32 KiB per context remain
  qualification budgets. Only one declared equality relationship executes. Grouping,
  OR/NOT, multihop/transformed joins and version ordering remain unsupported.
- Profiling is bounded per record: 2,048 paths including containers, 1 MiB raw input,
  depth/token/path limits, and 1 MiB encoded record schema. Exceeded or unprofileable
  records remain raw-retrievable but cannot silently pass filtered-query coverage.
- Field metadata is historical. Deleted fields/types are not reclaimed; no current
  cardinality or replacement-aware statistics are maintained. A mixed-type history
  can still make that individual field unavailable. Invented paths can grow the
  catalog indefinitely. Lane count is fixed; contention/capacity need measurement.
- No in-place namespace migration is implemented. Bootstrap enables new empty
  namespaces only; populated legacy namespaces without the readiness marker refuse
  new catalog reads. Pending old wide-record intents may have tags generated under
  different profiling limits: do not upgrade their worker blindly. Drain with the
  original worker or design a versioned rebuild/migration before cutover.
- Full scoped-row coverage scans remain. Array/join execution still uses the raw
  correctness baseline. PostgreSQL control-plane scale, scan economics, compaction,
  disk/tag/index overhead and distributed failure behavior are not established by
  these small local fixtures. No arbitrary-size promise follows from pagination.

## Next architectural gates

1. Add bounded schema/description search with explicit ambiguity/coverage evidence,
   and held-out wide-schema questions whose wording does not expose exact field
   names. Include distracting collections, compound keys and omitted-condition traps.
2. Measure real scan, metadata-write, tag/index and compaction costs under sustained
   mixed writes/queries and growing schema diversity; profile array/join paths.
3. Run the same exact-answer oracle under 1/2/4-worker layouts and failures. Measure
   throughput, p95 latency, queue growth, disk amplification and coverage refusals.
   Reject an architecture that cannot distribute the dominant work; do not use
   prompt tuning or larger fixed limits to conceal that result.
4. Before public integration, implement catalog lifecycle/current statistics and a
   versioned migration protocol. Keep the existing root service unchanged until
   the architecture gates justify replacing its engine.

Run locally, after starting the documented native Compose and PostgreSQL fixtures:

```sh
cd tests/nativejson
go test -race . -count=1
DORIS_FIELD_CATALOG=1 DORIS_PIPELINE=1 go test -race . -count=1 -v \
  -run '^TestNativeFieldCatalog$|^TestNativePagedEvaluation$|^TestNativePagedChallenge$'
```

The Compose qualification service exposes `DORIS_FIELD_CATALOG` and separately
opt-in `DORIS_FIELD_MODEL`. The hosted width test permits at most 20 calls, normally
14. Existing credentials remain private environment configuration. It creates fresh
retained namespaces and does not delete prior evidence or data.
