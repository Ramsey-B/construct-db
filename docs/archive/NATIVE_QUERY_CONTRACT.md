> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native query compiler: exactness before physical optimization

Latest follow-up: [maintained metadata](NATIVE_MAINTAINED_METADATA.md) supplies
statement-bound original-type tags for consulted paths and their ancestors.
The default pipeline can accept compatible writes without revision invalidation;
the earlier profiler-fenced strategy remains a regression reference. Tag scan
economics and broad live-model reliability remain unqualified.

2026-09-25. Part of [architecture Gate A](ARCHITECTURE_GO_NO_GO.md), not a
production migration, LLM accuracy result, or scale qualification. Implementation:
query.go (retired source); tests: query_test.go (retired source).
No new service, dependency, corpus embedding, or hosted model call.

Follow-up: [the scoped native pipeline](NATIVE_PIPELINE_QUALIFICATION.md) now feeds
this compiler from the existing profiler and shared model transport. Eligible
scalar counts/sums have a revision-fenced native-subcolumn strategy, checked
against this JSON baseline and actual EXPLAIN plans. Scripted integration passes.
The first approved hosted pipeline run passed 6/10 development cases, with two
incorrectly accepted empty answers: query exactness alone is not semantic accuracy.
Model reliability, incremental metadata and large-scale economics remain open.

## What now runs

`DecodeQueryPlan` → `CompileQuery` → `CompiledQuery.Execute` is a reusable Go
execution boundary. Collection and field names are catalog entries, not hardcoded
integration concepts. The caller supplies an authorized tenant-scoped catalog;
only server-admitted relationships can authorize a join. Automatic metadata and
natural-language planning now have the separate scoped adapter linked above;
the original direct compiler tests below still use supplied catalogs.

The proposal cannot supply SQL, tenant, physical table, path syntax, or arbitrary
join expressions. Decoding rejects duplicate/unknown properties and oversized JSON.
Compilation validates every referenced field and relationship. SQL constants use
hex-encoded strings, independent of SQL quoting modes. The compiled statement is
private, and an empty/uncompiled object cannot execute.

Example proposal, after the server has admitted the `owner` relationship and field IDs:

```json
{
  "relation": "owner",
  "output": "left",
  "mode": "records",
  "predicates": [
    {"side": "left", "field": "name", "op": "eq", "value": "editor"},
    {"side": "left", "field": "version", "op": "eq", "value": "8"}
  ]
}
```

Those two fields can refer to the same array element in the catalog. The query
returns distinct original parent records, not exploded items or a prose answer.
`output: right` returns distinct related parent records. The result contains a
complete flag, distinct parent count, and ID/raw-string pairs; raw strings preserve
the original JSON bytes. Exact integer sums are decimal strings, not JSON floats.

## Supported semantics and explicit boundaries

| Feature | Current contract |
| --- | --- |
| Scope | One collection, or one admitted two-collection relationship; tenant comes from caller authorization, never the proposal |
| Types | Exact strings, booleans, signed-64-bit integer tokens; no string/number/bool coercion |
| Predicates | AND, typed equality, integer greater/less, explicit JSON null, missing path |
| Object paths | Up to 16 named members, including dots/spaces through quoted names; unqualified escape/wildcard forms refuse |
| Arrays | One named array per side; all its predicates bind to the same element; empty/null/missing/non-array containers do not satisfy array existence |
| Relationships | 1–4 same-type scalar equality pairs, including compound keys; missing/null/type-mismatched keys do not join |
| Cardinality | Distinct output parents before counting/summing; duplicate array elements and many matching targets do not multiply parents |
| Aggregates | Count and exact integer sum; empty sum is null; selected missing/null/wrong-type sum operands refuse instead of disappearing |
| Raw output | All-or-refuse within caller limits: at most 1,000 records and 8 MiB original raw bytes; not silent LIMIT pagination |
| Failure | Unsupported plan, uncovered scope, output budget, cancellation, execution or incomplete-response error returns no accepted result |

Integer predicates describe **signed integer tokens**, not general mathematical
JSON-number equality. `1`, `"1"`, `true`, and `1.0` are not interchangeable.
Metadata/planning must expose this restriction; it must not translate an ordinary
decimal/range question into integer-only filtering and claim a general answer.
Decimal arithmetic, group-by, multi-hop joins, nested/root-array traversal,
independent array groups, transformed keys/CPE construction, and unrestricted
JSON member-name escaping are not supported by this compiler yet. Unsupported
shapes must remain unavailable rather than be rewritten to different semantics.

## Coverage is part of the statement

The emitted SQL includes source/target scope, coverage, same-element filters,
compound join, parent deduplication, count/sum, raw byte/row budgets and raw output
in **one statement**. Coverage checks the whole involved live collection scope,
including when predicates produce zero candidates. Foreign tenants, unrelated
collections, and tombstones do not block the scope. No unpinned preflight check.

Output is guarded inside SQL as well as checked in Go. Budget failure does not
return a truncated subset with a complete count. Sum uses DECIMAL(38,0); engine
overflow/error is a failure, not a wrapped integer accepted as exact. The executor
uses a 20-second context deadline and discards any partial result on error.
This is not a backend-wide CPU/memory/scan quota or proof of immediate server-side
cancellation. Those require physical admission and engine workload qualification.

## Numeric fallback availability and compatibility

The existing VARIANT envelope still excludes non-int64 numeric tokens. The query
compiler uses JSON parsing/type inspection of original raw data, not coercing
VARIANT subcolumns to guessed types. This allows usable fields in documents that
contain ordinary decimals, exponents, or larger integers elsewhere.

New `raw_only_number_v2` records have passed the **entire** structural validation
walk. The prior walk stopped at the first unsupported number, potentially masking
a later duplicate key. Old `raw_only_number` markers therefore remain uncovered;
they are not silently trusted/upgraded. Reclassification requires an explicit
verified rewrite/migration, not a no-op write (authority intentionally suppresses
unchanged bodies). Existing outbox wire bytes remain immutable during recovery.

Duplicate keys, structural/size exclusions, extreme out-of-range numeric values,
legacy number markers and native parse failures refuse the involved scope.
For admitted numeric fallback, integer guards accept only native int/bigint types;
double/largeint values cannot become rounded integer keys. Raw remains unchanged.
This is not exact decimal support. Coverage remains conservatively collection-wide
for structural failures; per-field availability is future work.

Official engine semantics checked while implementing this boundary:
[JSON_TYPE](https://doris.apache.org/docs/4.x/sql-manual/sql-functions/scalar-functions/json-functions/json-type/)
distinguishes JSON types and missing paths;
[JSON extraction](https://doris.apache.org/docs/4.x/sql-manual/sql-functions/scalar-functions/json-functions/json-extract/)
distinguishes missing from JSON null and supports quoted member paths.
Actual local tests, not documentation alone, qualify the operations above.

## Evidence and remaining gate

Run in the existing local native Compose environment (pause the old stack first
on the small VM; no model keys needed):

```sh
cd tests/nativejson
DORIS_QUERY=1 go test -race -count=1 -run '^TestNativeQuery' -v .
DORIS_QUERY=1 DORIS_AUTHORITY=1 DORIS_ARCHITECTURE_GATE=1 DORIS_QUALIFY=1 go test -race -count=1 -v ./...
go vet ./...
```

Fixtures exercise generic IT-style records and independent commerce names/paths,
mixed types, int64 boundaries, sums beyond int64, compound joins, array traps,
raw fidelity, scope/tombstones, zero-match coverage, numeric fallback, legacy
markers, budgets, cancellation and concurrent atomic cross-collection replacement.
The concurrent test reuses the earlier engine oracle fixture with the compiler,
including epoch joins and alternating covered/uncovered states. It checks count,
raw epoch coherence and refusal observations; it does not measure throughput.
Fresh fixture databases are retained, not silently dropped.

The [combined race-enabled regression](../../testdata/measurements/native-query-v1-regressions.log)
passed all native engine, authority and query tests in 16.070 seconds; `go vet ./...`
also passed. The compiler suite checked 27 fixed exact cases, five coverage
refusals, two output-budget refusals and cancellation. Two concurrent readers
observed 43 accepted results and 40 coverage refusals during 21 atomic writes.
The [initial fallback failure](../../testdata/measurements/native-query-v1-fallback-initial.log)
is retained: the engine accepted an extreme exponent that the test incorrectly
assumed its parser would reject. Admission now excludes that numeric range before
querying, independently of engine acceptance. These are development fixtures,
not held-out model questions or throughput measurements.

**This is a correctness scan baseline, not the scalable physical query path.**
It parses scoped raw JSON in Doris and may scan collections several times through
the CTE branches. Application output memory is bounded, but engine work is not
bounded by those output limits. Broad queries still process broad data. Do not
call this cheap at 50 TB because it produces a small response.

Next, connect existing schema inference and admitted relationships to this catalog
and the existing bounded planner, on this same native write/read backend. Use a
small frozen supported workload plus explicit unsupported questions, with exact
independent answers. In parallel with that integration, the native access-path
decision must prove type-preserving column pruning/predicate pushdown and current
coverage evidence against this baseline; do not promise large-scale economics
until measured bytes/CPU under concurrent writes support it. Do not build another
application-owned raw/items synchronization protocol to obtain those indexes.
Gate A is narrower than the original product's complete query surface; API cutover
and Gate C horizontal capacity remain unqualified.
