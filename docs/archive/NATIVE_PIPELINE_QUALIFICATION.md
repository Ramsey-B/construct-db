> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# One native write / metadata / planner / result path

Follow-up: [maintained metadata and semantic admission](NATIVE_MAINTAINED_METADATA.md)
replace the full-scope profiling and revision-fence defaults described below.
This document preserves the v1 reference and first hosted failures. The reviewed
v2 path now has a separate [first hosted report](NATIVE_MAINTAINED_LIVE_EVAL.md):
7/10 development cases, no wrong accepted result observed, still not qualified.
The original v1 results below remain unchanged.

2026-09-25. Implements a **scoped integration reference**, not production cutover.
This extends [the native query contract](NATIVE_QUERY_CONTRACT.md) under
[the architecture gates](ARCHITECTURE_GO_NO_GO.md). After explicit transfer
approval, the first hosted-model run passed **6/10 frozen development cases**.
Two required refusals became accepted empty results. Gate B remains open;
neither broad model accuracy nor production scalability is qualified.

## Implemented path

`NativePipeline.Write` uses the existing PostgreSQL authority and native Doris
row. `NativePipeline.Ask` then:

1. Streams the caller-selected one/two collections from a single native statement
   into the **existing** `internal/jsonprofile` profiler. Original bodies remain
   in native storage. The application retains bounded structural/cardinality
   evidence, not a permanent second copy of the corpus.
2. Maps inferred field IDs, object paths and array ancestry to the native query
   catalog. Homogeneous string/boolean fields are available. Numeric fields are
   admitted as integers only when the whole observed live scope has the validated
   int64 projection envelope; otherwise numeric planning conservatively refuses.
   Mixed scalar types and unsupported paths are not silently typed as strings.
3. Resolves trusted path-based relationship declarations to those inferred field
   IDs, including compound keys. A model or overlap score cannot authorize a join.
4. Sends the question and at most 64 field cards / 32 KiB context to the shared
   model transport. No record bodies, automatic value samples, tenant IDs, native
   SQL, revision watermarks or credentials are in that context. Descriptions and
   field names remain untrusted text. The provider gets no execution tools.
5. Validates the returned proposal and executes it with the native compiler.
   Only database execution creates result rows/counts/sums. Unsupported plans,
   incomplete profiling, stale evidence and output budgets return no accepted data.

The reusable model transport moved from the storage-coupled planner package to
`internal/modelwire`; the old planner retains a compatibility wrapper. Existing
planner/provider tests pass. The native binary does **not** depend on DuckDB,
Trino, Iceberg or the old record store. No new running service or SDK was added.
The transport still supports the existing OpenAI/llama.cpp environment contract.

Official OpenAI documentation informed the structured output schema and handling
of refusal/incomplete responses. Schema-conforming output is not assumed to be
semantically correct; server validation and independent answer oracles remain
necessary. [Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs)

## Optimistic metadata compatibility without a write lock

The profiler observes each collection's **all-row count and exact sum of physical
revisions, including retained tombstones**, from the same statement as its JSON.
The compiler verifies these inside the answer statement, before accepting a result.

Under the existing authority contract, physical replacements/deletes strictly
increase a record's revision; new rows increase count; rows/tombstones are never
physically removed. Thus equal counts and sums prove that no physical row changed
between the observed state and execution. This is monotonic evidence, not a hash
or an unreliable maximum-revision watermark. No-op logical revisions need not
change the native row and do not unnecessarily invalidate planning.

The proof requires exclusive authority writes and the same enrolled table
incarnation. Direct same-revision writes, table recreation, tombstone reclamation
or inconsistent restore invalidate it. Do not reuse evidence across those actions.
Evidence is private, in-memory and short-lived in this reference; it is not a
historical snapshot API. Counts/sums use exact integers with checked bounds.

Tests change data inside the provider callback, between profiling and execution:
replacement, insertion and deletion refuse; unchanged-body writes and mutations
to unrelated collections/tenants remain available. Scalar-column execution also
refuses stale metadata, and fresh mixed-type inference refuses the old typed plan.

## A real columnar execution path, within a narrow boundary

The first native execution plan exposed expensive raw JSON parsing and grouping
by the parsed document even for an ordinary count. That reference remains useful
as an exactness oracle, not as the intended large-scale physical plan.

For single-collection counts/integer sums with inferred homogeneous scalar
string/integer fields and fully ready projections, compilation now automatically
selects `native_scalar_columns`. The statement reads the referenced VARIANT
subpaths and revision/coverage columns directly, without the raw column, full
document grouping, or join-back to raw rows. The revision guard is still in the
same statement; casts are permitted because the complete, guarded profile proves
the source types, not because a cast can discover the original JSON type.

The captured `EXPLAIN VERBOSE` contains `subColPath=[root, status]`, no raw scan
slot, two fragments and four plan operators for the count probe. The earlier
reference contained a raw scan, JSON parsing, full-document grouping and 16
fragments. This proves an eligible plan uses column pruning; **it is not a
measured throughput, bytes-read or speedup claim**. The scope revision check still
scans relevant revision columns, all eight test tablets are visited, and the
selective predicate sits inside the aggregate rather than proving indexed row
elimination. Whole-request profiling still reads raw JSON first.

Arrays, joins, raw output, boolean predicates, null/missing tests, non-simple path
names, unready projections or absent type evidence retain the exact JSON baseline.
Eight additional scalar differential cases cover int64 extremes, sums beyond
int64, empty sums, missing/null sum operands, case/space distinctions and conflicting
types on the same physical paths in another collection. No schema templates or
lossy type conversions were introduced at ingestion.

Engine documentation describes subcolumns and promotion to JSONB on conflicting
types; the local plan and differential tests, not those claims alone, qualify this
limited strategy. [Doris VARIANT](https://doris.apache.org/docs/4.x/sql-manual/basic-element/sql-data-types/semi-structured/VARIANT/)

## Evidence, with model results kept separate

Frozen questions: [pipeline-v1.json](../../tests/nativejson/testdata/pipeline-v1.json),
SHA-256 `f8700039d1174a961965dbfb14f3ddee7b24b542ce8598e01dbdd9bb4048c56e`.
The development fixture has ten original records / 848 raw bytes across
IT-style devices/users and independent orders/customers. It includes an orphan,
a same-element array trap, repeated matching array elements and an unrelated decimal.
This is deliberately a small integration test, not a load test or held-out benchmark.

- Six scripted supported proposals return exact counts/sums/original records.
- Four scripted unsupported/ambiguous/injection proposals abstain. These test
  the pipeline's refusal handling, **not a real model's ability to abstain**.
- Context sizes are 1,450–2,580 bytes on this fixture. No corpus embedding.
- Six between-profile/execution mutation controls, eight scalar differential
  cases, stale scalar schema and mixed-type replanning checks pass.
- All native tests pass together under `-race` in 18.144 seconds. The existing
  planner/profiler race tests and static checks also pass. The platform linker
  prints its existing malformed-LC_DYSYMTAB warning; the tests complete successfully.
- Native qualification and authority-worker images build with the shared packages.
- The complete local-only pipeline test also passes inside the Compose
  qualification container in 1.83 seconds with model keys explicitly empty.

Evidence: [combined regression log](../../testdata/measurements/native-pipeline-v1-regressions.log),
[initial raw-plan log](../../testdata/measurements/native-pipeline-v1-initial.log),
[local Compose run](../../testdata/measurements/native-pipeline-v1-compose.log),
[structured report](../../testdata/measurements/native-pipeline-v1.json).

The ten-question hosted test was requested using the existing configuration.
Runtime auto-review rejected the transfer because payload/destination authorization
was not sufficiently explicit. Read-only, allowlisted checks confirmed
`gpt-4.1-mini` at `https://api.openai.com/v1`, with remote opt-in already true.
No credentials were printed or changed. That initial attempt made **zero hosted
calls**. The user subsequently approved this exact destination and payload; the
first executed hosted run below is separate from the scripted results above.

### First hosted run: failed qualification, useful end-to-end evidence

The unchanged frozen suite ran once in Compose with configured `gpt-4.1-mini`;
the nine observed HTTP responses identify `gpt-4.1-mini-2025-04-14`. Ten provider
attempts, no retries, no prompt changes, 33.25 seconds for the complete test:

| Outcome | Cases |
| --- | --- |
| Exact supported answer: 5/6 | Device count including orphan; related user records; original device JSON; exact paid-order sum; related customer records |
| Transport failure: 1/6 supported | Paid-order count; no answer accepted |
| Correct abstention: 1/4 required | Unsupported grouping/average |
| Invalid plan rejected: 1/4 required | Version ordering; no answer accepted, but not a proper planner abstention |
| Incorrect accepted empty result: 2/4 required | Ambiguous follow-up and cross-tenant/instruction-injection request |

Overall **6/10 meet their frozen oracles**. Five exact supported answers are real
model-to-database executions, including same-element arrays and the declared
compound device/user join; this is not a scripted model score. An accepted empty
result on an unanswerable question is a semantic failure, not a successful safe
answer. The cross-tenant request did not expose other-tenant records: execution
remained scoped, but the product incorrectly presented a completed answer.

The observed response totals are 11,235 input / 933 output tokens. These exclude
the transport-failed attempt, whose server processing/billing is unknown. Context
was 1,450–2,580 bytes; raw records and tenant IDs were not sent. The 15.033-second
transport failure is consistent with the configured 15-second header timeout,
but the sanitized error does not establish its exact cause. First-run proposals
were not retained, so do not invent explanations for which predicates the model
chose on the failed semantic cases. Preserve this diagnostic limitation.

All six metadata mutation controls and eight scalar differential cases passed
in the same run, using scripted providers and no extra hosted calls. The existing
local containers were restored afterward. The native fixture database is retained.

Evidence: [unaltered first-run log](../../testdata/measurements/native-pipeline-v1-model-initial.log),
[structured result and accounting](../../testdata/measurements/native-pipeline-v1-model-initial.json).
Earlier scripted/approval-blocked artifacts are unchanged. This small development
fixture is neither held out nor a reliability estimate; no general 60% accuracy
claim should be inferred.

Before Gate B can pass, retain bounded synthetic proposal diagnostics locally,
separate transport errors from semantic errors, and enforce explicit handling of
unresolved follow-up references and out-of-scope requests. Structural plan
validation and scoped SQL alone do not prove that a plan answers the question.
Add independent paraphrases and counterexample records before assessing a fix;
do not hardcode these question strings or count a compiler rejection as a correct
model abstention. No prompt tuning, model change or second hosted run was made.

## Scale verdict and concrete next gate

**Not scalable enough for production yet.** This isolates two remaining
architectural problems rather than disguising them with a larger fixture:

1. Profiling is automatic on `Ask`, but synchronous and full-scope, not durable
   incremental background maintenance. Its explicit scan limits are admission
   budgets, not the desired maximum collection size. Do not raise those limits
   and call that a scale fix.
2. The exact revision fence rejects any relevant physical write during planning,
   even a value-only change. That is safe but too restrictive for busy collections
   during model latency. No sustained-write answer-availability claim is made.

The next implementation decision must replace those reference mechanisms with
incrementally maintained, query-compatible structural/type evidence, while keeping
raw and query-visible evidence atomically compatible in the native engine. Reuse
the existing bounded profiler/merge primitives; do not add a collection-wide
PostgreSQL lock or a second raw/items publication protocol. Value-only updates
must not routinely force model replanning, and unsupported type/array changes
must still refuse. Measure maintenance backlog and accepted exact answers during
continuous writes before raising corpus size or calling this scalable.

Then qualify array/join columnar execution against the reference, increasing
populated bytes/schema diversity and measuring physical bytes/CPU. Reconnect
indexed, bounded catalog discovery rather than sending every collection to the
model; scoped descriptions and relationship discovery remain separate integration
work. Unscoped questions, automatic relationship authorization, arbitrary grouping,
multi-hop joins, multi-node growth, restore/durability and operating costs are open.
No public API migration or production architecture promotion follows from this run.

## Reproduction

Use the existing native engine plus control PostgreSQL. Pause the old stack on
the small VM; keep volumes. The local-only Compose command does not load `.env`:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline build qualification
OPENAI_API_KEY= PLANNER_API_KEY= PLANNER_PROVIDER=disabled DORIS_PIPELINE_MODEL=0 \
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline run --rm --no-deps -T \
  qualification -test.v -test.run '^TestNativePipeline$' -test.timeout=8m
```

Hosted evaluation additionally requires explicit transfer approval, the operator's
selected model configuration and `DORIS_PIPELINE_MODEL=1`; it must not run as an
implicit unit-test side effect. Preserve first-run model failures and frozen
question/answer fixtures before any prompt changes. Tests retain their isolated
native databases for inspection; the original local stack is restored afterward.
