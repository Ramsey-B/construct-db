# Status history — archived 2026-10-12

This preserves the former 2,557-line STATUS.md before its north-star scorecard rewrite.
Reports describe successive implementations and contain superseded claims, including
the old overall assessment. They are evidence, not current status or a work queue.
Use [current status](../../STATUS.md) and [the active roadmap](../../ROADMAP.md).
No test evidence was deleted. Relative Markdown links below were relocated.

---

# Product status

Updated 2026-10-12. This is the authoritative product scorecard, not an experiment
log. The [roadmap](../../ROADMAP.md) is the only active remaining-work list.
The [architecture diagram](../../ARCHITECTURE.md) separates the agreed target from the
existing implementation.

## Direction correction — 2026-10-09

Bucket storage was an existing requirement, not a new clarification. The active
direction is **MinIO/S3 + a common Iceberg/Parquet contract, DuckDB on premises and
Aurora lake execution on AWS, with one Go semantic layer**. Hosting on AWS is an
option; format/semantic portability must be considered from the first local design.

**Doris has been removed at the user's request.** Prior measurements and data oracles
remain evidence, not qualification of the intended bucket-backed path. The earlier
implementation's publication/maintenance failures did not disprove that architecture.
Do not restart its custom file plane unchanged either.

**Delivery priority: P3.S3 natural-language accuracy and bounded navigation are active.** The
[roadmap](../../ROADMAP.md#current-task-and-milestone-order) now puts the automatically
maintained schema, relationships and natural-language API workflow ahead of further
storage tuning. This is a sequencing change, not newly implemented functionality.
P1/P2 maintenance work below is retained evidence/deferred hardening, except for
reproduced product blockers or safety defects. Earlier “next” paragraphs do not
override the roadmap. The schema/query HTTP workflow is now integrated as an
opt-in local Compose service; the default application still uses the legacy path.

### Latest navigation increment — experimental model-directed scope discovery

`POST /v2/questions` now accepts `discover:true` instead of explicit `scope`.
The shared provider proposes bounded catalog searches, scoped note/approved-relation
inspection, scope selection or refusal. Approved neighbors are verified against
tenant-scoped catalog entries without a model call per neighbor. The existing
planner then resolves current fields and executes the query. Responses include
discovery coverage, search pages, selected scope and the replayable executed query.
Explicit scopes keep their existing one-call workflow and unchanged query prompt.

Limits: six discovery decisions plus one final planner call, 20 search results,
eight notes/eight mappings per inspection, up to eight bounded neighbor lookups,
32 KiB per discovery input including prompt/schema, 128 KiB summed discovery context
JSON and one shared 30-second deadline. Dynamic enums constrain known IDs/cursors;
server checks independently reject unknown IDs, invalid continuation, repeated work,
generation drift and changed/revoked inspected meaning. Published discovery is not
complete tenant inventory; `exhaustive:false` remains visible. Wide-schema field
paging and pending-inventory completeness are not implemented by this increment.

**Implemented, but live discovery is not qualified yet.** Three unchanged
development questions were run twice per revision on 13 bucket-backed collections.
The current revision passes **5/6 attempts**: **3/4 supported answers**, **2/2 expected
coverage refusals**, and **zero wrong accepted answers**. Both assets → people → teams
join runs now return the exact count; successful answers take 12.25–25.79 seconds
and 3–5 model calls. One field-based opaque-collection lookup unnecessarily refuses
because it over-applies the non-exhaustive coverage warning. That remains an
availability failure even though the repeat succeeds. Current reported usage:
29,141 input / 4,779 output tokens, not a billing estimate.

[Evidence](../../tests/lakecontract/questions-discovery-2026-10-12.json) and the
[current run log](../../tests/lakecontract/questions-discovery-scope-2026-10-12.log)
include source fingerprints, synthetic proposals and all failures. The
[first trial](../../tests/lakecontract/questions-discovery-2026-10-12.log) exposed an
invented cursor and deadline; the [second trial](../../tests/lakecontract/questions-discovery-final-2026-10-12.log)
still selected irrelevant departments instead of discovering teams and failed by
timeout/refusal. The current prompt explicitly requires every requested graph hop;
no fixture data, expected answers, executor semantics or model defaults were weakened.
These are development regressions after tuning, not fresh held-out accuracy evidence.

Full Go race suite passes, including both protocol adapters, cursor/call/context
bounds, cancellation, inspected meaning changes/revocation and generation change
between selection and final planning. Scripted bucket discovery, query replay and
the original exact-question regressions pass twice. The shared discriminated output
schema follows [official structured-output constraints](https://developers.openai.com/api/docs/guides/structured-outputs);
no vendor SDK entered the semantic layer, no service or storage format changed.

**Next:** resolve the published-candidate versus exhaustive-inventory distinction
and stabilize supported discovery within the fixed deadline, then wide-schema field
navigation and broader catalog-growth qualification. Do not mark this gate complete
or resume storage tuning based on the successful scripted runs.

### Preceding navigation increment — bounded collection discovery

Implemented `POST /v2/collections/search` through the engine-independent
`schemacatalog.CollectionReader` port, wired into the opt-in host. It searches
collection IDs and inferred field paths, with literal case-insensitive filters
and byte-ordered pages of at most 100 entries. Responses contain only IDs and
catalog generations, never raw values, examples, sketches or physical sources.
The existing PostgreSQL catalog serves the request; no bucket scan or model call.

Coverage is explicitly `published_schemas_only`, freshness `unchecked`: pending
collections may be absent and old/incomplete schemas may appear. A continuation
is not a pinned snapshot or proof of complete dataset coverage. Readiness and
execution validation remain mandatory. Filtered searches can inspect more metadata
than the returned page. The question endpoint now uses it through the experimental
bounded loop above; the catalog tests alone are not model-accuracy evidence.

Validation: full Go race suite passes. The local integration race binary passes
twice with `-test.run '^(TestLakeCollectionCatalogNavigation|TestLakeCollectionNavigationHTTP|TestLakeSchemaIndexedCatalog|TestLakeQuestionReplay|TestLakeQuestions)$' -test.count=2`.
The [new tests](../../tests/lakecontract/collection_navigation_test.go) cover 1,004 populated
inferred schemas in a **metadata-only** catalog fixture, complete paged traversal,
name/path filter oracles, escaping, tenant/namespace isolation and generation changes.
A separate bucket-backed HTTP test checks actual writes → collection discovery →
inferred field lookup → exact raw records, then restart and replacement. Existing
605-field catalog concurrency tests and question/replay regressions also pass.
No provider settings, prompt or storage contract changed.

Query-result pagination is now explicitly specified in the active roadmap with
stable ordering, bounded retained cuts, cursor authorization and write/restart/expiry
acceptance cases. It remains unimplemented; catalog pages do not substitute for it.

### Preceding API increment — inspect and refine executed queries

Successful `/v2/questions` responses now include top-level `executed_queries`.
The direct `/v2/collections/{collection}/queries/execute` endpoint returns the same
field. Each item is the complete validated logical request actually passed to the
executor: plan, limits, inferred generation/mapping revisions and visibility receipts.
Existing question `plan` and result fields remain. Currently there is one query per
answer; this is not physical SQL or an internal metadata/scan trace.

Users can POST an item to the direct endpoint, or edit its predicates/aggregates,
without another model call. Current authentication, metadata and relationship
checks still apply; replay is not historical time-travel or an authorization grant.
Question refusals/errors omit executed queries. Filter values may be sensitive.
See the [API contract](../../api/collections-v2.yaml).

Validation on 2026-10-12: full `go test -race ./... -timeout 120s` passes.
The local bucket-backed race binary passes **twice** with
`-test.run '^(TestLakeQuestionReplay|TestLakeQueryShapes|TestLakeJoinTree|TestLakeQuestions)$' -test.count=2`.
The [new replay test](../../tests/lakecontract/questions_replay_test.go) checks four-collection
array joins, edited predicates, exact raw bytes, receipt/vector preservation,
cross-tenant denial, revocation and stale-generation rejection. Nine supported
[scripted question cases](../../tests/lakecontract/questions_test.go) also replay their
count/raw/exact-sum results unchanged, including compound joins and correlated arrays.
Existing raw/projected multi-join and grouped/nested regressions pass unchanged.
Both model protocol unit tests confirm replay makes no extra model call; no paid
model run or planner/storage change was needed for this response-contract addition.
Bounded metadata navigation remains the next core S3 work.

### Preceding accuracy increment — literal and grouping interpretation

Fixed the shared, provider-neutral planner instructions: equality literals use the
inferred queryable type without requiring quotation marks in natural language;
leading zeros, version components and boolean-looking strings retain their spelling.
Sentence punctuation stays outside an unquoted value, while explicitly quoted
trailing punctuation remains part of it. Both grouped counts and sums now explicitly
describe the executor's existing separation of missing, null and typed values.
Refusal guidance distinguishes ambiguous intent from unsupported operations and
missing schema context. No executor coercion, relaxed validator, model switch,
additional model call, storage change or `.env` edit.

Added 12 literal/grouping probes and four quoted/unquoted boundary probes.
**Final validation: 66/66 passes twice** with GPT-5.4-2026-03-05 medium: **108/108
supported attempts answered exactly, 24/24 correct refusals, zero wrong accepted
answers and no retries**. This includes the clarified 50-case regression suite.
Median request latency is 4.80 s, p95 10.11 s, maximum 16.50 s; reported usage is
842,228 input / 46,990 output tokens, not a billing estimate. This expanded suite
has a different question mix from the baseline, so it is not a latency speedup claim.
The [final evidence](../../tests/lakecontract/questions-capability-final-2026-10-12.json)
and [full log](../../tests/lakecontract/questions-capability-final-2026-10-12.log) retain
every result, source fingerprint and prompt revision. The full Go race suite passes,
including both protocol adapters and strict executor literal-type/ordering checks.
The existing bucket-backed grouped/nested, raw/projected multi-join and scripted
question regressions also pass, including isolation, restart/delete, stale generation,
revocation and replacement-during-planning checks. Those mutation checks use scripted
proposals and do not replace the remaining live-model mutation qualification.

The [failed intermediate trial](../../tests/lakecontract/questions-capability-failed-2026-10-12.json)
is retained: it incorrectly included a sentence-ending period in a version literal,
returning no records, and was stopped rather than accepted. The final instructions
address that boundary explicitly. One ambiguous fixture phrase, "a single package",
was separately clarified to "at least one package" in
[fixture v2](../../tests/lakecontract/testdata/questions-holdout-v2.json). A unit test proves
that all original data, mappings and expected answers are unchanged; v1 and its
failure remain available. No case is silently dropped or reclassified as a pass.

Following the [official prompting guidance](https://developers.openai.com/api/docs/guides/prompt-engineering),
the change stays narrow and uses the same model/settings for comparison. These are
now regression results after tuning on exposed failures, not fresh broad held-out
qualification. Next remains bounded metadata navigation and the uncompleted S3/S4
coverage in the roadmap; optional background LLM exploration stays lower priority.

### Preceding accuracy increment — frozen unfamiliar questions

Added 30 SHA-256-pinned logistics questions before any model run, bringing the
baseline to **50 cases: 40 supported and 10 expected refusals across four domains**.
The new cases were held out from prompt/production tuning. They run through the
same provider-neutral API and real bucket-backed executor, with explicit approved
mappings and independent record-membership/raw-byte/integer/grouping oracles.
No runtime service, production prompt, provider default or `.env` changed.

The two new held-out runs scored **27/30 and 28/30**, with **zero wrong accepted
answers**. Five supported-query attempts were unnecessarily refused: string-valued
revision literals (three attempts), and separate missing/null grouping (two).
All ten expected-refusal attempts passed. These are supported-answer availability
failures, not successes or newly unsupported operations; the accuracy gate stays
open. Inconsistent success on a repeat does not erase a prior failure.

The complete 50-case baseline scored **47/50 and 48/50** with
GPT-5.4-2026-03-05 medium: **75/80 supported attempts answered exactly, 20/20
expected refusals correct, zero wrong accepted answers, no retries**. Median
end-to-end request latency was 5.10 seconds; p95 12.68 seconds; maximum 17.60 seconds.
Reported usage was 695,318 input / 39,898 output tokens (not a billing estimate).
The [versioned evidence](../../tests/lakecontract/questions-holdout-2026-10-12.json)
and [full run log](../../tests/lakecontract/questions-holdout-2026-10-12.log) retain every
case and failure. The runner exited nonzero as required. These runs use freshly
seeded local test warehouses, not large-data or concurrent-mutation qualification.

The [fixture](../../tests/lakecontract/testdata/questions-holdout-v1.json) and
[grader](../../tests/lakecontract/questions_holdout_test.go) remain unchanged from their
first live execution. Additional grader tests reject partial answers, wrong output
shapes, duplicate parents, lost raw bytes, rounded sums, merged missing/null groups
and provider outages masquerading as correct refusals. The full Go race suite passes.
This uses frozen task-specific data and deterministic output grading, following
the [evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices);
there is no LLM judge or new evaluation service.

**Next:** fix capability/literal interpretation through generic contract guidance,
not fixture-specific rules, while retaining this failed baseline. Cases exposed
during that tuning become regressions, not fresh holdouts. Then continue bounded
metadata navigation. The numeric case inventory does not complete S3: supported
follow-ups, constructed-key NL cases, live mutation/restart, actual local-model
qualification and metadata-growth acceptance remain open. Background LLM exploration
is still planned and lower priority, not newly implemented by this checkpoint.

### Preceding relationship increment — metadata-generated compound hypotheses

`POST /v2/collections/{collection}/relationships/suggest` now generates additional
key components for a supplied baseline mapping from private inferred metadata.
`relationships/refine` with `discover: true` generates and exactly compares them
in one request. No additional field IDs, naming conventions, examples, LLM call,
manual candidate list or new service is required. Baseline selection is still
scoped to two explicit collections, not autonomous tenant-wide exploration.

Discovery signature version 2 retains two-/few-valued string/integer fields
privately, without adding them to global standalone-key postings. Existing inference
workers upgrade metadata from retained evidence. The generator reads at most 64
signature/field rows per side, ranks candidate scope components and expands up to
three components into at most seven compatible extensions. Truncation and
non-exhaustive coverage are explicit. Constants, booleans, mixed types and arrays
are excluded from this initial generator; existing explicit array joins/refinement
remain available. Scope-first ranking is a heuristic, not semantic confidence.

Raw/projected bucket tests pass twice: opaque, unrelated field names still yield
the two scope components needed for a three-field key. A two-valued status trap
has matching marginal evidence but fails exact tuple validation. Every generated
candidate is checked against an independent JSON oracle; explicit approval then
returns the expected eight records by count. Restart, deletion/stale generation,
tenant isolation and unchanged global scope-field ineligibility pass. Wider
70-field metadata fixtures check bounded pages, truncation, namespace isolation,
old-version refusal and the absence of low-cardinality global posting growth.
See [evidence](../../tests/lakecontract/compound-discovery-2026-10-12.json).
Final full root race suite, affected vet and 132 OpenAPI local-reference checks
pass. Existing global discovery, weighting, explicit refinement and automatic
array bucket regressions pass. One array-worker shutdown logged a transaction
already closed retry; the test passed, and no claim of fixing that log is made.

Remaining: broader candidate recall/paging, array component generation and held-out
live-model compound-query accuracy, followed by the stated performance/scale gates.
Scheduling should use a small reusable runner when needed by core discovery;
optional LLM review/annotation handlers remain lower-priority P7 work. The
[reusable boundary](../../ROADMAP.md#reusable-background-work-boundary-planned) is a design
decision, not implemented scheduling or new test evidence. Current workers are
specialized. No new live-model qualification or default image cutover is claimed.

### Preceding relationship increment — compound hypothesis comparison

`POST /v2/collections/{collection}/relationships/refine` compares a baseline with
1–8 supplied compound extensions, up to four typed components per mapping. It
reuses the existing exact validator/cache behind the same backend-independent port;
no new engine, service, raw-data replica or model dependency. Matching tuples is
not inferred from separate field overlaps. Low-cardinality account/region fields
can be useful components even though they are poor standalone keys.

The comparison reports reduced ambiguity only when keyed populations and source
matches are preserved, distinct support is sufficient and target fanout decreases.
All measurements must bind the same source vector. Errors discard the entire
comparison. Evidence does not create a declaration or approval. Array hypotheses
retain exact membership evidence but do not claim an improvement without a
baseline-membership inclusion proof.

Raw/projected bucket acceptance passes **twice each**, with an independent tuple
oracle: ID → ID/account → ID/account/region reduces maximum fanout 4 → 2 → 1;
constant, misleading-marginal and null/missing traps do not qualify. Explicitly
approving the three-field mapping returns eight original records and sum 36.
Restart, deletion and tenant isolation pass. See [evidence](../../tests/lakecontract/relationship-refinement-2026-10-12.json).
Final full root race suite, affected vet and 123 OpenAPI reference checks pass;
existing bucket multi-join, scalar/projected validation and scripted question
regressions pass. The standalone service image was not rebuilt.

This is **comparison of supplied hypotheses**, not autonomous compound discovery
or new live-model accuracy evidence. It can perform up to nine exact validations
under the request deadline; uncached scans are not a scalable global search method.
Next: bounded metadata-based hypothesis generation, including low-cardinality scope
components, and held-out compound-query cases within the active S3 accuracy gate.

### Preceding P3.S3 checkpoint — multi-join execution and complex-question testing

`join_tree_v1` now executes connected chains and branches of approved relationships,
with OR-of-AND filters and grouped parent counts/exact integer sums. The direct API
supports up to eight collections/seven edges; `collection-question-v2` plans over
the existing four-collection bounded metadata scope. No new service or storage change.

Four-collection raw and projected bucket tests pass twice. They prove that separate
array elements cannot be stitched into a false multi-hop match, repeated memberships
and target parents cannot inflate aggregates, and OR overlap is deduplicated before
the exact >2^53 sum. Raw bytes, reverse output, source vectors, tenant isolation,
restart/delete/stale generations and in-flight relationship revocation also pass.
All approvals are read as one atomic vector before and after execution.

The eight new natural-language development cases are graded on returned data,
not on whether the proposed query parses. **GPT-4.1 fails the expanded suite:** it
can omit requested intermediate/leaf filters and return wrong accepted results.
The initial schema permitted invalid empty OR branches; it now forbids them.
A generic all-conditions prompt check did not resolve the semantic omissions.
The retained evidence distinguishes those wrong answers from safe refusals.
This is why the older 12/12 result below must not be treated as qualification for
every newly added capability. See [complex-query evidence](../../tests/lakecontract/join-tree-2026-10-12.json).

**Final comparison: GPT-5.4-2026-03-05 with medium reasoning passes 20/20 twice**
(15 exact data results + 5 correct refusals per run), with no wrong accepted answers
in those 40 requests. The eight-case complex suite v2 explicitly says “at least one”
after v1's “single” wording caused a reasonable exactly-one interpretation; both
versions and the original failures are retained. The 15-second header-timeout failure
is also retained. Final test configuration uses 4,096 output tokens and a 28-second
provider timeout inside the unchanged 30-second HTTP deadline. No silent retries,
`.env` edits, default model changes or provider-specific semantic code.

Final latency: **2.319–22.356 seconds**, median **5.168 s**, nearest-rank p95 **13.906 s**.
The 40 calls reported 184,284 input / 16,372 output tokens. At the published
[GPT-5.4 rates](https://developers.openai.com/api/docs/models/gpt-5.4), treating all
input as uncached gives a **$0.70629 upper estimate** for those final calls, not an
invoice or an estimate for the earlier trials. First pass shared the local stack
with regressions, so this is correctness evidence with observed latency, not an
isolated load benchmark. No real local model was qualified.

Full root race suite and affected vet pass; API reference/doc-link checks pass.
The additional projected constructed-key regression hit a PostgreSQL initialization
deadlock while two test suites initialized the shared catalog concurrently, then
passed twice when run serially. The setup failure is retained, not claimed fixed.
No standalone service image was rebuilt; tests exercised current-source HTTP hosts
against the existing Compose dependencies.
Remaining: held-out broader intent accuracy, paged metadata navigation, follow-ups,
automatic relationship selection in questions, remaining query operators and scale
qualification. The per-query width bound is not a limit on total stored collections.

### Preceding P3.S3 checkpoint — first questions return bucket-backed data

`POST /v2/questions` now connects inferred schemas, scoped descriptions, approved
relationships and exact execution through a provider-independent model port.
It returns raw JSON/counts/sums, not model-written answers. Models receive bounded
metadata; scalar examples require explicit model-audience grants. IDs, types,
array scopes, approval revisions and current source generations are revalidated.
Concurrent replacement during planning refuses instead of executing stale metadata.
One model call per request; no silent retry or new service.

[Evidence](../../tests/lakecontract/questions-2026-10-12.json): the unchanged three-domain
development suite passes **12/12 twice with GPT-4.1-2025-04-14**—9 exact data results,
3 correct ambiguity/unsupported refusals, **zero wrong accepted answers in those
two runs**, 1.105–2.376 seconds per request. It exercises same-element software and
laboratory filters, compound account/principal joins, both join output sides, raw
byte fidelity, null/missing distinctions and a sum above 2^53. Per run: 33,672 input
tokens and 1,395/1,356 output tokens. The suite is development data, not held out.

**Important measured limitation:** the configured GPT-4.1-mini did not qualify.
Initial and repeated runs included wrong accepted literals/output-side/aggregate
interpretations, plus supported refusals. Bounded ID choices and authorized examples
improved supported questions but did not reliably fix ambiguity/unsupported intent.
All four mini-model runs remain in the evidence. `.env` was not changed, and the
endpoint is disabled unless a provider is explicitly configured. A validated query
is not by itself proof that the model understood the question.

Both protocol shapes pass unit contracts, including malformed output/rate limits
and sample-privacy bounds. Full root race suite, affected vet and 105 OpenAPI
reference checks pass; declared/automatic array, compound and navigation bucket
regressions pass twice. Scripted bucket acceptance passes twice, including
restart, tenant isolation and a replacement while planning. Standalone service image
was not rebuilt; current-source HTTP tests use existing Compose dependencies.
No real local model was run. Automatic relationship selection, tenant-wide/paged
metadata discovery, follow-ups and the 40+10 held-out suite remain S3 work.
Multi-hop tree execution was added in the later checkpoint above.
Current explicit scope/context caps are refusal boundaries, not the target scaling
architecture. This is the first integrated model workflow, not a production release.

### Preceding requested P3.S2 completion — automatic array relationships

`Device.Users[].id` and primitive `Users[]` fields now support exact relationship
validation and automatic execution inside host identity scopes. Array ancestry is
explicit in the grant; a scalar grant cannot implicitly authorize an array field.
No per-pair approval is needed within that domain. Schema inference remains automatic.

New evidence separates parent records from distinct parent/key memberships. Repeated
array elements count once per parent; identical keys on two target parents remain
ambiguous. Every non-null source membership must resolve. Matching one user does
not hide another unresolved user on the same device. The existing minimum of eight
distinct matching keys applies across the collection, not to each device.

[Acceptance](../../tests/lakecontract/automatic-array-2026-10-12.json): final raw
array-to-scalar runs pass twice (**7.65/7.64s**) and projection-configured array-to-array
runs twice (**7.65/7.67s**), including scheduled background waits. Both also test
primitive user-ID arrays. Independent oracles distinguish **8 keyed devices, 16
associations and 8 users**; duplicate elements do not inflate count or exact sum 36.
A missing association leaves all 8 devices partly matched but only 15/16 associations
resolved; automatic execution correctly refuses. Mutation/deletion, duplicate targets,
same-element filters, raw fidelity, scope/tenant isolation, explicit declaration
priority, persistent cache and autonomous post-write refresh pass.

Declared compound/nested/root-array validation, existing scalar automatic/exact
validation and background/coalescing suites also pass twice. Final full root race
suite, affected vet and OpenAPI reference checks pass. No service/format change or
model calls. Standalone service image remains unrebuilt; current-source HTTP tests
use the existing isolated Compose dependencies.

**Next remains P3.S3 natural-language integration.** Automatic compound grants,
array transforms, element-level aggregates and sibling quantifiers remain explicit
capability gaps; ordinary multi-key array fields are no longer one of them.

### Preceding P3.S2 checkpoint — explicit correlated array joins

Approved declarations can opt into `key_mode: "element_tuple_v1"`. Scalar,
root-array and nested-array endpoints support compound keys along one correlated
ancestry per side. Keys and predicates share the same elements; sibling branches
refuse. Repeated elements cannot multiply parent records/counts/sums/groups.
Deduplicated parent/key tuples feed an existence join, not enumeration of all
matching parent pairs. Existing scalar and constructed mappings remain unchanged.

[Acceptance](../../tests/lakecontract/array-relationships-2026-10-12.json): final raw
bucket/HTTP trials pass twice (**3.87/3.63s**) and projection-configured trials
twice (**4.78/3.87s**). These exercise array raw fallback and scalar endpoints,
not a new array projection format. Oracles cover both raw-output sides, nested and
root arrays, compound account scope, swapped-component traps, duplicate elements,
same-element filters, exact integer keys above 2^53, sums/grouping, null/missing/empty,
replacement/delete, type drift, stale generations, restart and revocation.
Automatic scalar, declared scalar/compound, exact-validation and 14-plan grouped/
nested regressions pass twice. Final root race suite, affected vet and OpenAPI
reference checks pass. No new service or storage-format change.

**Next: P3.S3 natural-language workflow**, using these shared contracts. Array
statistics and scoped automatic authorization are now implemented above with
separate membership evidence. Array transforms, sibling-array
quantifiers and element-level aggregates are also unsupported, not silently inferred.
The standalone service image was not rebuilt; current source ran against the
existing local Compose dependencies. No model calls were made in this slice.

### Preceding P3.S2 checkpoint — shared validation and automatic background refresh

Same-instance concurrent cold validations now share work by full tenant/source/key
identity. A successful host-scoped automatic query registers a bounded, expiring
interest; the existing worker lifecycle refreshes that mapping automatically after
writes, using current schemas and protected cuts. No manual refresh endpoint or new
service. A separate reader keeps this work off query/inference engine gates.

[Acceptance](../../tests/lakecontract/validation-work-2026-10-12.json): raw bucket/HTTP
trials pass twice (**15.71/15.73s**) and projected trials twice (**15.80/15.78s**),
including scheduled waits. In each, **eight forced concurrent cold misses produce
one exact validation scan/save**. Without another query/validation request, the worker
refreshes after a write, caches disqualifying duplicate-target evidence, then
refreshes after restoration. Exact count 8, duplicate refusal and persisted restart
hits pass. Existing automatic-query tests also pass twice on each execution path.
Unit race tests cover independent cancellation, leader failure, source/binding/tenant
separation, capacity, fair visits, expiry and request-copy isolation.
Existing declared joins, exact validation and 14-plan grouped/nested-array suites
pass twice. Full root race tests, affected vet, OpenAPI references and doc links pass.

Limits are explicit: 32 tracked in-flight identities and 32 recently used mappings per
instance; fifteen-minute idle expiry, one background attempt per five-second pause,
twenty-second attempt deadline. Interest resets on restart, evidence persists.
Multiple hosts may repeat a cold scan; this is not distributed scheduling or
incremental validation of large changing collections. These performance hints do
not limit which collections can be queried or change exact result semantics.
Oversized identities bypass cache/coalescing and retain ordinary host admission.

**Next:** array-valued join qualification, then provider/model-agnostic NL integration.
Standalone service image remains unrebuilt; this slice tests current source through
real HTTP/MinIO using the existing isolated Compose dependencies.

### Preceding P3.S2 checkpoint — scoped automatic execution and validation cache

Ordinary scalar relationships can now return exact records and aggregates without
per-pair manual approval **inside a host-configured identity domain**. The host
grants comparable tenant/collection/literal-path/type identities; requests cannot
grant themselves authority. Exact left-to-unique-right validation and execution
share one protected source vector. Default configuration remains disabled.

Validation evidence persists in a bounded 256-slot tenant/namespace cache, keyed by
both sources and resolved key/operator bindings. Changed data forces a miss; corrupt
entries recompute. Hits skip validation scans, not query execution. Scope checks and
declaration priority are never cached. Transactional historical pair fences prevent
automatic queries bypassing explicit drafts, approval, revocation or edit-away.

[Acceptance](../../tests/lakecontract/automatic-2026-10-12.json): final raw bucket/HTTP
runs pass twice (**4.10/4.18s**) and projected runs twice (**4.35/4.36s**). Independent
raw/count/sum oracles, restart hits, corruption, changed/deleted/duplicate targets,
default deny, tenant/path scope, in-flight declarations and concurrent writes pass.
600 concurrently saved cache versions occupy **228/256 slots**, with source/binding/
tenant/namespace isolation and transactional fence checks. Existing declared-query,
validation and 14-plan aggregate/array regressions pass twice. Root race tests,
affected vet and API/document checks pass. The initial run caught a test assertion
using direct equality for a wrapped conflict error; corrected to `errors.Is`.

Background prewarming/coalescing is implemented above. Array-key qualification then
provider/model-agnostic NL integration remain next. Cold misses remain exact
selected-pair scans. Automatic grants currently support one scalar string/integer
pair; broader declared joins remain available. Host/Compose wiring is implemented
in source; the standalone service image was not rebuilt in this slice.

### Preceding P3.S2 checkpoint — exact relationship validation

The API now validates candidate mappings against both protected current source
cuts and matching inferred generations. It reports parent/key populations, distinct
and duplicate keys, directional matched records, maximum matches per record and
exact joined-pair counts. Compound account keys and registered constructed keys
use the same semantics as query execution. No keys/raw records leave this endpoint.
Its structural reference assessment is separate from approval and semantic scope.

[Acceptance](../../tests/lakecontract/relationship-validation-2026-10-12.json): raw HTTP/
MinIO validation passes twice (**3.64/3.53s**), projected validation twice
(**4.08/4.02s**), including NULL/missing, duplicate/account collisions, mutation,
restart, stale generation/type drift and invalid-transform refusal. Existing
approved/constructed join and 14-plan aggregate/array suites pass twice. A separate
engine test computes **8 billion** pair matches from **180,000** keys in **0.05s**
by grouping first; this is a component fanout test, not an ingest throughput result.
Final root race tests, affected vet, API-reference and document-link checks pass.

**Remaining:** automatic execution authority and freshness-bound caching/scheduling
of selected checks. The endpoint currently performs an exact selected-collection
scan under existing deadlines; it does not turn structural eligibility into
approval. Host wiring exists in source; the standalone image was not rebuilt.

### Preceding P3.S2 checkpoint — weighted relationship discovery

Automatic proposals now expose a versioned score with directional containment,
distinct support and sampling components. This replaces sorting by raw intersection
size. A fully contained 64-value field beats a noisier 80-of-128 overlap; an eight-
value vocabulary ranks lower. Repeating the same values twenty times changes
occurrence statistics but not the weight. Boolean/tiny status vocabularies stay
out of global discovery; explicit declarations remain available for those fields.

Weights rank only the bounded retrieved set, with deterministic ties and explicit
truncation. They do not change approval, infer uniqueness from cardinality, or claim
candidate-data freshness. User-approved declarations provide separate intent and
still undergo current binding checks. The future S3 selector must prefer applicable
approved mappings over guesses and surface conflicting approved meanings.

[Acceptance](../../tests/lakecontract/relationship-weight-2026-10-12.json): real HTTP/
MinIO ranking passes twice (**3.92/3.96s**), including independent set-score oracles,
repetition, result limiting, tenant isolation, restart and replacement/deletion.
Existing automatic discovery (**4.73/4.76s**), bounded index (**0.37/0.36s**) and
approved scalar/compound query (**3.58/3.25s**) regressions pass twice. Root race
tests and affected vet pass. This tests the current source through the integrated
HTTP handler; the standalone Compose service image was not rebuilt for this change.

**Next:** exact candidate validation and automatic-usability policy, followed by
array-key qualification and provider/model-agnostic NL integration. Ranking is
implemented; automatic statistical approval and NL selection are not yet implemented.

### Preceding P3.S2 checkpoint — constructed keys and relationship navigation

Declared joins can now construct an identifier from inferred string fields through
the registered `join_segments_v1` operator. Either side may use it, with ordinary
compound components retained for account or other scoping. Approval binds operator
version, literal parameters and every input field. The shared Go contract is separate
from DuckDB expression generation; no provider or new service was introduced.

The operator is exact and deliberately has no implicit normalization or wildcard
matching. Null/missing inputs do not match; delimiter collisions, NUL and oversized
inputs refuse the entire query, even if a filter would otherwise hide them. It
constructs compatible CPE-shaped identifiers but is not a full CPE implementation.
Unknown operators/versions cannot execute. Data drift and revocation retain the
same refusal protections as scalar declarations.

`POST /v2/relationships/search` now provides bounded, state-filtered, tenant-scoped
declaration pages from either endpoint collection. Results identify the explicit
host-approval/current-binding policy and require revalidation at execution; listing
an approved declaration is not itself query authority or proof of current coverage.

[Acceptance](../../tests/lakecontract/constructed-2026-10-12.json): the software-shaped
and non-IT HTTP/MinIO suite passes twice (**5.89/5.86s**), and the configured scalar-
projection variant passes twice (**3.76/3.73s**). Exact raw/count/grouped-sum oracles,
both transform sides, duplicates, account scoping, case sensitivity, malformed input,
mutation, drift and revocation pass. **384** raw/projected SQL cases match the shared
Go operator contract. Navigation pages **205** declarations with exact state-filtered
membership and namespace/tenant isolation. Existing relationship and 14-plan
grouped/nested query regressions also pass twice.

The final standalone Compose image passes write/approve/query/navigation and
forged nested-field rejection in **2.85s**; persisted constructed bindings and
exact raw data pass read-only verification after restart in **0.13s**. Full root
race tests, affected vet and API/document link checks pass. No bucket data or
volumes were deleted.

**Next:** exact candidate validation and host-controlled automatic-usability policy,
plus explicit array-key semantics. Approval remains host-controlled; statistical
overlap cannot authorize itself. Provider/model-agnostic NL planning follows these
contracts. No model was called in this slice.

### Preceding P3.S2 checkpoint — scoped descriptions and approved exact joins

The v2 API now persists tenant-wide, explicit-subset, collection and field notes,
with host-derived actor provenance, revision CAS, pagination and deletion tombstones.
Conflicting equally specific notes remain visible. Text is untrusted context and
cannot override inferred types, approve a mapping or execute an operator.

Typed ordinary/compound declarations have separate draft, approve and revoke
operations. Approval checks both declared schema generations against protected
data cuts and binds scalar field meaning. Queries name an approved revision and
both current generations; the adapter resolves inferred fields, builds the trusted
engine catalog and executes against MinIO/Iceberg. Compatible data updates retain
approval; schema drift, stale generations, edits and revocation refuse. Authority
is checked again after execution; a changed revision discards the result.

Exact raw records, counts, integer sums and grouped sums work across these joins.
They operate on distinct output-side parents, not duplicate join pairs. Tuple
components stay separate; missing/null keys do not match. Correlated array filters
remain supported. Array-valued **join keys**, constructed operators and automatic
approval are not implemented in this slice. Approval expresses declared intent,
not proven uniqueness or calibrated relationship confidence.

[Acceptance](../../tests/lakecontract/meaning-2026-10-12.json): repeated real HTTP/MinIO
runs pass for account/ID tuples, duplicate matches, concatenation collisions,
exact large integers, grouped results, correlated arrays, description scope,
CAS/isolation, replacements/deletes, schema drift, stale approval and restart.
A deterministic in-flight revocation test suppresses an already computed result.
The standalone Compose service passes the write/approve/query workflow in **2.02s**;
read-only verification after an actual service restart passes in **0.32s**.
The full root race suite and affected vet pass; numeric/array HTTP, six-domain
schema/query and automatic-discovery regressions pass twice.

**Next S2:** bounded declaration navigation, registered/versioned constructed-key
operators and an explicit evidence-validation/automatic-usability policy. Array-key
semantics need qualification rather than implicit flattening. S3 then connects
provider/model-agnostic natural-language planning. No model API was added or called.

### Preceding P3.S2 checkpoint — automatic indexed relationship proposals

Automatic inference now publishes private typed value signatures and indexed
postings atomically with each schema generation. These reuse the existing profiler
and the existing PostgreSQL control database; no second corpus pass or new service.
An existing catalog automatically backfills from retained inference evidence even
when the data cut is unchanged. Replacement/delete removes old candidate evidence.

`POST /v2/collections/{collection}/fields/{field}/relationships/search` discovers
candidate fields in other collections within the authenticated tenant, without
caller-supplied collection pairs. It returns both schema generations, directional
common-cutoff overlap, cardinality and array ancestry. Raw examples/hashes stay
private. Mixed/unsupported types, booleans, incomplete value coverage and tiny
distinct populations are excluded. Result caps/truncation are explicit.

[Acceptance](../../tests/lakecontract/relationship-discovery-2026-10-12.json): the real
HTTP/MinIO gate passes twice in **4.77/4.60 seconds**. All three shuffled pairs are
found with exact small-set overlap oracles; common-value traps, tenant isolation,
same-cut upgrade, replacement/delete/restart and stale-anchor refusal pass.
A PostgreSQL gate covers 70 competing fields / 2,240 matching postings, bounded
output, isolation, failed-publication rollback and CAS. Existing six-domain exact
query, HTTP numeric/array and indexed-catalog regressions also pass. The standalone
Compose service exposes the endpoint and passes its write/discover/restart checks.

**This is proposal discovery, not approved relationship execution.** All proposals
are non-executable; candidate data freshness and multiplicity remain explicitly
unverified. Overlap is not ownership or business meaning. No calibrated confidence
or exhaustive recall claim; small/sparse/sampled relationships can be missed.
Scalable proposal pagination/index updates and recall qualification remain open.

Scoped descriptions and approved scalar/compound joins now follow above;
constructed joins and automatic validation remain open.
S3 must keep providers/models interchangeable behind adapters, with common validation
and local/hosted conformance tests; no provider integration was added in this slice.

### Preceding P3.S1/minimum P6 checkpoint — running local collection service

`cmd/json-collections` now mounts the existing backend-independent v2 handler and
automatic publication/inference workers. The optional `collections` Compose profile
uses the existing MinIO/Lakekeeper/PostgreSQL stack, a fixed configured tenant/token,
exact field/audience example grants (default deny), bounded requests/connections,
HTTP timeouts, startup dependency checks and graceful shutdown. No legacy default
changed, no hosted model is called, and no inference/refresh endpoint is required.
The [README](../../README.md#run-the-opt-in-collection-service-locally) gives runnable commands.

[Serving evidence](../../tests/lakecontract/collection-serving-2026-10-12.json): three
external HTTP trials pass in **7.80/7.02/8.40 seconds** (last run on the final image).
Each checks six shapes, 12 current
schema generations and 24 exact record/count results through replacement/delete,
retries, correlated arrays, raw-byte retrieval and default example denial.
Read-only checks after actual service restart pass in **1.25/1.18/1.21 seconds**:
six persisted schemas and 12 exact results each, without reseeding. One separately
observed unpublished admission automatically publishes and infers after container
replacement; its schema/raw/record/count checks pass. Full root race tests and
affected vet pass. Local initialization is repeatable and refuses mismatched roots.

The initial setup attempt hit a 1 MiB warehouse-list response cap because the
qualification catalog contains many old trial warehouses. Local setup now has a
4 MiB cap; record/query budgets are unchanged. The VM also needed scratch space:
six obsolete generated binaries were checksum-backed up to the host before their
container copies were removed; no source, bucket or database data was deleted.

**Next active deliverable: P3.S2 relationship evidence and scoped descriptions.**
Connect bounded candidate discovery and typed declarations to the inferred catalog,
then S3 natural-language planning. The service is still a single-tenant local host;
metadata discovery/reduction scaling, default-app migration and broader deployment
gates remain explicit. This serving slice does not implement model reasoning.

### Preceding P3.S1 checkpoint — independent cross-domain acceptance

The schema/query workflow now has a reusable, independent reference suite in
`tests/schemafixture`, exercised through the real HTTP/MinIO path by
`TestLakeSchemaCrossDomainAcceptance`. Its oracle decodes full trees, counts paths,
types, array ancestry, presence/occurrences and formats, and uses exact sets and
arbitrary-precision rational numbers for small-population statistics. It does not
call production profiling, merging, path-resolution or query-compilation code to
derive expected facts/results. Known-answer oracle self-checks also pass.

Six synthetic shapes cover device inventory, identity, nested cloud responses,
commerce, lab measurements and root arrays. These are generic fixture shapes, not
vendor API conformance claims. Literal/case-colliding keys, missing/null/empty,
mixed scalar/container types, large numbers, format counterexamples, nested arrays
and cross-element traps are included. No caller schema is supplied.

[Evidence](../../tests/lakecontract/schema-crossdomain-2026-10-12.json): **54 component
schema generations pass**, and the bucket gate passes twice in **11.37 / 11.47 s**.
Each run checks 18 primary generations plus a second tenant using the same record
and collection IDs; all **48 supported exact query cases plus two reads during
other-collection writes succeed**. Raw returned bytes and matching parent sets are
compared independently, including duplicate matching array elements. Replacements,
deletes, reinsertion, immediate/late retries, worker/repository/server restart,
paged schema navigation, sample membership and type drift are covered. Stale
generations, cross-tenant field IDs and unsupported mixed-type predicates refuse.
No production schema/query correction was needed for this fixed matrix.
The existing HTTP, native-file and incremental-recovery bucket gates also pass
twice. Full default root race suite and affected vet checks pass.

The first bucket attempts failed during fixture setup because the Docker VM had
no free space. Three obsolete generated executables were copied to a checksum-
verified host backup, then removed from container scratch; no bucket/database data
was removed. Failed attempts remain recorded. This is correctness acceptance over
small varied fixtures, not a concurrency capacity test or a model-planning score.

**Follow-on:** opt-in local serving is implemented above. Relationship/context
discovery and natural-language planning follow. Default application cutover and metadata scaling/release
gates are still open. No new storage engine or service was added by this test work.

### Preceding P3.S1 checkpoint — bounded, authorized field examples

Automatic inference now retains up to **three scalar examples per field**, each
at most **128 encoded JSON bytes**, through the existing incremental evidence and
indexed catalog. Numbers keep exact token spellings, including large integers and
decimals/exponents; strings keep decoded content. Deterministic distinct-spelling
selection is not row/frequency sampling. Counts distinguish eligible/inspected
occurrences, oversize omission, non-scalar fields and selection truncation.

`POST /v2/collections/{collection}/fields/{field}/examples` reads one indexed field
against a requested generation and matching captured current data cut. It does not
scan raw records. Default denial is explicit: the host must supply the examples
port and authorize the authenticated principal, tenant, collection, field and
caller/model audience. Ordinary field search remains value-free. Revocation applies
to subsequent requests without reinference. There is no hosted-model call or
automatic PII redaction; do not interpret example content as instructions or query
authority, or pair independent field samples as correlated array elements.

Private metadata now contains sampled values, potentially secrets; protect catalog,
checkpoints and backups accordingly. Replacing/deleting contributions retires their
examples from current evidence, not necessarily from WAL/backups. Profile/codec v4
rebuilds older metadata automatically, including unchanged cuts. Stop old inference
writers during upgrade. Old raw v1/v2/v3 structural profiles remain supported; no
raw rewrite, new service or table. Metadata budget charges include examples.

[Acceptance evidence](../../tests/lakecontract/schema-examples-2026-10-11.json): six
bucket-backed race suites pass twice. The new HTTP example lifecycle passes in
1.11 seconds in each run; existing exact numeric/array queries, cardinality,
incremental recovery and indexed concurrency remain green. Full default root race
suite and affected vet checks pass. The initial combined run exposed a test-fixture
collection-scope leak (not an accepted wrong answer); it was fixed and retained in
the evidence along with the final repeats. No hosted-model calls.

**Follow-on:** cross-domain acceptance and opt-in serving are complete above,
followed by relationship/context discovery and natural-language
query integration. Paged discovery/reduction remains explicit scaling work; examples
do not redirect the roadmap into another storage-tuning series.

### Preceding P3.S1 checkpoint — population-aware cardinality in the schema API

Inferred fields now explain the population behind their distinct estimate:
eligible/inspected scalar occurrences, retained hash count, sampled state, algorithm/
normalization identity and complete/partial/uninspected/not-applicable coverage.
Nulls and containers are excluded; array elements are occurrences, not parent counts.
Numbers normalize by value without float rounding; typed strings remain distinct.
No raw values or hashes are exposed. Estimated uniqueness never authorizes a key,
relationship or exact query answer. Collection completeness/readiness remains separate.

[Cardinality evidence](../../tests/lakecontract/schema-cardinality-2026-10-11.json): 64
fixed trials each at 512/4,096 distinct values pass the predeclared calibration
gates with relative RMS errors **7.49% / 9.34%**. Duplicate skew, order and merge
preserve the same sketch; 16/128-value populations match known hash-distinct counts.
These are empirical suite results, not per-field confidence guarantees.
Six bucket-backed integration suites pass twice. HTTP tests preserve partial sampled
evidence across restart, then remove it after replacement/delete (**385 eligible /
384 inspected → 1 / 1**) while exact parent-count queries remain correct. Existing
numeric/array, incremental recovery, indexed concurrency and refusal gates pass.
The full default root race suite and affected vet checks also pass; localhost test
servers required running outside the restricted listener sandbox. No live-model calls.

Profile/private-evidence v3 is a metadata upgrade, not a raw-storage rewrite. The
worker automatically rebuilds old catalogs/checkpoints, including an unchanged cut;
old indexed field searches refuse until refreshed instead of exposing default zeros.
Raw rows carrying v1/v2 structural evidence remain queryable against the current
catalog. Stop old inference writers during upgrade. Same-cut upgrade, codec integrity
and checked count merging have component tests. No service or schema table was added.

**Still open in S1:** paged discovery/persistent reduction at larger
metadata populations. Relationships and natural-language planning follow; cardinality
evidence alone is neither relationship discovery nor model-query integration.

### Preceding P3.S1 checkpoint — native file discovery, pruning and metadata reuse

For qualified Iceberg v2 Parquet layouts, schema refresh no longer inventories all
live record IDs after every write. It reads native manifests and position-delete
targets, reuses unchanged file evidence, and profiles only changed file contributions.
Reuse includes effective sequence and partition/delete applicability, not just an
unchanged data-file path. The engine-independent unit port keeps these details out
of schema logic. Partial units resume across new snapshots when their contributions
are unchanged; replacement/delete rebuild affected evidence without sketch subtraction.

The pinned engine's filename-filtered `iceberg_scan` **did read unrelated data files**
in the capability probe. The qualified adapter therefore reads explicit Parquet
inputs and applies applicable position deletes before pagination. Native manifest
membership, sequence/spec/partition checks, raw-content digests and existing protected
cuts remain required. Unpartitioned and single-bucket layouts are handled; equality
deletes, other layouts and oversized discovery passes retain the exact snapshot
fallback. No delete format is silently ignored.

[Native-unit evidence](../../tests/lakecontract/schema-units-2026-10-11.json) measures actual
S3 response bytes with cold readers, separately for data, delete and metadata files.
Unrelated data-file reads stay at zero as unrelated files grow from two to eight.
The fixture also compares schemas to full raw rebuilds, injects a committed-unit
reply loss, exercises replacement/delete and checks the final exact count of 71.
Real bucket-partitioned mutation tests and existing HTTP/schema regressions are
included. These are small, finite file-pruning tests, not a throughput benchmark.

**Repeated metadata downloads fixed:** immutable manifest entries and position-delete
target summaries now reuse a durable adapter cache in existing PostgreSQL. Fresh
engines/sources still read current manifest-list membership and revalidate sequence,
partition and delete applicability. Cached data is not schema authority.
[Two race-enabled runs](../../tests/lakecontract/schema-metadata-2026-10-11.json) reduce
the eight-unrelated-file fixture's metadata bytes from about **57 KB to 12 KB**;
unrelated data reads stay zero. Same-cut discovery alone reads **17.3 KB cold versus
3.1 KB cached**. Schema/full-rebuild equivalence, exact count 71, HTTP numeric/array
queries, restart, corrupted-cache repair and eviction all pass. Eight integration
suites pass twice; no new service or storage format.

`Admission.Init` adds `lake_admission.schema_metadata_cache`. It holds at most 128
entries × 64 KiB payload per collection, with automatic FIFO eviction; oversized
entries bypass caching without reducing source support. Hits do not write. Missing
or checksum-damaged entries rebuild from protected bucket reads. Cache insertion/
eviction uses a short collection lock after I/O, never a lock over bucket reads.
This logical bound does not account for PostgreSQL indexes, WAL or physical bloat.

**Remaining:** native discovery still enumerates the manifest list and decodes
cached entries/targets; each worker turn reloads/merges current file evidence.
Cache capacity misses reread objects. This first pass allows 4,096
entries/target links and 8 MiB of manifest lengths before falling back. Those are
explicit limits, not new collection capacity claims. Large files remain coarse units;
hot-unit restart and metadata/tree scaling still need work. Unit checkpoints are
pruned after successful publication; abandoned work can remain until a later sweep.
Existing field/record/profile limits and the full-profile worker representation remain.

Schema repository Init adds `json_schema.units` in existing PostgreSQL. Stop old schema writers during
upgrade. Existing ready catalogs remain usable; the next changed cut builds native
unit evidence once. Raw data and public API contracts do not change; no new service.

### Preceding P3.S1 checkpoint — durable discovery and partition inference

Discovery now also has an engine-independent paged source port and a durable
checkpoint. One atomic CAS stores the source identity, ordered cursor, counts and
16 incremental membership digests. A worker turn returns at most 4,096 identities /
1 MiB; completed inventory is reused while profiling the same data snapshot.
Lost replies resume the saved cursor. Changed data snapshots or coverage limits
restart discovery; incomplete inventory cannot authorize a schema or query.

[Discovery evidence](../../tests/lakecontract/schema-inventory-2026-10-11.json): the real
bucket fixture deliberately caps metadata pages at 128 to exercise recovery. Initial
137 records, replacement 137, and deletion 136 produce exactly 410 delivered metadata
identities in six pages, without re-traversal during profiling. It retains one 3,042-byte
inventory checkpoint and 16 profile checkpoints. Schema generations match full raw
rebuilds; the final inferred count is 136. Inventory/raw checkpoint reply-loss,
repository/service restart, CAS/checksum refusal, tenant/namespace isolation and the
existing HTTP numeric/array tests are covered.

Schema source identity now binds table UUID + native snapshot ID, not the metadata
file address. Metadata-only catalog commits preserve schema authority and do not
trigger discovery or profiling. Identity encoding v2 causes one automatic catalog
refresh on upgrade; unchanged partition evidence remains reusable. No raw rewrite.
Init adds one bounded inventory row per collection in the existing PostgreSQL;
stop old schema writers during upgrade.

The automatic worker now persists private partition evidence and an ordered page
cursor together with compare-and-swap. Each page contains at most 128 records /
4 MiB of raw JSON; each turn advances at most four pages. A lost checkpoint reply
or service restart does not double count the saved prefix. Exact current-record
membership digests bind reuse to a protected source cut, profiling policy and
evidence version. Changed partitions rebuild; unchanged ones reuse their evidence.
Replacements/deletes never subtract from cardinality sketches. A collection schema
publishes only after all 16 logical partitions are accounted for and merged.
Pending checkpoints are not query authority.

[Incremental evidence](../../tests/lakecontract/schema-incremental-2026-10-11.json): the
bucket test profiles 137 records across an injected lost reply and fresh reader/
repository restart. Replacement reprofiles its 129-record partition; deletion in
the other partition reprofiles seven records, with zero raw profiling on an
unchanged cut. Each resulting schema matches a full raw-data rebuild; the final
inferred query returns 136. Indexed publication deletes retired fields and updates
only changed field rows; an unchanged field's PostgreSQL row version is preserved.
The existing HTTP numeric/array/replacement/deletion and incomplete-schema tests pass.

**Compatibility-path scaling boundary:** the fallback adapter traverses all live
ID/revision/content-hash columns for each new data snapshot and uses 16 fixed logical hash
partitions. That removes repeated JSON parsing of unchanged partitions, but does
not establish physical Parquet pruning or change-proportional bucket I/O. A hot
partition that changes between turns restarts its partial work. Next: snapshot-native
change/unit discovery and finer/adaptive units, with actual bucket bytes measured
under ongoing writes. Discovery is resumable now, but keyset pages can rescan
unrelated row groups; delivered identities are not physical I/O measurements. Existing
collection record/field/metadata limits remain; aggregate overflow falls back to
explicit bounded incomplete evidence, never an accepted partial schema.

Checkpoint storage is bounded to one current entry per logical partition, not an
ever-growing version history. PostgreSQL stores schema evidence only, not another
raw corpus. The catalog still retains a full-profile worker representation; no new
service, storage engine or user-triggered inference operation was introduced.
Initialization adds the checkpoint table. Existing ready catalogs remain usable;
their first subsequent refresh bootstraps checkpoints. Stop older schema writers
during upgrade, as with the indexed catalog migration.

### Preceding P3.S1 checkpoint — indexed metadata reads

Schema readiness, field search and inferred query execution no longer load or
deserialize the complete collection schema. A backend-independent `Reader` exposes
headers, generation-fenced pages and bounded ID lookup. The PostgreSQL adapter
stores individual fields, ID/path indexes and type/text GIN indexes. Query proposals
select only their referenced IDs; missing fields refuse instead of being dropped.
Header and fields publish in one CAS transaction. Multi-statement reads use one
repeatable-read snapshot without holding writer locks.

[Indexed catalog evidence](../../tests/lakecontract/schema-index-2026-10-11.json):
605 automatically profiled fields match an independent search/page oracle, including
Unicode, literal wildcard characters and 3,000-character paths. Tests cover an
index-insert failure after the header update, stale writers/cursors, tenant and
namespace isolation, legacy backfill, concurrent publication and a deterministic
publication between header and field reads. Deliberately invalidating the old
full-profile payload does not affect these indexed reads. The HTTP/bucket numeric,
array, replacement/delete and restart tests still pass.

**Deployment:** initialization installs PostgreSQL's `pg_trgm` extension and adds
metadata tables/indexes; the migration role needs those permissions. This is not
a new service. Stop older schema writers during upgrade. The automatic inference
worker backfills legacy catalogs one collection at a time, preserving the revision;
indexed requests refuse until that atomic backfill is ready. Init itself does not
scan/re-infer the raw corpus.

**Follow-on:** checkpointed partition reuse is implemented above; scalable source
discovery remains open. Publication now preserves unchanged field rows, but still
constructs a bounded full-profile payload for worker/rebuild compatibility. Short
or broad substring searches may scan the selected collection's fields; indexed
storage is not a promise of constant-time arbitrary substring search. Broader
schema acceptance, serving deployment, relationships and natural-language planning
remain on the roadmap.

### Preceding P3.S1 checkpoint — exact numeric schema drives HTTP queries

Inferred fields now include exact counts of signed-int64 integer tokens,
out-of-range integers, decimal and exponent spellings, and budget-uninspected
numbers. These are population counts, not sampled type guesses; no conversion to
float64 or expansion of huge exponents is involved. Nullable fields whose entire
non-null population consists of signed-int64 tokens resolve to integer query
capabilities. Other spellings and mixed types remain visible but cannot silently
authorize a cast.

[Numeric evidence](../../tests/lakecontract/schema-numbers-2026-10-11.json): real HTTP
writes → automatic inference → inferred field IDs → bucket queries pass twice.
Tests distinguish `9007199254740993` from its adjacent integer, return the exact
grouped sum `9223372036854775809`, preserve numeric same-element array correlation,
reject unsupported field/literal coercions and matched-null sums, and remove/restore
numeric capabilities after replacement/deletion without changing field identity.
Existing grouped/nested/compound-query oracles also pass. Old v1 stored-row profiles
remain queryable using rebuilt v2 catalog authority; unknown row versions refuse.

**Upgrade:** collection catalogs rebuild automatically from raw data when their
profile version changes, including unchanged source cuts. Private v1 sketch
checkpoints require rebuilding, not merging with v2. Stop old inference workers
before upgrading; mixed-version workers are not a supported rolling migration.
Raw records do not need rewriting. Until a matching v2 catalog is ready, execution
refuses rather than relying on absent numeric evidence.

**Follow-on:** indexed field-level lookup is implemented above; resumable changed-partition
inference remains next. Full-cut rebuild and bounded payload limits remain unchanged. Decimal,
exponent and wider-than-int64 execution and remaining schema acceptance
are still open; opt-in serving is now implemented above. Relationships
and natural-language planning remain the following product gates, not features of
this numeric slice.

### Preceding P3.S1 checkpoint — HTTP collections, schema navigation and queries

The opt-in `/v2/collections/...` handler now exposes the corrected bucket-backed
workflow through storage-independent record/catalog/executor ports. Its lake
adapter starts publication and schema inference together through `RunWorkers`.
Inference has an independently owned reader, separate from foreground execution.
The host supplies tenant authentication; bodies cannot choose their tenant. A
mutation's 202 response acknowledges admission, its receipt reports publication,
and schema readiness is checked separately against a captured data cut.

[HTTP integration evidence](../../tests/lakecontract/collection-api-2026-10-10.json):
all record mutations, receipt/readiness polling, field discovery and queries go
through a real HTTP server backed by MinIO/Iceberg. Tests verify exact raw bytes,
same-element filters, one-field search pages, idempotent retries and changed-body
conflicts, tenant isolation, replacement/delete, and fresh handler/repository/reader
restart. Stale schema or requested generation refuses execution. Raw retrieval
continues when schema inference is stale or incomplete, including duplicate-key
JSON; that same ambiguous collection cannot produce an accepted query answer.

The [OpenAPI contract](../../api/collections-v2.yaml) documents all eight operations,
budgets, receipts, read-after references, generation fencing and errors. Query
proposals are now shared domain values in `queryspec`, not owned by the DuckDB
package. Dependency-boundary tests, HTTP validation tests, affected race tests
and vet pass. The isolated Compose build recipe includes the new packages.

**Follow-on status:** the handler now has a standalone opt-in local serving host
with tenant authentication and server-level concurrency/timeouts; legacy v1 is
unchanged and default-app migration remains open. Broader numeric
capabilities, resumable incremental inference,
broader schema acceptance remain S1 work; bounded examples are implemented above. The initial in-memory
payload search has now been replaced by indexed reads above. No model or relationship discovery is connected
by this change. The prior schema size/rebuild limits below are unchanged.

### Preceding P3.S1 checkpoint — automatic schema drives real bucket queries

The missing collection-level connection now exists in Go: published JSON is
automatically profiled into a durable current schema, and validated queries resolve
stable field IDs from that inferred schema. The schema service depends on source
and repository interfaces, not DuckDB, SQL, Iceberg or bucket paths. PostgreSQL
catalog persistence and the protected lake source/query adapter implement those
interfaces using existing infrastructure.

[Integration evidence](../../tests/lakecontract/schema-catalog-2026-10-10.json): two new
real MinIO/Iceberg cases pass twice. They cover exact original bytes, record/count
queries, same-element and nested-array filtering, literal path-like keys, automatic
catch-up after replacement/deletion and service/repository restart. A new data cut
refuses an old schema; incomplete inference refuses even an unfiltered count.
Changing inference capacity rebuilds the same source instead of retaining a cached
partial result. All-deleted collections become complete empty schemas. Catalog CAS
rejects a stale worker and catalog lookup isolates tenants.

Component tests additionally compare **60 replacement/deletion states** with an
independent tree-parsing oracle, check unchanged-source retries, source failures,
lost publication replies, stale-worker races, stable IDs, mixed types, nulls,
field/record budgets and generation-fenced pagination. Affected race tests and vet
pass. These tests use logical plans, not an LLM.

**Boundaries at that checkpoint:** this first integration was exercised through Go, not
the public API. The application has not been switched to it. The automatic worker
must be started by its host (as the integration test does). Inferred execution
then supported string/boolean predicates and records/counts; exact signed-integer
capabilities have since been added above. Relationships and model planning remain
subsequent work.
Inference rebuilds a bounded current collection cut after change, under the existing
one-minute protected cut lifetime (45-second worker job); it does not yet resume
changed-partition contributions. Defaults are 256 fields / one million records,
with explicit incomplete evidence at limits, not silent truncation. Catalog storage
then used one bounded payload per collection; field pages now use the indexed
repository described above. Examples are not exposed. These are
remaining S1 tasks, not a completed scalable catalog or a reason to return to P1/P2.

**P0 engine preflight passed; P1/P2 foundation work has partial evidence.** The
corrected bucket-backed engine path now runs, including admission/recovery,
receipt expiry, no-op suppression and
snapshot-bound query execution with field-local coverage and selected typed scalar
columns, grouped aggregates and correlated nested arrays. **The focused concurrent
workload now passes twice with unchanged rates, resources and correctness gates.**
This remains the active bucket-backed path, not another architecture pivot.

### Latest P1/P2 checkpoint — manifest pages and compact proof state

Cleanup no longer needs one snapshot's returned file set to fit in a single turn,
or the complete retained-file closure to fit in a 4 MiB serialized proof. New walks
use manifest-level keyset pages and an exact candidate-only anti-join in transient
PostgreSQL indexes. Cursor, file deltas and completed-manifest markers commit
together. Promotion/cancellation clears the indexes; full retained counts are
explicitly unmaterialized (`-1`), not reported as zero. No new service or bucket
layout change; this remains the agreed Iceberg/DuckDB path.

[Evidence](../../tests/lakecontract/cleanup-manifest-pages-2026-10-10.json): an
upstream-generated Avro fixture contains **9,001 references / 5,022,558 path bytes**.
It completes in six work turns with **1,895-byte maximum checkpoints**, selects
exactly one obsolete path and excludes all 9,000 retained paths. Lost successful
COMMIT, fresh-controller continuation and cancellation cleanup pass. This fixture
uses synthetic payload addresses: it tests metadata/control scale, not ingestion
or query accuracy on 9,001 real files. Real-data cleanup jobs independently compare
candidate sets with the previous full-closure oracle.

The first paging implementation exposed a **71.271s** pause on the real 73-snapshot
history. Batching manifest-list reads and remembering completed immutable manifests
by phase reduced that to **6.844s / 6.396s**, preserving held/current rows and
subsequent writes. The final confirmation measured **13.295s** while a separate
maintenance build competed in the same 2-CPU runner; it is not a clean latency
comparison, nor evidence of stable performance. All results are retained. Even
the faster runs exceed the previous whole-snapshot walk's 3.842–4.033s; this change
removes capacity barriers, not all latency costs.

The final large-fixture tests pass in 5.66 / 5.59s including cancellation and forced
hash-collision rollback. Real-bucket regression passes five physical deletion-fault
modes (23.54s), three cleanup generations (19.54s), 14 grouped/nested plans,
16 exact query cases, six cross-domain oracles, concurrent publication and
reader/mutator recovery. Three generations remove 69,008 obsolete payload bytes
but still leave 786,299 bucket bytes: storage balance remains open. Root race
tests, default maintenance race tests, correctly configured scoped-module race
tests and affected vet pass. Two incorrectly configured scoped invocations fail
to compile against missing patched dependency methods; those failures are recorded.
The local Docker disk reached approximately 71 MiB free during the redundant build.
The four fixture containers were stopped again; no fixtures, volumes or evidence
were pruned. Increase local test capacity before more builds/load tests.

**Remaining:** final physical selections still cap at 256 files, identity binding
is whole-attempt, and an individual oversized manifest/list still refuses. Keyset
paging is not Avro byte-range paging. Snapshot-address checkpoints remain ≤4 MiB;
catalog metadata 8 MiB and expiration requests 16 KiB remain boundaries. The new
transient indexes need disk/WAL/vacuum capacity and admission sizing; logical row
deletion is not immediate disk reclamation. Collection pauses and total metadata
work still grow. Payload/metadata/orphan reclamation must balance ongoing writes.
Candidate batching and resumable identity binding are deferred production-hardening
dependencies, not the current task. Schema/query delivery owns the active queue.

### Preceding P1/P2 checkpoint — resumable history proofs

Durable preparation now scans at most eight snapshots per turn, saves its cursor
and complete-so-far reachability, and automatically resumes through
`RunCleanupPlanning`. Lost checkpoint replies reconstruct progress; stale workers
cannot overwrite newer progress. Partial or failed scans cannot authorize cleanup.
Only a completed proof atomically promotes to the existing expiration job. The
intermediate slot is cleared at promotion; it adds one bounded slot per collection,
not a control-store replica of records. Cancellation is fenced and unavailable
while inspection attempts remain live. Quiesce older controllers on upgrade.

[Evidence](../../tests/lakecontract/cleanup-history-2026-10-10.json): a real history of
**73 snapshots** expires exactly 16, leaving 57. Original held and current rows
remain exact, and subsequent publication succeeds. Lost successful checkpoint
COMMIT replies, fresh-controller continuation, stale competing completion,
changed-base refusal, automatic completion and cancellation/slot reuse pass.
Eight-snapshot passes reduce the measured fixture capture/publication pause from
**15,627ms to 4,033 / 3,842ms** versus the one-snapshot implementation. The history
cases pass in **44.64 / 43.11s**, including creation of the real history. This includes fault
injection and test polling; it is not a production latency target.

The first trial exposed a checkpoint comparison against a nonserialized projection
cache. The fix compares immutable UUID/metadata/snapshot identity, with a regression
test; failed fixtures/logs remain. A malformed changed-path test input was corrected
to a valid metadata address. The original dry-run remains a conservative diagnostic;
its 64-scan limit no longer controls durable preparation.

The broader confirmation passed all five physical-delete fault modes (21.52s),
but its older generation harness failed a one-shot `Step` returning no work. The
retained fixture has one pending write, no active mutation use or retention gate,
and a settled cleanup job. Publication uses `SKIP LOCKED`, so no-work is legitimate
under concurrent short collection locks. The test helper now submits once and waits
at most five seconds for that same operation, still failing any error or incomplete
receipt. A separate test explicitly holds the collection lock, verifies no claim,
then releases it and verifies the original write. This is a harness correction,
not a claimed engine fix; the failed fixture and broader run remain recorded.
The corrected regression passes: three cleanup generations (15.87s), deterministic
lock contention (0.61s), 14 grouped/nested plans, 16 independent query cases, six
cross-domain oracles, concurrent publication and reader/mutator recovery. Root
race tests, maintenance default/scoped race tests, tagged compilation and affected
vet checks pass. Selected obsolete payload versions total 69,086 bytes in this
generation fixture; its bucket still grows to 786,505 bytes. Cleanup-job count is
one plus the new inactive two-byte planning fence per collection, not one combined
control row. No steady-state storage-balance claim is made.

**Remaining at that earlier checkpoint (superseded by the manifest work above):**
a single snapshot could exceed the 8,192 returned-entry budget;
the accumulated proof has a 4 MiB bound, decoded metadata 8 MiB and the expiration
request 16 KiB. These need manifest-level paging and more compact evidence, not
raised limits. Total work and the collection pause still grow with history. Object
identity binding remains whole-attempt, and payload/metadata/orphan reclamation
still needs to balance ongoing writes. No new service or deployment default changed.
The long-history fixture only expires metadata; downstream physical-delete tests
remain restricted to obsolete versions in fresh synthetic buckets.

### Preceding P1/P2 checkpoint — per-file progress and repeated history cleanup

`ReclaimCleanup` now verifies at most one frozen object version per turn. A durable
counter advances only after deletion/absence verification, with a generation and
expected-counter CAS. Lost successful progress replies reconstruct the counter;
failed later objects do not restart the completed prefix. Only the final index
settles the job. New generations reset progress; late completions cannot advance
a different index or generation. The CLI now requires `delete-one` and an explicit
index, so an old executable refuses instead of interpreting it as whole-list work.
Existing settled jobs migrate their already-verified count once. Quiesce older
cleanup controllers/executors before this protocol upgrade.

[Evidence](../../tests/lakecontract/cleanup-progress-2026-10-10.json): five fault cases pass
**19.74s / 19.91s**, including a lost partial-checkpoint COMMIT reply, three refused
tail attempts without another DELETE of the completed prefix, and a completion
held until a newer generation exists. Existing lost acknowledgments, killed
in-flight DELETE and automatic phase advancement still pass.

The broader regression passes metadata cleanup, 16 independent query cases,
14 grouped/nested plans, six retained domain oracles, concurrent publication and
reader/mutator crash recovery. Root/maintenance race tests, tagged compilation and
affected vet checks pass. One fixture seed used its existing unknown-outcome retry;
that evidence is retained, not treated as a new engine fix. Shutdown cancellation
messages in the generation runs occur when the test stops its completed workers.
Final SQL checks also cover null/empty legacy bindings during counter migration.

Three real write/compact/expire/reclaim generations pass **15.46s / 15.48s** with
one original protected snapshot retained throughout. They remove 20 snapshot
entries and two obsolete payload versions (69,049 / 69,102 bytes), preserve exact
held/current records, allow intervening publication, and reuse one control slot.
The first generation correctly finds no deletable payload. Measured fixture
capture pauses are **450–586ms**, including preparation and test polling; these
are not production latency targets. Bucket version enumeration is test-only.

**Remaining storage growth is measured, not hidden:** retained payload paths grow
18 → 28 → 38; total bucket versions grow 63 → 98 → 133, with roughly 366 → 571 →
786 kB still stored. The fixture's two-file rewrites do not balance its continuing
writes, and metadata/manifests are not reclaimed. Per-file recovery is fixed;
steady-state storage reclamation is not complete.

**Next:** resumable history/reachability selection beyond the unchanged 64-snapshot
scan / 16-expiration limits, incremental identity binding for slow large candidate
sets, and balanced payload/metadata/manifest/orphan maintenance under continuing
traffic. This test requests each generation explicitly; automatic age-policy
discovery/enqueue remains unimplemented. No new service, backend or bucket/default
configuration was introduced. Only obsolete versions in new synthetic buckets
were permanently removed; existing fixtures and current/held records remain.

### Preceding P1/P2 checkpoint — version-fenced physical reclamation

The bucket-backed path now actually reclaims selected obsolete payload versions.
`PrepareCleanup(..., CleanupOptions{VersionedObjects: true})` persists a prerequisite:
snapshot expiration cannot run until object identities have been saved. The two
background loops automatically bind identities, expire metadata, release the
collection pause, delete the exact versions and settle the control slot. A newer
generation can reuse that slot; old generations cannot revive or overwrite it.

The existing Go maintenance executable uses its already-pinned S3 SDK. Every
DELETE includes a saved **non-null version ID**, followed by an exact-version
absence check. No unversioned, ETag-only, path-only or bucket-listing fallback exists.
The binding includes the configured endpoint/region and exact selection. It must
be captured before expiration, under the read/mutation reservation. An expired
metadata-only job cannot be upgraded by resolving its old paths against new data.

[Reclamation evidence](../../tests/lakecontract/cleanup-objects-2026-10-10.json): three-mode
race-built suites pass **11.07s / 12.02s** on separate fresh MinIO buckets. Each case
reclaims two obsolete versions while preserving exact held/current records.
Lost binding/dispatch/settlement SQL replies and a lost DELETE response recover.
In the process-kill case, a proxy captures the signed DELETE, the actual executor
is killed and reaped, identical bytes are written as a new version at that key,
a replacement settles the job and a new generation is prepared. Forwarding the old
request then leaves the new version and new job untouched. Writes succeed while
deletion is unresolved. The automatic case runs both loops without manual phase
advancement, including a lost successful binding reply.

The final broader regression passes the new gate, metadata-expiration/selection
faults, 16 independent query cases, 14 grouped/nested plans, six retained domain
oracles, concurrent publication and reader/mutator recovery/protection. Root and
maintenance race suites, tagged compile checks and affected vet checks pass.
All nine final/confirmation/broad reclamation fixtures finish with no mutation
uses or collection pause. No container OOM or restart occurred.
The final pre-binding frame-budget check also passes the full three-mode gate
(10.94s). All four task-started containers were stopped afterward, preserving
volumes and fixtures; no cache/image/data pruning was needed. Documentation path
checks pass (178 Markdown files, 2,248 destinations, zero broken paths).

The first fixture run failed in its test-only SigV4 signer on partition names
containing `=`; fixed canonical path escaping, preserved both failed fixtures, and
reran. No files were deleted by that failed run. Versioning was enabled only on
new dedicated synthetic buckets; no prior bucket settings or existing data changed.
Deleted obsolete versions in successful test fixtures are permanently removed;
current records, retained cuts, replacement versions and test evidence remain.

**Deployment boundary:** physical cleanup is opt-in, requires enabled bucket
versioning/non-null identities and exclusive managed tables with protected readers.
It adds no service or backend and is not wired into the legacy public API. Never
enable independent lifecycle expiration of live/noncurrent files. Endpoint reuse,
storage/control rollback and whole-host restore remain unqualified. Tests cover
MinIO, not an AWS deployment. Metadata/manifests, failed-write orphans and older
unbound object versions are not reclaimed by this payload-version operation.

**Next:** incremental history selection and resumable per-object progress, followed
by automatic aged-state scheduling and the broader workload. Current selection
limits remain; object work additionally caps at 256 candidates, 15-second executor
attempts and 20-second authority calls. These are refusal boundaries, not evidence
that arbitrarily long histories or repeated timed-out prefixes make progress.

### Preceding P1/P2 checkpoint — durable metadata expiration and automatic recovery

`PrepareCleanup` persists the exact selected snapshot IDs, candidate files,
retained snapshot/file closure, protected cuts and digest in one bounded slot per
collection. It computes its own selection; editing a returned dry-run cannot
change the job. Restart/lost-reply recovery reuses that job without reselection.

The existing pinned Go executable now supports **metadata-only expiration** through
upstream REST update/requirement types. It validates the frozen metadata base,
UUID, current snapshot and complete retained/removed snapshot sets; commits only
the explicit removals and exact job marker; then verifies with a fresh catalog
load. No age-based selection, FileIO deletion or post-commit cleanup is invoked.
This relies on exclusive managed-table authority, not arbitrary external writers.

`RunCleanupMetadata` automatically retries requested jobs in bounded indexed turns
and releases their collection pause after verified completion and attempt quiescence.
Unknown outcomes stay protected. Cancel is allowed only before dispatch, with a
retained generation fence. Finished metadata jobs leave the pending-work index;
their candidate files remain saved, not deleted or overwritten by another job.

[Fault evidence](../../tests/lakecontract/cleanup-job-2026-10-10.json): **11.89s / 12.06s**
unchanged passing suites. Lost preparation, dispatch, catalog and completion replies;
controller reconstruction; automatic recovery; a delayed competing worker; cancelled
generation reuse; and a schema-only stale base are covered. Both successful modes
preserve exact held/current rows and a subsequent write, with zero uses/gates left.
The stale-base fixtures intentionally keep their unresolved reservation and job.
Additional independent checks read the published snapshot list and every candidate
object's contents after expiration: only the selected snapshot entries disappear;
all candidate payload files remain readable.
This is controller reconstruction and delayed HTTP execution, not a new process-kill
or whole-host recovery test. Existing guarded process tests remain separate.

The final broader regression also passes cleanup selection, 16 independent query
cases, 14 grouped/nested plans, six retained domain oracles, concurrent publication,
reader/mutator crash recovery and protection/capacity tests. Root race tests, scoped
maintenance-module race tests, tagged compile checks and affected vet checks pass.
No container OOM/restart occurred. A stale cached maintenance patch failed to build;
the current hash-locked patch built successfully on the host for Linux. Reclaimed
only the runner's 2.6 GiB rebuildable Go cache after disk exhaustion; no bucket,
catalog, fixture, credential or volume data was removed. About 2.2 GiB was free
after rebuilding. This is local build-space recovery, not storage reclamation.

**Remaining physical boundary:** no bucket object is deleted. An expired job keeps
one bounded candidate slot and cannot be replaced until the future deletion phase
settles it; repeated automatic history reclamation is therefore not enabled yet.
Next qualify storage-side object identity/non-reuse protection against delayed and
already-dispatched DELETEs, then candidate retirement and incremental aged-state
scheduling. A pre-delete generation check or process-exit proof alone is insufficient.
No new service, backend, model/API integration or default deployment was added.

### Preceding P1/P2 checkpoint — Doris retirement and cleanup selection

The Doris implementation is removed: **185 source/deployment/module files,
including 173 Go files**, with a per-file [retirement inventory](../../tests/nativejson/retirement-2026-10-10.json).
Shared semantic packages, nine JSON fixtures and historical measurements (including
failures) remain. A regression rejects reintroduced backend source in that directory.
Six original device/user and commerce result oracles now pass on Iceberg/DuckDB:
counts, sums, compound joins, same-element arrays and exact raw retrieval. These
are scripted execution tests, not model-accuracy measurements.

[Cleanup-selection evidence](../../tests/lakecontract/cleanup-selection-2026-10-10.json)
records a metadata/manifests-only dry-run over actual compaction history. A held
snapshot leaves **zero candidates**; after releasing that cut and obtaining a new
reservation, **two obsolete payload files** are candidates and **eight needed files**
are excluded across five proposed expired snapshots. The selection is deterministic
and bound to the catalog base, reservation generation and frozen protected cuts.
Concurrent release refuses while inspection runs; changed catalog state, current
snapshot expiration and stale reservations produce no selection. An initial gzip
metadata read failure was fixed with bounded binary/gzip decoding and preserved.

The final race-built bucket-backed regression passes cleanup selection, six retained
oracles, 16 independent query cases, 14 grouped/nested plans, concurrent publication
and queries, reader/mutator crash recovery and retention protection/capacity checks.
Root race tests, Linux record-package race tests and the maintained compactor's
supported scoped-build race tests pass. No hosted-model calls or new services were
needed. This work does not migrate the public API.

**Next:** persist the frozen cleanup job, commit snapshot expiration safely, and
fence late/in-flight bucket deletes before enabling physical deletion. The current
dry-run is not a deletion capability: it leaves snapshots and every object intact.
Its 64-scan, 8,192-returned-entry, 8 MiB decoded-metadata and 15-second limits refuse
oversized work without partial output; they do not bound all internal engine I/O.
Incremental reachability and aged-state scheduling remain necessary for long histories.

### Preceding checkpoint — guarded mutator crash recovery

[Mutator-runtime evidence](../../tests/lakecontract/mutation-runtime-2026-10-10.json)
records actual bucket-backed writer, supervisor and maintenance-worker kills.
`NewProcessAdmission` associates attempts with an inherited runtime owner; a short
shared owner lock verifies that identity before claim commit and lake I/O.
The existing guard recovery loop retires associated read/mutation uses atomically
only after original-inode kernel-lock proof. It never clears pending batches,
maintenance recovery slots or old ownerless attempts.

Both maintenance launch paths forward the guard to the separately built compactor.
The reused compactor test deliberately pauses that actual process, kills its parent,
and completes the same job through a replacement. Retention still refuses while the
old compactor survives. Once it exits, a fresh automatic recovery loop releases the
attempt and retention becomes available. Direct-child exit alone no longer retires
guarded ownership. Killed writers recover their receipt and exact raw bytes without
creating another data snapshot. Supervisor SIGKILL, a surviving orphan writer and
lost successful retirement replies also pass. No timers authorize retirement.

The two final lifecycle pairs pass in **2.12s / 1.03s** and **2.03s / 1.09s**
(writer/compactor recovery, then supervisor loss). Their final queues, owner rows
and attempt registrations are empty. The unchanged mixed compatibility workload
also passes **600 writes / 120 exact queries / 12 maintenance jobs**, with write
p95 **1.646s**, query p95 **266ms**, zero publisher errors, pending age **2.149s**
and maintenance age **1.710s**. This workload uses the ordinary in-process workers;
it checks shared-code compatibility, not guarded-process launch throughput.

The broad bucket-backed regression passes reader protection/recovery, mutation
capacity, delayed writes, maintenance faults, correlated nested queries, compound
joins and concurrent reads/writes. Host root race tests, Linux package race tests
and host/Linux vet pass. The process guard is opt-in and same-kernel/local-volume;
this does not migrate the public API or qualify host reboot/control restoration.
Legacy ownerless crash evidence remains protected. Arbitrary descendants and remote
engines remain unsupported; only the built-in compactor inherits this contract.
Runtime child limits count supervised children, not a fleet-wide orphan quota.

The cleanup-selection checkpoint above advances the next dependency;
durable expiration and destructive-worker fencing remain open.
Physical expiry remains disabled. In particular, a process-exit proof does not cancel
an already-dispatched bucket delete. That ambiguity must be safe before releasing a
cleanup reservation; adding a generation check immediately before DELETE is not
sufficient. This checkpoint closes the mutator-quiescence dependency, not that gate.

### Preceding checkpoint — pending-write and retry retention protection

[Mutation-protection evidence](../../tests/lakecontract/mutation-protection-2026-10-10.json)
records two passing safety runs (**5.13s / 5.20s**) and a final **5.12s** pass with
an additional missing-write-gate release check. Publication and maintenance
claims now register their individual attempt in the same control transaction,
before lake I/O. Finishing a batch/job does not remove another attempt's protection.
Failed reused engines are closed before their registration is retired.

`ReserveRetention(..., RetentionOptions{ProtectMutations: true})` atomically freezes
read exclusions and pauses new publication/maintenance for that collection. It
refuses active batches, unresolved active maintenance and any remaining attempt.
New admission, pending/completed retries, held reads and other collections keep
working. Claim selection and its fresh-under-lock recheck honor the gate and the
**64-attempt per-collection bound**, including unknown attempts. A saturated
collection does not prevent healthy collections from publishing.

Tests pass delayed publication/maintenance after a competing attempt completes,
visible publication with canceled receipt completion, unknown claim replies,
lost reserve/release replies, exact retries, stale/downgraded release refusal,
and exact held JSON. Uncertain cleanup is deliberately retained and blocks
retention after controller reconstruction. One bounded repeat reconciles a lost
successful cleanup reply; no registration is erased by age. Initial test failures
(timestamp representation equality, an unpartitioned maintenance fixture, and a
fault wrapper missing pgx parameter forwarding) remain recorded and preserved.

The unchanged mixed-workload regression passes **600 writes / 120 exact queries /
12 maintenance jobs** (3 data, 3 delete, 6 manifest), with **zero publisher errors**.
Write p95 is **1.598s**, query p95 **283ms**, oldest pending **1.999s**, maintenance
age **1.595s**; queues and all attempt/reader registrations finish empty. This is
one compatibility run, not another capacity pair. It measures the mandatory
attempt tracking; retention-pause behavior is tested separately. The subsequent
release-consistency refinement changes no publication/query hot-path code.
The broad crash/retry/maintenance/query regressions and default root race suite
pass; final targeted read/mutation/expired-pending regressions also pass.

This was a coordination gate, not a garbage collector. Guarded mutator recovery
is now covered by the newer checkpoint above; legacy ownerless registrations
remain protected. Old writers must be stopped/fenced before this
protocol is relied on: migration cannot register their already-running I/O.

### Preceding checkpoint — guarded runtime and container replacement

[Runtime-deployment evidence](../../tests/lakecontract/query-runtime-deployment-2026-10-10.json)
records two unchanged same-host Compose runs, **20.59s / 20.85s**. The new Go
`QueryRuntime` owns guarded launch, immediate periodic recovery, bounded child
admission and shutdown drain. A named local volume preserves original guard
inodes across fresh containers; the runtime refuses a missing directory rather
than recreating it. Only explicit fixture provisioning creates that directory.

Both runs verify a live reader survives an independent recovery container's scans;
after SIGKILL of its container, a fresh container automatically retires the dead
owner and use. A replacement worker returns exact raw JSON (including an integer
above 2^53), excess children are refused, SIGTERM drains an active child, and final
owner/use/guard counts are **0/0/0**. No bucket objects are deleted. All 26 task
containers and both fixtures are retained. Linux race tests cover automatic loop
startup despite control errors, context-triggered shutdown, concurrent Close and
invalid configuration. The opt-in Compose service is a qualification entrypoint,
not a public query protocol, product API cutover or mandatory extra service.

[Supervisor-recovery evidence](../../tests/lakecontract/query-supervisor-recovery-2026-10-10.json)
records the new Linux inherited-lock recovery and faults.
[Reader-recovery evidence](../../tests/lakecontract/query-owner-recovery-2026-10-10.json)
preserves the preceding lifecycle qualification and unchanged workload pair below. The earlier
[read-protection evidence](../../tests/lakecontract/query-protection-2026-10-10.json)
preserves the initial safety checks and failed intermediate fixtures, and the
[query-lifecycle fix](../../tests/lakecontract/query-lifecycle-2026-10-10.json) remains in place.

| Previous 60-second ownership-enabled workload pair | Baseline | Confirmation |
| --- | ---: | ---: |
| Verified writes / offered | 600 / 600 | 600 / 600 |
| Exact queries / offered | 120 / 120 | 120 / 120 |
| Completed maintenance jobs | 12 / 12 | 12 / 12 |
| Data rewrites / delete consolidations / manifest jobs | 2 / 4 / 6 | 2 / 4 / 6 |
| Write p95; limit 2s | 1.560s | 1.627s |
| Query p95 including offered delay; limit 5s | 294ms | 250ms |
| Oldest pending age; limit 10s | 2.130s | 2.141s |
| Maintenance age; limit 10s | 1.718s | 1.627s |
| Publisher errors | 0 | 0 |

Both held-cut checks and original-input oracles pass; both queues finish empty
and have zero reader-owner or execution registrations after shutdown. These are
passing focused workloads, not a reason to increase the existing admission limits.
Rates, engine/service resources, selection limits and correctness gates are unchanged.

One unchanged post-guard compatibility run also passes **600 writes / 120 exact
queries / 12 jobs** (3 data, 3 delete, 6 manifest): write p95 **1.726s**, query p95
**253ms**, oldest pending **2.094s**, maintenance age **1.803s**. One publisher error
reconciles automatically. Held-cut/original-input checks pass and the queue empties.
This checks the extended owner lookup in the existing in-process traffic harness;
guarded child-process recovery is qualified separately, not a new worker-pool
throughput claim or another unchanged workload pair.

**Implemented, opt-in:** opaque execution owners plus the earlier capture intents
registered before catalog reads; atomic snapshot-vector finalization; durable
execution registrations; explicit cut release;
generation-CAS read-side retention reservations. New captures cannot cross an
active reservation, while protected cuts and publication remain independent.
Expired/released cuts cannot start new reads; in-flight reads keep protection until
confirmed completion. Limits are 256 cuts per collection and 16 executions per cut.
Expired inactive pins are reclaimed during subsequent capture/reservation.

Reader Close now rejects new operations and drains both fresh and reused engines
before retiring its own uses. A local Go process-supervision primitive registers
ownership before launch, kills/reaps canceled children, and retires only after OS
Wait confirms exit. Fresh workers cannot reopen retired identities. Unknown control
outcomes are reconciled by exact owner after completion, not by timeout. Existing
ownerless registrations remain protected. No new service or public query transport.

**Now automatic after local supervisor loss:** an opt-in Linux child inherits a
private per-worker file lock. A fresh recovery process scans bounded indexed owner
rows and local runtime files, retiring only after acquiring the original lock and
matching its boot/directory/inode identity. A live orphan keeps the lock; missing,
copied, foreign-kernel or unsupported-filesystem evidence fails closed. Cursor
progress prevents busy or broken early entries from starving later ones. Only
proven-retired tiny runtime files are removed; bucket records/files are untouched.

The actual supervisor-SIGKILL test passes twice (4.31/4.41s): child stays protected;
fresh-process automatic recovery waits for child exit; a second live owner remains;
lost successful retirement acknowledgment recovers automatically; pre-launch death
recovers; a replacement guarded worker returns exact raw JSON. Linux race tests
cover wrong boot/directory identity, unsafe permissions, symlink rejection and a
40-file bounded scan. Existing ownership/pin/query regressions still pass.
The first run failed an incorrect test assumption that every paginated pass visits
the sole owner; an empty wrap pass is allowed. The corrected test checks a full
bounded cycle and exact retained registrations. Failed evidence/guards are preserved.

**New safety evidence:** paused/canceled readers cannot retire early; independently
killed and canceled children recover without removing a second child's protection;
fresh-process replacement returns exact original JSON. Lost create/use/retire
transaction replies, failed and unknown per-query cleanup, failed launch and stale
owner refusal pass. Commit-reply faults are injected after real PostgreSQL commits,
not through a network proxy. The test ends with zero owners/uses, no physical deletes.

Existing capture/reservation races, two-table atomic rollback, 24
concurrent vector start/release races, reservation reconstruction/stale-release
refusal, tenant isolation, cancellation, empty cuts, capacity and abandoned-reader
protection pass. Existing raw/typed/nested/grouped/compound-join/concurrent-query
regressions and the full default root race suite still pass.

Two first-publication verification failures remain preserved: **one and two pending
receipts**. Read-only inspection verifies their exact committed bytes/operations/
revisions; no receipt was acknowledged or drained. These query-fixture publications
now use existing bounded automatic reconciliation, with unchanged inputs and exact
assertions; the underlying engine verification error is not claimed fixed.
An initial diagnostic looked up the wrong record and was corrected to derive keys
from the pending receipts. Its failed evidence is retained.

**Still disabled:** physical snapshot/file deletion and automatic expiry. The new
reservation is a read-side exclusion contract, not authorization to delete data.
An unconfirmed execution deliberately retains protection even after its deadline.
**Next:** frozen file selection/reachability and late-cleaner fencing, then
automatic aged-state maintenance. Guarded mutator quiescence now passes as recorded
at the top of this scorecard. Guarded query workers and the shared local mount
are integrated into the qualification deployment; product API integration remains
P6. Recovery
is qualified for same-kernel Linux embedded workers, not whole-host loss/reboot,
independent control restores, remote engines or arbitrary descendants. Unguarded
legacy owners remain protected. There is no time-based orphan sweep. Older “next” paragraphs
below are historical; ROADMAP item 2 remains the active queue.

Runner remains 2 CPU / 2 GiB, with no OOM/restart observed. MinIO's cumulative
memory-limit counters are recorded separately from runner health in the evidence.
Docker has about **1.2 GiB free** after retained builds/tests; obtain safe disk
headroom before expanding load tests. No existing data or build cache was deleted.
All failed fixtures, queues and bucket objects are retained.

### Earlier P1 checkpoint — process overhead fixed; delete-file lifecycle blocks traffic

The [bounded reusable maintenance child](../../internal/lakerecords/maintenance_process.go)
removes per-job process startup/exit without adding a service or changing snapshot
CAS. Requests/results are bounded and explicitly bound to the frozen job/base;
worker death, timeouts and invalid or failed replies leave ownership unresolved.

[Evidence](../../tests/lakecontract/maintenance-process-reuse-2026-10-10.json):

- Three read-only retained replays reduce median total time **1.517→0.110s (92.7%)**.
  The first reused call includes startup and takes 0.513s. Results and table head
  are unchanged. Race/unit tests and bucket-backed handoff/recovery fault tests pass.
- The unchanged traffic attempt **fails after 38 measured seconds**: six jobs
  commit (three per kind), then job seven exhausts three attempts before rewrite.
  Planning reports **37 data / 66 delete candidates**. The selection cap is 64
  unique delete files; scoped compaction currently retains all position deletes.
  Exact candidate-to-file association is the next bounded diagnostic, not a license
  to drop uncertain references or increase limits.
- **318/375 offered writes and 49 queries** complete before cancellation; **57 writes
  remain pending**, with the same unresolved generation/base preserved. Early-stop
  write/query p95 are **2.91/10.09s**; neither passes and these are not a completed
  60s comparison. All completed answer and held-cut checks pass.
- Successful maintenance calls take **0.89–2.28s**, versus 2.48–3.57s previously.
  Six successes total 8.24s including cold start. The three failed attempts each
  read 259,916 metadata bytes and write nothing; their costs are not discarded.
- Separated query execution median/p95 are **0.60/1.10s**; independent oracle
  **0.55/0.98s**. Offered queue delay reaches 9.93s among completed checks. Oracle,
  checker and held-cut work still affect scheduling. The prior connection error
  is not diagnosed by this run; this stop is the explicit maintenance retry cap.
- No OOM or memory-limit event occurs. Earlier failed queues are unchanged; no
  failed fixture was repaired or drained, and no unchanged confirmation was run.

**Next:** make live position-delete maintenance bounded and safe under sustained
replacement/deletion, without relaxing the current file/I/O budgets or exactness.
This is now the first roadmap item. Query lifecycle cost is measured separately;
automatic enqueue, expiry, public API/model integration and default layout remain
unchanged. Process reuse is opt-in qualification code, not a deployment cutover.

### Earlier P1 checkpoint — maintenance progresses; traffic latency still fails

The [existing collection authority](../../internal/lakerecords/maintenance.go) now reserves
one maintenance slot per collection, persists its table UUID/base snapshot before
execution, and automatically retries that same job after interruption. Active record
batches finish first; pending writes get a turn between maintenance jobs. Admission,
other collections and readers remain independent. No PostgreSQL lock spans bucket I/O.

Both compactor actions enforce the saved base, including delayed-start and committed
marker replay. Errors/timeouts do not release the slot. This is deliberate fail-closed
recovery, not a promise that a permanently failing job cannot interrupt publication.
There is no automatic discovery/enqueue policy, expiry, public API or model change.

The [handoff safety and traffic evidence](../../tests/lakecontract/maintenance-handoff-2026-10-10.json)
now records a completed implementation and a **failed overall traffic gate**:

- **Maintenance starvation is removed in this fixture:** all 12 jobs commit on
  their first attempts (six data, six manifest), versus zero previously. All
  **600/600 writes complete**, with zero pending receipts or publisher errors.
- **Latency/availability still fail:** write p95 **4.78s** versus the 2s gate;
  query p95 **21.40s** versus 5s, including offered scheduling delay. Only
  **99/120 queries** are verified before a full-cut oracle bucket-read connection
  error at 73.14 measured seconds. No wrong accepted answer was observed among
  completed checks; this is not an all-query correctness/availability pass.
- Oldest pending write is **5.38s**, maximum maintenance age **4.20s**. During
  execution, 367 writes are admitted and 51 query checks complete. The 16 receipt
  completions observed by polling are **not simultaneous table commits**.
- Maintenance execution takes **2.48–3.57s/job**, **37.21s total**, including
  subprocess/race-runtime lifecycle. It consumes **2.83MB reads / 247KB writes**.
  Eligible data files grow 9→26 and delete candidates 10→53; aged-state work remains.
- **Read-only follow-up passes:** one cycle of all six shapes against the retained
  final cut matches original-input-derived expectations. Idle query execution is
  **0.31–0.42s**, independent oracle **0.30–0.39s**. The exact failed immutable object
  reads successfully. The connection error's cause is unresolved; bucket/catalog
  had no restart/OOM, and the runner had zero OOMs. Cumulative CPU counters include
  builds and cannot quantify traffic-only contention.
- Safety checks cover interruption/reconstruction, both actions' lost responses
  and late commits, delayed starts, UUID/base/kind/generation refusal, deterministic
  no-op, first-write protection, existing-batch precedence and write fairness.
  Both claimants recheck eligibility under the collection lock; a deterministic
  stale-candidate test passes. Existing query/compaction and affected publication
  recovery regressions, host/Linux race, vet and root compile-only checks pass.

**Next:** measure and shorten maintenance's protected service time, keeping query,
oracle and scheduling cost separate. Freeze the targeted lifecycle optimization and
its recovery/latency acceptance before another traffic pair. No unchanged load
confirmation was run after failure; no limits or oracles were relaxed. Prior failed
queues and all bucket data remain retained. Automatic enqueue/expiry remain disabled.

### Earlier P1 checkpoint — traffic exposes maintenance commit starvation

The [focused traffic gate](../../tests/lakecontract/maintenance-traffic-2026-10-10.json)
is implemented and **fails**. On one 224-record collection, one automatic publisher
offers 10 writes/s, two readers offer two exact queries/s, and a finite test loop
offers bounded maintenance every five seconds. Resources and existing latency/
pending-age limits are unchanged. The full target is 60 seconds, 600 writes,
120 queries and 12 maintenance jobs; neither attempt reached it.

- **Startup race found and fixed:** originally all three attempts received stale
  snapshots before any FileIO. `-snapshot-current` now binds the scope inside the
  maintenance process at its initial authoritative load. It stays fixed through
  planning/CAS; unknown outcomes retain that scope. Explicit snapshots still work.
  Malformed/cross-scope marker refusal and forced conflict/response-loss tests pass.
- **Remaining blocker is real commit contention:** all three corrected attempts
  finish file work but lose table-level commit CAS to foreground publication.
  They consume **918.6 KB reads / 80.0 KB writes**, with **zero maintenance jobs
  completed**. Failed-job I/O is now observable through opt-in CLI JSON without
  turning a failure into a successful exit.
- The corrected run stops after **9.44 seconds**: **76/90 writes completed,
  11 exact queries verified**. Early-stop write/query p95 are **1.58 / 2.42 s**;
  oldest pending is **1.51 s**. These are diagnostic samples, not passing capacity
  figures. Current pinned-query input/visibility checks and the original held-cut
  fingerprint pass; no wrong accepted answer was observed before the stop.
- During the attempts, eligible target files grow **10→13→16**, delete candidates
  **11→15→22**. Retrying more would spend additional I/O without establishing
  maintenance progress. The first failed fixture retains seven pending receipts;
  the corrected fixture retains 14. Older failed queues remain unchanged.
- **Next:** bounded, fair maintenance turns in the existing per-collection write
  authority, with durable handoff/recovery and independent readers—not a new engine,
  weaker snapshot checks or more retries. Measure the resulting write delay against
  the same traffic gate. No automatic production scheduler or API/model change.

The compiler hit the runner's 2-GiB limit during simultaneous builds; sequential
builds passed without changing limits. No additional container OOM occurred during
either traffic attempt. Failed evidence is retained; retry-cap failures were not
followed by unchanged load repetitions. All eight original integration regression
suites pass, as do current-scope forced conflict/response-loss tests, host/Linux
race checks, vet, root compile-only and documentation links. Those safety passes
do not clear the observed maintenance-progress failure.

### Earlier P1 checkpoint — combined maintenance keeps bucket pruning intact

The [combined maintenance gate](../../tests/lakecontract/bucket-maintenance-2026-10-09.json)
passes in a baseline and one unchanged confirmation. The existing Go executable
now supports explicit `-kind bucket-manifests`, using upstream Iceberg clustering.
It repairs wide manifests and skips already-pure, unique unrelated buckets before
entry reads or rewrites. No service, storage format or resource increase was added.

| First data rewrite after repair, both runs | 4 unrelated files | 40 unrelated files |
| --- | --- | --- |
| Planning opens / consumed bytes | 3 / 16.9 KB | 3 / 17.0 KB |
| Commit opens / consumed bytes | 5 / 23.2 KB | 5 / 23.6 KB |
| Whole data-job consumed bytes | 83.3 KB | 83.8–83.9 KB |
| Data job **plus following consolidation** | 167.4 KB | 168.1–168.3 KB |

- Both successive rewrite/consolidation cycles pass the unchanged ≤2× planning
  and commit byte/open gates. Across all comparisons, planning bytes grow at most
  **1.010×**, commit bytes **1.021×**, and complete-cycle bytes **1.006×**.
  The second cycle reads 177.9–178.0→178.8 KB; no maintenance cost is hidden there.
- Subsequent consolidation selects only three target-bucket manifests, writes one,
  and uses **13 opens / 83–85 KB**, even with 10× unrelated files. Optimal-state
  checks read only the manifest list and publish no snapshot. Whole-CLI job times
  remain separately recorded, including process/race-runtime overhead.
- Initial repair is explicitly charged: **1→2 manifests / 65 KB** in the small
  fixture; **14→11 / about 474 KB** in the large fixture. The deliberate size-only
  merge used to create each wide fixture is also timed and recorded. These setup
  and repair costs are not included in the steady-cycle figures above.
- Full current/held-cut fingerprints, shared deletes, grouped sums, nested filters,
  compound joins, subsequent DuckDB replacement/deletion and unaffected records
  pass twice. Both data and clustered-manifest actions pass concurrent-writer
  conflict and lost-successful-response recovery. Cross-action job reuse rejects.
- Prepublication checks cap live entries and simultaneous bucket writers, validate
  actual partition values and complete file/sequence/statistics evidence, and
  require bucket-pure outputs with exact native bounds. A native single-wide
  manifest repair test passes; null buckets and 33 writers reject before output.
- **Next:** qualify this bounded maintenance alongside foreground publication and
  queries, measuring contention and backlog. Default layout/scheduling, the public
  API and model integration are unchanged. Manifest-list/history growth, active-cut
  protection/expiry and wide-update fan-out remain explicit work.

All 12 combined fixtures have zero pending receipts; the three older failed queues
still contain 95, 93 and 8 pending operations. Host default/patched maintenance
race/vet, Linux patched race, affected root race/vet and root compile-only checks
pass. All eight existing integration regression suites also pass on the same
binary, including the original scoped-growth, query-shape, batch and maintenance
fault cases. Source hashes, phase totals, snapshot precision and documentation
links check out. Existing bucket/catalog data and failed queues remain retained.

### Earlier P1 checkpoint — scoped commits remove unrelated manifest scans

The corrected [scoped-commit candidate](../../tests/lakecontract/scoped-commit-2026-10-09.json)
passed the frozen planning, commit-growth and correctness gates in a baseline plus
one unchanged confirmation. This is an **opt-in local Iceberg Go patch**, not an
upstream released feature or a change to the default writer/layout.

| Fixed target; 4→40 unrelated files | Previous commit path | Corrected scoped path, both runs |
| --- | --- | --- |
| Commit metadata opens | 22→94 | 13→13 |
| Commit consumed metadata bytes | 132,854→604,214 | 72,267–72,270→91,872–91,878 |
| Commit byte growth | 4.55× | 1.27× |
| Whole-job consumed bytes | 216,981→694,917 | 156,409–156,413→182,538–182,544 |

- At the larger size, commit reads fall **84.8%**, whole-job reads **73.7%**.
  Planning remains seven opens / 1.16× bytes; whole-job read growth is **1.17×**.
  These are consumed FileIO bytes, not network wire bytes or throughput percentiles.
- Removals are validated against actual live entries and their stored partition.
  New paths require successful **atomic create-if-absent** uploads by this job,
  replacing a global path-collision scan with explicit creation evidence. Existing
  objects cannot be overwritten; unclosed/failed outputs provide no proof.
- Exact current/held-cut fingerprints, position deletes, tombstones, subsequent
  writes, stale scopes, concurrent conflict and lost-response recovery pass twice.
  MinIO also rejects competing single-PUT and **17 MiB multipart** uploads while
  preserving the winning bytes. Eleven synthetic patch-validation cases cover
  missing/forged files, duplicates, absent proof, bounds, stale scopes and specs.
- **A real safety failure was caught and fixed:** the first candidate accepted a
  forged removal partition inside a multi-bucket manifest. Its initially passing
  growth runs are retained but superseded. The corrected path checks the stored
  partition, passes the regression, and was rerun twice with unchanged gates.
- **Remaining cost is explicit:** each commit still reads the manifest list three
  times, 9,645–9,648→29,250–29,256 bytes. Wide/unknown manifest bounds require more
  entry reads. The existing generic manifest merger can combine buckets, so this
  isolated win is not yet a qualified combined maintenance strategy.
- **Next:** preserve bucket boundaries during manifest consolidation, qualify the
  combined path and then maintenance during traffic. Earlier capacity/adoption
  failures remain; default partitioning, automatic maintenance, API and model
  integration are unchanged. No new service or storage format was introduced.

The patch is hash-locked to 0.7.0 in a generated local dependency copy; repository
module pins and the shared module cache remain untouched. It assumes the existing
exclusive-writer contract with complete, immutable live objects; arbitrary imported
tables, dangling file references and mixed partition specs are not qualified.
All deletes/history remain retained. The 16 new scoped fixtures have zero pending
receipts; the three old failed queues still contain 95, 93 and 8 pending receipts.
All six existing integration regression suites also pass on the corrected binary,
including compound/grouped/nested query oracles. Default/patched module race/vet,
affected root package race/vet and root compile-only checks pass.

### Earlier P1 checkpoint — scoped planning passes; commit metadata is next

The [scoped-maintenance qualification](../../tests/lakecontract/scoped-compaction-2026-10-09.json)
passed its frozen planning and correctness gates in a baseline and one unchanged
confirmation. Jobs can now select an exact snapshot/spec/bucket, rewrite two whole
files, and retain all position-delete files. Stale scopes and cross-scope job reuse
are refused; completed-job replay does not publish another snapshot.

| Baseline, fixed target bucket | 4 unrelated files | 40 unrelated files |
| --- | --- | --- |
| Planning opens / consumed bytes | 7 / 40,967 | 7 / 47,503 |
| Payload rewrite consumed bytes | 43,160 | 43,200 |
| Commit opens / consumed metadata bytes | 22 / 132,854 | 94 / 604,214 |
| Whole-job consumed bytes / CLI time | 216,981 / 2.06 s | 694,917 / 1.94 s |

- **Planning gate passed:** 10× unrelated files cost 1.16× planning bytes and
  constant opens, below the unchanged ≤2× limits. The selected target remains five
  eligible files; only two are rewritten. Payload access is restricted to selected
  tasks and their delete candidates under the qualified `.parquet` file contract.
- **Accuracy/recovery passed twice:** complete current and held-cut row fingerprints,
  tombstones, position-delete retention, subsequent writes, a concurrent writer
  conflict, and recovery after losing a successful commit response. Six existing
  integration suites also passed, including grouped/nested/compound query oracles.
- **Remaining bottleneck is measured:** commit metadata grows 4.55×, making total
  reads grow 3.20×. Iceberg Go 0.7.0 first walks current data entries to validate
  replacement membership/duplicate paths, then scans inherited manifests to build
  the rewrite. Scoped `PlanFiles` does not scope those commit passes. Do not disable
  validation, increase budgets, or add a scheduler to conceal this cost.
- Confirmation exited successfully with the same tests/binaries; its large-case
  counters were lost to terminal-output truncation. The table reports baseline
  numbers only, not reconstructed confirmation measurements.
- **Next:** bound commit-stage manifest work while preserving file membership,
  snapshot CAS and all row/delete evidence. Default layout, API, model wiring and
  earlier publication-capacity/adoption failures are unchanged. This is an opt-in
  maintenance component, not automatic scheduling or completed scale qualification.

Host affected-package race/vet, root compile-only and the separate maintenance-module
race/vet checks passed. All eight new scoped fixtures have zero pending receipts;
the earlier failed queues are unchanged. Scoped jobs intentionally retain delete
files; delete/history cleanup and mixed-spec qualification remain open. Reclaimed
3.996 GB of rebuildable obsolete test-build cache, not data or snapshots.

### Earlier P1 checkpoint — combined maintenance improves actual replacement writes

The [combined comparison](../../tests/lakecontract/maintained-publication-2026-10-09.json)
completed twice unchanged. Every current-record, receipt, projection and held-cut
check passed. **Bucketed singleton whole-Step cost/time and growth gates passed
both times; the aggregate adoption gate remains failed.** No threshold changed.

| Cold singleton replacement, both runs | Unpartitioned | 16 buckets |
| --- | --- | --- |
| 256 records: download / requests | 301 KB / 32 | 162 KB / 32 |
| 2,560 records: download / requests | 876 KB / 47 | 255–256 KB / 32 |
| 10× row growth: download multiplier | 2.91× — fails ≤2× | 1.58× — passes |
| Elapsed across both sizes | 0.48–0.52 s | 0.49–0.53 s |

- Bucketing with both maintenance steps uses **46% fewer bytes at 256 records,
  71% fewer at 2,560**, versus identically maintained unpartitioned data. These
  are actual changed writes, not the earlier no-op probes or latency percentiles.
- Per-phase gates still fail, including one-file floors, insufficient verification
  byte reductions and higher small verification-head downloads. Unpartitioned
  growth still fails. The passing whole-Step checks do not erase those failures.
- **Maintenance is not cheap yet:** after bucketed growth, 17 data jobs plus one
  manifest job took **48.3 s / 18.5 MB consumed reads**, including **13.45 MB
  metadata**, in each run. Explicit job timers include CLI/race-runtime overhead.
- Wide updates still fan out: 128 replacements use **258 requests / 3.28 MB**
  bucketed versus **52 / 2.24 MB** unpartitioned, taking **1.31–1.43 s versus
  1.16–1.18 s**. Manifest consolidation does not eliminate payload/delete-file cost.
- **Follow-up, planning completed above:** bound repeated maintenance metadata reads before
  autonomous scheduling; keep wide-update fan-out as a separate remaining issue.
  Default layout, engine, resources, API and model wiring are unchanged.

The evidence includes all 16 probes, 128 timed maintenance jobs, unchanged gates
and source/binary fingerprints. Six focused integration regression suites passed,
including conflict/lost-response recovery and grouped/nested query oracles. Host
race/vet, root compile-only and separate maintenance-module race/vet checks pass.
Each new fixture has 2,706 completed receipts and zero pending; old failed queues
are unchanged. Existing data and snapshots remain retained; the test-only runner
reused the pinned image to avoid a full Docker rebuild on the nearly full VM disk.

### Earlier P1 checkpoint — manifest consolidation cuts metadata reads 75%

- [Bounded manifest consolidation](../../internal/lakemaintenance/manifests.go) now uses
  upstream Iceberg Go without rewriting payloads or adding a service. It selects
  ≤32 small data manifests / ≤1 MiB in one partition spec, checks effective file
  sequences and statistics before commit, and blocks payload I/O and file deletion.
  Snapshot CAS and action-bound job markers preserve conflict/lost-response safety.
- **Safety passed twice:** exact full-row/held-cut evidence, grouped/nested/compound
  query oracles, subsequent DuckDB writes, stale-writer rejection and lost-response
  recovery. Seven existing compaction/publication/query regression suites also pass.
- **Retained-data cost gate passed twice:** bucketed data manifests **18→1**;
  Head and whole cold **no-op Step** metadata bytes fell **74.5%**, total download
  bytes **55.7%**, with identical Parquet bytes and unchanged live data/delete files.
  No-op Step fell **469→208 KB / 92→58 requests**. Unpartitioned manifests **4→1**,
  no-op Step **330→293 KB / 48→42 requests**. All four original fixture cuts survive.
- Each bucketed rewrite consumed **335 KB of metadata reads and 25 KB of writes**;
  unpartitioned used **66 KB / 10 KB**. Job wall time was not separately captured;
  whole per-fixture tests took 3.8–4.3 s, including setup/oracles/read measurements.
  Head timings regressed in both bucketed samples despite lower I/O, while no-op
  Step improved. These samples do not establish a changed-write latency benefit.
- **Next:** measure changed-write publication with combined data/manifest maintenance
  and explicit job timing, before enabling default bucketing or automatic scheduling.
  The earlier layout/capacity failures remain; this is a passed metadata component
  gate, not their replacement. Incremental planning, delete/history growth and
  safe expiry remain open. No API/model/Aurora change.

[Exact measurements, source hashes and retained failure](../../tests/lakecontract/manifests-2026-10-09.json).
The initial safety run stopped because a test helper required a data-addition counter
that metadata-only snapshots omit; the helper now recognizes only the qualified
manifest action, and malformed evidence still fails. Host race/vet, root compile-only
and separate maintenance-module tests pass. Retained cost fixtures now have 2,708
completed receipts each, zero pending; the older failed queues remain unchanged.
Disk pressure required reclaiming 1.526 GB of old test-build cache and the 2.268 GB
lake compiler cache; both are rebuildable. No data volumes or snapshots were removed.

### Earlier P1 checkpoint — compacted growth measured; manifest overhead blocks adoption

The [compacted publication test](../../tests/lakecontract/publication_pruning_test.go)
ran twice unchanged on fresh unpartitioned and 16-bucket tables, growing each from
256 to 2,560 records. Every repair preserved full-column current/held-cut evidence;
every publication passed raw/revision, receipt and held-cut profile checks.
**Both runs failed the frozen performance/adoption gate.**

| Cold singleton publication | Unpartitioned | 16 buckets |
| --- | --- | --- |
| 256 records: download / requests | 322 KB / 35 | 455 KB / 80 |
| 2,560 records: download / requests | 919 KB / 53 | 570 KB / 80 |
| 10× row growth: download multiplier | 2.85× — fails ≤2× | 1.25× — passes |
| 2,560 records: elapsed, baseline / confirmation | 0.53 / 0.53 s | 0.58 / 0.74 s |

- This is useful selective-read progress: the larger bucketed singleton transfers
  **38% fewer bytes** than unpartitioned. But small bucketed writes transfer **41%
  more**, and confirmation failed the ≤1.25× comparative time gate at both sizes.
  These are two cold-Step samples, not warm-loop latency percentiles.
- **Metadata is the next measured target:** non-Parquet bodies comprise **67–79%**
  of bucketed singleton downloads; each reads 21 distinct Avro objects, including
  manifest lists. The per-phase gate also fails. Some phases already read one
  Parquet object in both layouts, so the old half-object requirement cannot pass
  there; the separate whole-publication byte/time failures still reject adoption.
- Maintenance was counted separately, not treated as free. Repair after growing
  the bucketed table required **17 CLI jobs, 46–47 seconds and 20.4 MB of consumed
  FileIO**, including 15.4 MB metadata. Unpartitioned took three jobs, 6.3 seconds
  and 2.05 MB. Times include process/race-runtime overhead; FileIO counts are not
  network wire-byte totals. All job budgets remained unchanged.
- At 2,560 rows, the 128-record bucketed replacement used **306 requests / 3.58 MB**
  versus **58 / 2.28 MB** unpartitioned; elapsed **1.40–1.53 s versus 1.09–1.11 s**.
  Compaction helps, but neither partitioning nor scheduling alone fixes this cost.
- **Decision:** keep default provisioning unchanged. Next qualify bounded upstream
  **metadata-only manifest consolidation**, with the same snapshot, delete and
  concurrent-write protections. No automatic scheduler, extra publishers, engine
  switch or broad-load repeat is justified by this result.

[Evidence, every phase/job, frozen gates and source hashes](../../tests/lakecontract/compacted-publication-2026-10-09.json).
Host race/vet, root compile-only and maintenance-module build tests passed.
All four new fixtures have 2,706 completed receipts and no pending receipts;
older failed queues remain intact. An additional 4.81 GB of reclaimable lake-test
build cache was removed for disk headroom; no data volumes/snapshots were deleted.

### Earlier P1 checkpoint — bounded compaction works; bucketed read cost falls 87%

- [The isolated Go compactor](../../internal/lakemaintenance/compact.go) uses upstream
  Iceberg Go **0.7.0**, one bounded partition/group per job, a strict snapshot
  precondition, and a durable snapshot job marker for lost-response recovery.
  It does not delete files or expire snapshots. No new service or engine was added.
- Two unchanged race-instrumented safety runs passed: partial rewrites with shared
  position deletes; full-column/raw/profile/projection equality; tombstones;
  old and new snapshot queries; grouped sums, nested filters and compound joins;
  replacement/delete/insert **after** compaction; a concurrent writer conflict;
  and a lost successful commit response without duplicate publication.
  Nine focused publication/projection/query/compaction regression suites also
  passed. Host race/vet, root compile-only, evidence hashes and documentation links
  passed; root tests do not implicitly include the separate maintenance module.
- Both retained 2,560-record fixture pairs were repaired without recreation.
  Bucketed tables went **348 → 16 live data files**, **39 → 0 live delete files**.
  A cold singleton head read fell **1,277,623 → 171,956 bytes** in the baseline
  and **1,277,524 → 171,927 bytes** in confirmation: **86.5% less**.
  Parquet objects read fell **62 → 1**, total bucket requests **122 → 24**.
- Unpartitioned tables went **24 → 2 live data files**, **6 → 0 delete files**;
  singleton bytes fell **634,076 → 336,856** and **634,088 → 336,768**.
  This is **46.9% lower**, so both unpartitioned cases **failed the frozen 50%
  gate**. The aggregate test remains failed; the threshold was not relaxed.
  Every current and original-cut full-column fingerprint matched in all four cases.
- Interoperability fixes: upgrade only the maintenance module from v0.6.0 for
  manifest-list version inference; normalize DuckDB's lowercase Parquet format
  enum at the scan-task boundary; use explicit bucket credentials; make the fault
  proxy correctly negotiate compressed catalog responses. Root dependency and
  DuckDB/extension/catalog pins remain unchanged.
- **Follow-up, completed above:** measure compacted layouts at both 1×/10×, including whole publication
  and maintenance amplification. Do not enable bucketing by default or rerun the
  broad capacity workload yet. The measured path is a bounded CLI action, **not an
  automatic maintenance scheduler**. Planning refuses excess I/O but still scans
  a table's manifests; incremental planning, expiry and sustained traffic remain open.

[Compaction evidence and retained failures](../../tests/lakecontract/compaction-2026-10-09.json).
One early seed publication returned an evidence error before compaction; its
fixture is retained and that occurrence is not diagnosed by the passing runs.
The local Docker disk filled during rebuilds; 4.81 GB of old, rebuildable lake
qualification cache was removed. No data volume, old snapshot or failed queue was
removed. No public API, model integration or AWS deployment changed.

### Earlier P1 checkpoint — bucket-only layout rejected; file maintenance comes first

- The [fixed 1×/10× comparison](../../tests/lakecontract/publication_pruning_test.go)
  ran twice unchanged: 256/2,560 deterministic records, 128-record seed batches,
  identical singleton/16/128-record replacements, same engine/service budgets.
  Both layouts passed raw/revision, receipt, projection-publication and held-cut
  raw/profile-identity checks. **Both runs failed the layout adoption gate.**
- At 2,560 records, singleton preparation touched **22 versus 21 Parquet objects**
  (unpartitioned versus 16 buckets), but transferred **530 KB versus 1,086 KB**.
  Manifest reads stayed at 23 objects, with substantially larger bodies. Reducing
  some payload reads did not bound publication work as unrelated data grew.
- The 128-record replacement added **one versus 16 data files**. Across the same
  fixture history, **24 versus 348 data files** were added. Whole-publication time
  was **1.28/1.29 s unpartitioned versus 3.72/3.84 s bucketed**. These are finite
  cold-Step diagnostics, not concurrent workload or warm-publisher latency.
- Conditional MERGE now includes a bounded, parameterized record-ID predicate
  equivalent to its frozen source membership. Revision checks, catalog conflict
  handling and independent verification remain intact. MERGE downloaded no extra
  bucket bodies after its transaction head read in either layout; that is cache
  reuse, **not independent proof of a MERGE pruning improvement**.
- **Decision:** keep the default layout unchanged. Qualify bounded upstream Go
  compaction and its manifest behavior on these retained fixtures before another
  layout/load attempt. Preserve old cuts/files; do not enable expiry or resurrect
  the old custom publication protocol. This is a dependency in the agreed bucket
  architecture, not a new engine/service or a reason to add workers.
- **Sixteen lake correctness/recovery/query suites passed twice** with race
  instrumentation, plus the six-case diagnostic gate unit test. Host race/vet,
  root compile-only and local documentation-link checks also pass.

[Evidence, phase metrics and retained fixtures](../../tests/lakecontract/publication-pruning-2026-10-09.json).
No failed workload queue was drained, no volumes removed, and no model/API/AWS
integration changed. The capacity gate remains open; this measurement rejects a
specific proposed shortcut rather than declaring capacity fixed.

### Earlier P1 checkpoint — publication startup fixed

- [Phase measurements](../../tests/lakecontract/publication_cost_test.go) on the retained
  populated fixture found cold singleton publication took **0.57–0.68 s**, with
  roughly half spent opening three engines. MERGE plus commit took only 40–70 ms.
  One/16/128 distinct-ID replacements took **0.57 / 0.68 / 1.21 s**. Engine-originated
  bucket reads still transferred roughly **1.1 MB per singleton**. These are idle
  diagnostic timings, not concurrent workload latency.
- [Automatic publishers](../../internal/lakerecords/publication_session.go) now reuse at
  most two independent engines per worker, with fresh transactions and a separate
  verification reader. Query instances remain independent. Failed sessions are
  discarded; lost commit responses cannot leave a poisoned writer in the pool.
  No new service, resource increase, shared writer lock or weaker acknowledgment.
- **Eleven publication/recovery suites passed twice with race instrumentation.**
  Tests include schema evolution, no-op/delete/recreate, late writers, process
  death, lost responses and an outage in a reused verifier. Recovery acknowledges
  nothing unverified and does not add an extra commit for the recovered write.
- A setup-only failure reproduced the earlier token issue: database time moved
  **73.631 ms behind issuance**. Admission now retries the same owned input/token
  at most twice within one second, outside rolled-back transactions. Validation
  remains strict; cancelled/excessive waits fail without a receipt. Four clock,
  expiry and binding suites passed twice. The underlying VM clock cause is not
  diagnosed; no host clock, token secret or expiry policy was changed.
- **Fixed workload still fails capacity, but startup is no longer dominant.**
  After the unchanged 12,000-record seed, **46 of 139 offered writes completed**
  and **22 exact queries passed** before pending age hit **10.104 s** at **14.48 s**.
  Early-stop write/query p95: **9.20 / 3.05 s**. No wrong accepted answer or query
  OOM was observed. All **93 pending writes** remain. The previous measured attempt
  completed nine writes before its stop; neither attempt completed five minutes.
- The new timing breakdown attributes **14.99 s of 28.27 combined publisher
  seconds to head reads**, versus **2.38 s to engine opens**. The next gate is
  reducing selective read/file fan-out, including actual partition pruning, before
  another broad workload repeat. Existing unpartitioned data needs a qualified
  rewrite; adding a partition specification alone is not sufficient.

[Evidence and exact results](../../tests/lakecontract/publication-2026-10-09.json) preserve
all failures, resource limits, source hashes and regression pairs. Only four old
pending batches were explicitly recovered for the diagnostic; that original queue
still has 95 pending writes. No fixture reset, API cutover or model/AWS call.
Host package race/vet and root compile-only checks pass.

### Earlier P1 checkpoint — grouped aggregates and nested arrays

- [Grouped execution](../../internal/lakerecords/query_groups.go) supports count/sum by
  one to four scalar keys, with exact integer values, distinct output parents and
  separate missing/null groups. Type mismatches and group output-budget overflow
  reject the whole answer, rather than omitting records or returning partial groups.
- [Nested filters](../../internal/lakerecords/query_arrays.go) support up to four correlated
  array levels, including root arrays and arrays-of-arrays. Parent and child
  predicates must match the same ancestry branch. Relevant duplicate keys in any
  used branch still reject before filtering, even for zero-match queries.
- [New oracle cases](../../tests/lakecontract/query_shapes_test.go) cover 14 plans across
  typed/raw execution, held snapshots and fresh read-after views, plus four-level
  root nesting. Grouped joins/sums also finish while a writer is paused before
  publication. [Evidence](../../tests/lakecontract/query-shapes-2026-10-09.json) retains
  the initial reserved-SQL-alias failure and its correction.
- **Twelve top-level integration suites passed twice unchanged with Go race
  instrumentation after the workload memory fix below.** New grouped/nested suite:
  **13.11 / 13.20 s**; four-level root suite: **0.72 / 0.76 s** (whole-test durations). Existing scalar byte pruning,
  query coverage, corruption and recovery regressions also pass. Host race/vet
  and root compile-only checks pass.
- [Fixed concurrent workload](../../tests/lakecontract/workload_test.go) is implemented
  with two tenants, six collections each, 1,000 starting records per collection,
  10 offered mutations/s and two offered queries/s for five minutes. It checks
  exact snapshot-indexed oracles and every acknowledged per-record revision,
  including tombstones. Offered scheduling delay counts toward latency; the
  original write/query/pending-age gates remain unchanged.
- The first load attempt exposed a nested-query OOM at 1,001 rows. It reproduced
  without writers on the retained snapshot, despite only 325 KB of raw JSON and
  complete profiles. Materializing incomplete-profile rows before correlated
  ambiguity checks fixes this without increasing memory or trusting fewer rows.
  Both retained tenant snapshots now pass (**0.88 / 0.91 s** for the complete
  diagnostic suite). [Workload evidence](../../tests/lakecontract/workload-2026-10-09.json)
  preserves the failure and corrected-path results; the five-minute gate remains
  separate from these correctness passes.
- **Corrected workload: failed on pending-write age, not query OOM.** After seeding
  all 12,000 records, it stopped at **11.29 s**: 108 mutations offered, nine
  completed, 11 query answers verified, zero observed wrong accepted answers.
  Oldest pending reached **10.032 s**; observed write/query p95 was **10.13 / 5.05 s**.
  These early-stop values are diagnostics, not a completed five-minute measurement.
  All 99 pending operations and all failed warehouses remain retained. A separate
  setup attempt hit an unclassified operation-token rejection; safe clock-delta
  diagnostics were added without bypassing validation, and it did not recur in
  the subsequent completed seed. Its cause remains unresolved.

**Boundary:** grouping is on scalar output-parent fields; array-valued grouping,
array joins/sums, multiple sibling quantifiers, multi-hop and decimal aggregation
remain open. Nested arrays still use exact raw execution. No model/API integration,
new service or public deployment change. The workload outcome, not these operator
tests alone, determines the next capacity action. The publication checkpoint above
now measures these stages and removes repeated automatic-worker engine startup;
selective-read cost remains the next gate. The original workload gates are unchanged.

### Earlier P1 checkpoint — scalar columns and measured bucket pruning

- [Automatic scalar inference](../../internal/lakerecords/projection.go) adds selected
  string/int64/boolean columns alongside original JSON in the **same Iceberg row
  and atomic commit**. Stable aliases, per-field states and revision-bound proofs
  distinguish missing/null/type mismatch from an older unprojected record. No new
  service, input-schema requirement or public API change.
- [Pinned execution](../../internal/lakerecords/query_projection.go) checks narrow state
  columns first, then omits unnecessary payload scans. Coverage/proof checks remain
  in the result statement. Both phases use the same immutable snapshot; old rows,
  unselected fields and arrays retain exact raw fallback. Returned records are the
  original bytes, not a reconstruction from projections.
- The fixed 64-record/64-KiB-padding test reads **about 21 KB of Parquet versus
  3.17 MB for the raw baseline: approximately 99.3% less**, for the same exact count.
  Actual MinIO response bytes include the preflight; fresh readers use the same
  two-thread/256 MiB limits. The unchanged gate requires at least 80% less. This is
  column pruning, not a throughput or row/partition-pruning claim.
- Initial SQL extraction exceeded the existing memory limit; Go scalar extraction
  fixed that without raising resources. An empty raw-fallback scan still fetched
  payload columns; disabling prefetch was insufficient. Snapshot-local readiness
  plus omission of that scan fixed the measured I/O. Failed runs are preserved in
  the [evidence report](../../tests/lakecontract/projection-2026-10-09.json).
- **All 16 top-level integration tests passed twice unchanged with Go race
  instrumentation.** The regression gate covers independent exact-result oracles, integer precision,
  mixed schema generations, held cuts, arrays, compound joins, replacement/deletion,
  no-ops, concurrent schema conflicts, corrupt projections and lost-response
  recovery. Readers complete while writers are paused before publication.
  Projection byte test: **4.00 / 4.08 s**; projected query-oracle suite:
  **10.01 / 9.88 s** (whole-test durations, not query latency). Package race/vet,
  root compile-only and documentation-link checks pass.

**Boundary:** selection is currently an internal opt-in with a 16-field optimization
budget, not a 16-field JSON/query limit. Mixed generations can still require raw
scans; automatic backfill, LIST/STRUCT projections and partition pruning are open.
Scope-wide narrow integrity checks still cost work. Grouped/nested-array query
shapes are now implemented above; the fixed five-minute mixed workload precedes P2
active-cut protection and maintenance. Model/API integration and Aurora are unchanged.

### Earlier P1 checkpoint — field-local query coverage

- [Raw-path guards](../../internal/lakerecords/query_coverage.go) remove the blanket
  refusal of documents whose bounded discovery profiles hit field, depth or path
  limits. Known walk-limit failures trigger independent checks of the fields
  actually used by the query. An unrelated duplicate key no longer blocks an
  otherwise determinate answer.
- Every used member and ancestor must be unambiguous. Array containers and **all**
  elements are checked, not just matching elements. Join keys and sum inputs are
  covered even when other filters match nothing. Relevant duplicates still reject
  the whole answer; missing/null/type semantics and exact raw bytes are unchanged.
- Profile source/revision/version binding remains required. Unknown failure reasons,
  malformed coverage evidence and invalid Unicode never authorize this fallback.
  It reads existing row evidence; no migration, rewrite or new storage service.
- [Coverage tests](../../tests/lakecontract/query_coverage_test.go) add ten independent
  wide/deep/long-path oracle plans, fifteen path-ambiguity cases, join/sum guards,
  thirteen invalid-evidence cases and an actual unpaired-surrogate raw payload.
  A held snapshot remains correct after replacements and deletes.
- Eight top-level integration tests passed **twice unchanged with Go race
  instrumentation**, including read/write concurrency and recovery regressions.
  Field-coverage suite: **14.30 / 14.28 s**; invalid-evidence suite: **6.14 / 6.07 s**
  (whole-test durations, not query latency targets). Package race/vet and root
  compile-only checks pass. [Evidence](../../tests/lakecontract/query-coverage-2026-10-09.json)
  retains the initial SQL binder failure, correction, source hashes and both runs.

**Boundary:** this improves supported-answer availability on varied JSON; it does
not reduce bucket scan bytes or expand the profiler's discovered field catalog.
The scalar checkpoint above now adds typed physical columns and pruning; missing
grouped/nested-array shapes and the fixed concurrent workload remain. This earlier
checkpoint qualified `pinned_raw_json`; model/API integration and Iceberg file
expiration remain unchanged.

### Earlier P1 checkpoint — snapshot-bound joins and aggregates

- [Query snapshot capture](../../internal/lakerecords/query_snapshot.go) selects published
  table UUIDs, immutable metadata locations and snapshot IDs directly from REST.
  It never selects intermediate engine history or silently scans latest for an
  empty cut. Read-after requirements check completed receipts against **physical**
  revisions, including no-ops and deletion; pending/stale views reject explicitly.
- [Validated execution](../../internal/lakerecords/query.go) supports typed scalar AND
  filters, one correlated array group per side (including root arrays), declared
  compound equality joins, parent-distinct counts, exact integer sums and original
  raw records. Duplicate child matches or join targets do not inflate the answer.
  Paths/values are parameters; arbitrary SQL is not accepted.
- Independent Go JSON/object-traversal/big.Int oracles cover **16 query cases**
  before and after replacements, inserts and deletion. Cases include values above
  2^53, sums above int64, type mismatches, null versus missing, tricky keys, array
  correlation and duplicate join targets. A held snapshot keeps its original
  answer while a newly captured snapshot sees completed changes.
- A separate non-IT orders/customers join/sum **completes while a writer is paused
  before catalog commit**, remains stable during publication, and then observes
  the new value through a fresh cut. A previously empty cut stays empty after its
  first real write. Unavailable metadata, cancellation, output overflow and an
  incomplete-profile zero-match query produce errors, not partial/empty answers.
- Three query tests and three recovery/conflict regressions passed **twice unchanged
  with Go race instrumentation**. Whole query-oracle suite: **9.41 / 9.47 s**;
  paused-writer concurrency case: **3.59 / 3.53 s**. Package race/vet and root
  compile-only checks pass. [Evidence](../../tests/lakecontract/query-2026-10-09.json)
  records the assertions, resource limits and retained warehouses; these durations
  are whole-test timings, not production query latency targets.

**Boundary:** this is the bucket-backed `pinned_raw_json` correctness baseline,
not column pruning or a connected model/API workflow. The initial blanket
complete-profile requirement is now superseded by the field-local guards above;
selected typed projections are now covered by the newer checkpoint above.
Group-by, multi-hop and deeper nested arrays remain open. Cuts are one-minute
in-process vectors, not durable retention leases; expiration of Iceberg files and
snapshots stays disabled until P2 protects active queries. The five-minute workload
gate has not yet run. No new service, storage format or public API was introduced.

### Earlier P1/P2 checkpoint — finite retry history and unchanged-content suppression

- **The 10,000-operation lifetime blocker is removed for new token-based writes.**
  [Durable policy and cleanup](../../internal/lakerecords/retention.go) configure pending
  count/bytes, retained receipt capacity, retry lifetime and cleanup batch size.
  The existing worker automatically retires expired completed receipts and restores
  capacity. Tests continue through deletion/recreation with a one-receipt budget;
  a separate test admits 257 pending records after raising the old 256-record cap.
- **Old retries cannot silently become new writes.** New operations receive signed,
  record-bound expiring tokens. Expired submissions fail explicitly, even after
  receipt deletion; pending work survives expiry and is still recovered. A durable
  monotonic cleanup watermark protects against clock rollback. Legacy unsigned
  receipts retain their old replay contract instead of being expired retroactively.
- **Repeated identical JSON no longer creates lake snapshots.** A durable
  [publication plan](../../internal/lakerecords/publication.go) separates logical receipt
  revisions from physical payload revisions. It compares actual bytes/deletion
  state, not just a hash. Mixed changed/unchanged batches verify every member;
  whitespace changes and recreation write, while repeated deletion can be a no-op.
- Fault tests interrupt whole-batch verification after planning/publication. No
  partial completion is returned. A reconstructed worker completes the saved plan
  without a new snapshot, and does not mislabel a committed change as a no-op.
  Existing SIGKILL, late-worker/catalog-conflict and concurrent admission tests
  continue to pass.
- **16 top-level integration tests pass twice unchanged with Go race instrumentation**:
  12 admission/retention/no-op cases and four batch/record regressions. Exact-byte
  no-op lifecycle: **3.28 / 3.32 s**; all-no-op + mixed recovery fault cases:
  **4.24 / 4.27 s**. These are whole-test durations, not per-write latency targets.
  Package race/vet and root compile-only checks pass.
- After restarting the isolated PostgreSQL/catalog, a new worker drains the
  **pre-change 14 MiB pending fixture (5.27 s)**. Retained pre-token historical
  receipts still replay, and a new no-op against migrated heads creates no lake
  snapshot (**0.48 s**). [Evidence](../../tests/lakecontract/retention-2026-10-09.json)
  records both full runs, fault assertions and retained-data checks.

The [retry/policy contract](../../ROADMAP.md#p1-implementation-checkpoint--conditional-record-adapter)
documents how future API callers receive and reuse tokens. Default capacities remain
qualification defaults: choose receipt capacity from operation rate × retry window
plus headroom, not total lifetime ingestion. No-op writes still consume admission
and verification work. Legacy receipts, record heads/tombstones, Iceberg history,
PostgreSQL physical bloat and whole-deployment budgets need their own lifecycle
qualification. No new service, public API cutover or model call was introduced.

### Earlier P1/P2 checkpoint — durable admission and automatic recovery

- [Admission](../../internal/lakerecords/admission.go) assigns ordered revisions and
  persists pending operations before publication. Submit returns a pending receipt,
  not a completed write. Historical operation IDs return their original receipts
  after replacements/deletions; changed content under the same ID conflicts.
- [Recovery loop](../../internal/lakerecords/recovery.go) finds work automatically, freezes
  bounded batch membership durably, and uses the tested batch writer. Completion
  atomically marks receipts and clears their pending raw payloads after verification.
  PostgreSQL is not a permanent raw-corpus copy. Its physical space/WAL/vacuum cost
  is distinct from this verified logical payload removal.
- A **real worker subprocess was killed after a successful catalog commit**.
  A fresh automatic worker completed its receipt without another Iceberg snapshot.
  A paused old worker was also released after a replacement worker published a
  successor: the catalog rejected the late commit and the newer bytes remained.
  Admission continued while the old lake request was stalled; no PostgreSQL lock
  spans lake I/O. These tests cover this immutable-batch path, not arbitrary writers.
- Tests cover 16 concurrent identical admissions sharing one receipt, eight
  concurrent successors receiving unique revisions, 35 ordered operations becoming
  four lake snapshots, and full reclamation of those completed pending raw values.
  Corrupt pending evidence fails closed without starving a healthy collection.
- Seven admission/recovery cases and four batch/record regressions pass twice
  unchanged with Go race instrumentation. After restarting only the isolated
  PostgreSQL/catalog services, a fresh worker publishes **14 retained 1 MiB records**
  and clears pending raw values (**4.95 s**). Host package race/vet and root
  compile-only checks pass; no full legacy suite or provider calls were run.
- The same PostgreSQL service now hosts a **separate `lake_control` test database**
  from Lakekeeper. No new service, provider call, public API cutover or migration of
  existing data was introduced. The loop runs in the qualification runner/worker
  process; it is not wired into the legacy application startup yet.

The hard lifetime guard and changed-operation duplicate writes observed at this
checkpoint are superseded by the latest step above. Recovery still requires
exclusive admission ownership; arbitrary external-table import and consistent
control/catalog backup/restore remain open.

[Admission evidence](../../tests/lakecontract/admission-2026-10-09.json) records fault,
concurrency, capacity, restart and regression checks. P2 maintenance is not complete.

### P1 checkpoint — bounded atomic batch writes

- [Batch adapter](../../internal/lakerecords/batch.go) now applies up to **128 distinct
  records / 8 MiB input** in one tenant/collection, with a **32 MiB serialized
  staging cap**. The existing 1 MiB individual raw-record cap remains. All
  preconditions are checked before one parameterized staging insert and one
  set-based MERGE. Single-record Apply uses this same implementation.
- A batch is acknowledged only after one independent query verifies every result
  against the same committed state. Stale preconditions reject the entire batch;
  unresolved verification returns no partial success. Current-head retries make
  no new commit, including after a lost successful response or verification outage.
- Actual catalog/file evidence: **64 inserts → one commit, one snapshot, one data
  file**. A mixed **71-change + one-replay** batch publishes once, with two data
  files and two engine-generated history snapshots. The original one-history-
  snapshot assertion failed; a request-counted test established one atomic REST
  commit. Intermediate history snapshots must not be selected as application read
  cuts. Preserve this distinction in query integration and retention work.
- A forced race pauses two batches after their MERGEs, before catalog publication.
  Independent reads see the complete previous state. Exactly one batch commits;
  the other receives HTTP 409, and its exclusive new record remains absent.
- The **128-record / >4 MiB** case retains every exact raw payload with one snapshot
  and one data file. This proves bounded batch behavior, not a throughput SLA.
  The unchanged race-instrumented repeats pass: batch lifecycle **2.65 / 2.82 s**,
  maximum-size case **1.43 / 1.47 s**, forced conflict **1.31 / 1.30 s**. Existing
  engine/record regressions also pass twice. Host package race/vet and root
  compile-only checks pass; no full legacy application suite was rerun.
  Full results and the initial failed assertions are retained in the
  [batch evidence report](../../tests/lakecontract/batch-2026-10-09.json).

The writer is no longer limited to one record per commit. Admission, automatic
batch recovery and unchanged-content suppression have since been added above.
The raw-query baseline has since been added above; Iceberg maintenance and
metadata/model integration are still open; selected scalar
query projections are covered above.

### Earlier P1 checkpoint — initial conditional record adapter

- [Implemented adapter](../../internal/lakerecords/store.go) stores exact JSON bytes,
  revision, operation ID, content digest, deletion evidence and bounded structural
  profile in the same Iceberg row. Caller identity is tenant/collection/record;
  physical table aliases are opaque and values are parameterized.
- Replacement, deletion/recreation, current-operation retries, stale retry
  rejection and tenant separation pass through the adapter on actual bucket data.
  Incomplete profiling preserves the raw record and marks the profile incomplete.
  Typed query projections are not built yet; `projection_complete` remains false.
- Acknowledgment requires independent read verification. The adapter automatically
  resolves an injected lost successful commit response using the committed row.
  Unresolved outcomes return an explicit error, not a blind retry or false success.
- Concurrent same-ID creation yields one success and one current row. Separate
  deterministic engine tests stage two inserts from the same snapshot on both
  empty and populated tables; the second commit is rejected with HTTP 409.
  This qualifies this pinned conditional path, not arbitrary SQL uniqueness or
  application ownership takeover.
- [Integration tests](../../tests/lakecontract/records_test.go) pass twice unchanged
  with Go race instrumentation: adapter **4.32 / 4.39 s**, forced insert conflict
  **0.62 / 0.65 s**. The P0 lifecycle regression also passes **2.11 / 2.22 s**.
  A fresh container recovers the adapter record after catalog/PostgreSQL restart
  (**0.21 s**). These are correctness tests, not per-record latency benchmarks.
- Package race tests and vet pass; root `go test ./... -run '^$'` compiles all root
  packages without running their suites. Go race instrumentation does not cover
  native DuckDB internals. [Evidence](../../tests/lakecontract/adapter-2026-10-09.json)
  records artifacts, scope and retained warehouses.

**Boundary:** this adapter recognizes current-head retries, not historical operation
receipts. Expected revisions are an internal contract, not a new public caller
requirement. The new admission layer above adds historical receipt checks and
automatic recovery; the low-level adapter itself still recognizes only current
heads. Unchanged-content suppression now lives in admission/publication, while
bounded tombstone/history cleanup remains work. No public API cutover or query/LLM
integration is claimed.

### P0 checkpoint — actual catalog-backed engine tests

- [ROADMAP](../../ROADMAP.md#p0-decisions--2026-10-09) now specifies Iceberg v2, binary
  original JSON, stable physical field aliases, same-row projections, correlated
  arrays, mutation/visibility semantics, snapshot vectors and retention constraints.
- [Isolated Compose](../../tests/lakecontract/compose.yaml) uses DuckDB **1.5.5**, Lakekeeper
  **0.14.0**, PostgreSQL **16.12** and MinIO. Container digests and Linux ARM64
  extension SHA-256s are pinned/enforced. No Spark, Trino or model service is added.
- [Engine test](../../tests/lakecontract/catalog_test.go) passes twice unchanged:
  **2.24 s / 2.03 s** for the expanded test, not a load benchmark. It verifies exact
  raw bytes, actual binary Parquet field IDs/Zstandard compression, v2 positional
  deletes, INSERT/UPDATE/DELETE/MERGE/recreation, correlated arrays, pinned old
  snapshots and fresh independent readers.
- While two updates are staged, an independent reader still reads committed data.
  The winner commits; the stale writer receives **409 CatalogCommitConflicts**.
  This is a snapshot-conflict check, not yet application ownership fencing or
  prevention of concurrent duplicate-key inserts.
- A test proxy drops one successful commit response. The caller receives an
  unknown-outcome error; a fresh reader finds exactly one expected revision and
  its original bytes. `REMOVE_FILES_ON_DELETE false` preserves potentially
  committed files. Automatic reconciliation/cleanup is **not implemented** by
  this check; both remain explicit application/maintenance work.
- After restarting only the isolated catalog and PostgreSQL, a new reader
  container reads the retained row (**0.20 s**). Bucket/catalog volumes and failed
  setup attempts are preserved; existing deployments and public API are unchanged.
- [Evidence and fingerprints](../../tests/lakecontract/preflight-2026-10-09.json) retain
  setup failures as well as passes. Default package race tests and vet pass;
  Docker integration passes are not race-instrumented. Full app suites were not
  rerun because application code/dependencies were unchanged.
- Still open: generic mutation API, durable identity/retry ordering and takeover;
  concurrent schema evolution; bucket partition/pruning qualification; maintenance;
  sustained mixed workload, broader joins/aggregates, model pipeline and Aurora.

**Next execution:** implement and qualify bounded maintenance/publication handoff in
[ROADMAP](../../ROADMAP.md), preserving exact records, held cuts and concurrent-write
safety. The combined changed-write comparison is complete; do not repeat it or the
broad workload unchanged. Keep old
files and protect active cuts before expiry. Do not switch the public API or
restart Doris tuning.

## North star

The user's statement of this intention is [northstar.md](../../northstar.md). Device,
user, and software collections there are motivating examples. The
[briefing](../../ConstructDB.md) explains the resulting design. The interpretation
below is what this scorecard holds the implementation to.

Users supply tenant/collection/record identity and arbitrary JSON, not a schema.
They can replace/delete records and retrieve the original JSON. The system learns
structure, formats and statistical evidence; discovers possible relationships;
accepts scoped human context and explicit mappings; and translates natural-language
questions into validated database queries returning usable data. It must support
complex arrays, joins and aggregates without embedding the corpus. As populated
bytes, collections and schema diversity grow, adding capacity must preserve both
answer correctness and the ability to answer supported questions.

The domains are generic. Device/software/user data are useful fixtures, not a
special-purpose data model. Go, local Compose and self-hosting remain first-class.
Durable bulk data in bucket storage is mandatory. Storage economics still need
measurement; this does not permit choosing a local-disk-only or private-format
backend as the product's data foundation.

## Overall assessment

**The bucket-backed engine primitives now pass; the central metadata-to-query idea
has separate evidence in the retained Doris experiment. They are not yet one
integrated product.** Capacity, broader query
semantics, portability and API integration are unfinished. The table below inventories
reusable implementation evidence, not completed milestones on the corrected path.
There is no useful single completion percentage.

| Objective | Retained implementation evidence | Remaining gap on intended path |
| --- | --- | --- |
| JSON identity, exact raw retrieval, replacement/delete | Implemented and tested, including revision/conflict/recovery controls | Public API integration; sustained lifecycle/storage-cost qualification |
| Automatic structural schema | Paths, types, array ancestry, UUID/date-like formats, bounded field navigation | Complete current statistical catalog, safe retirement of stale schema, sampling/coverage policy |
| Cardinality and relationship evidence | Incremental bounded sketches/indexes, overlap and observed uniqueness, stale-evidence rejection | Population-estimate accuracy/coverage under skew and churn; not exact global cardinality |
| Automatic relationship discovery | Autonomous refresh within enrolled collection pairs; field pairs inferred; low-information values filtered | Discover collection-pair scopes; demonstrate recall beyond bounded candidate limits |
| Human context and explicit joins | Collection/field notes, trusted mapping approval, compiler support for 1–4 typed equality components | General subset/global scopes on this path, declaration API, natural-language authoring, typed transforms/CPE |
| Natural language → actual data | Real model → bounded catalog → validated plan → native result works | Broader independent questions and domains; production delivery |
| Complex queries | Typed AND filters, one same-element array per side, one/two collections, compound equality, distinct-parent count, integer sum, raw output | Group-by, multi-hop, decimal arithmetic, richer array traversal, transformed keys |
| Correctness under changes | Exactness, type/coverage guards, ambiguity/refusal, approval revocation, concurrent writes and recovery tested | Broader unsupported/supported boundary coverage; no blanket guarantee from a finite suite |
| Concurrent capacity | Reads, writes and automatic metadata refresh run together | Large-payload latency gate fails repeatability; fresh-ingest/skew/aged-state scaling still open |
| Horizontal growth | Added fourth storage node, automatic redistribution, unchanged records, useful scans | Controlled throughput comparison; query/control-plane growth and failure behavior |
| Storage economics and deployment | Self-hosted local volumes; raw plus queryable native representation | Object-backed topology, amplification, deletion/reclamation, backup/restore and cost model |
| Workload-driven optimization | Reference implementation in earlier backend, not current-candidate integration | Bounded demand telemetry and automatic promotion/retirement on selected backend |
| Optional exploration agents | Design only | Budgeted evidence-backed description/mapping proposals; not a prerequisite for deterministic querying |

Unknown, incomplete or unsupported plans must not produce plausible-looking partial
answers. However, refusing a supported question is also a failure of availability,
not a success to hide in the accuracy score.

## Strongest retained evidence and paused capacity failure

These results describe the Doris implementation. They do not change P0 into a
requirement to fix Doris before proceeding with bucket-backed storage.

- **Real model:** 30 supported answer attempts correct, six expected refusals,
  zero observed wrong accepted answers/missed supported answers in the final suite.
  These are repeated attempts over 12 cases, not 36 distinct questions. They ran
  during 920 replacements with 1,004 populated collections and source populations
  growing 256 → 4,096. Maximum selected metadata was 2,566 bytes, excluding prompt/
  response-schema overhead. Per-attempt input tokens stayed about 5,000, not 16×
  larger. [Evidence](../../docs/archive/NATIVE_SCALEOUT_QUALIFICATION.md#accuracy-and-collection-growth-gate)
- **Storage growth:** a fourth BE received existing replicas and performed actual
  scans; a five-minute workload passed 9,600 scripted exact queries / 1,200 writes.
  Cold/warm differences prevent claiming proportional node-count speedup.
  [Evidence](../../docs/archive/NATIVE_SCALEOUT_QUALIFICATION.md#node-addition-evidence)
- **Latest capacity blocker:** 256 KiB replacements at 32 records/s plus eight
  scripted exact queries/s, four writers and four discovery workers. Two identical
  three-minute trials at three control CPUs / 2 GiB and four two-CPU BEs completed
  all 11,520 raw checks / 2,880 exact queries. One passed; the repeat failed the
  unchanged tail gates. Query p95 was 587 vs 4,725 ms; batch p95 693 vs 3,496 ms.
  CPU throttling was zero in the control container. Storage/maintenance contention
  is a hypothesis, not an established cause. No newer passing pair supersedes it.
  [Both reports and analysis](../../docs/archive/NATIVE_SCALEOUT_QUALIFICATION.md#large-payload-admission-fix-2026-10-09)

Those latest load trials use scripted proposals, not additional live-model
accuracy evidence. They replace 32 existing keys with larger changing payloads;
they do not test broad fresh ingestion, arbitrary schema width, or large arrays.

## What is not integrated

The public `/v1` application still uses the earlier backend. The Doris implementation
and its worker have been removed; `tests/nativejson` is evidence/data only.
Old API success, old workload-learning success and historical native-query results
cannot be combined into a claim that one product exposes them all. The earlier
MinIO integration does not establish the corrected product's storage economics.
Aurora is a planned deployment profile under the common
contract, not an implemented or qualified adapter. Nor is an unchanged old DuckDB
application evidence of a completed Iceberg migration.

## Historical cleanup checkpoint — superseded by explicit backend retirement above

The 164 previous root documents are preserved under `docs/archive`, including the
old README. Their historical “current/next” wording is explicitly non-authoritative.
Three unused wrappers were removed after call-site and static analysis: native
`publishVerified`, and distributed-probe `cohortReader` / `cohortApply`. The live
schema-pressure helper was moved under its existing `livemodel` build tag rather
than deleted: it still has a caller. Working old backends, oracles, fixtures and
measurement reports are retained pending [retirement gates](../../ROADMAP.md#code-retirement).

Cleanup verification:

- Root and native module `go test -race ./...`: pass. The native suite completes
  in 22.696 s; the root records package takes 123.154 s. Opt-in container/model
  integration suites are not enabled by these default runs.
- Root compile check with `authority_reference,livemodel`: passes with no tests
  executed and no provider calls. The live helper remains available to its caller.
- Existing Staticcheck U1000: root default and tagged builds, and native module
  pass. This checks unused private declarations, not every exported feature.
- `go vet ./...`: root and native modules pass.
- Retained file-plane module: compile-only check passes using its already-cached
  Go 1.26.8 toolchain. The installed Go-1.24-built Staticcheck cannot analyze this
  module; no claim of a complete dead-code audit is made for it. No Go files in
  that module were removed or changed.
- All local Markdown file destinations resolve using `scripts/check-doc-links.mjs`;
  heading anchors and external URLs are not checked. The relocation repaired 997
  relative links. All 164 original documents remain recoverable in the archive.

No model calls, service starts/stops, database migrations, data/volume deletions,
credential edits or backend cutover were performed in this cleanup. This work
improves navigability and removes verified unused wrappers; it does not change
the capacity or accuracy status above.


## Former README increment reports

Removed from the orientation page during the same cleanup. These are historical
reports with superseded next steps, not current status.

**Latest: experimental model-directed collection discovery.**
`POST /v2/questions` now accepts `discover: true` instead of an explicit scope.
The configured provider searches bounded catalog pages, inspects scoped notes and
approved relationships, and selects collections for the existing exact-query planner.
Verified approved neighbors are looked up without a model call per neighbor.
Responses include the search trace, selected scope and `executed_queries`.
Limits: six discovery decisions plus one final planning call, one 30-second deadline,
bounded metadata and no automatic retries. Explicit scopes keep the one-call path.
Published-catalog discovery is **not exhaustive tenant inventory**; its coverage is
reported, and requests requiring unpublished/all-collection coverage must clarify.
Live testing exposes scope-selection/refusal and latency failures; see
[status](../../STATUS.md). Stabilizing discovery is next, followed by wide-schema field
paging and broader qualification. Explicit-scope execution is unchanged.

**Preceding: bounded collection discovery.**
`POST /v2/collections/search` accepts a page `limit`, optional collection-name `text`
and inferred-path `field_text`. It returns published collection IDs and generations,
plus `next_collection` for continuation as `after_collection`. No raw scan or model
call. Coverage is explicitly published schemas only, with freshness unchecked;
use schema readiness and field lookup before execution. The question workflow now
uses this primitive through the opt-in discovery mode above. Result
pagination is separately required in the [roadmap](../../ROADMAP.md#p3s3--real-natural-language-questions-return-usable-data), not implemented by these metadata pages.

**Preceding: inspectable, editable executed queries.**
Successful `/v2/questions` and `/v2/collections/{collection}/queries/execute`
responses now include `executed_queries`. Each item is the full validated logical
request: plan, limits, generation/revision bindings and visibility receipts.
For a question answer, it appears at the top level alongside `plan` and `result`.
POST an item back to `/v2/collections/{item.plan.collection}/queries/execute`
(URL-encode the collection path segment) to rerun or edit it without another model
call. Use a precision-preserving JSON client for large integer literals.
These are backend-neutral requests, not physical SQL. Authentication and current
version checks still apply; changed data or approvals can reject an old request.
See the [API contract](../../api/collections-v2.yaml) for replay semantics.

**Preceding: planner literal typing and grouping guidance.**
The shared model instructions now use inferred types to interpret unquoted
natural-language literals without normalizing identifiers or versions. They expose
the executor's existing missing/null grouping behavior and distinguish sentence
punctuation from explicitly quoted value punctuation. No validator, storage or
model-default change. Added exact-result safety probes and retained the failed
intermediate trial; see the [current qualification results](../../STATUS.md).

**Preceding: metadata-generated compound relationship hypotheses.**
Given a baseline relationship, the system now nominates additional fields from
private inferred sketches, including low-cardinality scope fields. It can then
check the generated tuples with exact validation. No field-name conventions,
model call or new service. Search is bounded and explicitly non-exhaustive;
on-request generation does not yet imply autonomous background exploration.
See [status](../../STATUS.md) and the [API contract](../../api/collections-v2.yaml).

**Preceding: exact comparison of compound relationship hypotheses.**
The read-only refinement endpoint compares a baseline key with up to eight supplied
extensions (up to four components). It measures actual tuples and rejects apparent
gains caused by missing components or lost matches. Two-/three-field raw/projected
bucket tests pass twice, including approved query execution. Metadata-based
candidate generation now follows above; background exploration remains planned.

**Preceding: multi-join chains/branches, OR filters and exact grouped aggregates.**
The versioned query plan now supports multiple approved relationships while
preserving same-element array semantics and distinct output parents. Four-collection
raw/projected bucket tests pass twice. The expanded model suite catches omitted
filters that the original simpler suite missed; see the [current scorecard](../../STATUS.md)
and [complex-query evidence](../../tests/lakecontract/join-tree-2026-10-12.json).
GPT-5.4 medium passes the expanded **20-case suite twice**; GPT-4.1 does not qualify
for the harder filter cases. Final model-call latency was 2.3–22.4 seconds.

**Preceding: natural-language questions execute against the inferred lake catalog.**
`POST /v2/questions` uses a replaceable model provider, bounded inferred fields,
scoped notes and approved relationships, then returns exact records/aggregates.
The initial v1 three-domain suite passed **12/12 twice** with GPT-4.1; the configured
mini model still fails semantic/refusal cases. Defaults remain disabled and no model
choice was changed in `.env`. Scope discovery, held-out coverage and local-model
qualification remain active S3 work. See [evidence](../../tests/lakecontract/questions-2026-10-12.json).

**Preceding: automatic relationships support multiple keys per record.**
Fields such as `Device.Users[].id` and primitive `Users[]` arrays now use exact
parent/key-membership evidence. Every non-null source association must resolve;
matching one user cannot hide another missing user. Within host identity scopes,
these joins execute automatically, preserve parent counts and refresh after writes.
Scope grants include array ancestry; scalar grants do not silently cover arrays.
See [automatic-array acceptance](../../tests/lakecontract/automatic-array-2026-10-12.json).

**Preceding: approved relationships support correlated array-valued keys.**
Explicit `element_tuple_v1` mappings join scalar, root-array and nested-array fields.
Keys and filters share the same element ancestry; duplicate matches do not multiply
parent records or aggregates. Scalar mappings remain unchanged. The next delivery
is provider/model-agnostic natural-language planning over these contracts.
See [array acceptance](../../tests/lakecontract/array-relationships-2026-10-12.json).

**Preceding: relationship validation now shares concurrent work and refreshes in the background.**
Successful host-scoped queries register bounded, expiring interest. An automatic
worker refreshes exact evidence after data changes, without scanning all collection
pairs. Concurrent same-source checks share a scan within the serving instance.
Changed sources still require fresh evidence; cached statistics never grant authority.
See [acceptance](../../tests/lakecontract/validation-work-2026-10-12.json) and
[bounds and remaining work](../../ROADMAP.md#p3s2--relationships-and-caller-provided-meaning-active).

**Preceding: ordinary inferred joins can execute automatically within host identity scopes.**
The new automatic-query endpoint combines exact validation with a host-owned grant
for comparable ID fields. It returns raw records/aggregates without per-pair approval,
while explicit mappings take precedence. Validation is cached against both data
versions and resolved keys; writes force fresh checks. Defaults remain deny.
See [configuration and remaining work](../../ROADMAP.md#p3s2--relationships-and-caller-provided-meaning-active).

**Preceding: proposed relationships can be checked against exact current data.**
The validation API measures directional coverage, distinct/duplicate keys and join
fanout on protected source snapshots, including compound and constructed keys.
It groups keys before counting matches; no raw key values leave the engine.
Raw/projected bucket tests pass. Structural qualification is implemented; automatic
execution authorization and validation caching/scheduling remain next S2 work.
See [acceptance](../../tests/lakecontract/relationship-validation-2026-10-12.json).

**Preceding: automatic relationship proposals have explainable weights.**
Discovery ranks by directional containment, observed distinct support and sampling
status—not raw match count or repeated occurrences. Weights and their components
are exposed through the API. User-approved mappings remain a separate source of
intent; guesses cannot outscore their way into execution. Real HTTP/MinIO tests
cover ordering, repetition, isolation and mutation/restart. See
[acceptance](../../tests/lakecontract/relationship-weight-2026-10-12.json).

**Preceding: approved joins support constructed identifiers and paged navigation.**
The versioned `join_segments_v1` operator joins inferred string fields into an
exact key, with explicit collision/null/size semantics. Software-shaped and non-IT
bucket tests pass on raw and projected execution. The planner can now page declared
relationships by either endpoint collection and state. See
[acceptance](../../tests/lakecontract/constructed-2026-10-12.json). Statistical proposals
still require host approval; candidate validation and array-key semantics remain
S2 work before provider/model-agnostic natural-language planning.

**Preceding: scoped descriptions and approved relationships drive exact queries.**
Tenant/subset/collection/field notes now have revisioned CRUD. Separately approved
scalar and compound field mappings connect the inferred catalog to raw-record,
count, sum and grouped queries. Current schema/data cuts and mapping revisions are
checked; edits, drift and revocation refuse rather than returning misleading data.
No new service or provider dependency. See [acceptance](../../tests/lakecontract/meaning-2026-10-12.json)
and the [endpoint contract](../../api/collections-v2.yaml). Constructed keys now follow
above; automatic candidate validation remains S2 work.

**Preceding: inferred fields can discover cross-collection relationship proposals.**
Automatic schema publication indexes private value sketches in the existing control
database. A field can find overlapping fields in other collections without supplied
mappings or a raw-corpus scan. Proposals include directional overlap, generations,
cardinality and array scope; they expose no hashes/values and cannot authorize joins.
See [discovery evidence](../../tests/lakecontract/relationship-discovery-2026-10-12.json).
Scoped descriptions and approved scalar/compound joins now follow above.
The later natural-language layer must be provider/model agnostic,
with local/hosted adapters behind the same metadata, plan and validation contracts.

**Preceding: the v2 schema/query workflow runs as an opt-in local Compose service.**
Writes automatically publish and infer schemas; clients discover fields and execute
exact queries through the running HTTP endpoint. Three six-domain runs and read-only
post-restart checks pass, including array correlation, replacements, deletes and
raw fidelity. An accepted-but-unpublished write also recovers after container
replacement. See [serving evidence](../../tests/lakecontract/collection-serving-2026-10-12.json).
Relationship/context integration is active; natural-language planning follows.

**Preceding: the schema/query path passes an independent cross-domain acceptance matrix.**
Six synthetic IT and non-IT shapes are checked with a separate full-tree oracle.
The bucket/API gate passes twice through replacement, deletion, reinsertion,
late retries, type drift and restart: 18 primary generations, a second-tenant
collision, 48 exact query results and two concurrent read/write checks per run.
See [acceptance evidence](../../tests/lakecontract/schema-crossdomain-2026-10-12.json).
This acceptance suite remains the reference oracle for subsequent integrations.

**Preceding: schema fields have bounded, policy-gated value examples.**
Automatic inference retains up to three scalar examples per field (128 encoded
bytes each). A dedicated generation-bound endpoint reads indexed metadata, without
scanning records again. Ordinary field search stays value-free; caller/model
exposure requires an explicit host grant. Exact numeric spelling, restart,
replacement/delete and access revocation have acceptance tests. See the
[endpoint contract](../../api/collections-v2.yaml) and [status](../../STATUS.md).

**Preceding: inferred cardinality now explains its population and uncertainty.**
Field metadata includes inspected/eligible scalar counts, sampling state and
algorithm identity. It distinguishes unknown values from an empty/non-scalar
population; estimates are never exact answers or proven join keys. Versioned
evidence rebuilds automatically on upgrade without rewriting raw records.
See [cardinality acceptance](../../tests/lakecontract/schema-cardinality-2026-10-11.json).

**Preceding: schema refresh reuses native Iceberg file contributions across snapshots.**
The worker reads manifests and position-delete metadata to identify changed live
file contributions, then reads only those explicit Parquet inputs. Unchanged data
files keep their schema evidence; no record-ID inventory is needed on this path.
Cold-reader bucket tests measure unrelated data-file bytes separately from metadata
and delete-file traffic. See [native-unit evidence](../../tests/lakecontract/schema-units-2026-10-11.json).
Equality deletes and unqualified layouts retain the exact snapshot-reader fallback.
Immutable manifest entries and delete-target summaries now reuse a bounded durable
adapter cache across reader restarts. The same larger fixture reduces metadata
response bytes from about 57 KB to 12 KB, with exact schema/query results preserved.
See [metadata-cache evidence](../../tests/lakecontract/schema-metadata-2026-10-11.json).
Manifest-list enumeration, large populations and incremental catalog reduction
remain work; this does not change the schema → relationships → LLM delivery order.

**Preceding: both discovery and inference resume from durable pages.**
Discovery saves its ordered cursor and membership digests atomically, then reuses
the completed inventory throughout profiling of that same Iceberg snapshot.
Metadata-only commits retain schema authority when table UUID and snapshot ID
are unchanged. No raw data is duplicated into the catalog.
Lost replies/restarts preserve completed profiling work. Replacements and deletes
rebuild affected logical partitions, then merge current evidence without subtracting
sketches. Tests compare the result with a full rebuild and execute a bucket-backed
query. Unchanged indexed fields no longer get rewritten.
That compatibility adapter still traverses live ID/revision/digest columns for
each new data snapshot and uses 16 logical partitions. The native-file path above
replaces it for qualified layouts; keyset fallback pages do not prove physical pruning.
See [discovery evidence](../../tests/lakecontract/schema-inventory-2026-10-11.json)
and [preceding profiling evidence](../../tests/lakecontract/schema-incremental-2026-10-11.json).

**Preceding: schema navigation and query validation use indexed field reads.**
Readiness reads a compact header, field search fetches bounded pages, and query
validation fetches only referenced field IDs. PostgreSQL publishes the header and
fields atomically; concurrent readers cannot mix generations. No new service was
added; substring indexing uses PostgreSQL's `pg_trgm` extension. Checkpointed
partition inference followed above; inventory/I/O scaling remains open.
See [indexed catalog evidence](../../tests/lakecontract/schema-index-2026-10-11.json).

**Preceding: inferred numeric schemas drive exact HTTP queries.**
Integer filters preserve values above JavaScript's safe-integer range; grouped
sums return exact decimal strings even beyond int64. Numeric array filters retain
same-element scope. Schemas report decimal/exponent/out-of-range spellings without
silently casting them. Replacement/delete re-infers these capabilities automatically.
See [numeric tests and limits](../../tests/lakecontract/schema-numbers-2026-10-11.json).
Indexed navigation now exists above; incremental inference remains next. This does not yet
connect relationships or natural-language planning.

**Preceding: the opt-in HTTP collection workflow uses inferred schemas.**
The new `/v2/collections/...` handler covers write/replace/delete, publication
receipts, exact raw reads, schema readiness, paged field search and validated
queries. Automatic workers publish and infer; clients do not trigger profiling.
Real HTTP/MinIO tests exercise the workflow through replacement, deletion and
restart. The handler requires host-provided tenant authentication and is **not yet
mounted in the default application**; legacy v1 behavior is unchanged.
See the [endpoint contract](../../api/collections-v2.yaml),
[HTTP evidence](../../tests/lakecontract/collection-api-2026-10-10.json) and [status](../../STATUS.md).

**Preceding: automatically inferred schemas now drive bucket-backed queries.**
The new storage-independent schema service persists source-bound collection
generations and resolves query field IDs without a hand-filled catalog. Real
MinIO/Iceberg tests pass for exact raw results, correlated/nested arrays,
replacement/delete/restart, and refusal of stale or incomplete schemas. This is
the first integrated Go slice; public API wiring, indexed/incremental catalog
maintenance, broader numeric capabilities, relationships and LLM planning remain on the
active [P3.S1 roadmap](../../ROADMAP.md#p3s1--automatically-maintained-schema-and-first-query-slice-active).
See [status and current limitations](../../STATUS.md) and
[schema evidence](../../tests/lakecontract/schema-catalog-2026-10-10.json).
The HTTP handler is now implemented as described above; the earlier library-only
boundary in that evidence remains a historical checkpoint.

**Preceding: cleanup pages manifests without serializing the full retained-file set.**
A generated 9,001-reference metadata fixture crosses the previous snapshot-entry
and accumulated-proof boundaries: 5.02 MB of candidate path strings, checkpoints
under 2 KB, and an exact one-file result after retained references are subtracted.
Transient indexes use existing PostgreSQL, not a new service or raw-data replica.
Restart/reply-loss recovery and real held/current-data checks remain required.
Final-candidate batching, identity-binding progress, oversized manifests and
balanced storage reclamation remain open. See the current [status](../../STATUS.md)
and [manifest evidence](../../tests/lakecontract/cleanup-manifest-pages-2026-10-10.json).

**Preceding: cleanup resumes at the first unfinished file.**
Version-fenced reclamation now checkpoints each verified deletion. Lost replies,
restarts and failures later in the list do not replay completed files; stale
completion cannot advance a newer job. Five fault cases pass, as do three repeated
write/compact/expire/reclaim generations with one original snapshot held throughout.
The test keeps one control slot and exact reads, but retained payload and metadata
files still grow: incremental reachability and steady-state reclamation remain
the next gate. No history limits, bucket settings or deployment defaults changed.
See [progress and history evidence](../../tests/lakecontract/cleanup-progress-2026-10-10.json)
and the preceding [storage-fence evidence](../../tests/lakecontract/cleanup-objects-2026-10-10.json).

**Preceding: durable snapshot-expiration jobs recover automatically.**
The metadata-only expiration path now saves its exact selection, commits only
those snapshot removals and recovers lost replies without reselecting data.
Two fault runs pass: delayed workers retain protection, held/current reads remain
exact, and publication resumes after verified completion. That metadata-only
checkpoint leaves every object intact; the newer opt-in path adds version fencing.
See [expiration evidence](../../tests/lakecontract/cleanup-job-2026-10-10.json).

**Preceding: Doris removed; cleanup candidate safety passes.**
All 185 Doris source/deployment/module files are gone, including 173 Go files.
Six preserved device/user and commerce query oracles pass on Iceberg/DuckDB,
including compound joins, same-element arrays, exact raw retrieval and aggregates.
The new metadata-only cleanup dry-run excludes files needed by retained snapshots
and held reads, refuses changed catalog state, and prevents reservation release
while inspection is running. This checkpoint and the subsequent metadata-only
expiration checkpoint both left payload files intact.
See [cleanup and retirement evidence](../../tests/lakecontract/cleanup-selection-2026-10-10.json).

**Preceding: crashed-writer and compactor recovery passes.**
Guarded publication/maintenance workers now bind attempts to their process lifetime.
Recovery keeps a surviving compactor protected after its parent dies, even when a
replacement completes the job. It releases attempts only after the original local
kernel guard proves all holders exited. Killed writers recover exact records and
receipts without republishing data; supervisor loss and lost cleanup replies pass.
See [mutator-runtime evidence](../../tests/lakecontract/mutation-runtime-2026-10-10.json).
No new service or physical file deletion is enabled.
The unchanged mixed regression passes 600 writes, 120 exact queries and 12
maintenance jobs: write p95 **1.65s**, query p95 **266ms**, zero publisher errors.

**Preceding: pending-write and retry retention protections pass.**
Each publication/maintenance attempt registers before lake I/O and retires only
after its own work finishes. Retention can pause new publication for one collection
without blocking its bounded admission queue or other collections. It refuses
unfinished recovery and delayed attempts, even after another attempt completed the
batch. Lost replies, valid retries and held raw reads pass twice. No physical
deletion, timer eviction or new mandatory service is enabled.
The post-change compatibility workload passes 600 writes / 120 exact queries /
12 maintenance jobs, with write p95 **1.60s**, query p95 **283ms**, and zero
publisher errors. Final gate-consistency tests also pass.

The preceding ownership-enabled 60-second pair each completes **600 writes,
120 exact-result queries and 12 maintenance jobs**. Query p95 is **250–294ms**;
write p95 **1.56–1.63s**, passing the unchanged 5s/2s limits. Held snapshots remain
exact, queues and reader registrations finish empty, and neither run has publisher
errors. See [STATUS](../../STATUS.md) and
[reader-recovery evidence](../../tests/lakecontract/query-owner-recovery-2026-10-10.json).
One post-guard compatibility run also passes those counts: query p95 **253ms**,
write p95 **1.73s**, with one automatically recovered publisher error.

See [mutation-protection evidence](../../tests/lakecontract/mutation-protection-2026-10-10.json).
Physical reclamation is opt-in and version-fenced, not enabled for the legacy API.
Next qualify incremental automatic aged-state maintenance and the broader
multi-collection workload. Whole-host loss/restore and remote-engine cancellation
remain separate safety boundaries; local guard files contain no corpus data.
Public API and metadata/LLM integration, default layout adoption and actual Aurora
conformance remain open. Reuse, read protection and scoped maintenance remain opt-in.
