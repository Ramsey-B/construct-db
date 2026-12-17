> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Observed field choices, not generated JSON paths

Follow-up to [field binding](NATIVE_FIELD_BINDINGS.md). Native qualification
adapter and shared model transport; no new service or production API cutover.
Hosted models are compared through explicit environment settings, not a changed
application default.

## Distributed growth replay (2026-10-09)

The [approved distributed replay](NATIVE_SCALEOUT_QUALIFICATION.md#accuracy-and-collection-growth-gate)
now exercises `live_expandable_v1` on four BEs, with 1,004 populated collections
and 1,010 partitions. The unchanged frozen suite passes once at 256 source rows
and twice at 4,096: 30/30 supported answer attempts, six expected refusals, zero
wrong accepted/missed answers during 920 replacements. All supported answers are
first-attempt exact. Model snapshot, prompt/suite hashes and per-node budgets stay
fixed; maximum metadata input remains 2,566 bytes at both population sizes.
These are repetitions of 12 questions, not 36 different questions. Reports retain
every attempt and token count. The original 552-second growth-write phase and
93-second metadata catch-up led to a
[control-path/capacity correction](NATIVE_SCALEOUT_QUALIFICATION.md#write-path-profiling-follow-up-2026-10-09):
the same growth now takes 173 s writing and 77 s catch-up with bounded parallel
control transactions and two control CPUs. That local-only profiling work does
not add to the live-model answer counts above.

## Native execution replay after the binding repair (2026-10-08)

The [first full replay](../../tests/nativejson/testdata/measurements/native-capacity-prefilter-live-holdout.json)
passes all **10 supported questions and two expected refusals**, with zero wrong
accepted answers or missed supported answers. It uses the existing frozen
`relationship-navigation-holdout-v1` questions, `gpt-5.4-mini` with medium reasoning,
4,096 output tokens and the existing one-extra-call recovery policy. All supported
answers succeed without recovery; only the two unsupported decisions are
reconfirmed. The [unchanged repeat](../../tests/nativejson/testdata/measurements/native-capacity-prefilter-live-holdout-repeat.json)
also passes 10/10 supported answers and 2/2 expected refusals, with zero wrong
accepted answers. In total: **20 supported attempts and four negative decisions**,
not 24 distinct questions, across 96 actual model calls. Both reports verify the
same actual model snapshot, `gpt-5.4-mini-2026-03-17`.

Unlike the compiler-only checks below, this runs collection discovery, field
selection, approved relationship retrieval, two intent interpretations, native
query execution and exact data comparison. Each source collection contains 4,096
records and each target 16. The first run includes 314 real replacements and the
repeat 215, while automatic metadata refresh runs. Counts, sums, distinct parent joins, same-element
array filters, empty results and original raw records are checked independently.
Each run makes 48 actual model calls; maximum metadata input is 2,566 bytes, excluding
instructions and response schemas. Raw records are not sent to the model.

Replay now restores the verified native layout for every opened authority before
using it. Previously it reopened the saved table without binding the layout,
which could silently use legacy query compilation and omit coverage tokens from
replacement writes. Reports now include `native_layout`, `indexed_coverage` and
each answer's `query_strategy`. The current run verifies `bounded_v1` with indexed
coverage and exercises columnar semi-joins, columnar raw return, array filters and
array raw return. Earlier replay accuracy results remain historical results, but
are not evidence of this optimized physical path. No prompt/model changes were
made for this replay. Structured shape alone is not the correctness oracle;
see [OpenAI's structured-output caveat](https://developers.openai.com/api/docs/guides/structured-outputs#handling-mistakes).

## Explicit field/literal binding repair (2026-10-08)

The retained name/version swap is now rejected directly, not only because a
second model happened to disagree. `explicitIntentLiterals` recognizes a narrow
explicit equality clause against a unique observed leaf, constrains that field's
value/operator in the generated schema, and independently validates the returned
operand. It does not add filters or infer relationships. The compiler, literal
grounding, independent interpretations, tenant restrictions and result oracles
remain mandatory. No corpus embeddings, extra service or model upgrade is involved.

Bindings are conservative: one unquoted occurrence of a unique identifier-like
leaf, a recognized equality operator, and a complete atomic/quoted literal.
Duplicate leaves across paths/collections, repeated references, quoted field-like
text, unknown qualified names, incomplete quotes and unrecognized multiword
syntax do not acquire a binding. They retain the existing interpretation path.
This is an additional constraint, not a general natural-language parser or proof
that a question has been interpreted correctly. It cannot establish that all
requested filters were included.

The first actual-model test exposed **integer rounding despite an exact numeric
enum**: both interpretations returned `9007199254740992` for the requested
`9007199254740993`. Runtime validation rejected both; no rounded plan was accepted.
The provider's internal cause is unknown. Explicitly bound integers outside
±(2^53−1) now use exact decimal strings in the model-facing schema. The server
decodes that representation only when it matches the independently bound question
literal, then supplies the original integer to the compiler. Arbitrary numeric
strings and quoted string-to-integer queries remain invalid. This preserves int64
min/max without accepting floating-point rounding or changing query types.

`explicit_literal_bindings` adds bounded request-local field/type/value information
to model context, with literals represented as exact JSON text. The intent prompt
now puts answerability rules first: supported operations and observed types decide
support, not whether a string looks like a conventional version/name/color or is
known to exist in sampled data. Unresolved references and unsupported operations
still refuse. OpenAI Docs informed the explicit decision-rule structure and the
continued server validation: [small-model prompting guidance](https://developers.openai.com/api/docs/guides/latest-model?model=gpt-5.4#small-model-guidance-for-gpt-54-mini-and-gpt-54-nano),
[structured-output limitations](https://developers.openai.com/api/docs/guides/structured-outputs#handling-mistakes).

`TestNativeIntentLiteralModel` is an opt-in, database-free **compiler-stage**
hosted regression, not an end-to-end database result test. Its 11 frozen questions
cover reversed predicate order, deliberately unconventional/swapped literal values,
generic color/size fields, operator-looking quoted text, Unicode punctuation, exact
large integers, and unsupported grouping/writes/OR. Both independent proposals
must match the complete expected plan; expected plans are never sent to the model.
`NATIVE_MODEL_RECOVERY=1` uses the existing one-extra-call allowance shared across
both interpretations, not a new retry policy. Every attempt is retained.

Initial controls, all `gpt-5.4-mini`, medium reasoning, 4,096 output tokens and
60-second deadline:

| Implementation / policy | Exact supported pairs | Correct negative pairs | Wrong accepted pairs | Evidence |
| --- | ---: | ---: | ---: | --- |
| Literal constraints, numeric int64 enum, no recovery | 6/8 | 3/3 | 0 | [Initial](../../tests/nativejson/testdata/measurements/native-explicit-literals-model-v1.json) |
| Exact decimal transport, no recovery | 5/8 | 3/3 | 0 | [Decimal-wire control](../../tests/nativejson/testdata/measurements/native-explicit-literals-model-v2.json) |
| Exact decimal transport, existing recovery, old prompt | 6/8 | 3/3 | 0 | [Recovery control](../../tests/nativejson/testdata/measurements/native-explicit-literals-model-v3-recovery.json) |

After the integer fix, the remaining failures above are unnecessary supported
refusals, not rounded/wrong accepted plans. These failures remain part of the
record, not replaced by later passing trials. Original prompts, questions, model
and reasoning settings stayed fixed through these three controls; the subsequent
answerability/context change is a separate experiment.

The final answerability/context change passes the same suite **twice**:
8/8 exact supported pairs and 3/3 correct negative pairs in both the
[first final run](../../tests/nativejson/testdata/measurements/native-explicit-literals-model-v4-contract.json)
and [unchanged repeat](../../tests/nativejson/testdata/measurements/native-explicit-literals-model-v4-contract-repeat.json).
Across these final runs, that is 16 supported attempts and six negative decisions,
not 22 distinct questions or a broad accuracy estimate. Zero wrong plans were
accepted. Each supported pair requires both independently generated plans to
match the complete expected plan. Every supported case passed without recovery;
the existing extra-call allowance was used only to reconfirm negative decisions.
The two runs made 50 actual model calls. Maximum context was 1,448 bytes and
maximum response-schema size 4,914 bytes; instructions are additional. The integer,
Unicode and unconventional-value cases remain in the frozen suite.

Local verification: the native-module full race suite passes (25.99 s), `go vet
./...` passes, and focused post-hardening tests pass. Runtime tests cover the
retained real swapped response, schema-ignoring proposals, exact int64 min/max,
quoted operator-like text, Unicode field offsets, ambiguous leaves, repeated
references, unchanged legacy evidence spellings, and refusal of implicit casts.
No local engine was needed for these compiler-stage checks. All seven pre-existing
local services remain healthy and the mission engine is stopped with data retained.

Run with `NATIVE_INTENT_LITERAL_MODEL=1`, an explicitly configured provider and
`NATIVE_INTENT_LITERAL_REPORT=<unique-path>`:
`go test . -run '^TestNativeIntentLiteralModel$' -count=1 -v -timeout=12m`.
No `.env` is automatically loaded and no secret is included in the report.
At this compiler-only checkpoint, `AskDiscovered` replay was still pending after
host sleep interruptions. The [older load outcome](NATIVE_DISCOVERY_REFRESH_LOAD.md#longer-repeat-outcome-2026-10-08)
also showed backlog before suspension. The completed native replays above and
[new capacity runs](NATIVE_DISCOVERY_REFRESH_LOAD.md#combined-coverage-scan-investigation-2026-10-08)
supersede that pending status without erasing the earlier failures.

## Live verification resumed (2026-10-08)

### Current live checkpoint: fixed-model resource comparison

This remains the last full native-execution model replay. The newer compiler-stage
binding tests above do not replace its end-to-end accuracy gate.

The same grown-population holdout suite was replayed at two verified engine CPU
allocations, without changing model, prompts, recovery policy or answer oracle:

| Engine CPUs | Exact supported | Correct negatives | Wrong accepted | Model calls | Evidence |
| --- | ---: | ---: | ---: | ---: | --- |
| 4 | 9/10 | 2/2 | 0 | 48 | [Report](../../tests/nativejson/testdata/measurements/native-capacity-live-cpu4.json) |
| 2 | 10/10 | 2/2 | 0 | 48 | [Report](../../tests/nativejson/testdata/measurements/native-capacity-live-cpu2.json) |

The four-CPU failure swapped `editor` and `2` between name/version fields in one
interpretation. The independent interpretation was correct; disagreement blocked
execution. The same question succeeded at two CPUs. This is a reproduced model
consistency/availability failure, not evidence that adding CPU damages accuracy.
Do not average it away or replace the failed report with the passing replay.
The combined gate is **19/20 supported, 4/4 correct negatives, zero wrong accepted**.

These runs made 96 actual model calls and completed 523 concurrent replacements
(286 and 237). Both use 4,096 sources per pair, 16 targets per pair and 1,000
distractor collections; the maximum per-call metadata input remains 2,357 bytes,
excluding instructions and schema. Replacements preserve the answer populations.
The open-loop database capacity runs are separate and documented in
[the resource comparison](NATIVE_DISCOVERY_REFRESH_LOAD.md#resource-comparison-harness-2026-10-08).
The settings below remain unchanged. The earlier all-green set is historical,
not the current combined acceptance result.

### Previous live checkpoint: array binding and bounded recovery

The preceding live regression set passed **44/44 supported attempts and 12/12
expected negative decisions**, with zero wrong accepted answers and no failed
provider requests. These are repeated regression attempts, not 56 unseen questions.
All supported answers in this final set succeeded on the first attempt; recovery
was only used to confirm negative decisions. Separate earlier trials below show
real supported refusals and connection failures recovering to exact answers.

| Suite | Exact supported | Correct negatives | Actual model calls | Evidence |
| --- | ---: | ---: | ---: | --- |
| Original challenge | 8/8 | 2/2 | 38 | [Report](../../tests/nativejson/testdata/measurements/native-mission-array-binding-original.json) |
| Aliases and quoted literals | 10/10 | 2/2 | 46 | [Report](../../tests/nativejson/testdata/measurements/native-mission-array-binding-alias.json) |
| Grown population + writes ×2 | 20/20 | 4/4 | 96 | [Report](../../tests/nativejson/testdata/measurements/native-mission-array-binding-grown-repeat2.json) |
| Intune/Entra and commerce | 6/6 | 4/4 | 20 | [Report](../../tests/nativejson/testdata/measurements/native-mission-bounded-recovery-domain.json) |

Configuration: `PLANNER_MODEL=gpt-5.4-mini`, `PLANNER_REASONING_EFFORT=medium`,
`PLANNER_MAX_OUTPUT_TOKENS=4096`, `PLANNER_REQUEST_TIMEOUT_SECONDS=60`,
`NATIVE_MODEL_RECOVERY=1`. No `.env` or global model default was changed. The actual
provider snapshot was `gpt-5.4-mini-2026-03-17`. All reports retain attempted calls,
per-request latency, token usage and separate recovery events. Transport retries
and semantic reassessments share one extra-call allowance across the whole question.

The final set consumed 250,861 input and 74,995 output tokens across 200 calls.
At published uncached standard rates ($0.75/M input, $4.50/M output), the model-only
estimate is **$0.526 total**, before any caching discount. This excludes database/
infrastructure costs and all earlier trials; it is not a measured invoice or a
universal per-question cost. [Official model pricing](https://developers.openai.com/api/docs/models/gpt-5.4-mini).

The grown run used 4,096 sources and 16 targets per pair, with 1,000 distractor
collections. It completed 469 concurrent replacements over 234.68 seconds; these
change join references but preserve result populations. Maximum per-call metadata
input was 2,357 bytes, excluding instructions and schema. No raw-record embeddings
or data-sized model input were introduced. The relationship suites check exact
query structure plus exact native results; the IT/commerce suite checks exact
counts/sums, returned IDs and raw JSON, including a declared compound relationship.

Before the array fix, the unified recovery/scoped-discovery implementation passed
the [original ×2](../../tests/nativejson/testdata/measurements/native-mission-bounded-recovery-original-repeat2.json)
and [alias ×2](../../tests/nativejson/testdata/measurements/native-mission-bounded-recovery-alias-repeat2.json)
suites, recovering a real connection failure in each. One successful response
took 30.67 seconds, which the old 15-second header deadline would have cut off.
The [grown ×3 run](../../tests/nativejson/testdata/measurements/native-mission-bounded-recovery-grown-repeat3.json)
still scored 27/30: three otherwise-valid queries generated `apps element` as an
extra entity hint, which the structural binder could not resolve.

The binder now unions `X element` / `X elements` with observed array `X` only
inside unresolved structural hints. It preserves literal-key/path interpretations,
incompatible siblings, named-population precedence, lookup version fences and the
mandatory array-element predicate obligation. Scalars and nested-array containers
do not gain array semantics. Two actual `apps element` hints occurred in the final
grown run and resolved successfully. After the hosted replay, explicit-operand
and quoted-value call sites were confined back to literal lookup; real-engine
regressions prove that a scalar field is not renamed and a quoted value does not
create spurious array ambiguity. This final hardening did not change model prompts
or wire schemas; the native race/static suite was rerun afterward.

Verification: native full race suite (23.882 seconds), native and shared-transport
static checks, root planner/modelwire race tests, real-engine array/literal/tenant
controls and all modified Compose definitions passed. The reusable mission engine
and fixture volumes remain isolated from the seven pre-existing local services.

### Earlier checkpoint: witness IDs v4

At this earlier checkpoint the strict live gate was **not passing**. Successful earlier
runs do not erase later refusals/timeouts. Exact plan/data scoring found no wrong
accepted answer in these final runs, but supported failures remain:

| Model and run | Exact supported | Correct negatives | Failures | Evidence |
| --- | ---: | ---: | --- | --- |
| GPT-5.4 mini, original challenge ×2 | 15/16 | 4/4 | One transport timeout | [Report](../../tests/nativejson/testdata/measurements/native-mission-live-witness-original-challenge.json) |
| GPT-5.4 mini, 4,096 sources/pair + writes ×3 | 27/30 | 6/6 | Two unsupported refusals, one timeout | [Report](../../tests/nativejson/testdata/measurements/native-mission-live-witness-grown-concurrent.json) |
| GPT-5.4 mini, alias/quoted suite | 9/10 | 2/2 | One unnecessary field clarification | [Report](../../tests/nativejson/testdata/measurements/native-mission-live-witness-alias.json) |
| GPT-5.4, alias/quoted suite ×2 | 18/20 | 4/4 | One unnecessary field clarification, one timeout | [Report](../../tests/nativejson/testdata/measurements/native-mission-live-witness-alias-gpt54-repeat2.json) |
| GPT-5.4 mini, Intune/Entra and commerce | 5/6 | 4/4 | One customer-join transport timeout | [Report](../../tests/nativejson/testdata/measurements/native-mission-domain-witness-mini-low.json) |

Across these final-code attempts: 74/82 supported answers, 20/20 correct negative
decisions, four unnecessary refusals/clarifications and four transport timeouts.
This pools repeated attempts across two models for bookkeeping, **not** a model
accuracy estimate or 102 unique questions. The IT/commerce run verifies exact
counts/sums, returned IDs and raw record bytes, but unlike the relationship suites
does not separately enforce the full exact-plan oracle. All three IT cases passed,
including the declared compound owner relationship and original raw device JSON.
The earlier pre-witness IT/commerce run passed 6/6 and 4/4; keep both outcomes.

All used explicit `low` reasoning and a 4,096-token output budget. The grown run
completed 583 replacements in 291.85 seconds with four automatic refresh workers.
Maximum per-call metadata input was 2,357 bytes (prompt instructions and response
schema additional). The query returns native data; no row embeddings or data-sized
model context was introduced. Query populations deliberately stay stable during
this writer test. The new alias suite is now a development regression, not an
untouched holdout; repetitions are not additional distinct question coverage.

The full model did not eliminate the mini model's reliability gap. No default
model was changed, no provider deadline relaxed, and no per-question retry or
fallback result substituted into these scores. Native `go test -race ./...` and
`go vet ./...` pass; root planner/modelwire/relationshipsketch race tests and vet
also pass. All three updated Compose configurations validate. The first sandboxed
race run could not bind a local HTTP test port; the authorized local-server rerun
passed. Retained failure reports are part of the deliverable, not discarded trials.

### Bounded recovery and scoped discovery follow-up

The transport now accepts an explicit bounded generation deadline without silently
changing defaults. `PLANNER_REQUEST_TIMEOUT_SECONDS=60` sets both header and total
request bounds; earlier caller deadlines/cancellation still win, including body
reads. The wire adapter itself does not retry. OpenAI Docs informed the separation
of deadline, cancellation and retry policy; see the
[official client timeout controls](https://developers.openai.com/api/reference/typescript#timeouts).

The native opt-in `WithModelRecovery()` / `NATIVE_MODEL_RECOVERY=1` adds at most
one extra model call **per whole question**. Connection failures/timeouts and
well-formed model refusals share that allowance. Connection recovery repeats the
same request after a cancellable 250-ms backoff. Refusal reassessment uses the
original bounded context plus a capability reminder, never a candidate/expected
answer. Neither path bypasses normal decoding, grounding, independent agreement,
tenant/scope restrictions, compiler checks or catalog revalidation. HTTP status,
authentication and schema errors, invalid proposals, ambiguous metadata and stale
catalogs do not retry. This is still native qualification, not a production API
cutover or an automatic global model change.

Earlier recovery trials exposed a responsibility error: collection discovery
could declare a supported operation unavailable **before seeing any schema**.
Collection discovery now extracts populations; field discovery binds operands.
Operation/authorization decisions remain in the later schema-aware intent and
compiler stages. Missing references and actual metadata ambiguity still refuse.
This changes role instructions, not the operation whitelist or execution authority.

Every attempt below was retained before the final scoped-discovery/unified-policy
run. These are experiments, not interchangeable final-code passes:

| Preliminary recovery trial | Exact supported | Correct negatives | Outcome |
| --- | ---: | ---: | --- |
| Low reasoning, alias suite ×3 | 30/30 | 6/6 | [Passed](../../tests/nativejson/testdata/measurements/native-mission-recovery-alias-repeat3.json); all supported answers succeeded on the first attempt |
| Low reasoning, grown + writes ×3 | 28/30 | 6/6 | [Two invalid proposals rejected](../../tests/nativejson/testdata/measurements/native-mission-recovery-grown-repeat3.json); no recovery was permitted for them |
| Medium reasoning, original ×2 | 15/16 | 4/4 | [Premature collection-stage refusal twice](../../tests/nativejson/testdata/measurements/native-mission-recovery-medium-original-repeat2.json) |
| Medium reasoning, aliases ×2 | 18/20 | 4/4 | [Two connection failures](../../tests/nativejson/testdata/measurements/native-mission-recovery-medium-alias-repeat2.json); two supported semantic refusals separately recovered to exact answers |
| Medium reasoning, grown + writes ×2 | 18/20 | 4/4 | [Two connection failures](../../tests/nativejson/testdata/measurements/native-mission-recovery-medium-grown-repeat2.json) |

All these trials accepted zero wrong answers. The recorded connection failures
in the medium alias run occurred at approximately 30 seconds despite a configured
60-second client budget. That is a transport observation, not proof of which
network/provider component closed the connection. It motivated sharing the bounded
recovery allowance with transport instead of merely raising the deadline again.

### Implementation and experiment history

The user explicitly authorized hosted testing with synthetic questions/schema
metadata. The approval blocker below is historical, not the current status.
Actual `AskDiscovered` calls now exercise collection lookup, approved discovered
relationships, field selection, independent intents, compilation and native data
execution. No expected query or answer is supplied to the provider.

New paraphrases exposed real failures: regular singular nouns missed plural
description entries; the model reconstructed noncontiguous evidence excerpts;
and relationship-existence wording could omit the other population at discovery.
Entity lookup now unions at most two regular singular/plural spellings through
existing indexes, including exact-name matches. Ambiguity, tenant isolation and
mutation epochs remain enforced for both spellings; literal collection/field/
description hints stay exact. Output binding uses the same alternatives. This is
bounded English lexical assistance, not a universal synonym/inflection engine.
Prompts now explicitly require contiguous evidence and both populations for
relationship existence. The server still rejects fabricated evidence.

The zero-result challenge also had an oracle defect: two questions requested
name **and** version, while their expected plans required name only. V2 preserves
every question, changes only those expected shapes, and adds controls rejecting
missing filters even for zero counts. V1 reports remain unchanged.

| Live attempt | Supported exact | Expected refusals | Outcome |
| --- | ---: | ---: | --- |
| Mini, original challenge | 6/8 credited | 2/2 | Two scoring false positives; retained execution shows both requested filters |
| Mini, corrected challenge ×3 | 24/24 | 6/6 | Answers passed; harness incorrectly treated normal shutdown cancellation as failure, now fixed |
| Mini, new paraphrases | 4/10 | 2/2 | Six supported refusals |
| Mini, lookup/evidence fixes ×3 | 20/30 | 6/6 | Ten supported refusals; zero wrong accepted |
| GPT-4.1, same paraphrases | 9/10 | 2/2 | One omitted population at discovery |
| GPT-4.1, clarified existence instruction ×3 | 30/30 | 6/6 | Passed, zero wrong accepted |
| GPT-4.1, 4,096 sources/collection, one worker | No calls | No calls | Fresh population written; strict discovery catch-up missed its three-minute deadline |
| GPT-4.1, resume with four workers + writes ×2 | 18/20 | 4/4 | Two field-selection refusals; no wrong accepted |
| GPT-4.1, literal-value instruction + writes ×2 | 20/20 | 4/4 | Passed during 249 replacements; no wrong accepted |
| GPT-4.1, separately authored holdout, first run | 9/10 | 2/2 | One invalid field proposal; retain as an intermittent failure |
| GPT-4.1, same holdout with full field traces ×2 | 20/20 | 4/4 | Passed without an intervening planner change; does not establish the previous failure is fixed |
| GPT-4.1, grown holdout + writes ×5 | 49/50 | 10/10 | One invented evidence ellipsis blocked; zero wrong accepted during 564 replacements |
| GPT-4.1, fresh growth with four workers | 8/8 | 2/2 | Passed fresh discovery, model queries, replacement/deletion and revocation controls |
| GPT-4.1, shared evidence enum + writes ×5 | 40/50 | 10/10 | Regressed: wrong-clause citations rejected; not retained as final encoding |
| GPT-4.1, field-specific evidence enum + writes ×5 | 45/50 | 10/10 | Still regressed on zero-result phrasing; original order emitted citation before predicate |
| GPT-4.1, field-specific enum diagnostic, static | 9/10 | 2/2 | Captured repeated/conflicting version predicates; independent comparison blocked execution |
| GPT-4.1, predicate-first excerpt encoding, static | 10/10 | 2/2 | Passed; repeated grown-data and old-suite checks follow |
| GPT-4.1, predicate-first grown data + writes ×5 | 48/50 | 10/10 | Two interpretation disagreements; zero wrong accepted |
| GPT-4.1, predicate-first original challenge ×2 | 13/16 | 4/4 | **One wrong accepted plan**, two disagreements: sentence period copied into version value |
| GPT-4.1, punctuation instruction only | 9/10 | 2/2 | Instruction alone did not prevent the period mistake |
| GPT-5.4 mini, initial comparison | 9/10 | 2/2 | Dropped a required relationship on a zero-result question; blocked |
| GPT-5.4, initial comparison | 7/10 | 2/2 | Misclassified supported distinct-parent operations as unsupported |

The earlier GPT-4.1 paraphrase ×3 pass used 129 actual model calls, 112,977 input and 7,550 output tokens;
maximum per-call input context was 1,730 bytes, excluding instructions and response
schema. At the documented GPT-4.1 uncached rates this is at most about $0.29 for
the 36 questions, not a measured bill or total database/infrastructure cost.
[Official model rates](https://developers.openai.com/api/docs/models/gpt-4.1).
Model selection is an environment setting; no global default or `.env` changed.

All attempts are retained under `tests/nativejson/testdata/measurements/`:

- [Original challenge/scoring failure](../../tests/nativejson/testdata/measurements/native-mission-live-challenge-v1.json)
- [Corrected challenge/repeated answers with shutdown failure](../../tests/nativejson/testdata/measurements/native-mission-live-challenge-v2-repeat3.json)
- [New phrasing failures](../../tests/nativejson/testdata/measurements/native-mission-live-paraphrase-initial.json)
- [Mini after fixes](../../tests/nativejson/testdata/measurements/native-mission-live-paraphrase-fixed-repeat3.json)
- [GPT-4.1 first comparison](../../tests/nativejson/testdata/measurements/native-mission-live-paraphrase-gpt41-initial.json)
- [GPT-4.1 three complete repetitions](../../tests/nativejson/testdata/measurements/native-mission-live-paraphrase-gpt41-repeat3.json)
- [Fresh growth catch-up failure](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-gpt41.json)
- [Four-worker resumed growth with two supported refusals](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-resumed-concurrent.json)
- [Grown population with concurrent replacements, passing](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-concurrent-v2.json)
- [Holdout first attempt, including failure](../../tests/nativejson/testdata/measurements/native-mission-live-holdout-first.json)
- [Holdout repeated with complete bounded field context](../../tests/nativejson/testdata/measurements/native-mission-live-holdout-traced.json)
- [Longer grown holdout: actual invented-ellipsis failure](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-holdout-repeat5.json)
- [Fresh four-worker growth and complete milestone](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-fresh-four-workers.json)
- [Shared excerpt enum regression](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-evidence-enum-repeat5.json)
- [Field-specific excerpt enum regression](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-field-evidence-repeat5.json)
- [Diagnostic showing conflicting version predicates](../../tests/nativejson/testdata/measurements/native-mission-live-field-evidence-diagnostic.json)
- [Predicate-first encoding, first successful pass](../../tests/nativejson/testdata/measurements/native-mission-live-predicate-first-initial.json)
- [Predicate-first grown repetitions](../../tests/nativejson/testdata/measurements/native-mission-live-growth4096-predicate-first-repeat5.json)
- [Original challenge exposing a wrong accepted zero-result plan](../../tests/nativejson/testdata/measurements/native-mission-live-challenge-predicate-first-repeat2.json)
- [Punctuation instruction alone, failed](../../tests/nativejson/testdata/measurements/native-mission-live-predicate-first-punctuation.json)
- [GPT-5.4 mini first comparison](../../tests/nativejson/testdata/measurements/native-mission-live-gpt54-mini-initial.json)

The grown fixture has 4,096 sources and 16 targets per pair, two pairs, and the
same 1,000 irrelevant collections. Queries run over all records, not the discovery
sample. Maximum provider input stayed 1,713 bytes in the passing concurrent run;
instructions and response schemas are additional. That run made 86 provider calls
while 249 acknowledged replacements changed join references over 124.8 seconds.
The writer intentionally preserves exact result populations; this is not a
changing-answer snapshot test or an offered-rate throughput test.

The zero-value instruction states that literal filter values need not appear in
metadata: actual execution determines existence, including zero matches. It does
not override missing-field, ambiguity or exact-filter validation. Full field
input/output traces are now retained, so a later refusal can be diagnosed from
actual hints and candidate IDs instead of inferred from an error category.

The longer holdout caught an intent output containing `apps element with ... name
equal to editor`, which is not a substring of the question. It was rejected before
execution. The current response schema constrains evidence to request-local IDs
that the server maps to exact question excerpts: the entire question, unquoted AND clauses, short observed-field suffixes,
and null/missing/boolean clauses needed by the strict operator validator. Bounds are
64 excerpts and 8 KiB, plus the existing 32-KiB total schema limit. Quoted AND,
escaped quotes, apostrophes and Unicode have regression tests. This does not
derive predicates, inject expected answers, infer semantic entailment, or relax
server-side literal/operator grounding. Whole-question evidence was already
admissible; the smaller excerpts improve attribution. Independent interpretations
and exact execution scoring remain necessary.

The first excerpt-enum implementation regressed because the model could attach
the short version clause to the name filter. Field-specific alternatives removed
that choice, but the old wire key `evidence` sorted before `field`, `op` and
`value`; traces then showed repeated/conflicting predicates while trying to finish
the response. The current schema emits `field`, `op`, `value`, then
`witness_id`, so constrained generation chooses the predicate before its
citation. Each field's alternatives contain its lexical name, plus the original
question as a fallback for descriptions/aliases. Original excerpt text is supplied
as bounded `question_evidence` context, never interpolated into schema enums.
This fixes a real provider rejection when a quoted literal appeared in an excerpt
enum. The schema contains only safe `q000`-style IDs; unknown IDs are rejected.
The decoder retains historical `evidence` and `verbatim_evidence` spellings,
rejects multiple citation properties, and applies the same grounding checks
after resolving IDs. This is a response
encoding change, not a natural-language meaning guarantee or an answer repair.

The original challenge then exposed an important limitation of model agreement:
both calls could choose version `"2."` instead of `"2"`. Both produced zero rows,
but the exact-plan oracle correctly counted this as a **wrong accepted plan**.
A new server-side guard rejects string values ending in `.`, `?`, or `!` unless
the literal is explicitly quoted in the question. It does not trim or repair
values; quoted punctuation remains queryable. Tests cover quoted/unquoted forms
and internal version dots. Prompts also distinguish sentence punctuation from
literals and forbid skipping a relationship merely because a value sounds absent.

The newer-model comparison additionally exposed an incomplete capability
description: distinct entity counts/returns are supported intrinsically by record
ID, whereas arbitrary distinct-field aggregates are not. Collection and field
selection now say this explicitly; no new SQL aggregate feature was added.

A subsequent GPT-5.4 mini comparison produced another **wrong accepted plan**:
both interpretations omitted a requested relationship on a zero-result question.
The exact-plan oracle caught what a count-only check would miss. `AskDiscovered`
now requires an approved relationship whenever discovery selected two collections.
This invariant is in the model context, response schema, decoder and compiler;
it cannot be bypassed by a provider ignoring structured output. Caller-scoped
queries retain the ability to count one collection including orphans. Two-scope
requests outside this inner-join API must clarify rather than silently drop scope.

GPT-5.4 and GPT-5.4 mini both passed the original ten-positive/two-negative holdout
with explicit low reasoning and a 4,096-token output budget. The selected repeated
configuration is `PLANNER_MODEL=gpt-5.4-mini`, `PLANNER_REASONING_EFFORT=low`,
`PLANNER_MAX_OUTPUT_TOKENS=4096`; `.env` and global defaults remain untouched.
The shared transport omits reasoning when unset and rejects it for llama.cpp.
OpenAI Docs informed these explicit controls and the exact-data evaluation design;
[model capabilities](https://developers.openai.com/api/docs/models/gpt-5.4-mini).

Before witness IDs, that configuration passed 30/30 supported and 6/6 negative
cases during 572 replacements, plus 16/16 supported and 4/4 negatives on the
original challenge. A freshly authored alias/quoted-value suite then failed four
requests at API schema validation (6/10 supported, 2/2 negatives, zero wrong
accepted); this prompted the witness-ID fix. Those pre-fix passes are historical,
not final-code verification. Retained reports include
[grown concurrent run](../../tests/nativejson/testdata/measurements/native-mission-live-final-grown-concurrent.json),
[original challenge](../../tests/nativejson/testdata/measurements/native-mission-live-final-original-challenge.json),
and [quoted-enum failure](../../tests/nativejson/testdata/measurements/native-mission-live-final-alias-holdout.json).

Other retained model-comparison outcomes must not be hidden: GPT-5.4 mini with
the capability instruction scored 7/10, including that wrong accepted joinless
plan; full GPT-5.4 scored 9/10 with the capability instruction and 9/10 after the
scope contract, before explicit low reasoning. Each is retained as
`native-mission-live-gpt54[-mini]-capabilities.json` or
`native-mission-live-gpt54-scope-contract.json`. Correct refusals on unsupported
questions are scored separately from failures to answer supported questions.

The fresh four-worker follow-up used a new namespace, wrote 7,680 added source
records through normal admission, and caught up in 111.94 seconds against the
same 180-second deadline the one-worker attempt missed. It then passed 8/8 actual
model questions, 2/2 expected refusals, 18 core exact scripted queries, and the
existing replacement/deletion/revocation controls. This run preceded the new
evidence-enum change. Full elapsed time was 798.31 seconds; the growth write phase
took 511.53 seconds. Four worker owners share one process and the same database
CPU/memory allocation. This closes that freshness-deadline failure with more
workers; it does **not** demonstrate faster total ingestion or a multi-node
hardware speedup. Keep the failed one-worker report and measure throughput and
tail freshness together in the next offered-load comparison.

The paraphrases were written before their first run and are now development
regressions, not untouched holdouts. Repetitions are not independent question
coverage. No best-of-repeat scoring or per-question answer retries are used.
OpenAI Docs informed retained diagnostics and task-specific data scoring;
[evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices).

## Earlier implementation history

## What changed

For wide schemas, the planner now retrieves a bounded candidate set BEFORE the
field-selection model call. Candidates come from exact indexed question terms,
already resolved structural hints, approved relationship keys and retrieved
field-scoped description paths. The model sees observed paths and types, and
selects short request-local `choice_id` values through an enum-constrained schema.
The server verifies collection membership and maps IDs to canonical paths. It
does not accept invented paths, object containers, bare aliases or guessed IDs.

This replaces the previous free-text field-generation step without adding a
model call or a data-scanning/embedding service. Narrow schemas still use the
existing bounded whole-schema path. The selected operand obligations, native
type checks, same-array-element semantics and trusted join approvals still apply.

Candidate retrieval and selected-field admission must have identical schema
epochs; new structure admitted while the model is selecting fields causes a
refusal before execution. The existing post-query epoch checks remain. Field
descriptions supply candidate paths, not executable instructions or mandatory
filters. Existing description mutation/ambiguity guards remain active.

An explicit leading return/list/show/count clause can now bind a semantic entity
hint to its uniquely resolved collection and mode. Both the intent schema and
server validation enforce that binding. Previously the deterministic output
check only recognized physical collection names. This remains a narrow explicit
clause check, not a general natural-language correctness proof.

## Bounded work and limitations

Per retrieval: at most 64 distinct question terms (128 bytes each), 160 catalog
page probes, 16 complete matches per probe, 64 scalar candidates, 128 KiB of
accounted field metadata and 16 KiB of candidate JSON, with a five-second deadline.
Those are fail-closed per-request budgets, not collection/schema-size ceilings.
No ranked truncation is treated as a complete candidate set. Raw JSON is not
retrieved for this stage. Total profile costs include this retrieval.

Question lookup is still lexical. It preserves case-sensitive keys, literal
dotted terms alongside component leaves, and JSON-quoted literal keys. It is not
a universal synonym resolver. Scoped annotations and prior structural bindings
can supply paths not spelled in the question. Unknown terms, overly broad
postings and exhausted budgets still need clarification/refusal, not guessed
answers. Bare phrases, unsupported structures and unfamiliar vocabulary need
broader evaluation. Collection discovery can still fail when a model changes a
plural entity term to an unindexed singular term.

In the fixture, candidate retrieval finds the same two array operands at
0/100/1,000 unrelated collections. Accounted candidate field rows are 350/350/224
and bytes 34,708/34,708/22,238. The final stage also adds 256 historical fields;
the variation in initial-page lane rows is not a throughput improvement claim.
These metrics exclude other phases and are not total physical I/O or cost.

## Retained runs, including failures

Existing `gpt-4.1-mini`, unchanged frozen questions, synthetic data, exact data
oracles. Every live invocation has a 48-call cap. Scripted providers were updated
to copy candidate IDs; actual model replies are never normalized by those helpers.

| Run (`native-field-choices-*`) | Supported exact / 8 | Correct negatives / 2 | Wrong accepted |
| --- | --- | --- | --- |
| model-baseline-v1 | 0 | 2 | 0 |
| model-baseline-v2 | 8 | 2 | 0 |
| model-challenge-v1 | 6 | 2 | 1 |
| model-challenge-diagnostic | 8 | 2 | 0 |

Reports: `tests/nativejson/testdata/measurements/native-field-choices-*.json`.
The first baseline attempt exposed a provider schema rejection of quoted JSON
paths inside strict enums. Short choice IDs fixed that compatibility failure.
The first full local regression exposed missing field-scoped annotation paths;
including those paths restored the description tests. Both failures are retained.

The first challenge attempt accepted a wrong answer for the reverse raw-record
question about customers. It also refused one question whose collection hints
had been singularized. The diagnostic replay passed unchanged questions, but
that is NOT proof either intermittent failure disappeared. The first wrong
answer lacked persisted intent/result-ID detail, so its exact cause cannot be
established retrospectively. Subsequent reports retain both independent intents,
field-choice tables, aggregate results and returned synthetic IDs (not raw data).

The semantic output-binding guard closes a separately reproduced failure mode:
wrong output collection or records/count mode could satisfy two agreeing models
when the question used a described entity name. Tests now reject those outputs
server-side. Do not claim it definitively explains the earlier wrong answer.

The intermediate complete native race run passed in 99.822 seconds, including
10,000-field catalog tests, collection discovery, scoped annotations and concurrent
replacement checks. The earlier relationship run passed its eighteen array-growth
checks, four new schema-choice sums/counts, and invalid-choice/schema-drift controls.
Final-code verification: `go vet ./...` passed. The full native race suite with
`DORIS_RELATIONSHIPS=1 DORIS_COLLECTION_DISCOVERY=1 DORIS_FIELD_CATALOG=1` passed
in 179.128 seconds, including the new output-binding controls. Retained reports:
[local milestone](../../tests/nativejson/testdata/measurements/native-field-choices-local-final.json)
and [collection/description regression](../../tests/nativejson/testdata/measurements/native-field-choices-regression-final.json).

The final hosted challenge AFTER the output-binding change was blocked by
automatic permission review over external metadata egress. Explicit approval was
requested for at most 48 calls using only generated questions and synthetic
schema metadata; no raw records. It has NOT run. The passing live runs in the
table predate that last guard and are not final-code live verification.

The OpenAI Docs skill informed using [structured-output enums](https://developers.openai.com/api/docs/guides/structured-outputs)
with independent server validation. Schema conformance prevents invalid identifiers;
it does not establish semantic correctness. These reused development suites are
not independent holdouts, and a later passing run does not erase a prior error.

## Answer-contract follow-up (2026-10-01)

The test scorer had an independent blind spot: some aggregate cases checked
only `Count` or `Sum`. An empty record result could therefore satisfy the old
zero-count oracle even though it answered with the wrong output mode. That is a
demonstrated grading defect, not evidence explaining the earlier live error or
proof that a historically credited answer was wrong.

The shared fixture oracle now checks the compiled/admitted output collection,
mode, output side, relationship presence, sum operand and exact predicate set,
as well as completeness, exact count/sum, and the complete set of raw record IDs
and bytes. Twenty deliberate wrong-result mutations test the scorer itself,
including wrong-mode empty results, wrong populations or predicates with the
same number, duplicate IDs and changed raw whitespace. Internal execution
evidence is not serialized into the public result or sent to the model.

Deterministic coverage adds reverse filtered raw records, filtered sums and empty
matches in both flat-string-key and nested-integer-key domains, before and after
wide-schema field selection. The reverse semantic-name question also runs with
deliberately wrong output populations/modes and omitted array filters. These
checks exercise the existing server guards; they do not simulate model accuracy
or establish the unknown earlier error's root cause. No extra model calls,
services, cloud dependencies or data scans are added to the query path.

Future hosted reports include each intent's actual alias-to-path catalog and
relationship context, the executed plan/output collection and question-keyed
discovery traces. This closes the diagnostic gap where `f2`/`f3` alone could not
explain a predicate choice. Historical reports and frozen question files remain
unchanged. The oracle version is `execution-and-exact-data-v2`; old scores are
not silently relabeled as having passed this stronger oracle.

The initial full native race run passed in 179.859 seconds. The final full native
race run, including exact-predicate checks, passed in **175.428 seconds** with
`DORIS_RELATIONSHIPS=1 DORIS_COLLECTION_DISCOVERY=1 DORIS_FIELD_CATALOG=1`.
`go vet ./...` and relative documentation-link checks passed. Retained reports:
[relationship/answer contracts](../../tests/nativejson/testdata/measurements/native-answer-contract-local-final.json)
and [collection/description regression](../../tests/nativejson/testdata/measurements/native-answer-contract-regression-final.json).
The relationship report records 18 initial/after-mutation exact queries, 12
wide-schema exact queries and 10 reverse semantic-name checks (two exact raw
answers plus eight rejections before execution). The 20 scorer mutation checks
are unit tests, not additional live-model cases. Earlier array-growth, schema
drift, description and 10,000-field checks remain enabled.
The hosted challenge still requires explicit egress approval; none has run in
this follow-up. The OpenAI Docs skill's [evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices)
informed task-specific deterministic scoring and retained diagnostic traces;
no hosted evaluation service was introduced.

## Remaining mission work

1. Keep the incorrect-answer regression open until it is reproduced with full
   diagnostics or a demonstrated root-cause fix. Expand independently authored
   questions and schema variants; measure supported availability separately from
   accepted-answer exactness. Do not promote best-of-repeat scores.
2. Replace the ID-prefix relationship sample. It can miss genuine high-cardinality
   joins regardless of hardware. The bounded approval/query interface is reusable;
   discovery precision/recall and incremental replacement/deletion freshness are
   not yet qualified at scale.
3. Exercise the resulting complete path under sustained concurrent writes, reads
   and metadata refresh with added capacity. These changes do not establish TB
   capacity, general accuracy, multi-hop/grouped query support or production readiness.
