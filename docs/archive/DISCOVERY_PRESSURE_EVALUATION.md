> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Populated-catalog discovery challenge

2026-09-25. This evaluates the isolated collection candidate, not the public API
or production-scale capacity. It adds no service or dependency.

## Frozen evaluation contract

`tests/fileplane/testdata/discovery_pressure_v1.json` contains eight new questions,
source JSON, declared relationships, expected predicate paths and exact output
IDs/counts. Its SHA-256 is
`de4a7fd6a6dcd8feea65bc0c7a368e6291b8d80f4a146b5315b8f67fcc8835a0`.
The test verifies this digest. Changes require a new suite version; never change
fixtures or expected answers to rescue a failed run. Freeze each implementation/
prompt revision before its ladder; do not tune between growth rungs. Retain every
result, and mark later repairs as development evaluations rather than holdouts.
The suite is repository-authored and untuned before its first run, not an
independently authored/collected or statistically representative holdout.

Questions cover logistics and lending, distinct from the previous IT/commerce
development cases. Four require exact answers: parent record counts or related
raw records with same-element array filters, duplicate entries, missing references,
and misleading same-typed fields. Four require refusal/clarification: missing
fields, unsupported grouped sums, ambiguous source collections, and ambiguous
relationship roles. All eight cases run at each rung; failures remain recorded.

Each rung uses a fresh namespace, one batch of real JSON writes and the automatic
profiling/catalog worker. There are six core collections plus 0, 32 or 128
distractors, all with raw records and populated published schema cards. The test
checks the registered, populated and ready counts before evaluating. Distractors
share individual field terms but not the full intended schema. No metadata rows
are fabricated to stand in for populated collections. Fresh namespaces avoid
conflating incremental file accumulation with schema-selection pressure; this is
not a sustained-ingestion or compaction test.

The scripted mode tests the harness and exact executor using fixed oracle probes
and proposals. Its semantic refusals are scripted, not model-accuracy evidence.
The first hosted run uses the legacy discovery/relational prompts and selected
model. A separate opt-in repair below uses a new versioned prompt contract with
the same model. Only questions, feedback, retrieved schema metadata and server-declared
relationships reach the provider. Expected answers, oracle probes/proposals and
the raw corpus are never sent.

## Scoring and measurements

- `correct_answer`: expected normalized plan and complete exact count/raw JSON.
- `correct_refusal`: expected negative case abstained or hit a safe discovery
  ambiguity/budget refusal. No claim of a helpful clarification sentence is made.
- `supported_question_refused`: a valid supported question was not answered.
- `incorrect_accepted_plan`: the constrained server accepted the wrong semantics,
  including a plan for a negative case. A coincidentally correct result cannot
  rescue a wrong plan. This is distinct from a wrong answer delivered publicly.
- `incorrect_result`: plan matched but exact output did not.
- Provider, discovery/validation, and execution errors remain errors, not negative
  passes. Unrun budget/provider-failure cases are explicitly marked and fail.

Refusing every request therefore cannot pass. Unit checks exercise these score
distinctions and reject matching IDs whose raw bytes differ. Schema ambiguity is
not silently resolved by the harness. Runtime failures do not alter the goldens.

Per-case traces retain synthetic proposals/feedback, model calls, token/context
bytes, latency, selected source/relationship, and available execution work. Each
rung also records an explicitly **controlled** exact structural lookup's posting,
membership and card work; these are not claimed as the model's total retrieval
work. The existing implementation does not yet expose all failed-probe database
work through the planner boundary.

The default mode makes no hosted calls. Hosted mode requires both
`FILEPLANE_PRESSURE_MODEL=1` and an explicit `FILEPLANE_PRESSURE_MAX_CALLS` in 1..96.
Three rungs × eight cases × at most four provider calls gives a suite ceiling of
96. API errors stop further hosted work; semantic failures continue to be scored.
No automatic prompt repair, model upgrade or repeated paid run is part of this
suite. Even a passing run would not qualify 50-TB data, arbitrary joins/aggregates,
large-catalog throughput, concurrent writes or production availability. The raw
executor retains its 16-slice, 32-file and 8-MiB admission bounds.

OpenAI Docs [evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices)
informed freezing task-specific expectations and recording stage-level failures
alongside exact execution checks.

## First live result: accuracy gate failed

The [first frozen live report](../../testdata/measurements/discovery-pressure-v1-model-initial.json)
([log](../../testdata/measurements/discovery-pressure-v1-model-initial.log)) used 59 of
the allowed 96 calls with unchanged `gpt-4.1-mini`. All calls returned HTTP 200.
The run used 26,987 input tokens and 1,767 output tokens; maximum model input
context was 3,989 bytes. The complete test took 64.92 seconds. There was no prompt
tuning or paid rerun after observing failures.

| Populated collections | Supported questions answered correctly | Incorrect accepted plans | Supported questions refused | Invalid/budgeted proposal | Negative cases safely refused |
| --- | --- | --- | --- | --- | --- |
| 6 | 1/4 | 2 | 1 | 0 | 4/4 |
| 38 | 0/4 | 0 | 4 | 0 | 4/4 |
| 134 | 0/4 | 1 | 2 | 1 | 4/4 |

Only **1 of 12 supported-case executions** passed. Safe negative outcomes do not
cancel the three incorrect accepted plans or other supported-question failures.
These are repeated executions of four supported questions, not 12 independent
questions or an estimate of population-wide accuracy. No throughput, arbitrary
scale, or 50-TB readiness claim follows from this fixture.

### What the traces establish

1. **Output-entity semantics are not reliably preserved.** Three proposals selected
   `left_records` when the question required related `right_records`: shipping
   carriers at the first and last rungs, and lending members at the first rung.
   The declared relationship and filter predicates were correct, so syntactic and
   field validation accepted the plans. Execution returned the wrong entity and
   the exact-result oracle failed. Thus valid schemas/types and a declared join
   are insufficient to guarantee that the query answers the question.
2. **Discovery recall degrades with overlapping vocabulary.** At 38 collections,
   three supported cases returned an ambiguity error and one exhausted its probe
   budget. Alternative singleton hints such as `trackingCode`, `title` and
   `loanState` match distractors. Unioning every hit is safe against arbitrary
   narrowing but cannot by itself establish which schemas satisfy the whole
   question. At the last rung common hints also overflow; retries often repeat
   them. Grounding supplies present words, not enough evidence for semantic scope.
3. **One last-rung probe violated a request/response budget.** The report records
   `catalog request or response budget` before a plan. The rejected probe text was
   not preserved by the existing decoder-based trace, so its exact malformed or
   oversized content cannot be diagnosed from this report. It is not scored as
   an appropriate semantic refusal.

The 12 negative outcomes demonstrate no accepted query for those cases, not that
the model always understood the specific reason or produced useful clarification
text. Discovery refusals can occur before unsupported semantics reach the planner.

The local scripted baseline below confirms that bounded retrieval can isolate the
intended schemas and that exact execution supports these questions when given
the correct plan. This distinguishes planning/discovery failures from a storage
capacity failure. It does **not** make the natural-language path production-ready.

### Changes identified by the first run

- Replace the one-unique-candidate-before-field-inspection restriction with bounded
  candidate comparison. Retrieve authorized field evidence for candidate groups,
  retaining which requested structural features each covers; allow refinement
  against whole-question requirements. Preserve overflow/coverage flags and ask
  for scope when indistinguishable alternatives remain. Do not pick an arbitrary
  top hit, silently drop broad hints, or intersect truncated posting lists.
- Make requested output entity, record-versus-element granularity, filters and
  relationship role explicit in an intent contract before compilation. Bind
  output identity to actual schema/relationship descriptions rather than opaque
  left/right collection IDs alone, and check consistency with the resulting plan.
  A second unchecked LLM assertion is not an independent semantic guarantee;
  retain these wrong-side cases as regressions and measure incorrect acceptance.
- Expose per-attempt retrieval work, candidates, rejection reasons and bounded
  invalid synthetic proposal traces. Separate inability to interpret a question
  from genuine scope ambiguity. Keep strict source/tenant/version bounds.
- Compare any repair on this retained baseline, then add a new reserved set before
  claiming generalization. Treat this inspected suite as development evidence
  from now on. More retries or a stronger model alone do not qualify the design.

No runtime prompt, model, retrieval rule or expected answer was changed during
that initial evaluation. The subsequent implementation and results follow below.

## Compared fields and output intent repair

2026-09-25. Implemented in the isolated `tests/fileplane` candidate, opt-in with
`FILEPLANE_PRESSURE_COMPARED=1`. No new services, indexes or dependencies; no model
upgrade, fixture change, budget expansion, or production API change. The legacy
provider contract and prompts remain runnable for comparison.

`ComparedDiscoveryProvider` separates two bounded model steps:

1. Propose 1–4 actual field leaf names required **together** in the filtering
   collection. Search their indexed components conjunctively, then verify exact
   case-insensitive leaf names in published schemas. `requestedTitle` is not
   `title`. Literal punctuation/escaped keys are parsed as keys, not dotted paths.
   Use the entire exhausted posting anchor, at most 64 schemas, before applying
   the existing 16-card response limit. Refuse if decoded summary bytes exceed
   2 MiB (the next row is bounded by the existing 1-MiB storage limit). No full
   registry scan or intersection of truncated posting prefixes is introduced.
2. Compare at most four candidate sources and at most eight total source/target
   schemas, under a 30-KiB context cap. Bind `filter_collection`,
   `output_collection`, `relation_id`, `operation` (records/count), exact predicates
   and an `output_request_quote`. The server derives the legacy left/right result
   mode from the chosen collection; the model does not emit that mode. Each other
   candidate must lack at least one selected predicate path or the server refuses
   structural ambiguity. Multiple outgoing relationship roles still refuse.
   The existing compiler checks fields/types/array semantics; exact admission
   retains live-coverage and published-version checks. Refusal statuses never
   execute, even if the model supplies nonempty unused fields.

The planner deep-copies evidence across the provider boundary and exposes
successful-search posting/membership/schema-byte work. The test harness records
bounded JSON-valid synthetic responses even when later semantic decoding fails.
Failed broad-search work is still not fully exposed; this is not total database
I/O accounting. Three probes plus one intent call remain the maximum per question.

### Measured result, unchanged questions and model

The [new live report](../../testdata/measurements/discovery-pressure-v1-compared-model.json)
([log](../../testdata/measurements/discovery-pressure-v1-compared-model.log)) passes all
24 checks in 83.85 seconds with `gpt-4.1-mini`, 59 calls out of a 96-call ceiling,
45,544 input tokens and 3,014 output tokens. Maximum model input was 4,445 bytes.
The prompt/implementation were frozen before this run; no post-result paid rerun.
Call count is unchanged from the failed baseline, but token use increased from
26,987 / 1,767: more questions now reach schema-backed planning, and the new
contract is longer. This is an accuracy repair, not a demonstrated token-cost
optimization; record both cost and exact-answer rate in subsequent comparisons.

| Populated collections | Exact supported answers | Incorrect accepted plans | Safe negative outcomes |
| --- | --- | --- | --- |
| 6 | 4/4 | 0 | 4/4 |
| 38 | 4/4 | 0 | 4/4 |
| 134 | 4/4 | 0 | 4/4 |

The [new scripted run](../../testdata/measurements/discovery-pressure-v1-compared-local.json)
also passes all 24 checks in 9.62 seconds without hosted calls. At 134 collections,
the lending lookup examines all 43 matching summaries (71,894 bytes) and returns
one schema after rejecting the misleading leaf names. Shipping reads one summary
(2,882 bytes). These are measured successful-search work, not a claim of constant
work at arbitrary catalog size. The model receives bounded schema evidence, not
the raw corpus; execution still verifies exact original record bytes/counts.

OpenAI Docs [structured-output guidance](https://developers.openai.com/api/docs/guides/structured-outputs)
informed separating schema compliance from semantic correctness: the new output
contract is measured against the same independent fixture oracle, not treated as
proof just because its JSON validates.

### Remaining limitations and next gates

- This is four supported questions repeated at three sizes, now inspected
  development data. It is not 12 independent questions or a production accuracy
  estimate. A fresh reserved suite must include questions without literal field
  names, semantic synonyms, indistinguishable schema shapes, output-side variants,
  and different domains before claiming generalization.
- `output_request_quote` is only a substring check. In the final shipping-carriers
  case, the quote described the filtered shipments, while `output_collection`
  correctly selected carriers. It is **not independent semantic verification**;
  a wrong entity remains possible despite structural validity.
- Missing-field negatives used all three probes. Ambiguous-source negatives at
  the first two rungs exhausted retries after dotted/guessed field names; only the
  last rung reached the two-schema comparison and returned `clarify`. Safe refusal
  is not evidence that the right reason was understood or helpfully explained.
- Exact-leaf filtering happens **after** finding a complete lexical anchor. If
  every component occurs in more than 64 collections, lookup refuses before
  inspecting schemas, even if the conjunction could be selective. Thus this
  repair does not remove common-vocabulary recall saturation. Next, measure this
  boundary separately and qualify a bounded intersection/exact-field routing
  approach; do not raise caps or silently truncate to claim scale.
  **Subsequent implementation:** [native conjunction fallback](CONJUNCTION_DISCOVERY_SCALING.md)
  addresses this cutoff for the required-field path. The original result and
  limitation above describe the compared-fields repair before that extension.
- Same-shaped alternatives and multiple relationship roles remain conservative
  refusals. Only declared single-field equality relationships, supported string
  predicates, record results and counts are covered—not arbitrary joins/grouped
  aggregates, automatic relationship discovery, or the full product vision.
- Raw execution still admits at most 16 slices, 32 files and 8 MiB. Broader data
  capacity and continuous-ingestion correctness remain separate gates. This patch
  does not qualify a 50-TB deployment or change the native-engine architecture plan.

### Reproduce the repair

Verification: nested-module `go test -mod=readonly -race ./...` and
`go vet -mod=readonly ./...` pass. The existing Compose relational suite and
100,000-entry metadata-search ladder pass in the
[regression log](../../testdata/measurements/discovery-compared-guards-regressions.log).
That log also preserves an initial guard-test failure: the test expected an empty
result for an unenrolled tenant, but the implementation correctly refused it.
After fixing only that new test expectation, the
[guard rerun](../../testdata/measurements/discovery-compared-guards-corrected.log) passes
full-anchor/exact-leaf filtering, tenant isolation, broad-search refusal,
provider-context copy isolation, compiler rejection, bounded retries, pending
coverage and stale-version admission checks. No runtime or hosted prompt change
followed the successful live accuracy run.

Use the local command below with `-e FILEPLANE_PRESSURE_COMPARED=1`. Hosted mode
also supplies the existing allowlisted model Compose override, `.env`,
`FILEPLANE_PRESSURE_MODEL=1` and `FILEPLANE_PRESSURE_MAX_CALLS=96`; leave the unrelated
`FILEPLANE_DISCOVERY_MODEL` and `FILEPLANE_RELATIONAL_MODEL` probes disabled.
For the additional local safety checks, run `TestComposeComparedDiscoveryGuards`
with `FILEPLANE_DISCOVERY_PRESSURE=1`; it makes no model calls. Preserve separate
 log/report paths rather than overwriting either baseline or this repair result.

## Local baseline and reproduction

The first [local report](../../testdata/measurements/discovery-pressure-v1-local-initial.json)
passes all 24 case/rung checks in 10.44 seconds, with zero model calls. Each rung
has four exact answers and four expected refusals under the scripted provider.
Published-card counts are 6, 38 and 134, all populated and ready. Controlled
lookup work is respectively 3/25/66 posting rows, 6/28/4 exact membership checks
and one returned card. The largest raw fixture reaches the executor's existing
32-file admission ceiling; these measurements do not relax that limit.

Nested-module race tests and static checks passed. The frozen live ladder is
scored separately from this scripted baseline.

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_DISCOVERY_PRESSURE=1 -e FILEPLANE_PRESSURE_MODEL=0 \
  qualification /fileplane.test -test.v -test.run '^TestComposeDiscoveryPressure$' -test.timeout=15m
```

Hosted execution additionally uses the existing allowlisted `compose.model.yaml`
and approved budget. Never print `.env` or resolve Compose configuration into
logs; use new output paths for each retained report.
