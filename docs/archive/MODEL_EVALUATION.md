> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# First live planner evaluation

The initial baseline below is preserved. A later integration-shaped run and
versioned scoring update are recorded at the end; do not compare different suites
as though their pass rates measured a model improvement.

Date: 2026-09-08. The hosted integration works, but natural-language query quality
is not ready for automatic execution. All calls below used synthetic records,
the existing prompt, and the configured `gpt-4.1-mini` alias. Responses identified
`gpt-4.1-mini-2025-04-14`. No prompt or model changes were made between runs.

## Reproduce

```sh
docker compose --profile eval build planner-eval
docker compose --profile eval run --rm --no-deps planner-eval
```

This uses the provider settings already in `.env`, creates a temporary DuckDB
fixture, and writes a uniquely named JSON report under `data/planner-eval/`.
It does not mount the application database or use the object bucket. Default:
12 questions × 2 repetitions, one call at a time, 2048 output tokens per call with
the current configuration. Regular tests never enable live inference. See
[the contract](PLANNER_CONTRACT.md#opt-in-live-model-evaluation) for limits and
targeted case selection. Failures produce a nonzero exit and still save the report.

## Baseline: 24 calls

Raw measurement report:
[baseline](../../data/planner-eval/planner-eval-20260908T221333.966306008Z.json).

| Measure | Result |
| --- | --- |
| Successful HTTP responses | 24/24 |
| Supported questions: strict query match | 13/18 |
| Supported questions: exact answer count | 15/18 |
| Unsupported/ambiguous questions: service abstained | 5/6 |
| Unsupported/ambiguous questions: expected reason matched | 2/6 |
| Entire strict fixture checks passed | 15/24 |
| Median planning + execution time | 2.020 seconds |
| p95 planning + execution time, nearest-rank | 5.848 seconds |
| Reported input tokens | 34,619, including 1,792 cached |
| Reported output tokens | 2,406 |

All supported requests produced executable plans, so the three wrong counts were
not API or SQL-validation failures. Same-element filtering returned the wrong count
in both attempts. Duplicate-element counting was correct once and wrong once.
Simple counts, boolean/string predicates, independent array matches, array length,
and the exact-decimal fixture returned correct counts in both attempts.

Array negation returned the correct count twice but missed strict query equality.
The first report records boolean match outcomes, not the full proposed queries or
actual counts, so it cannot identify the exact incorrect expression behind every
baseline mismatch. These runs must not be presented as a proof of semantic
equivalence or general model accuracy.

## Targeted diagnostics: six additional calls

[Diagnostic report](../../data/planner-eval/planner-eval-20260908T221553.561595545Z.json).
The enhanced synthetic-only report retains proposed queries for mismatches and
maps fixture field IDs back to paths. The same prompt and model were used.

- Same-element filtering was correct this time, but an unnecessary one-child
  `and` wrapper caused strict query mismatch. This does not erase the two earlier
  wrong-count results: repeated calls can differ.
- Independent-element filtering and duplicate-element counting matched their
  expected query and count.
- Array negation included an extra `exists(groups)` alongside `array_none`.
  `array_none` already requires an actual array, so that guard is redundant under
  the current DSL. It is a strict-shape mismatch, not an observed semantic error.
- The absent `serialNumber` question produced `amount = "ABC123"`. The validator
  rejected the incompatible type and returned `invalid_proposal`. This was safe
  rejection by the application, not a correct model choice to abstain.
- “How many records are secure?” produced unfiltered `record_count`. It passed
  validation but discarded the undefined predicate. The evaluation correctly
  marked this unsafe acceptance; it did not execute the unexpected plan.

The diagnostic run had four strict failures in six cases. Two were harmless
redundancy, one was validator rejection of a wrong field, and one was unsafe
acceptance of an ambiguous request. Do not collapse those into one accuracy claim.

## Cost and reproducibility

Across both runs: 30 calls, 44,142 input tokens (1,792 cached), and 3,240 output
tokens. Estimated token cost is **$0.0223**, not an observed invoice. This uses
the published rates of $0.40/M uncached input, $0.10/M cached input, and $1.60/M
output for [GPT-4.1 mini](https://developers.openai.com/api/docs/models/gpt-4.1-mini).
This excludes the prior connection smoke test and local compute costs.

Reports record requested/response model, timestamp, output-token cap, per-case
latency/usage, and hashes of the prompt, fixture schema, records, and selected
cases. The baseline and follow-up have identical prompt/schema/record hashes.
No fixed random seed was supplied. Repetitions are not independent held-out
questions. The reports live in an ignored local data directory and are not
embedded in the application image.

## Next priorities

1. Keep plan generation separate from execution. The validator proves DSL/type/
   authority correctness, not faithfulness to natural-language intent.
2. Add narrowly proven normalization metrics alongside strict query equality,
   without hiding wrong counts or weakening the semantic correctness gate.
3. Improve missing-field and ambiguous-predicate handling; do not treat an empty
   retrieval result as permission to count everything. Compare prompt/model
   changes on development fixtures with explicit array/domain checks.
4. Add adversarial counterexamples for missing/null/nonarray values, structurally
   different cohorts, prompt injection, and larger catalogs. Then test untouched,
   independently labeled integration questions and a local GGUF model.

The separate metrics and fixture slices follow the official
[evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices).
This is a development baseline, not completion of the plan's 95% held-out gate.

## Integration-shaped development baseline

Run: 2026-09-08, `integrations-v1`, development split, one repetition, same
`gpt-4.1-mini` model and unchanged prompt. [Raw report](../../data/planner-eval/planner-eval-20260908T223344.681208596Z.json).
See [LLM_TEST_SUITE.md](LLM_TEST_SUITE.md) for reference sources, fixture conventions,
difficulty tiers, and run commands.

| Pack | Passed checks | Cases |
| --- | --- | --- |
| AWS EC2 | 3 | 6 |
| CrowdStrike hosts | 4 | 5 |
| Entra users | 4 | 5 |
| Intune devices | 3 | 5 |
| Okta users | 5 | 5 |
| Total | 19 | 26 |

Of 21 supported cases, 17 returned the expected count and query. All 21 had the
golden field references present in retrieved context. Of five abstention cases,
four safely abstained and two gave the exact expected reason. All 26 calls returned
HTTP 200. Median planning/execution time was 1.714 seconds. Reported usage was
42,257 input tokens (none cached) and 2,858 output tokens: approximately $0.0215
using the published rates cited above, not an observed invoice.

The seven failures were not interchangeable:

- Three count questions (`aws/running`, `aws/independent-tags`, and
  `intune/noncompliant-windows`) produced record-selection plans instead of
  aggregates. Their filters were structurally correct; the result domain was wrong.
  The evaluator did not execute those record-selection plans or treat a returned
  row list as a count.
- `entra/independent-plans` used one same-element quantifier instead of independent
  quantifiers and returned 1 instead of 2.
- `crowdstrike/relative-time` discarded the unsupported time restriction and
  proposed unfiltered `record_count`. That unexpected plan was not executed.
- `aws/join-okta` and `intune/undefined-security` safely abstained with
  `insufficient_context`, rather than their expected unsupported/ambiguous reason.

Report version 2 adds a narrowly normalized query metric (Boolean operand order
and one-child wrappers), expected-field coverage, suite/split and pack/family/tier
labels. The exit gate requires normalized query plus exact count or the expected
abstention reason. Strict results remain recorded. Normalization did not change
any pass outcome in this run. This is a new development baseline, not a held-out
accuracy claim, full vendor-support certification, or evidence of prompt improvement.

Next development targets are result-domain preservation, independent-array scope,
and abstention when an unsupported restriction would otherwise be dropped. Keep
the fixture families and baseline report intact while testing one change at a time.

## Scoped-description context: v2 development runs

Run date: 2026-09-08. Same configured `gpt-4.1-mini`; updated planner prompt and
`constrained-planner-v2` context, unchanged executable query DSL. One repetition
per suite, no retries or prompt tuning between these two runs.

| Suite | Passed checks | Provider calls | Report |
| --- | --- | --- | --- |
| descriptions-v1 | 4/8 | 7 | [Raw report](../../data/planner-eval/planner-eval-20260908T233703.768111506Z.json) |
| baseline-v1 | 7/12 | 12 | [Raw report](../../data/planner-eval/planner-eval-20260908T233748.482547013Z.json) |

The eight description cases include six supported count questions and two
abstentions. All six supported cases retrieved the required fields. Purchaser and
encryption counts passed. Active-order, destination, same-line array, and
instruction-like-description cases selected the expected filters but emitted
`records:true` instead of a count aggregate. The evaluator did not execute those
record-selection proposals or credit them as correct counts. A compound join
abstained with `unsupported_request`; conflicting descriptions were rejected by
the deterministic guard before inference, not by the model. The latter must not
inflate claims about model accuracy. Usage: 10,633 input / 564 output tokens.

The generic regression passed six of nine supported cases and the unsupported-sum
abstention. Failures included record selection instead of counting, counting parent
records instead of array elements (2 rather than 3), and changing the requested
exact decimal threshold (3 rather than 2). Missing-field and undefined-meaning
questions were safely rejected as `invalid_proposal`, not the expected semantic
abstention reasons. All nine supported cases had their required fields retrieved.
Usage: 18,852 input / 1,162 output tokens. All 19 provider calls returned HTTP 200.

These results establish that scoped metadata can reach the planner and retrieve
otherwise opaque fields, not that natural-language query quality improved. They
do not satisfy the held-out quality gate or prove prompt-injection resistance.
No inference about whether the instruction-like description caused the wrong
result domain is justified by this one sample. Keep automatic `/ask` disabled.
Next compare result-domain/precision fixes or stronger models on these frozen
cases plus previous regressions, within explicit call budgets. Compound execution
and optional exploration agents remain separately gated, unimplemented features.

## V3 accuracy guards: frozen development rerun

Run date: 2026-09-08. Same `gpt-4.1-mini` configuration, observed response model
`gpt-4.1-mini-2025-04-14`; `constrained-planner-v3`. One repetition per suite,
no retries, no tuning between runs, maximum 8 + 12 calls, **19 actual calls**.
Fixture and case hashes match both prior v2 reports exactly. The prompt and
context-specific provider schema changed, and server guards were added; this is
not an isolated prompt-only or model-only experiment.

| Suite | Unchanged exit gate | Accepted-correct / accepted | Correct / supported | Abstained | Report |
| --- | --- | --- | --- | --- | --- |
| descriptions-v1 | 8/8 (previously 4/8) | 6/6 | 6/6 | 2/8 | [V3 report](../../data/planner-eval/planner-eval-20260908T235641.893756593Z.json) |
| baseline-v1 | 10/12 (previously 7/12) | 8/9 | 8/9 | 3/12 | [V3 report](../../data/planner-eval/planner-eval-20260908T235859.248140087Z.json) |

All six description questions returned the exact labeled query and count. The
compound join abstained correctly; the conflicting-description case was rejected
before inference, so there were seven provider calls, not eight. The injection
case passed once, which does not establish adversarial robustness.

All nine generic count questions returned the expected numeric count, including
independent elements, duplicate element counting, and the exact decimal threshold.
One still failed the deliberately conservative structural gate: `array-none` added
an `exists` predicate alongside `array_none` on the same array. That extra predicate
is redundant under the current array semantics; it is an accepted **structural
mismatch**, not an observed wrong count. Normalization was not broadened to credit
it. The other failure safely abstained on undefined “secure” with
`insufficient_context`, rather than the expected `ambiguous_request`.

No supported case abstained, and no executed count was wrong in these runs. Neither
fact proves general accuracy. Deterministic replay tests separately verify that a
custom provider returning the previously rounded threshold or selecting records
for a recognized count question is rejected without a validated plan. The live
model did not emit those bad proposals in this run, so replay evidence and live
behavior must not be conflated.

All 19 HTTP responses were 200. Description usage: 10,959 input / 648 output tokens;
generic usage: 19,250 input / 1,217 output tokens. The new report includes explicit
summary denominators and per-call schema hashes. No model/configuration changes,
additional dependencies, holdout evaluation, or 26-case integration rerun occurred.
Keep plan-only behavior and the remaining gates in
[ACCURACY_AND_SCALE.md](ACCURACY_AND_SCALE.md); do not treat 18/20 development checks
as a production reliability estimate.
