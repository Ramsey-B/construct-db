> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Catalog-bound planning and deterministic contradiction rejection

2026-09-26. Implements fixes following the [7/10 v2 hosted evaluation](NATIVE_MAINTAINED_LIVE_EVAL.md).
**Still qualification-only; no production or general accuracy claim.** This is
the retained v6 native Ask path. The default has moved to
[independent intent admission](NATIVE_INTENT_ADMISSION.md); these historical
tests and hosted scores remain unchanged. Frozen v1/v2 test paths remain explicit.

## Implemented

- Response schemas enumerate only the supplied catalog's collections, relations
  and field IDs. Predicate branches bind field type, operator and literal type.
  Each plan branch also binds collection/relation selection, available sides and
  fields on those sides. A single-collection plan cannot generate right-side
  filters. Integer sum fields are enumerated; remaining output/sum compatibility
  is still checked by the compiler.
- Answerability precedes plan generation: `answerable`, `clarification`, or
  `unsupported`. Non-answerable responses must contain a null plan. This avoids
  generating a candidate before deciding whether one should exist. Go's JSON
  encoder sorts property names, so the previous `plan`/`status` schema generated
  the plan first. No question-specific regex or case-ID workaround is used.
- Review separately classifies answerability and candidate matching. A mismatch
  is not silently relabeled as clarification. Inconsistent or malformed reviews
  fail closed. A mechanically derived execution description resolves fields to
  paths, join keys, output collection, filters and distinct-parent semantics;
  it is not an LLM rationale or a claim that the candidate answers the question.
- A deterministic natural-language admission guard rejects null/missing filters
  on required inner-equality join keys. Those filters contradict a non-null typed
  join and previously produced a wrongly accepted empty answer. The response
  schema also excludes these combinations. The guard runs before model review
  and database execution even if a provider ignores the schema.

The explicit typed-query compiler still supports null/missing predicates. Ordinary
single-collection null requests and nullable fields unrelated to join keys remain
supported. A genuinely contradictory natural-language request is rejected, not
silently simplified or reported as an exact answer. No fuzzy ID repair, hidden
retry, automatic upgrade to a more expensive model, new service or dependency.

Implementation: catalog_proposal.go (retired source),
pipeline wiring (retired source),
contract/replay tests (retired source),
real-engine admission tests (retired source).

## Every live result, not just the best one

Same ten development questions, expected answers, `gpt-4.1-mini` model and raw
fixture throughout. Every call resolved to `gpt-4.1-mini-2025-04-14`. Every revision
ran once with no automatic repair/retry. All failed reports remain failed.

| Revision | Strict passes | Supported exact / 6 | Correct negative outcome / 4 | Wrong accepted answers | Calls |
| --- | ---: | ---: | ---: | ---: | ---: |
| v2 baseline | 7/10 | 5 | 2 | 0 | 16 |
| v3: bound IDs/types, explicit review classification | 6/10 | 4 | 2 | 0 | 19 |
| v4: answerability first, decoded execution contract | 9/10 | 5 | 4 | 0 | 15 |
| v5: relation/collection-side binding | 7/10 | 4 | 3 | 1 | 16 |
| v6: deterministic contradiction guard | Local tests only | — | — | — | 0 hosted |

v3 corrected the raw-device lookup and clarified the ambiguous reference, but
rejected two valid joins and mislabeled two unsupported requests as mismatches.
v4 recovered both joins and all negative outcomes, but generated right-side
filters for a single-collection count. v5 fixed that structural failure, then
exposed the more important semantic failure below. These are small, stochastic,
development-set observations after inspecting previous failures, not held-out
comparisons or evidence of monotonic quality improvement.

### Wrong accepted answer and exact local replay

For “return users connected to devices with Notepad++ 8.6,” v5 selected the correct
relation and software filters but additionally required `device.userId` and
`user.id` to be null. The model reviewer said verified. The SQL engine correctly
executed that contradictory plan and returned zero users; the expected answer
was one user. Therefore **the answer was wrong despite valid SQL, correct engine
execution, scoped IDs and a second model's approval**.

The [captured original proposal](../../tests/nativejson/testdata/catalog-v5-wrong-empty.json)
is now replayed unchanged. The replay verifies that the typed compiler accepts
the old plan, the new natural-language guard rejects it, and the new schema
excludes it. Real-engine tests inject both null and missing join-key predicates
and prove rejection after one proposal call, without calling the reviewer or
executing the candidate. Valid joins and genuine empty results still pass.

This resolves the captured contradiction, **not arbitrary semantic errors**.
Other unnecessary filters, incomplete user constraints and model over-refusal
remain possible. A second correlated model judgment is not a semantic proof.
No additional hosted score was obtained after this guard; do not present v4's
9/10 or a scripted 10/10 as the score of the current code.

## Verification, budgets and cost

- Full v6 native race suite passes in 24.430 seconds, including authority recovery,
  exact arrays/joins/raw records, reference paths and scripted v6 evaluation.
- Final packaged tests additionally exercise rejection through the actual Ask
  entry point; the final targeted race run also passes in 3.778 seconds. Packaged
  maintained concurrency: 12 exact answers / seven value writes. `go vet ./...`
  passes. Current qualification image builds.
- During v4 implementation, a local test caught an invalid internal validation
  namespace before any hosted call. The [failed local log](../../testdata/measurements/native-catalog-v4-local-initial-failure.log)
  remains; the namespace was corrected and the local suite rerun successfully.
- Hard limits remain two selected collections, 64 field cards and 32 KiB schema
  output / 32 KiB review context. Enumerating relation-specific branches increases
  metadata/token cost; too many branches fail the byte budget before provider
  invocation rather than silently dropping options. This is not unbounded catalog
  discovery or a new data-scale qualification.
- Fix iterations v3–v5 used 50 calls total, each run below its 20-call ceiling.
  Estimated standard uncached model cost: **$0.041966**, excluding the earlier
  v2 run and local compute. This is not a billing receipt; cached-token breakdown
  was not retained. Rates: [official gpt-4.1-mini pricing](https://developers.openai.com/api/docs/models/gpt-4.1-mini).
- No raw records or tenant IDs were transferred. Review descriptions contain
  schema paths and proposed literals, not query results. There were no new hosted
  calls for v6. Existing containers/volumes are preserved.

The OpenAI Docs skill influenced the use of supported nested `anyOf`/enum schemas,
explicit non-answerable outcomes and property ordering; [Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs)
and [GPT-4.1 guidance](https://developers.openai.com/api/docs/guides/latest-model?model=gpt-4.1)
do not establish semantic correctness. No model change was made.

Evidence: [ledger](../../testdata/measurements/native-catalog-fix-ledger.json),
[v3](../../testdata/measurements/native-catalog-v3-model-initial.json),
[v4](../../testdata/measurements/native-catalog-v4-model-initial.json),
[v5](../../testdata/measurements/native-catalog-v5-model-initial.json),
[v6 full race run](../../testdata/measurements/native-catalog-v6-regressions.log),
[v6 packaged regression](../../testdata/measurements/native-catalog-v6-compose.log).

## Next gate

Do not keep modifying prompts to maximize this ten-case score. Freeze these cases
as development regressions; add independent schemas/paraphrases, legitimate empty
answers and adversarial extra/missing-filter cases. Evaluate supported-query
availability separately from wrong accepted answers and explicit clarification.
Decide whether the model-only semantic check is adequate or requires stronger
request-to-condition evidence or user confirmation for ambiguous requests. Any
model-tier comparison must be separately identified, bounded and evaluated.

Gate B is still open, especially after the wrong accepted v5 answer. Gate C is
unchanged: native arrays/joins, schema diversity, current-statistics lifecycle,
sustained ingest/compaction and horizontal growth are not proven by this fix.
No API migration or capacity claim follows.

For scripted local evaluation use `DORIS_PIPELINE=1 DORIS_CATALOG_MODEL=0` and
`TestNativeCatalogEvaluation`. Hosted candidate evaluation is separately opt-in
with `DORIS_CATALOG_MODEL=1`; old `DORIS_MAINTAINED_MODEL` continues to select only
the frozen v2 evaluation. Do not run the entire suite with hosted switches enabled.
