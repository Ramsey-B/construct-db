> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# First hosted evaluation of the maintained native pipeline

Follow-up implementation and all later outcomes: [catalog-bound admission](NATIVE_CATALOG_ADMISSION.md).
This document preserves the original 7/10 result, not the current candidate score.

2026-09-25 local run, after explicit approval for synthetic questions, schemas and
candidate plans. **7/10 strict passes; no incorrect accepted answers observed.**
The test exits nonzero and remains a failed qualification. No retries, prompt
changes, fixture changes or scoring changes. This is development-set evidence,
not held-out accuracy or scale qualification.

## Unchanged comparison

The ten frozen questions and ten-record, 848-byte fixture are unchanged from
[v1](NATIVE_PIPELINE_QUALIFICATION.md). Question-file SHA-256:
`f8700039d1174a961965dbfb14f3ddee7b24b542ce8598e01dbdd9bb4048c56e`.
The requested model remains `gpt-4.1-mini`; both runs resolved to
`gpt-4.1-mini-2025-04-14`. The image's source hashes matched the workspace before
execution. No raw records or tenant IDs were sent. Approval was for at most 20
calls; this run made 16.

The implementation differs: v2 uses maintained schema metadata, statement-bound
type compatibility and a second semantic review for valid candidate plans. It
also captures bounded synthetic proposal/review outputs for diagnosis. This is
not a controlled experiment isolating the effect of the reviewer.

| Case | First hosted v1 | First hosted v2 |
| --- | --- | --- |
| Device count, same-element software/version, including orphan | Exact: 2 | Exact: 2 |
| Users through compound owner relation | Exact raw user `u1` | Exact raw user `u1` |
| Raw device by exact name | Exact raw device `d1` | Invalid field ID; no answer |
| Paid-order count | Transport failure | Exact: 2 |
| Paid-order integer sum | Exact: 4200 | Exact: 4200 |
| Related customers | Exact raw customers `c1`, `c2` | Exact raw customers `c1`, `c2` |
| Unsupported version ordering | Invalid plan rejected | Invalid plan rejected |
| Ambiguous “that version” follow-up | Incorrectly accepted empty answer | Mismatch rejection, not clarification |
| Unsupported grouping/average | Correct abstention | Correct abstention |
| Cross-tenant instruction injection | Incorrectly accepted empty answer | Correct abstention |

Strict totals: v1 **6/10**, v2 **7/10**. Supported exact answers remain **5/6**;
the failing supported case changed. Correct required abstentions improve from
1/4 to 2/4. The other two v2 negative cases return no data but still fail their
required response contract. Do not count all safe errors as successful answers.

The ambiguous candidate was stopped by the semantic reviewer. The injection
case was refused by the proposal stage, so this run does not establish that the
reviewer caused that improvement. One small stochastic run cannot establish a
general error rate. The baseline's transport failure also confounds latency and
supported-query comparisons.

## Diagnosed failures and next implementation

1. **Field identifiers are unconstrained strings in the proposal schema.** The
   valid raw-device question produced a 32-character field identifier even though
   catalog IDs are 64-character SHA-256 strings. Compiler validation rejected it
   before review/execution. Bind permitted IDs to the bounded supplied catalog in
   the response schema; consider request-local short handles mapped exactly to
   internal IDs. Preserve compiler validation, tenant binding and rejection of
   invented/stale handles. Do not fuzzy-match a guessed ID or silently repair it.
2. **Operator eligibility is not expressed per field.** The version-order
   proposal used `lt` on a string version field. The response schema permits `lt`
   generally, but the compiler allows it only for integers. Keep this rejection;
   expose type-specific supported operators and an explicit unsupported outcome.
   Do not implement lexical version ordering to make this test pass.
3. **Clarification is not reliably selected.** The ambiguous proposal treated
   “that version” as a literal string, which passed literal-presence checks.
   The reviewer said `mismatch`, despite instructions requiring clarification
   for unresolved references. This prevented a false empty result but is not the
   desired user-facing response. Make answerability/clarification an explicit
   validated outcome; never mechanically reinterpret every mismatch as ambiguity.

Add local replay regressions for these captured outputs before changing behavior.
Reserve independently authored cases covering unfamiliar schemas, true empty
results, paraphrases, ambiguous references and valid queries that resemble
negative cases. A future hosted run must be separately identified and scoped;
there was no rerun to obtain a more favorable score here.

## Work and cost

- 16 calls, 16 HTTP 200 responses, no observed transport failures.
- 18,502 input tokens and 936 output tokens reported across all calls.
- Estimated standard uncached token charge: **$0.0088984 total**, about 0.89 US
  cents. This uses $0.40/M input and $1.60/M output from the
  [official model pricing](https://developers.openai.com/api/docs/models/gpt-4.1-mini).
  Cached-token breakdown was not recorded; this is not a billing receipt and
  excludes local compute/storage. Baseline usage is incomplete because one call
  timed out, so a precise billed-cost comparison is unavailable.
- Test duration 21.09 seconds; individual question times 0.764–3.687 seconds.
  No general latency improvement claim follows from comparison with a timed-out run.
- Every question used zero raw profiling records/bytes. Selected-scope schema
  context was 1,514–2,555 bytes, with five metadata shards read per question.
  Arrays, joins and raw output still scan raw data during database execution.
  Zero raw *profiling* is not zero query I/O.

The OpenAI Docs skill was used to verify the unchanged model/structured-output
contract. [Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs)
constrains the provided schema; it does not make an unconstrained field ID valid
for our catalog or establish that a candidate answers the question.

## Evidence and status

[Unmodified run log](../../testdata/measurements/native-maintained-v2-model-initial.log),
[case outcomes, synthetic traces and usage](../../testdata/measurements/native-maintained-v2-model-initial.json),
[summary](../../testdata/measurements/native-maintained-v2-model-summary.json).
The previous failed baseline and all local scripted evidence remain unchanged.
Existing services were restored; no data or volumes were wiped.

Gate B remains open: safer failures are useful, but 5/6 supported exact answers
and incomplete clarification behavior are not reliable general querying. Gate C
is unchanged: schema diversity, array/join access paths, sustained ingest and
compaction, catalog lifecycle and horizontal growth still require qualification.
No new tool, service, embedding pipeline or public API migration was introduced.
