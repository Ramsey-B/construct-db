> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Independent intent admission: qualification v7

Historical v7 contract and evidence. The current v10 implementation and latest
hosted results are in the [accuracy and growth checkpoint](NATIVE_ACCURACY_SCALE_CHECKPOINT.md).

2026-09-26. Addresses the wrong-answer path exposed by the
[v5 catalog evaluation](NATIVE_CATALOG_ADMISSION.md). Default **native qualification
adapter** only; no public API cutover, production qualification or scale claim.

## Change in responsibility

The previous model generated a physical query plan and a reviewer saw that plan
before approving it. Both accepted a contradictory join that returned zero users
instead of one. v6 blocked that exact contradiction; v7 changes the broader
admission boundary:

1. Read the same bounded maintained catalog. Replace long field hashes with
   request-local aliases; retain exact collection names, paths, types, array
   ancestry and declared relationships. No records, tenant IDs or value samples
   are added to model context. Aliases are not durable IDs or authorization.
2. Ask for a minimal intent: output collection, mode, required relationship,
   optional sum field and filters with verbatim source excerpts. No model-supplied
   left/right sides or join-key expressions.
3. Go resolves aliases, determines sides/output, binds the declared relationship,
   validates every filter and compiles against the original trusted catalog.
   Unknown/unreachable fields, invalid types, unsupported plans and contradictory
   inner-join null/missing conditions fail before execution.
4. Independently interpret the **original question and catalog again**. This call
   never sees the first interpretation, its explanation, SQL, result rows or
   verdict. Both interpretations undergo identical server validation. There is
   no model-generated `verified` decision to trust.
5. Compare canonical plans. Predicate ordering and exact duplicate predicates are
   ignored; output entity, scope, relationship, mode, sum field, every operator
   and literal must agree. A mismatch returns `ErrIntentDisagreement` and executes
   nothing. No automatic repair, retry, predicate deletion or silent fallback.
6. Execute one typed database query after agreement. Return only database-produced
   data under the existing exactness, type-coverage and result-budget checks.

At most two model calls per question; first-call refusal/invalid output ends
early. A second-call refusal, malformed response or transport failure also
executes nothing. The model remains `gpt-4.1-mini` for comparable evaluation; no
automatic upgrade, added service or new dependency.

## Grounding and limitations

String/integer literals must occur at token boundaries inside each verbatim
evidence excerpt. This is stronger than merely finding the literal somewhere in
the question, but **an excerpt is not proof of entailment or correct field choice**.

Null/missing and boolean filters previously skipped literal grounding. They now
require an exact excerpt in the narrow form `<field leaf> is <value>`,
`<field leaf> = <value>`, or `<field leaf> equals <value>`, case-insensitively.
Values are `null`, `missing`, `true` or `false` as appropriate. For example,
`optional is null` is distinct from `optional is missing`. The rest of the
question still requires model interpretation. Vague wording such as “unknown”
does not silently become null or missing. This deliberately over-refuses some
valid paraphrases; explicit clarification/parameter binding remains future work.

Two calls to the same model are **not statistically independent**. They can
produce the same wrong interpretation, omit the same condition, misunderstand
negation or quote the wrong clause. Agreement reduces candidate-anchoring risk;
it does not prove semantic correctness. No assertion of broad accuracy follows
from successful scripted tests. Empty database results are allowed only after
normal admission and coverage checks; refusal is never an empty complete answer.

The existing two-collection/64-field/32 KiB model-context budget remains. Short
aliases reduce context size without embedding rows. This does not establish
large-catalog retrieval quality, query scan economics, 50 TB capacity or horizontal
throughput. Array and join execution remain the raw-JSON correctness baseline;
eligible scalar aggregates retain their native-column path.

## Verification and model-evaluation status

- Offline race-enabled native module tests and `go vet` pass.
- The ten frozen development cases pass with deterministic providers against the
  real native engine. This is a plumbing oracle, **not an LLM score**.
- Nine additional scripted real-engine controls cover null/missing, true/false,
  string equality, a legitimate zero match, byte-exact raw output, integer `gt`,
  and an exact sum of `9007199254740998` beyond float64's exact-integer range.
- Admission controls reject added/omitted filters, changed output collection,
  malformed responses, transport failure, invented evidence, unreachable aliases,
  wrong types and contradictory join keys without executing. Tests assert that
  the second call receives the original input, not the first candidate.
- Historical v1, v2 and v6 contracts remain explicitly selectable in their own
  tests; they are not silently relabeled as v7.

Retained evidence: [combined race-enabled regression log](../../tests/nativejson/testdata/measurements/native-intent-v7-regressions.log)
(23.785 s), [Compose scripted run](../../tests/nativejson/testdata/measurements/native-intent-v7-compose.log)
(1.83 s), and [machine-readable baseline report](../../tests/nativejson/testdata/measurements/native-intent-v7-compose.json).
Times are local test durations, not performance or capacity benchmarks.
The [final rebuilt Compose image also passes](../../tests/nativejson/testdata/measurements/native-intent-v7-compose-final.log)
after clarifying that explicitly requested equality filters on join keys remain
allowed. Image: `sha256:e0e320dd2bbbedc1d29b7f3c9a1d0209661041fa0f845b69d6eb7f3acb08f316`.

The initial v7 hosted run was blocked by auto-review before execution because
it transmits schema metadata and questions to OpenAI. No bypass or retry occurred.
The user subsequently approved one run of the same ten synthetic questions,
at most 20 calls to `https://api.openai.com/v1`, using `gpt-4.1-mini` and the existing
environment key. It incurs API charges but sends no stored records or tenant IDs.
The [approved v7 run](../../tests/nativejson/testdata/measurements/native-intent-v7-model-initial.json)
scored 9/10: all six supported answers exact, three correct negative outcomes,
no wrong accepted answer, and one invalid string-ordering proposal rejected.
Later challenge failures and fixes are preserved in the checkpoint above.

## Reproduce

Use the existing native Compose stack and isolated qualification image. Locally:

```sh
cd tests/nativejson
DORIS_PIPELINE=1 go test -race -count=1 -run '^TestNativeIntentEvaluation$' -v .
go test -race -count=1 -run '^TestIntent' .
```

Configure the existing local SQL/load/PostgreSQL endpoint variables as needed.
`compose.pipeline.yaml` defaults `DORIS_INTENT_MODEL=0`; the new hosted opt-in
does not inherit any historical evaluation's switch. Keep hosted testing bounded
and separately authorized. Never print credentials or full provider envelopes.

Next: run the pending live comparison after authorization, then freeze a broader,
separately versioned semantic challenge suite before model evaluation. Measure
wrong accepted answers, correct answers, false refusals, clarification quality,
tokens and latency separately. Include metamorphic rewrites, quoted/distractor
values, negation, joins with orphans/fanout, arrays, unfamiliar domains, missing
context and unsupported requests. Agent-authored challenge cases are not an
independent holdout; do not label them as one. Gate B remains open.

Implementation: intent.go (retired source),
admission and exactness tests (retired source),
versioned evaluation harness (retired source).

The OpenAI Docs skill informed the strict response-schema contract and the
separation between schema conformance and semantic correctness, following
[Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs).
Evaluation keeps development failures and separates model behavior from scripted
plumbing checks, consistent with [evaluation best practices](https://developers.openai.com/api/docs/guides/evaluation-best-practices).
