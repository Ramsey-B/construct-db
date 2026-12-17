> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Query accuracy under schema growth

2026-09-24. Status: implemented scoped-retrieval fix and development evaluation;
**not massive-scale or end-to-end distributed planner qualification**.

## Goal and first failure

The scaling requirement includes reliable natural-language queries as the number
and variety of collections grow. Increasing row counts alone cannot establish
that: metadata retrieval can omit the right fields long before execution fails.

The legacy planner ranked all tenant fields and selected its first 20 candidates
before applying the caller's scope. Competing schemas could consume that budget,
leaving the model without the requested fields even though they existed.

`SearchScopedPlannerFields` now applies cohort/collection membership before lexical
ranking, truncation and ancestor/sibling expansion. Description-seeded retrieval
uses the same scope and checks the expected catalog version. Collection membership
uses existing exact scoped summaries; unavailable or overflowing summaries refuse
with `catalog_incomplete`, rather than silently widening the context. This does
not replace authorization or prove semantic equivalence between different cohorts.
Planner version is `constrained-planner-v4-scope-first`; public APIs, prompts,
models and dependencies are unchanged.

## Evidence

The fixture retains three target records and adds 0, 24 or 96 competing schema
cohorts, each containing four records. Distractors repeat matching field names and
values, with distinct nested shapes. Every question explicitly selects the target
cohort. These are known development fixtures, not held-out tests.

| Additional cohorts | Old global retrieval retains required same-element fields | Deterministic exact cases | Live supported exact queries | Live missing-field case |
| --- | --- | --- | --- | --- |
| 0 | Yes | 12/12 | 3/3 | Wrong field proposed; server rejected it |
| 24 | No | 12/12 | 3/3 | Model refused, but with wrong reason |
| 96 | No | 12/12 | 3/3 | Correct `insufficient_context` refusal |

Deterministic cases exercise real retrieval, validation and database execution
with a golden provider: nine supported questions and three expected refusals per
rung, **36/36 total**. This is not a model score. A counterfactual test invokes the
old global search to reproduce the crowding failure without reverting production
code or paying for a known-bad model context.

Live evaluation used the existing `gpt-4.1-mini` configuration (response model
`gpt-4.1-mini-2025-04-14`), one attempt for each of four questions at each rung:
same-element arrays, independent array elements, exact decimals, and a missing
serial-number field. All nine supported plans matched both the normalized golden
query and exact executed count. The strict live total is **10/12, not a pass**:

- At zero distractors, the model compared the unrelated numeric `amount` field
  with string `ABC123`. Validation blocked execution as `invalid_proposal`.
  The new deterministic replay preserves this failure and ensures a blocked bad
  proposal is not credited as a correct model abstention.
- At 24 distractors, the model returned `unsupported_request` instead of the
  expected `insufficient_context`. This was a model refusal, not a validator save.
- At 96 distractors, the model returned the expected refusal. One trial per rung
  cannot establish that more schemas improve accuracy or quantify a stable rate.

No wrong count was executed in these runs. Validation of types and structure is
not proof of correct semantic binding: a wrong field of a compatible type remains
an important negative test to add.

Maximum serialized planner context was **1,714 bytes / four fields at every rung**
in both the deterministic ladder and selected live cases. This measures the
`Context` object, not the full provider request: system instructions and structured
output schema also consume tokens. All 12 live calls together used 20,670 input
and 1,624 output tokens. No new embedding pipeline or service was added.

Saved evidence:

- [Initial deterministic/race checks](../../testdata/measurements/schema-pressure-deterministic-v1.json).
- [Final ladder and wrong-field replay, race-enabled](../../testdata/measurements/schema-pressure-final-v1.json).
- [Live: zero distractors](../../data/planner-eval/planner-eval-20260924T221910.656973879Z.json).
- [Live: 24 distractors](../../data/planner-eval/planner-eval-20260924T222032.402546678Z.json).
- [Live: 96 distractors](../../data/planner-eval/planner-eval-20260924T222122.811241254Z.json).

The full root `go test ./...` and `go vet ./...` passed after the implementation;
the subsequently added test-only wrong-field replay passed with the final
race-enabled ladder. Separate membership tests cover quoted and empty collection
names, absent metadata, scope intersections, tenant isolation, out-of-scope seeds,
array expansion, stale versions and summary overflow. Live failures are retained;
passing unit tests do not override them.

## Reproduction

No credentials or model calls are needed for deterministic tests:

```sh
go test -race ./internal/records -run TestScopedPlannerMembershipAndSeeds -count=1
go test -race ./internal/planner -run TestSchemaPressure -count=1
```

Build the existing evaluator after changing code, then opt into paid calls using
the existing environment configuration:

```sh
docker compose --profile eval build planner-eval
docker compose --profile eval run --rm --no-deps -T \
  -e PLANNER_EVAL_SUITE=schema-pressure-v1 \
  -e PLANNER_EVAL_REPEATS=1 \
  -e PLANNER_EVAL_MAX_CALLS=4 \
  -e PLANNER_EVAL_CASES=same-element,independent-elements,exact-decimal,missing-field \
  -e PLANNER_EVAL_DISTRACTORS=24 planner-eval
```

Repeat separately with 0 and 96 distractors for a maximum of 12 selected calls.
The recorded runs used Docker context `colima-json-qualification`. The evaluator
exits nonzero for strict failures but still writes its JSON report. It sends
synthetic retrieved metadata, not golden answers or the raw fixture corpus.

## What this does not solve

- This slice exercises the legacy planner/DuckDB contract. It neither ports that
  planner to Doris nor qualifies the separate distributed collection executor.
  The [native engine decision](NATIVE_JSON_ENGINE_DECISION.md) remains unchanged.
- Caller-selected scope avoids autonomous collection discovery. An unscoped user
  question still needs bounded, authorized collection and relationship retrieval.
  This ladder does not test joins, misleading relationships, or multi-hop planning.
- The legacy catalog loader still loads tenant-wide metadata before filtering.
  Constant model context is **not** constant retrieval CPU, I/O or latency. Its
  existing 256-cohort / 10,000-field caps remain; scoped summary budgets can also
  cause refusal. These are not a scalable metadata architecture qualification.
- Field type/count cards remain conservative cohort-wide evidence; collection
  membership filtering does not magically produce collection-specific statistics.
- Small known fixtures and one live repeat do not establish held-out accuracy,
  concurrency capacity, drift robustness, or reliability at 50 TB.

## Next implementation gates

Progress: [indexed structural collection discovery](INDEXED_COLLECTION_DISCOVERY.md)
now implements the metadata-posting primitive and automatic lifecycle in the
experimental durable catalog. Model-driven probes, relationship discovery and
execution integration remain separate gates; the previous live score is unchanged.

1. Build on the existing durable collection catalog to retrieve authorized
   collection candidates, then fields and evidenced relationships, with explicit
   work/context budgets and pagination. Do not globally top-k fields and silently
   discard required collections. Return ambiguity or incomplete discovery when
   evidence cannot justify a complete answer.
2. Add hard negatives: competing meanings of same-typed fields, account-local IDs,
   common-value false links, missing relationships, and multiple plausible scopes.
   Measure collection/field/relation recall separately from model interpretation,
   server rejection and exact executed answers. Include unrelated domains and a
   held-out split; do not use refusals to hide supported-query failures.
3. Run complex join/aggregate questions through the chosen executor with independent
   goldens, duplicate/array correlation checks, coverage and snapshot evidence.
   Vary schema count separately from data volume, fan-out and concurrency; record
   metadata work and provider tokens as well as database cost.

These gates target scalable answer quality; more bulk-row throughput tests alone
cannot satisfy them. Task-specific, executable evaluation follows
[OpenAI's evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices),
without treating successful validation or a plausible answer as semantic accuracy.
