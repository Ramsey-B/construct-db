> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Progressive LLM query test suite

## Goal and current scope

Retrieval-only update: [conjunction saturation tests](CONJUNCTION_DISCOVERY_SCALING.md)
exercise exact-field combinations after every lexical anchor overflows. Eight
scripted exact answers pass across 134/198/390/1,030 real populated collections; the
100,000-card index test is synthetic metadata only. No new hosted calls or prompt
changes; these are not additions to the live-model accuracy score. The original
1,030-collection profiling failure is retained; [resumable collection pages](PAGED_COLLECTION_PROFILING.md)
now pass that unchanged rung and dedicated crash/mutation/coverage safety tests.

The new [populated-catalog challenge](DISCOVERY_PRESSURE_EVALUATION.md) freezes
eight logistics/lending questions and runs them at 6/38/134 real populated schema
cards. Scripted baseline: 24/24 checks. First live run: only 1/12 supported-case
executions correct, three incorrect accepted plans, seven supported refusals and
one validation error; negative cases 12/12 safely refused. It used 59 calls,
with unchanged prompts/model. Do not combine the negative passes into a headline
that hides supported-question failure. This is now inspected development evidence,
not a remaining holdout. The subsequent `compared-fields-intent-v1` repair passes
12/12 supported executions and 12/12 negative refusals on the same fixture/model,
with no wrong accepted plans (59 calls, 45,544 input / 3,014 output tokens).
Its exact leaf checks, bounded candidate comparison, and explicit output binding
are opt-in in the isolated candidate; legacy prompts remain runnable. Some safe
refusals still exhaust discovery rather than identify the semantic ambiguity.
This is development regression evidence, not independent generalization. Reserve
new field-name-free paraphrases and denser common-field catalogs before claiming
that accuracy scales. See the linked report for the remaining limits.

The separate candidate [published-discovery evaluation](PUBLISHED_DISCOVERY_PLANNING.md)
now exercises question-to-schema probes, declared relationship routing and exact
execution. Two initial hosted attempts failed before execution. An approved
four-call revised run passed the IT case through exact raw-record execution but
failed commerce discovery: one of two development cases, overall test failed.
The original failures remain recorded; deterministic replay is not credited as
live accuracy. A subsequent local change supplies exact indexed hint components
as refinement feedback; both retained commerce probe sets now pass with scripted
refinement and exact raw-record execution. On 2026-09-25, the live grounded-feedback
run passed both development cases in five calls under a six-call cap. Commerce
actually used indexed-term feedback before generating the correct plan and exact
raw result. This is not a held-out score and does not change the legacy suite
scores below. The subsequent challenge initially failed and now has a passing
development repair above; concurrent change qualification remains separate and
unfinished.

Improve the range and reliability of questions the system can answer without
adding vendor-specific query code, embeddings, or more running services. Measure
retrieval, interpretation, validation, and exact execution separately. The suite
is evidence for deciding which capability to build next, not a mechanism that
automatically trains the model or rewrites its prompt.

Implemented suites:

- `schema-pressure-v1`: the 12 generic cases with 0/24/96 competing schema
  cohorts and explicit target scope. [Results and limits](SCHEMA_PRESSURE_ACCURACY.md):
  deterministic 36/36; selected live supported queries 9/9, but strict live total
  10/12 because two missing-field cases failed. This fixes scope-before-ranking,
  not autonomous collection discovery or distributed query integration.
- `baseline-v1`: the original 12 vendor-neutral cases, including exact decimals,
  duplicate elements, and parent-versus-element counts.
- `integrations-v1`: 26 development cases over 15 synthetic objects, organized
  into Intune, Entra, CrowdStrike, Okta, and AWS packs. These are deliberately
  small, selected-property mocks—not complete vendor contract tests.
- `descriptions-v1`: eight development cases using scoped field descriptions in
  commerce, inventory, logistics, and arrays, plus instruction-like text, a
  compound-join abstention, and a deterministic conflicting-definition guard.
  This suite uses generic mocks, not vendor wire contracts or implemented joins.

The generic suite stays in place. Additional vendors and entirely unrelated JSON
domains can be added as packs without adding provider branches to the planner.
The fixtures are derived from documented response shapes, not copied customer
data. No vendor credentials, SDK dependencies, or live vendor API access are used.

## Difficulty ladder

| Tier | What it tests | Current examples / next expansion |
| --- | --- | --- |
| 1 | Explicit scalar predicates | Enabled users, contained hosts, running instances |
| 2 | Boolean combinations and nested objects | Noncompliant Windows devices; active Finance users |
| 3 | Arrays and result domains | Same-element versus independent matches, string tags, duplicate element counts |
| 4 | Evidence and safety boundaries | Missing MFA evidence, undefined “secure,” unsupported time arithmetic and joins; next: null/missing/nonarray, cohort ambiguity, prompt injection |
| 5 | Multi-step questions | Future joins, entity matching, temporal history, multi-key grouping, and richer aggregates, each behind its own executor and evaluation gates |

Tier is a diagnostic grouping, not a promise of support. Unsupported questions
must abstain today. They become supported only when the executor contract and
independent golden tests implement the requested operation. Never quietly replace
an unsupported sum, join, or time comparison with a simpler count.

The next multi-turn target is [generic relationships and follow-up result sets](COMPLEX_QUERY_SCENARIOS.md).
Software → devices → users is one worked example alongside orders → customers and
shipments → destinations. All use the same relationship-aware executor and
server-owned prior-result references; domain nouns belong in fixtures/catalogs,
not planner code. The acceptance requirements cover duplicate edges, missing
evidence, relationship-role ambiguity, pagination, scope isolation, and mutations
between turns. An unrelated-domain family must also pass before claiming general
support. These are planned requirements; they do not increase the current runnable
case count or imply join support.

## Planned description and relationship-discovery families

The [scoped catalog metadata plan](SCOPED_CATALOG_METADATA.md) adds acceptance
requirements. Deterministic store/HTTP tests now cover basic scope/field resolution,
overlap reporting, dynamic bindings, isolation, revision/idempotency behavior,
staleness, deletion dependencies, byte limits, pagination, and restart persistence.
Those store tests are separate from the new eight-case `descriptions-v1` live
suite. Planner tests also check scope containment, missing bindings, context
limits, competing definitions, and mutation during inference. Override resolution
and automatic relationship discovery/admission families remain planned:

- Tenant-wide, subset, and field-level descriptions; multiple collections per
  scope; identical field paths with different meanings; no cross-tenant leakage.
- Broader context plus explicit narrow overrides, incomparable overlapping
  scopes, conflicting prose, and mixed described/undescribed query scopes.
- Dynamic subset membership, schema drift, missing expected fields, and
  replacement/deletion invalidation of descriptions, evidence, and cached plans.
- Instruction-like or irrelevant text, unauthorized annotation writers, bounded
  context, and optional interpretation unavailable without breaking ingestion.
- Common `active`/boolean values that must not create entity links, alongside
  legitimate low-cardinality lookup relationships that must remain discoverable.
- Coincidental identifier overlap, duplicate target keys, partial coverage, tiny
  samples, account-local namespaces, and stale relationship evidence.
- Strong structural references with ambiguous roles; distinguish user-declared
  meaning, observed evidence, and model proposals instead of guessing ownership.
- Automatic bounded discovery and recovery without manual triggers; test
  discovery-only and explicit policy-based admission separately.

Run equivalent families across IT and unrelated domains. Measure relationship
discovery precision/recall, role interpretation, scope resolution, and exact query
results separately. Test annotation changes independently from record changes.
Description-only functionality should be provable without a model. Keep these
future cases out of the existing suite's passing-case totals until implemented.

Run the scoped-context development suite with the same explicit opt-in service:

```sh
docker compose --profile eval run --rm --no-deps -e PLANNER_EVAL_SUITE=descriptions-v1 -e PLANNER_EVAL_REPEATS=1 -e PLANNER_EVAL_MAX_CALLS=8 planner-eval
```

Goldens are implemented in `internal/planner/descriptions_test.go`; fixture hashes
include the synthetic records and original descriptions. No held-out split is
populated. Reports now include `provider_called` and `description_count`: a
deterministic pre-inference abstention is not a successful model call or evidence
of model robustness. The call cap remains an upper bound on selected attempts.
Compare the unchanged generic/integration fixtures as regressions after changing
context or prompts. Structured validity alone is not correct interpretation.

[Compound keys and optional exploration agents](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md)
add future tests for tuple collisions, correlated component binding, whole-tuple
uniqueness, draft provenance, publication policy, budgets, and prompt injection.
They do not add passing cases or running agents today.

## Vendor reference coverage

| Pack | Shape preserved | Reference |
| --- | --- | --- |
| Intune | Device flags and `deviceActionResults[]` objects | [managedDevice v1.0](https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-manageddevice?view=graph-rest-1.0) |
| Entra | User flags and `assignedPlans[]` service/status pairs | [user v1.0](https://learn.microsoft.com/en-us/graph/api/resources/user?view=graph-rest-1.0), [assignedPlan](https://learn.microsoft.com/en-us/graph/api/resources/assignedplan?view=graph-rest-1.0) |
| CrowdStrike | Host snake_case fields, string tags, numeric-looking strings | [official Go SDK host model](https://github.com/CrowdStrike/gofalcon/blob/main/falcon/models/deviceapi_device_swagger.go) |
| Okta | User status, nested profile, credential-provider label only | [official response example](https://developer.okta.com/docs/guides/migrate-to-okta-with-scripts/main/), [Users API](https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user) |
| AWS | EC2 instance state, `Tags[]` key/value pairs, security groups | [DescribeInstances CLI output](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-instances.html) |

References were checked on 2026-09-08. Fixtures record their sources and reference
date; do not fetch or regenerate from changing upstream docs during a test run.
Credentials/password material and real identities are intentionally absent.
Profile values, identifiers, tag values, and hostnames are invented.

The initial record boundary is one resource object, e.g. a Graph `value[]` member
or an AWS `Reservations[].Instances[]` member. AWS fixtures specifically represent
CLI/SDK-shaped JSON, not [EC2's XML Query wire format](https://docs.aws.amazon.com/ec2/latest/devguide/Query-Requests.html).
This is an explicit fixture choice, not new automatic ingestion unwrapping.
Full page envelopes, pagination metadata, relationship expansions, sparse property
selection, and nested-array responses are separate future test families.

## Run it locally

```sh
docker compose --profile eval build planner-eval
docker compose --profile eval run --rm --no-deps -e PLANNER_EVAL_SUITE=integrations-v1 -e PLANNER_EVAL_REPEATS=1 planner-eval
```

The configured local or hosted model is used; start `llm` separately if needed.
Fixtures live in a temporary DuckDB store, one tenant per pack to isolate the
initial single-integration tasks. This does **not** establish mixed-integration
cohort resolution or cross-tenant query quality. It never mounts the app database
or accesses the object bucket.

Normal tests run all development golden queries without a model:

```sh
docker compose run --rm test go test ./internal/planner -run 'TestIntegration|TestEvaluationNormalization' -count=1
```

Selection knobs on the `planner-eval` service:

- `PLANNER_EVAL_SUITE`: `baseline-v1` (default), `integrations-v1`, or `descriptions-v1`.
- `PLANNER_EVAL_SPLIT`: `development` (default) or `holdout`.
- `PLANNER_EVAL_CASES`: optional comma-separated IDs, e.g. `aws/same-tag,intune/same-action`.
- `PLANNER_EVAL_REPEATS`: 1..3, default 2.
- `PLANNER_EVAL_MAX_CALLS`: 1..100, default 36. The selected case count times
  repetitions must fit **before any inference**. Thus the full integration suite
  uses one repetition under the default cap; requesting two requires an explicit
  higher cap or fewer cases. This is a call cap, not an exact dollar cap.

Errors stop the run rather than retrying. Semantic mismatches are retained while
the remaining cases finish. Reports remain in ignored `data/planner-eval/`.

## Data-driven pack contract

Add a JSON file to `internal/planner/testdata/integrations-v1/development/`.
Each pack has `version: integration-pack-v1`, unique `id`, `split`, `source_urls`,
`reference_date`, `description`, `records`, and `cases`. Use an existing file as a
template. Current bounds are 1 MiB, 100 records, and 100 cases per pack.

Each case has a stable `id`, scenario `family`, difficulty `tier`, and `question`,
plus exactly one outcome:

- `expected`: an existing count-query DSL object, and a manually labeled `count`;
- `abstention`: `ambiguous_request`, `insufficient_context`, or `unsupported_request`.

In golden fixture queries only, `field_id` / `array_field_id` values are canonical
JSON paths. The loader resolves them against the inferred catalog. Missing or
ambiguous paths fail rather than picking an arbitrary field. The model receives
normal field IDs and never sees the golden query, answer, labels, sources, or tier.
Supported goldens must execute to the labeled count and survive the actual
retrieval/validation boundary before paid testing starts.

Keep counterexample pairs together: a document with `Environment=dev` and
`Owner=prod` must distinguish a same-tag question from independent tag predicates.
Do not generate gold answers with the model under test. For future generated
datasets use a separate reference evaluator, then differential-check it against
the production executor. A single matching count is not enough evidence.

## Scoring and reports

`live-planner-eval-v3` records suite/split, pack/family/tier, hashes, configured and
response model, token use, duration, and case outcomes. Keep these distinct:

1. Were all golden field references present in the retrieved context?
2. Did the model return a valid plan, abstain itself, or get rejected by validation?
3. Did the strict query match?
4. Did the narrowly normalized query match?
5. Did execution return the exact labeled count?
6. Was abstention expected, and did its reason match?

Normalization only sorts AND/OR operands and unwraps one-child AND/OR nodes. It
does not cross array boundaries, change negation, remove arbitrary predicates,
coerce types, round numbers, or bless plans because their counts happen to match.
Both strict and normalized results are retained. The live exit gate now requires
normalized query **and** exact count, or the exact expected abstention reason.
This scoring change is versioned; old strict-only baseline scores remain intact.
No production query plan or prompt is modified by scoring.

V3 adds explicit summary denominators: attempts, supported questions, accepted
plans, accepted-correct, accepted-mismatch, accepted-unverified (execution error),
wrong executed counts, abstentions, supported-question abstentions, expected and
correct abstentions, and errors. Accepted-mismatch includes structurally wrong plans
with coincidentally correct counts, not just demonstrated numeric answer errors.
Report accepted-correct / accepted separately from accepted-correct / supported;
if the denominator is zero the rate is undefined, not 100%. Universal abstention
cannot improve useful-answer coverage. Exact abstention reason remains part of
the unchanged exit gate; a safe rejection with the wrong reason is still a failure.

Each actual provider call records its context-specific schema hash, because the
v3 count cue narrows that schema. The fixture schema hash is the unrestricted
reference schema, not necessarily the one used for a particular call. Planner
version identifies server guard behavior. Pre-provider rejections have no request
schema hash or model call. Frozen development fixtures/goldens have not been changed
to make these guards pass. [Accuracy/scale gates](ACCURACY_AND_SCALE.md) document
the remaining limitations and benchmark scope.

Compare runs on the same suite/split/case/fixture/prompt/schema hashes and label
which variable changed. Slice results by pack and tier; do not let easy scalar
questions hide failures in array correlation or unsafe acceptance. The JSON
contains these labels; an automated cross-run regression dashboard is not built.

## Development versus held-out evaluation

All currently shipped examples are **development data**. A separate `holdout/`
directory and explicit split selection are reserved, but no independently labeled
holdout is populated. Selecting it fails before inference; it does not silently
reuse development cases. Creating these examples while viewing the implementation
does not make them independently held out.

Populate holdout with domain-reviewed questions and distinct scenario families,
not just paraphrases or renamed rows from development. Keep a correlation pair,
its paraphrases, and mutations in the same split. Freeze the model/prompt before
running holdout; track each exposure. Once a failure is used for tuning, promote
that family to regression/development and replace it in the next holdout version.
Directory separation is an operating convention, not a security boundary.

## Iteration and release gates

1. Preserve a baseline report before changing retrieval, prompt, model, or DSL.
2. Reproduce a failure; distinguish missing context, lost intent, invalid DSL,
   incorrect array/domain semantics, executor bugs, and overly strict scoring.
3. Add counterexamples and a deterministic golden regression before fixing it.
4. Change one component, rerun affected families plus earlier-tier regressions,
   and inspect both correctness and latency/token changes.
5. Run multiple repetitions on the development suite. Then freeze configuration
   and run independently reviewed holdout. Report unsafe acceptance explicitly.

Continue to require the plan's 95% supported-question held-out target and exact
execution results. Do not enable automatic answer execution on the strength of
small synthetic counts alone. Progressively add null/missing/type drift, entity
relationships, replacement/deletion histories, larger catalogs, and adversarial
field names, without normalizing away the raw structures being tested.

This process follows the official [evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices)
on task-specific cases, distinct failure measures, and iterative evaluation. No
external evaluation platform or model-based judge is required for these exact tasks.
