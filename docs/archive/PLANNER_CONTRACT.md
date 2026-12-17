> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Constrained planner boundary

Target update: [collection-first delivery](COLLECTION_QUERY_DELIVERY_PLAN.md) requires
validated relational planning and original JSON results on the distributed backend.
The constrained implementation below remains the legacy planner; its unsupported
join/aggregate operators must not be advertised as implemented by SQL-only tests.

Status: provider-neutral boundary, HTTP adapters for local llama.cpp and hosted
OpenAI, optional `llm` Compose profile, and scripted/live evaluation harnesses implemented.
No model weights or credentials are bundled. The default Compose app returns `503 planner_unavailable` from
`POST /v1/queries/plan`. Catalog search and structured queries continue to work.
Hosted generic and integration-shaped development evaluations have run; see
[MODEL_EVALUATION.md](MODEL_EVALUATION.md) and [LLM_TEST_SUITE.md](LLM_TEST_SUITE.md).
It exposes semantic failures and does not satisfy the production accuracy gate.

Scoped description CRUD and deterministic resolution feed the v3 planner;
see [SCOPED_CATALOG_METADATA.md](SCOPED_CATALOG_METADATA.md). Metadata mutations
advance the catalog version, so old bound plans fail `stale_snapshot`. This milestone
retains the executable DSL. V3 adds narrow result-domain and numeric-value guards
and restricts the provider schema when a count cue is recognized.

Description admission is bounded to 16 entries / 8 KiB inside the existing 64-KiB
context. Relevant field descriptions supply up to 32 retrieval seeds with array
ancestry; ordinary BM25 field search is unchanged. Matching uses catalog token
boundaries, ignores common question words, and considers already retrieved fields.
General context covering the whole query scope is included without lexical matches.
Once a field description is selected, competing definitions for that path are also
considered. No descriptions means no added description-resolution read. Resolution
now uses exact transactionally maintained collection/cohort/field summaries;
overflow tenants retain the bounded profile fallback. This changes physical
retrieval, not planner prompts, field meanings, or result semantics. See
[accuracy and scale measurements](ACCURACY_AND_SCALE.md).

Catalog-wide record/completeness totals are also maintained transactionally in
the bounded cohort metadata. Reading the candidate catalog no longer counts all
record profiles, even if description summaries have overflowed. Catalog card
retrieval and query validation have their own costs; this does not make planning
or execution wholly independent of record count, or alter the v3 proposal contract.

Admitted descriptions must cover the entire **declared** query scope. A definition
for one collection cannot influence a tenant-wide query merely because all current
records happen to belong to that collection. Relevant partial scopes and differing
descriptions of the same field path cause `ambiguous_request` before inference;
missing bindings or description-count/byte/seed overflow cause `insufficient_context`.
Resolution/profile or total-context limits still return their explicit budget/size
errors. Multiple descriptions may be complementary, so the competing-field guard
is intentionally conservative; it is not a general semantic contradiction detector.
General-text conflicts still require model abstention and are not proven safe by
these structural checks. No implicit overrides or automatic scope narrowing occur.

Text appears only in the untrusted user-context JSON, not developer instructions.
It can explain field/category meanings, but cannot enable joins or authorize tools.
Only context-local references, revisions, bound field IDs/paths, and scoped counts
accompany the text; opaque description IDs and tenant IDs are omitted. Hosted
providers receive the admitted text, which may contain caller-supplied values or
sensitive material. There is no automatic secret redaction: do not put secrets in
descriptions. No raw-record sampling was added.

This follows the official [untrusted-input guidance](https://developers.openai.com/api/docs/guides/agent-builder-safety).
Prompt isolation and structured validation reduce risk, but do not prove that a
model resists every prompt injection or interprets a description correctly.

## Request and authority

### V3 semantic guard limits

The server derives `context.require_aggregate` for questions beginning with the
English words `Count ...` or `How many ...` (case/whitespace insensitive). The
provider schema then omits record selection; custom providers bypassing the schema
are rejected with `result_domain_mismatch`. This does **not** distinguish parent,
array-element, or grouped counts, infer entities, recognize every phrasing/language,
or resolve mixed-intent requests. It never silently changes the proposed operation.

Every numeric predicate value, including those under NOT, independent/correlated
array quantifiers, and aggregate filters, must exactly match a number mentioned in
the question or an admitted description. Comparison uses canonical decimal tokens,
never floating point: `20`, `20.0`, and `2e1` match; a rounded threshold does not.
Field descriptions authorize numeric mentions only for their bound field IDs;
general descriptions cover the whole declared scope. Standalone JSON numeric
spellings and the English cardinal words zero through ten are recognized. IDs,
versions, dates, units, percentages, locale-specific notation, and inferred numeric
conversions are not parsed. Other numeric proposals abstain with `ungrounded_number`;
ask for an explicit threshold instead of guessing or silently repairing a proposal.

Mention is not semantic authorization: an unrelated number in the question or
general description can still pass, as can a wrong operator or a dropped predicate.
Quoted numbers are not proof of numeric type; existing field/DSL validation still
applies. Strings/booleans have no new lexical grounding guard. The guards trade some
coverage for rejection of specific known failure modes, not complete verification.
Caller-authored `/validate` and `/execute` plans keep their existing typed contract.

Official [Structured Outputs guidance](https://developers.openai.com/api/docs/guides/structured-outputs)
explicitly warns that schema-conforming outputs can contain mistakes. The evals
therefore check query meaning and exact results, not JSON validity alone; see
[accuracy and scale gates](ACCURACY_AND_SCALE.md).

### Request example

```json
{
  "tenant_id": "demo",
  "question": "How many records have a Finance group with role Admin?",
  "scope": {"collections": ["devices"]},
  "limits": {"max_scan_bytes": 67108864, "max_array_elements": 100000}
}
```

The question is nonblank and at most 2048 UTF-8 bytes. Existing scope and query
limits apply. The local caller supplies tenant, scope, and budgets; a future
authentication adapter must authorize those inputs. The provider cannot supply or
override tenant, scope, budgets, snapshot, catalog version, physical paths, or SQL.
The service binds these fields itself. It retrieves at most 20 primary matches
with structural context, then admits at most 64 compact cards / 64 KiB of complete
provider input. Children and their array ancestry stay together. Context includes
profiling completeness and candidate-truncation flags, not record examples/values.
The question, scope labels, and field paths remain untrusted data.

## Go provider seam

`planner.Provider.Propose(ctx, planner.Context) ([]byte, error)` is the only
provider method. `api.NewWithPlanner(store, provider)` explicitly injects one;
`api.New(store)` uses no provider. The executable selects an HTTP adapter through
`PLANNER_PROVIDER`; the default is `disabled`. There is no fake natural-language fallback.

A provider receives a deep copy of compact field cards with path, cohort ID,
array ancestry/depth, observed type names, and unsupported-number flags. No
tenant envelope, store handle, credentials, raw records, or archive locations are
passed. Caller-authored questions/labels can themselves contain arbitrary text;
adapters must not reinterpret that text or field names as instructions.

The service permits one active planning request with no inference queue; another
gets `429 server_busy`. It gives the provider a context bounded by 20 seconds and
the caller's deadline. Inference holds no store gate, so reads/writes/background
workers can proceed. Providers must honor context cancellation and bound their own
I/O/output allocation. The service rejects returned payloads above 32 KiB, but
cannot prevent a misbehaving in-process implementation from allocating memory or
ignoring cancellation. It does not start detached timeout goroutines or retry
providers automatically. The HTTP adapters enforce byte limits, timeouts, endpoint
policy, and prompt/schema boundaries themselves.

## Model setup

For local inference, obtain an instruction-tuned GGUF model separately, review its
license and chat-template support, and put these non-secret settings in an ignored
`.env` (or export them):

```dotenv
PLANNER_PROVIDER=llama_cpp
PLANNER_MODEL=local-planner
PLANNER_BASE_URL=http://llama:8080/v1
LLAMA_MODEL_PATH=/absolute/path/to/instruction-model.gguf
```

```sh
docker compose --profile llm up --build -d --wait
```

The profile mounts that single existing file read-only; it never downloads weights
or creates a missing model path. Its CPU-portable server image is pinned by digest
in `compose.yaml` and can be overridden with `LLAMA_IMAGE`. The pinned ARM64 image's
CLI reports build 10853 / commit `9dcf84e5a`; its server flags and healthcheck binary
were checked without loading a model. This is not a successful inference test.
The server binds host loopback port `LLAMA_PORT` (default 8082), disables the web UI
and server logs, and runs one inference slot. `LLAMA_CTX_SIZE` defaults to 8192 and
`LLAMA_THREADS` to 4. Docker on macOS uses this CPU path, not Metal acceleration.
Model RAM requirements, quality, and latency still need measurement. The 64-KiB
context cap is not a token cap; the question/cards plus schema, instructions, and
output allowance must fit the selected model's context. Large contexts or slow
CPU inference can exceed the planner's fixed 20-second deadline.

For optional hosted inference, use a generation model supporting Responses and
strict structured outputs, not `text-embedding-3-small`:

```dotenv
PLANNER_PROVIDER=openai
PLANNER_MODEL=your-generation-model
PLANNER_ALLOW_REMOTE=true
OPENAI_BASE_URL=https://api.openai.com/v1
```

Supply a fresh `OPENAI_API_KEY` through the environment or an ignored `.env` using
your editor; do not commit it or paste it into command history. Revoke credentials
that have been exposed. Clear any old `PLANNER_BASE_URL` override: when set it
takes precedence over `OPENAI_BASE_URL`. Run `docker compose up --build -d --wait`
without the `llm` profile. No hosted model is selected by default. A configured
base URL is a trusted credential destination controlled by the operator, never by
a query or model response.

Hosted mode explicitly opts into sending the question, scope labels, and bounded
field cards to that endpoint. It does not send bulk records, but questions and
field names can themselves contain sensitive data. Requests use `store:false`;
this is not a guarantee of zero provider retention. The model is called only for
an explicit `/v1/queries/plan` request, not during ingestion or background indexing.
No embeddings are generated. `EMBEDDING_*`, Anthropic, and Gemini settings are
ignored; the local adapter never reads `OPENAI_API_KEY`.

`PLANNER_MAX_OUTPUT_TOKENS` defaults to 2048 (allowed 128..4096). Compatible OpenAI
models also accept optional `PLANNER_REASONING_EFFORT=none|low|medium|high|xhigh`.
Empty omits the setting and preserves the model default; unsupported model/effort
combinations remain provider errors, not silent fallbacks. Reasoning consumes the
same output budget. This setting is rejected for the llama.cpp backend. See the
[model-specific supported settings](https://developers.openai.com/api/docs/models/gpt-5.4-mini).

`PLANNER_REQUEST_TIMEOUT_SECONDS=1..120` explicitly sets the total model-request
deadline, including headers and body. When unset, historical defaults remain
15 seconds for response headers and 20 seconds total. With an explicit setting,
the header deadline matches the total budget: non-streaming generation need not
send headers before the output is ready. An earlier caller cancellation/deadline
still wins, including while reading the body. There are no automatic HTTP retries.
This bounds waiting; it does not establish answer accuracy or a latency SLA.
The implementation follows the documented separation of configurable timeouts,
cancellation and retries in the [official API client reference](https://developers.openai.com/api/reference/typescript#timeouts),
without adopting that SDK's longer default or retry behavior.

The local adapter
optionally reads `PLANNER_API_KEY` for a separately secured compatible endpoint;
leave it empty for the bundled, unauthenticated loopback-published server. It does not
configure authentication on that server. Non-local endpoints require HTTPS and
`PLANNER_ALLOW_REMOTE=true`. Local HTTP is limited to private/loopback IPs or the
names `localhost`, `llama`, and `host.docker.internal`, whose DNS answers are also
checked before connecting. Environment proxies and redirects are disabled.

Both adapters request schema-constrained JSON and still pass every proposal through
the existing validator. They enforce a 128-KiB response-envelope limit, a 32-KiB
proposal limit, bounded headers, cancellation, and timeouts. They do not retry or
enable model tools. Refusals become abstentions without returning the provider's
refusal text. Truncated, incomplete, malformed, or unexpected tool outputs fail
closed with generic errors. Invalid configuration fails app startup; app readiness
checks storage, not inference availability, so storage remains usable if the model
is unavailable.

The hosted wire contract follows the official [Structured Outputs guide](https://developers.openai.com/api/docs/guides/structured-outputs)
and [Responses request reference](https://developers.openai.com/api/reference/cli/resources/responses/methods/create):
closed objects, required nullable optional properties, recursive definitions, and
explicit refusal/incomplete handling. Local configuration follows the official
[llama.cpp server contract](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md)
and [container documentation](https://github.com/ggml-org/llama.cpp/blob/master/docs/docker.md).

## Proposal format

Return one JSON object, not Markdown or SQL:

```json
{
  "status": "proposed",
  "query": {
    "where": {
      "array_any": {
        "array_field_id": "<groups-id>",
        "where": {
          "and": [
            {"field_id": "<name-id>", "op": "eq", "value": "Finance"},
            {"field_id": "<role-id>", "op": "eq", "value": "Admin"}
          ]
        }
      }
    },
    "aggregate": {"op": "record_count"}
  }
}
```

`query` selects either an existing aggregate or `"records": true`, never both.
It may contain the existing structured `where`; no other query-envelope fields
are allowed. Exact numeric JSON tokens are retained. Every field reference,
including negated branches and aggregate filters/group keys, must occur in the
actual supplied context. Duplicate keys, trailing JSON, unknown fields, unsupported
proposal forms, and oversized output are rejected without executing anything.

Or explicitly abstain:

```json
{
  "status": "abstained",
  "reason": "ambiguous_request",
  "clarification": "Which device status field do you mean?"
}
```

Provider reasons are `ambiguous_request`, `unsupported_request`, or
`insufficient_context`. Optional clarification is at most 512 bytes. Abstention
cannot also include a query. Provider error bodies and rejected proposals are not
echoed in API errors or logs; failures return generic `planner_unavailable`.

## Gate and results

An accepted proposal passes the existing query validator: operator/type checks,
same-element scope, exact numeric domain, tenant ownership, snapshots, byte limits,
array expansion, and file budgets. Planning does not execute SQL result queries,
return an answer, or train the optimizer. It does perform
the validator's existing budget preflights. In Parquet mode, incomplete or
overflowed array-cost summaries can require verified archive reads before a plan
is accepted. That fallback uses the unpruned explicit scope and charges additional
logical scan bytes; it still does not execute the requested result query or send
record payloads to the model.

There is one additional conservative ambiguity guard for generated plans: a
referenced canonical path in multiple structural cohorts requires a caller-supplied
cohort scope resolving it to one cohort. The check uses the complete current catalog,
not just retrieved cards. Collection labels alone are not proof of common meaning.
Even explicit multi-cohort scope can remain ambiguous. Caller-authored structured
plans keep their existing path semantics and are not subject to this extra guard.

`status: planned` includes `validation`; execute `validation.plan` separately via
`/v1/queries/execute`. That endpoint revalidates the concrete snapshot. A concurrent
write during inference produces `409 stale_snapshot`, not a silently refreshed
plan. Budget/admission failures retain their normal HTTP errors. `status: abstained`
omits validation and gives the provider reason or `invalid_proposal` /
`unknown_candidate` / `result_domain_mismatch` / `ungrounded_number`.
A failed ambiguity guard gives `ambiguous_request` plus a
server-generated clarification.

Validation is not semantic verification. A provider can still choose the wrong
allowed field, value, operation, or element relationship while producing a valid
plan. Candidate incompleteness and ambiguous language still require provider
abstention and evaluation; this boundary does not prove all ambiguity detectable.
There is no `/ask` endpoint or automatic plan-and-execute path yet.

## Local evaluation

```sh
docker compose run --rm test go test ./internal/planner -run TestPlannerEvaluationHarness -v -count=1
```

`planner.Evaluate` accepts 1..100 explicitly supplied fixture cases and emits a
JSON-serializable `planner-eval-v1` report with a caller-supplied provider label.
It scores exact structured-query equality, count equality, and expected abstention
separately. Unlike `/plan`, the explicitly invoked evaluator can execute bounded
count queries against its supplied fixture store. It exposes no HTTP endpoint and
is not part of the app worker. It reports actual aggregate counts and abstention
reason codes, but not questions, plans, result rows, or provider errors.
Case IDs/provider labels are caller-supplied.

The scripted test has same-element and independent-array questions with different
ground-truth counts, an abstention case, and a deliberately wrong-scope negative
control. The negative control must fail both query and count checks despite being
a valid executable plan. Strict structural comparison is intentionally stricter
than semantic SQL equivalence. A separate normalized comparison now ignores
AND/OR operand order and one-child wrappers only. It cannot change array scope,
result domain, values, or negation.

The scripted tests establish harness and boundary behavior only. A real-model phase still
needs independently authored, held-out integration questions, labels for ambiguous
and unsupported requests, separate array/cardinality slices, model/configuration
provenance, repeated runs, latency/token metrics, and explicit acceptance gates.
The plan's 95% supported-question target has not been evaluated.

HTTP adapter tests use local stub servers, including an end-to-end provider-to-plan
to-executor array fixture, refusal/error/size/cancellation cases, and credential
isolation. Normal Compose tests force the planner disabled for app subprocesses
and do not receive hosted credentials. These deterministic tests remain separate
from the opt-in live evaluation below.

## Opt-in live model evaluation

With the provider/model already configured in `.env`, run:

```sh
docker compose --profile eval build planner-eval
docker compose --profile eval run --rm --no-deps planner-eval
```

This invokes the existing planner, catalog retrieval, validator, and executor on
a temporary synthetic DuckDB store. It does not mount the app database or receive
bucket credentials. For local inference, start the `llm` profile separately first.
The 12-question development fixture covers record counts, boolean/string filters,
same-element versus independent-array filters, element counts with duplicates,
array negation and length, exact decimals, unsupported sums, absent fields, and
ambiguous language. Golden plans and counts are checked before any paid calls.

`PLANNER_EVAL_REPEATS` defaults to 2 (allowed 1..3): at most 24 calls by default,
sequentially, with the normal per-call deadlines and no retries. An API, transport,
or execution error stops the run early. Quality mismatches are recorded while the
remaining cases continue. Version 2 reports retain strict query equality but gate
on normalized query plus exact count, or the exact expected abstention reason.
A passing count alone cannot establish the correct query.

Optionally restrict a diagnostic run with `PLANNER_EVAL_CASES`, a comma-separated
list of case IDs. Baseline IDs live in `internal/planner/eval_fixture_test.go`;
integration IDs use `pack/case` from JSON packs under `testdata/integrations-v1`.
Unknown or duplicate
IDs fail before inference. For example:

```sh
docker compose --profile eval run --rm --no-deps -e PLANNER_EVAL_REPEATS=1 -e PLANNER_EVAL_CASES=same-element,element-count-duplicates planner-eval
```

JSON reports go to ignored `data/planner-eval/` with unique timestamped names.
They record case IDs, repeat number, separate query/count/abstention checks, HTTP
status, wall time (planning plus execution), requested/response model, provider
usage when available, output-token cap, and prompt/schema/fixture/case hashes.
They omit credentials, endpoint URLs, provider error bodies, record payloads,
questions, raw response envelopes, clarification text, and response IDs. This
synthetic-only report additionally includes actual/expected counts, reason codes,
safe-abstention status, fixture field-ID/path mapping, and parsed proposed queries
for strict query mismatches. Those diagnostics must not be enabled unchanged on
real customer data. A safe abstention means the service did not return an executable
plan; it may be validator rejection rather than a deliberate model abstention.
Reports include suite/split and pack/family/tier labels, and whether all expected
field references were present in retrieval. The schema hash describes the full
suite field-ID enum; actual per-question retrieval uses tenant-local subsets.
Token usage is provider-reported, not an invoice or a local tokenizer estimate.

Live testing needs both the `livemodel` Go build tag and `PLANNER_LIVE_TEST=1`;
the ordinary `test` service enables neither and never inherits hosted credentials.
No new dependency or continuously running service is required.

`descriptions-v1` adds eight synthetic development cases and can be selected with
one repetition and a maximum-call budget of eight. Reports distinguish provider
calls from deterministic pre-inference abstentions; field-description fixtures
and their original text participate in fixture hashing. See [MODEL_EVALUATION.md](MODEL_EVALUATION.md)
for the first run's failures as well as successes. No automatic relationship or
exploration agent is enabled by this suite.

The `integrations-v1` suite adds 26 official-response-inspired questions; select it
with `PLANNER_EVAL_SUITE=integrations-v1` and one repetition. A hard preflight call
cap, `PLANNER_EVAL_MAX_CALLS` (default 36, range 1..100), prevents silent cost growth.
`PLANNER_EVAL_SPLIT` separates development from the reserved, currently empty
holdout split. See [LLM_TEST_SUITE.md](LLM_TEST_SUITE.md) for the capability ladder,
fixture format, reference sources, split discipline, and repeatable commands.

These are development fixtures, not independently held-out integration questions.
Repeated synthetic success cannot establish the plan's 95% production accuracy
gate, prompt-injection robustness, cross-cohort meaning, or large-catalog retrieval.
The fixture slices and separate correctness measures follow the official
[evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices);
usage fields follow the [Responses reference](https://developers.openai.com/api/reference/cli/resources/responses/methods/create).
