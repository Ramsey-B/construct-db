> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Published schema views and bounded discovery-to-query planning

Further ingestion work: [bounded collection profiling](PAGED_COLLECTION_PROFILING.md)
removes the native profiler's collection fan-out refusal; the unchanged
1,030-populated-collection discovery/exact-execution rung now passes. No new
hosted-model accuracy or production-scale claim.

Further retrieval work: [native conjunction fallback](CONJUNCTION_DISCOVERY_SCALING.md)
now handles required exact fields even when every lexical posting anchor is broad.
Published schema cards carry transactionally maintained scoped index keys, with
automatic fail-closed backfill. The change does not alter model prompts or grant
new query semantics. Real populated qualification passes through 390 collections;
a larger attempt exposes a separate profiling fan-out limit documented there.

Subsequent gate: [populated-catalog challenge](DISCOVERY_PRESSURE_EVALUATION.md)
initially failed on logistics/lending questions: discovery over-refused and three
accepted plans selected the wrong output entity. A separate opt-in
`ComparedDiscoveryProvider` now uses conjunctive exact leaf requirements, bounded
candidate field comparison and explicit output-collection binding. The same
frozen fixture/model passes 12/12 supported answers and 12/12 safe refusals.
Earlier failures and the legacy protocol below remain preserved. This is a
development regression repair, not proof of generalization or massive-scale recall.

2026-09-24. Implemented in the isolated collection candidate. This extends
[indexed discovery](INDEXED_COLLECTION_DISCOVERY.md); it is not a production API,
native-engine port, or massive-scale accuracy qualification.

## What changed

Discovery previously required every live collection root to be fully profiled.
Now `SearchPublishedCatalog` and `ReadPublishedFields` can use last-good published
schema evidence while ingestion invalidates/rebuilds the live roots. They return
an explicit `live_coverage_complete` flag. Pending evidence is not relabeled
current, and discovery availability does not by itself authorize an exact answer.

The Go planning path now connects bounded structural discovery to server-declared
relationships and the existing exact query compiler/executor. It adds no service,
dependency, embedding pipeline, vendor adapter or raw-data-to-model channel.

## Published view contract

- A collection retains one published structural card plus its indexed terms.
  A tenant/namespace head identifies the current published version. Root summary,
  terms, card and head changes commit atomically under the existing publication
  lock. Backfill uses that same lock order before its generation/incarnation CAS.
- Field identity/path, array ancestry, type presence and format presence determine
  structural change. Value-only updates and observation-count changes do not
  advance the version or rewrite the published card.
- Published field counts/distinct estimates are observations from that card's
  publication, potentially old. They are **not current aggregates** or answer
  values. Current query results always come from database execution.
- A pending/refused root keeps its last-good discovery terms/card. A completed
  deletion/empty schema removes its terms and advances the version. A newly
  unprofiled collection is not silently declared empty or covered.
- Reads use short repeatable-read transactions. Continuations carry the published
  version; a schema publication rejects an old version rather than combining
  pages from different views. No transaction stays open during inference.
- This is **optimistic version binding, not historical view leasing**. Only the
  latest published card is retained; old tokens can be rejected and restarted.
  There is no unbounded application history per raw write. PostgreSQL still needs
  ordinary vacuum/reclamation for updated tuples.
- Existing ready roots backfill automatically through the bounded worker. Initial
  migration can refuse a matching legacy entry until its published card exists.
  Continuous-work backfill fairness remains a qualification gate.

Search retains the previous lexical/index bounds. Field retrieval reads at most
four published cards with a 32-KiB response budget. The `lexical_complete` flag is
relative to the published structural index, never proof that the model identified
all collections relevant to an arbitrary question or that current raw data is
fully represented.

## Model-driven discovery and declared relationships

`PlanDiscoveredCollection` accepts a server-owned tenant/namespace, a question,
up to 16 authorized relationship declarations, and a provider interface.

1. The provider proposes up to eight alternative structural hints. It cannot
   choose tenant, namespace, SQL or relationship authority. Unknown/duplicate
   JSON members and oversized proposals are rejected.
2. The server normalizes hints with the same tokenizer as the structural index.
   Camel-case and dotted-path hints become conjunctive components; separate hints are
   alternative probes whose complete candidate results are unioned. A broad
   hint is not silently dropped, and multiple resulting collections require
   clarification rather than arbitrary narrowing. Each hint has at most eight
   components; a provider response has at most 32 distinct components in total.
3. No-match feedback can identify a term absent from the published index. This
   is not a zero-record answer. When another probe attempt remains, it also
   returns `indexed_terms`: exact components of the failed hints that exist in
   that same published view. At most 32 indexed existence seeks are needed per
   feedback round, with at most two such rounds. This is vocabulary evidence,
   not automatic term dropping, synonyms, co-occurrence or relationship evidence.
   At most three provider probe attempts are allowed, with at most eight indexed
   searches each, plus one relational proposal call. The overall planning
   deadline is 90 seconds; backend request bounds remain.
4. Exactly one server-declared outgoing relationship must match the discovered
   source collection. Zero or multiple eligible roles refuse. Published field
   cards are fetched for its two collections and sent to the proposal provider.
   A lexical hit never creates an execution relationship.
5. The server validates the proposal using the existing constrained relational
   compiler. A proposal is not an answer, and successful syntax/type validation
   is not proof that it expresses the user's intended meaning.

The first runnable slice supports the existing exact string predicates,
same-element arrays, record counts, related-record semi-joins and raw record
returns. It does not add multi-hop/compound joins, general grouping/sums, union
planning across candidate collections, or automatic value-overlap relationship
inference. Those capabilities still require their own evidence and executor gates.

## Atomic execution admission

`PrepareDiscoveredQuery` checks the published version and live coverage in the
**same publication-locked transaction** that validates current collection schemas
and pins the data. Schema publication after discovery causes `ErrCatalogView`;
pending/refused evidence causes `ErrCatalogSearchIncomplete`. No pin is admitted
from those failures. The existing executor returns counts or original raw JSON;
the LLM does not synthesize result records.

This removes the tenant-wide barrier for *discovery and draft planning*, not for
exact unscoped execution while metadata is incomplete. Allowing that execution
without a compatible coverage/snapshot contract could omit newly relevant
collections. Sustained write/query availability is therefore still unfinished.

The version head serializes structural publications for a tenant in a namespace,
not every raw write. Hot-tenant schema churn, existing domain publication locks,
cross-domain discovery, collection-restricted ACLs and large-catalog concurrency
remain scale gates. The [native engine decision](NATIVE_JSON_ENGINE_DECISION.md)
is unchanged; this is not a Doris planner integration.

## Verification and retained failures

Deterministic checks cover:

- Twenty pending-update windows: published discovery/fields remain available,
  freshness stays false until completion, and value-only updates preserve the
  version. One published card is retained across those revisions.
- Type drift rejects old discovery/field continuations. A fresh client can read
  the durable published version without an in-memory session.
- Six generic IT/commerce questions pass discovery, relationship selection,
  compilation, execution and independent exact-count/raw-byte checks.
- Ambiguous/invented relationships, exhausted discovery, pending admission and
  a publication between planning/admission refuse.
- A deterministic replay of the observed model hints tests camel-case
  normalization and alternative-candidate union; this is not a live-model pass.

Final local evidence:

- [Published lifecycle and metadata growth](../../testdata/measurements/published-catalog-final.json)
  passes, including 20 pending-update windows. Both strict and published selective
  lookup read 66 posting entries, one membership check and one card with 100,000
  unrelated synthetic entries. The growth fixture expands postings/live root
  metadata, not 100,000 fully populated published schema cards; it does not prove
  published-catalog throughput or completeness at that size.
- [Discovery-to-execution regression](../../testdata/measurements/published-discovery-relational-final.json)
  passes eight check groups, including six exact query cases plus the observed
  hint replay and negative admission/relationship checks.
- [Automatic catalog worker regression](../../testdata/measurements/published-catalog-worker-final.json)
  passes 19 check groups. Nested-module race tests and static checks also pass.

Two hosted development runs failed and are retained:

1. [Initial run](../../testdata/measurements/published-discovery-model-initial.log): the
   first question exhausted three blind AND-probe attempts; no query executed.
   Its root `model_calls: 0` is an instrumentation defect: the correct count is
   `discovery_model_calls: 3` and the three recorded call observations. Reporting
   has since been fixed; the original evidence is not rewritten.
2. [Feedback run](../../testdata/measurements/published-discovery-model-feedback.json):
   one call proposed `device`, `owner`, `user`, and `softwareVersion`. The former
   strict lowercase-AND boundary rejected it. No query executed. This motivated
   the generic alternative-hint boundary and its deterministic replay.

Those two attempts used four hosted calls. The revised rerun was initially
blocked by approval review, then explicitly approved with a new four-call cap.
The [approved revised run](../../testdata/measurements/published-discovery-model-approved-four-call.json)
([full log](../../testdata/measurements/published-discovery-model-approved-four-call.log))
used exactly four calls and **failed overall: one of two development cases passed**.
The earlier failures are retained, not replaced by the successful case.

| Case | Hosted calls | Outcome |
| --- | --- | --- |
| IT: return owners of devices with Notepad++ 8.6 installed | One discovery, one plan | Expected normalized proposal; database returned exactly user `u1`, with byte-exact original JSON |
| Commerce: return customers for orders with sku Bolt and batch red on the same line | Two discovery | No matching schema found; shared four-call cap exhausted before another inference call; no query executed |

All four requests returned HTTP 200 using the unchanged `gpt-4.1-mini` setting.
Together they used 2,105 input and 198 output tokens. The successful planning
request carried 2,886 bytes of question/schema context. Recorded model-call time
totaled 6,661 ms; the full test took 9.92 seconds. These are individual local-run
observations, not latency guarantees or a monetary cost estimate. The eight local
regression check groups completed in this same run, but the hosted failure keeps
the overall test status failed. Across the three hosted development attempts,
eight calls were made; there was no additional call after this run's cap.

The commerce failure is lexical discovery, not a demonstrated join-execution
failure. The first hints were `orderLine.sku`, `orderLine.batch`, and
`customerRecord`; the second tried compounds such as `productSku`, `batchCode`
and `lineItem`. The real synthetic fields are `customer`, `lines[].sku` and
`lines[].batch`. Compound hints require every normalized component, and the
index neither stems plurals nor indexes collection IDs. Invented components thus
hide present fields. Also, the tested dotted camel-case hints retained the full
camel-case word token as well as its components, making those hints stricter
than intended. Neither request reached schema-to-plan generation for commerce.
Increasing retries alone is not evidence that this boundary is reliable.

The local grounding follow-up below addresses normalization and adds observed
vocabulary feedback; it does not upgrade this hosted score. Any new hosted
verification needs a separately approved budget. This remains a two-case
development result, not held-out evaluation or massive-scale accuracy evidence;
the separate earlier 10/12 schema-pressure score is unchanged.

OpenAI Docs guidance informed the constrained-proposal and server-validation
boundary: [structured outputs](https://developers.openai.com/api/docs/guides/structured-outputs)
constrain shape, not semantic correctness. No model upgrade or credential changes
were made. The initial four calls sent only synthetic questions/search feedback.
The approved run additionally sent retrieved synthetic schema metadata and the
server-declared relationship for the IT planning call. No raw fixture corpus or
oracle answer was supplied to the provider.

## Bounded index-grounded refinement follow-up

Implemented in `tests/fileplane/discovery_grounding.go`. No new table, index,
service or dependency is required. Index tokenization remains backward-compatible;
hint normalization now uses just the shared word components, consistently across
camel-case, dotted and bracketed paths. For example `orderLine.sku` requires
`order`, `line`, `sku`, not the redundant `orderline` token as well.

When strict compound hints find no candidate, one short read-only transaction
checks the components against the existing `(namespace, tenant_key, term)` index.
It returns only exact existing components. A correlated `LIMIT 1` for each term
avoids enumerating even common posting lists; request validation rejects more
than 32 distinct components before any database access. The expected published
view is checked in that same transaction. A provider receives a deep copy of the
feedback, so it cannot modify retained evidence through nested slices.

The failed first commerce hints now yield `batch`, `customer`, `sku` as observed
vocabulary. The failed second set yields `batch`, `sku`. The provider still has
to issue another search; existing complete-candidate, ambiguity, authorized
relationship and execution checks remain in force. The server never changes a
record predicate or treats a matching component as an executable relationship.

Local verification (no hosted calls):

- [Raw-query regression](../../testdata/measurements/grounded-discovery-relational-initial.json)
  passes ten check groups, including both retained commerce hint sets followed by
  scripted index-grounded refinement and exact original customer JSON. The six
  existing generic query cases and negative admission checks remain passing.
- [Projected-query regression](../../testdata/measurements/grounded-discovery-projected.json)
  passes 18 check groups on the existing string-projection fixture, including the
  same grounded discovery replays. The [automatic worker regression](../../testdata/measurements/grounded-discovery-worker.json)
  passes all 19 check groups after the shared tokenizer refactor.
- [Metadata growth and query plans](../../testdata/measurements/grounded-discovery-catalog-initial.json)
  pass at 0/1,000/10,000/100,000 unrelated metadata entries. Grounding performs
  three existence checks and returns two terms at every rung. The largest-rung
  PostgreSQL plan uses the exact primary-key scope, three limited inner lookups,
  no unrelated-row filtering, and 15 shared buffer hits in this observation.
  This fixture grows postings/live roots, not 100,000 populated schema cards or
  raw-data collections; it does not qualify production capacity or live accuracy.
- Tests reject cross-tenant/stale views, hide raw values and opaque collection
  IDs, preserve ambiguous candidate sets, refuse common-only overflow even beside
  a selective hint, and bound repeated misses. Unknown synonyms still refuse:
  grounding does not fabricate aliases for vocabulary absent from the hints.
- Nested-module race tests and `go vet` pass. Model settings and prompts were
  unchanged; these scripted regressions are not a new live-model pass.

## Live grounded-feedback verification — 2026-09-25

The [live report](../../testdata/measurements/grounded-discovery-model-six-call-20260925.json)
([log](../../testdata/measurements/grounded-discovery-model-six-call-20260925.log)) passes
both existing development cases, using **five calls under a six-call hard cap**.
The provider, model (`gpt-4.1-mini`), prompts, fixture and independent expected
plans/results were unchanged. Test-only tracing now retains synthetic feedback,
generated proposals and probe/plan/grounding counts; no secrets are logged.

| Case | Observed path | Exact outcome |
| --- | --- | --- |
| IT owners | One discovery call, one plan call; grounding not needed | Expected normalized plan and original user `u1` JSON |
| Commerce customers | Initial compound-hint miss; five component checks return `batch`, `sku`; second discovery call uses those terms; one plan call | Expected same-line filters/join and original customer `c1` JSON |

The commerce refinement call actually received the new `indexed_terms` feedback;
this is not merely a pass that bypassed the repair. The model still repeated some
unmatched compound hints, but also included `sku` and `batch`. Complete candidate
union found one source collection, then the server supplied its declared
relationship and published field cards. Independent proposal comparison and
complete, byte-exact database-result checks both passed. The model did not receive
the raw fixture corpus or expected answer, and did not synthesize returned records.

All five calls returned HTTP 200: 3,417 input tokens and 310 output tokens total.
The largest question/schema input was 2,886 bytes; recorded call durations totaled
9,760 ms. The full local test took 17.87 seconds and its ten deterministic check
groups also passed. No sixth call or rerun was made. The updated test module's
race tests and static checks passed before this run.

The existing local object-store container had previously exited with an OOM kill.
It was restarted, retaining its data, and was healthy before the evaluation.
No memory settings or architecture were changed; this run does not resolve or
qualify sustained object-store capacity.

This supersedes **only** the earlier statement that live use of feedback was
unverified. All prior failed reports and the earlier 1/2 result remain evidence.
Repeated, already-used development questions are not a held-out accuracy score,
a causal comparison over repeated trials, or a large-catalog/50-TB qualification.
The executor here still uses the 8-MiB bounded raw-scan fixture; relationships are
server-declared and the native backend/public API integration is unchanged.

OpenAI Docs [evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices)
informed retaining stage-level observations alongside exact plan/result checks,
rather than treating successful inference or query execution as accuracy.

### Next accuracy and scaling gates

The first implementation of gates 1–2 is the linked frozen challenge. Its first
live result failed; see that report for concrete traces and prioritized changes.
Concurrent-change and scalable-executor qualification below remain outstanding.

1. Freeze a separate, untuned question set spanning other domains and terminology,
   plus missing fields, wrong same-typed fields, ambiguous sources/relationships,
   unsupported aggregates and same-array-element traps. Track correct answers,
   wrong accepted answers, safe refusals and execution errors separately.
2. Repeat that question set against growing, **fully populated published schemas**
   with shared/common terms, unrelated vocabulary and competing valid candidates.
   Measure discovery recall, clarification rate, semantic accuracy, context bytes,
   model calls and actual index/execution work at each rung. The existing 100,000
   posting-entry ladder is not a substitute for this test.
3. Exercise metadata changes and simultaneous writes during discovery and query
   admission, then carry the same exact-answer oracles to the scalable executor.
   Refusals under stale/incomplete coverage must not be reported as zero results.

Grounding reduces blind retries only when some proposed components exist. Real
aliases/descriptions, general semantic retrieval, automatic relationship evidence
and sustained exact-query availability remain open. Future hosted suites need an
explicit call budget; do not expand this run or tune against reserved holdouts.

## Reproduction

```sh
cd tests/fileplane
go test -race ./...
go vet ./...
```

Use the existing local qualification services and rebuild their test image. For
local execution, without model credentials or calls:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_CATALOG_SEARCH=1 qualification \
  /fileplane.test -test.v -test.run '^TestComposeCatalogSearch$' -test.timeout=4m
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_RELATIONAL=1 -e FILEPLANE_DISCOVERY_MODEL=0 -e FILEPLANE_RELATIONAL_MODEL=0 \
  qualification /fileplane.test -test.v -test.run '^TestComposeRelational$' -test.timeout=8m
```

The opt-in hosted harness additionally requires the existing allowlisted
`compose.model.yaml` configuration and `FILEPLANE_DISCOVERY_MODEL=1`.
`FILEPLANE_DISCOVERY_MAX_CALLS` is an integer from 1 to 8; default 8 across the two
development cases. Do not enable hosted mode without approval for sending the
synthetic questions/schema context to the configured provider.
