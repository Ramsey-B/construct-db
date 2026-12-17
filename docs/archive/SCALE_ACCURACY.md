> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Scale and LLM accuracy: core feasibility experiment

Date: 2026-09-10. This is an isolated executable experiment, not a production API
port or a 50-TB approval. Credentials, deployment roles and recovery are not this
workstream's next milestone. The gate is useful, exact queries over growing,
heterogeneous data with bounded planning context and measured execution work.

Follow-up: [fixed-data capacity diagnosis](SCALE_CAPACITY.md) isolates CPU-heavy
execution from queueing and reader count, and measures a direct compound semi-join
against the same 1.6-million-record fixture. It retains all earlier saturation
evidence rather than treating added workers as proof of scaling.

## What was implemented

The existing Go/PostgreSQL/DuckLake/MinIO qualification stack now runs the same
constrained query language against raw JSON and persisted, independently selectable
columns. No additional service, vector store, graph store or embedding pipeline was
added. The running application and its existing reader limits are unchanged.

- Three synthetic domains: inventory/software/owners, orders/items/customers, and
  resources/access bindings/principals. Provider-like collection names are labels;
  these are not claims of wire-faithful vendor API fixtures.
- Approximately 10,000, 100,000 and 1,000,000 primary records, divided equally among
  the three domains. A second tenant deliberately reuses IDs. Target collections
  contain 387 records per tenant/domain with colliding IDs across four accounts.
- About 1 KiB of per-record high-entropy opaque data tests whether queries actually
  avoid unrelated payload columns. Predicate values remain low-cardinality.
- Ingestion scans each bounded batch for distinct type descriptions, then merges
  those descriptions in Go. It does not aggregate all raw payloads into a schema
  profiling buffer. The fixture rejects incompatible or changed inferred types;
  arbitrary schema evolution is not implemented by this experiment.
- Per-source typed columns are generated from inferred structure. Raw JSON and
  top-level field-presence metadata remain available. Supported predicates are
  string equalities and one-level existential array conditions, including multiple
  independent quantifiers. Missing, null and empty arrays do not match these
  predicates. Missing-vs-null queries, numeric coercions and nested quantifiers are
  deliberately unsupported here, not silently approximated.
- Fifteen deterministic scenarios cover parent counts, same-element versus
  different-element matches, duplicate array entries, scoped counts, and approved
  compound-key semi-joins. Scoped join cases are counterexamples where dropping
  the account key would overcount targets.
- A live-model suite uses the same compiler and executor: 15 development questions,
  3 required abstentions and 5 additional paraphrases. The latter are new wording,
  **not unseen schemas or an independent generalization benchmark**.

The model receives inferred field/type metadata and explicitly approved relationship
descriptors, never raw records, SQL, expected plans, counts, tenant identifiers or
object locations. It proposes source-bound opaque field IDs. The server resolves
those IDs exactly and validates source, array ancestry and complete relationship
keys. There is no fuzzy path repair or model-controlled SQL.

The OpenAI Docs guidance informed the schema-constrained transport and separate
semantic checks: structured output can still be semantically wrong. See the
[official Structured Outputs guide](https://developers.openai.com/api/docs/guides/structured-outputs#handling-mistakes).
Correctness is checked independently, not inferred from schema compliance.

## Acceptance and measurement rules

The SQL fixture generator and Go branch/set oracle are separate implementations.
Every successful deterministic query must equal the oracle. Live proposals must
match the expected plan after order-only normalization **and** execute to the exact
answer. A coincidentally matching count cannot rescue a different plan. The
baseline only executed oracle-matching plans. The follow-up removes that shortcut:
every runtime-admitted bounded read executes, and only afterward is its plan and
answer compared to the independent golden expectation.

An abstained proposal never executes; unused fields do not change that outcome.
Malformed proposals and invalid relationships are rejected separately. Unsupported
questions require abstention; a blocked invalid proposal still counts as a model
planning failure, though it is not a wrong executed answer. At most one transport
retry is allowed, with attempts recorded. The follow-up also permits one repair
after runtime validation rejects a proposal, using only the original request,
proposal and validation error. Golden plans and counts never enter repair feedback.
The configured model is reused without upgrading it or changing credentials.

The container has four CPUs, 2 GiB RAM and 256 PIDs. Each engine is configured for
two threads and 256 decimal MB of managed memory; this is **not** a total RSS cap.
PostgreSQL and MinIO run outside that container. The dataset exceeds an engine's
memory, not the entire VM's memory. The selected typed columns can be much smaller
than the stored documents, which is the intended architectural advantage.

Reports retain record counts, logical raw bytes, registered file bytes by table,
ingestion-plus-size-measurement time, query latency, engine read/scan/memory/spill
counters and cgroup peak memory. Registered bytes exclude catalog, WAL, backups,
orphans and temporary files. The projection intentionally duplicates opaque data
for the column-pruning comparison; its storage amplification is not an approved
production layout.

Reader engines reopen between routes and dataset levels, but queries within a
route are sequential and share caches. MinIO and OS caches are **not** flushed.
These are not fully cold-read measurements. Engine-reported bytes are not an
independently instrumented S3 network-byte count. Query latency excludes connection
setup and model latency. No concurrent capacity claim follows from that sequential
comparison; the separate concurrent experiment below measures its own offered load.

## Baseline measured result: accuracy gate failed

[Full machine-readable evidence](../../testdata/measurements/scale-accuracy-final.json)
records image `sha256:d752f328bfd13a6d2d7e9cf4e851559c6cfc1746810a6d8440e4851f9ef24c77`.
The complete run took 117.446 seconds. It intentionally retains a failed overall
status: zero typed-execution failures, 14 raw-execution failures, five model failures.

Each row below covers 15 deterministic scenarios plus one repeated query. These
are individual sequential observations, not throughput measurements or latency SLOs.

| Primary records, all three domains | Typed correct | Typed query latency | Raw correct |
| --- | ---: | ---: | ---: |
| 9,999 | 16/16 | 8–35 ms | 16/16 |
| 99,999 | 16/16 | 10–39 ms | 16/16 |
| 999,999 | 16/16 | 18–110 ms | 2/16 |

At the largest stage, raw JSON totaled 1,148,594,644 logical bytes; raw plus typed
registered files occupied 2,119,856,815 bytes. Container peak memory was
1,448,116,224 bytes. The first large typed device-count query read 74,356
engine-reported bytes and returned exactly 111,112 matching parent records in
110 ms. The raw route's other 14 large-stage observations failed with memory
errors. This rejects the **tested raw execution path under these limits**, not
every possible raw-JSON engine/plan or configuration.

The live model remained `gpt-4.1-mini`; all 23 final requests used one attempt:

- 17 of 20 supported questions produced the expected plan and exact executed answer.
- One of three unsupported questions was correctly declined.
- Three invalid plans were rejected by catalog/array/relationship validation:
  two supported scoped joins and one unsupported cross-collection identity query.
- **Two semantically wrong plans passed structural validation.** A version-range
  request became string equality to `<8.6.2`; a different-elements paraphrase became
  a same-element predicate. The test oracle prevented their execution. A production
  system without that oracle would not have this protection from this validator.

Thus 18/23 cases met their expected outcome; five failed. There were no transport
retries in this final run. Metadata/question envelopes were about 3.9–4.1 KB;
instructions, output schema and context combined were about 8.3–8.5 KB per call,
excluding HTTP framing. These are byte counts, **not measured token usage or cost**.
`actual_plan` in the report is the resolved/rejected plan representation, not a
verbatim response transcript.

Decision: independently prunable columns and bounded metadata are a promising
execution direction; the current model-to-query layer **does not pass the accuracy
gate**. Do not promote this result to production readiness. The immediate semantic
work is grounding requested operators/literals and preserving quantifier meaning,
with invalid-plan clarification and broader held-out tests. Merely increasing
worker count, swapping models, or restricting output syntax is not proof of accuracy.

## Semantic and concurrent-load follow-up

The [full semantic follow-up report](../../testdata/measurements/scale-accuracy-semantic-repair.json)
used the same `gpt-4.1-mini` model on 999,999 primary records. **22/23** expected
outcomes passed: all 20 supported plans executed with exact answers, and two of
three unsupported questions were declined. Twenty cases succeeded on the first
attempt; three received one runtime-validation repair (26 model calls total,
no transport retries). Two repairs succeeded: the version-range error became an
abstention and the independent-elements error became the correct pair of predicates.
The unsupported cross-collection identity question still produced an invalid plan
after repair and was blocked. It remains an accuracy failure, not a credited
abstention. No semantically wrong admitted answer was observed in this run.

All 48 typed deterministic observations remained correct. The raw route failed
16 observations, so the combined report remains **failed** (17 total failures).
The run took 125.395 seconds and peaked at 1,431,027,712 cgroup bytes. This is one
small regression suite, not a statistical guarantee or unseen-domain validation.
Recorded context sizes describe initial requests, not total repair tokens/cost.

Follow-up implementation adds `planner.CheckEqualityContract`: exact string-literal
grounding, narrow explicit unsupported-comparison cues, and checks for explicit
same-element versus independent-element wording. Quoted literal text is excluded
from operator-cue detection. It rejects ambiguous mixed/multi-array cues rather
than rewriting them. This is a conservative English heuristic, **not proof of
arbitrary natural-language intent**; omission of a predicate can still pass it.
It is wired into this experiment, not the existing `/v1` planner service.
The two baseline wrong-plan examples are now deterministic regression tests.
Root predicates also receive a root-field-only output vocabulary.

`TestScaleConcurrent` adds 300,000 target records and grows source records through
300,000, 600,000 and 1,200,000 before adding 100,000 during each measured interval.
Two independent reader engines run alongside a writer in the same process; each
has its own managed-memory limit. The first interval includes 1,000 full-array
replacements and 1,000 explicit deletes, published atomically with raw/typed data
and a revision marker. Every query reads its revision and count in one transaction
and compares against an independently computed, revision-specific Go oracle.
Four query forms cover same-element count, independent-element count, compound
join, and account-scoped compound join. IDs collide across four accounts.
The initial run offered 200 queries at 10 requests/sec per interval; the follow-up
ramps to 10, 25 and 50 requests/sec for 20 seconds each, with two workers and an
eight-request queue. Actual offer duration is recorded so scheduler delay is not
mistaken for achieved throughput. Rejections, errors, completions and end-to-end latency
(including queueing) are reported. This is not a saturation search, thousand-user
qualification, multi-process isolation test, or model-under-load benchmark.
Array lengths remain 0–2 and predicate values remain low-cardinality; target/join
key cardinality increases substantially. Metadata is inferred once for stable
fixture types, not maintained automatically under schema drift.

The [initial concurrent report](../../testdata/measurements/scale-concurrent-initial.json)
passed all 600 completed reads with zero rejections or writer failures. The three
stages had p95 latencies of 81, 102 and 159 ms at 10 requests/sec. The last stage
contained 1,599,000 total records after deletion, including 300,000 targets,
and 1,506,098,826 logical raw bytes. Cgroup peak was 1,030,516,736 bytes. Each stage
observed intermediate committed ingestion snapshots, not just the final dataset.
The complete run took 93.121 seconds; this establishes correctness at that offered
rate, not maximum capacity. Its image and namespace are retained in the report.

The [rate-ramp report](../../testdata/measurements/scale-concurrent-rate-ramp.json) then
found saturation without incorrect answers:

| Final total records | Offered queries/sec | Completed / offered | Rejected | p95 incl. queue |
| ---: | ---: | ---: | ---: | ---: |
| 699,000 | 10 | 200 / 200 | 0 | 85 ms |
| 999,000 | 25 | 500 / 500 | 0 | 154 ms |
| 1,599,000 | 50 | 444 / 1,000 | 556 | 596 ms |

All 1,144 completed reads matched their committed-snapshot oracle; all writers
succeeded. Each interval added 100,000 source records in 3.092–3.326 seconds;
the first also performed the replacements/deletes. Ingestion overlaps the first
roughly three seconds of each 20-second offer interval, **not the whole interval**.
Peak cgroup memory was 1,063,776,256 bytes and the full run took 93.641 seconds.
Observed snapshots include before/after replacement, deletion and intermediate
ingestion commits. Query latency excludes model calls; each reader owns an engine,
but both readers and writer share the probe process and its four-CPU/two-GiB cap.

The harness reports `passed` because its gate is exactness of admitted reads,
successful writes and observed ingestion overlap, **not zero admission rejections**.
At the largest size, 55.6% rejection explicitly fails a zero-rejection 50-QPS capacity
requirement. Do not describe this as 50 achieved QPS or extrapolate it to thousands
of users. Size and offered rate change together in this ramp, so it does not isolate
their effects or establish the largest dataset's maximum throughput. Initial-run
evidence establishes 10 offered QPS without rejection at that largest size.

Next capacity gate: keep the largest dataset fixed and sweep offered load/reader
counts while measuring CPU, read work and queue occupancy. Reduce per-query work
with measured pruning/layout improvements before asserting horizontal scaling.
Then repeat on data exceeding VM cache and through production reader processes.
Next accuracy gate: unseen schemas/questions, higher array fan-out, schema drift,
and exact returned record sets/follow-ups—not additional deployment tooling.

Run the new profile with the same watchdog and dependencies:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-concurrent -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-concurrent-new.json
```

## Earlier failures retained, not hidden

The measurement directory preserves earlier runs:

- `scale-accuracy-initial.json`: a fixture SQL alias error.
- `scale-accuracy-smoke.json`: strict JSON transformation rejected absent fields.
- `scale-accuracy-live-initial.json`: aggregating raw JSON for inference exhausted
  the worker's memory before the large stage. The first wide-STRUCT projection
  also read unrelated payload fields.
- `scale-accuracy-columnar.json`: independent columns passed the typed scenarios;
  the raw route exhausted memory at the largest stage. Model-authored paths failed
  validation; a matching data result was never fabricated.
- `scale-accuracy-row-local.json`: row-local array evaluation materially improved
  the typed route. It did not cure the raw route's large-stage memory failures.
- `scale-accuracy-catalog-enums.json` and `scale-model-schema-preflight.json`:
  the provider rejected quoted JSON-path string enums. Opaque field IDs avoid
  placing path syntax in the constrained output vocabulary.
- `scale-model-opaque-ids-preflight.json`: supported plans improved, an unauthorized
  relationship was blocked, and a transport failure interrupted the preflight.
  This preflight had no primary records for the queried tenant and is **not** scale
  or nonempty-answer evidence.

Baseline full-data results remain in `scale-accuracy-final.json`; follow-up reports
are separate files so earlier outcomes cannot be overwritten. A nonzero raw-route
failure count keeps the combined experiment red even when the typed route passes;
the summary separates raw, typed and model failures. Do not relabel a failed
comparison as a passing whole-system capacity gate.

## Reproduce

Run from the repository root with the existing qualification dependencies already
running. The known VM-stalling Docker Desktop kernel remains blocked by the host
watchdog. Every run creates a fresh namespace and retains its fixture; only its
own labeled probe container is removed. Reports refuse to overwrite existing files.

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale -workers 4 -timeout 9m -disposable -output /tmp/scale-new.json

# Explicit paid inference, using the existing .env. No credentials in CLI args.
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-live -workers 4 -timeout 9m -disposable -output /tmp/scale-live-new.json
```

`scale-smoke` runs only the first two sizes. `SCALE_MODEL_PREFLIGHT=1` with
`scale-live` runs a small contract preflight, not the scale sweep. Source is in
`tests/architecture/scale_*_test.go`; shared bounded model transport is in
`internal/planner/http_provider.go`.

## What must be proven next

[Selective access-path follow-up](SELECTIVE_ACCESS_PATHS.md) now tests
snapshot-bound element-index coverage, atomic replacement/delete maintenance,
same-element versus independent-element semantics, compound joins and tenant
collisions against independent Go count oracles. The physical route changes, not
the model contract; no new model accuracy result is claimed. Exact returned-record
sets, unseen schemas and natural-language follow-ups remain unqualified here.

[Mixed publication follow-up](SELECTIVE_MIXED_LOAD.md) adds revision-specific Go
oracles while 64-record replacement/delete batches publish concurrently. It also
compares complete changed raw/typed documents, tests batch rollback and rejects
duplicate current parents. The first full-join integrity check exceeded the engine
memory limit and is retained as a failed run; bounded Go comparison replaces that
verification query. These checks do not establish arbitrary record-returning LLM
queries or general-purpose large joins.

[Controlled routing qualification](SELECTIVE_ROUTING.md) now checks full changed
documents after every mixed phase as well as before it; earlier bounded mixed
reports only ran that checker before load. The final run passed 5,997 exact mixed
reads, 7,680 changes, nine metadata-validity equivalence cases and exact element-set
comparisons of parent-filtered extraction. Three read rejections remain capacity
evidence, not answer errors. Model/generalization evidence is unchanged.

This experiment tests a mechanism, not unrestricted JSON intelligence. The next
core gates include further increasing relationship cardinality/fan-out and array sizes; schema
and type drift; many unrelated collections and metadata retrieval; data exceeding
the VM cache; and extending concurrent ingestion/replacement/deletion/query traffic
to sustained multi-process production reader workloads rather than only this harness.
Count exactness alone must be supplemented with exact result-set verification for
record-returning and follow-up queries. Relationship discovery remains distinct
from an explicit relationship contract.

Production integration must publish catalog/column coverage with the data snapshot,
maintain it incrementally after replacements/deletes, and refuse incomplete answers.
The experiment bypasses the authority ingestion queue and production reader broker;
its ingestion timing is not HTTP write throughput. The generic production planner
and reader still need that integration. Single-worker execution remains unqualified
for broad high-cardinality joins; replicated workers do not distribute one query.

Do not add deployment hardening or additional database products to this workstream
until these scale/accuracy measurements justify them. Do not extrapolate a 50-TB
cost, concurrency level or latency guarantee from these local observations.
