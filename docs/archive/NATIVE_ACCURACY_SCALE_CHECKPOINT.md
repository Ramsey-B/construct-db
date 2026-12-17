> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native accuracy and growth checkpoint

Follow-up: [paged catalog](NATIVE_PAGED_CATALOG.md) replaces the default adapter's
whole-collection metadata merge. The ceilings/results below describe this historical
v10 checkpoint; its hosted scores are not new scores for the paged path.

2026-09-26. User authorized bounded hosted accuracy tests and reasonable local
scale testing. **Qualification adapter only. Production, general accuracy and
horizontal capacity remain unqualified.** No new database, service or dependency.

## What changed

- v7's two-interpretation contract passed all six supported baseline queries
  live, but its broad response schema allowed ordering a string version. The
  compiler rejected the plan; refusal classification was still wrong.
- v8 binds field aliases, operators and literal types in response-schema branches.
  This prevents generation of an invalid typed comparison but does **not** prove
  meaning: the model sometimes substitutes equality, drops the comparison, or
  proposes null. Server validation and interpretation agreement remain mandatory.
- A frozen 20-question challenge exposed a correlated wrong answer: both calls
  chose **customers** for “Return orders linked by purchaser to customers whose
  name equals South.” They returned one customer instead of the one order.
- v9 checks a narrow, unambiguous leading output clause in Go: `return`, `list`,
  `show`, or `count`, optional `the/all/distinct`, then a literal catalog collection
  name. Output entity and mode must match. It does not guess bindings from names
  appearing in predicates, quoted strings or descriptions. Overlapping names
  do not create a binding. The captured wrong answer is retained and replayed.
- v10 also binds that explicit target/mode in the **generation schema**, so the
  model can produce the correct reverse join instead of merely being rejected.
  Go still checks the result when a provider ignores the schema. A fixed `where `
  introducer is allowed on explicit null/missing/boolean evidence clauses, but
  the entire original excerpt must still occur verbatim in the question.

No automatic repairs/retries, dropped predicates or silent model upgrade. The
explicit-output check is not a general natural-language parser. Two calls can
still agree on the same incorrect interpretation outside deterministic checks.

## Evaluation design

Same `gpt-4.1-mini`, resolving to `gpt-4.1-mini-2025-04-14`; existing private key,
OpenAI endpoint, only synthetic questions and bounded schemas. No stored raw
records or tenant identifiers sent. Responses are judged against exact database
results and refusal types, not by an LLM grader.

The original ten-case baseline remains unchanged. The new
[20-case challenge](../../tests/nativejson/testdata/pipeline-challenge-v1.json) was frozen
before its first hosted run:
`2f2749b9cdd708a7dfd6f863a5ca7cfb0722fd09a382fcabfd1f55fab091441e`.
It includes reverse joins, joined sums, same-element arrays, thresholds, quoted
instructions/references as literal data, empty results, null versus missing,
redundant negation, unsupported operators and absent conversation context.
It is agent-authored, uses known fixtures, and is **not an independent holdout**.
After inspecting its failures it is development/regression data.

| Revision / suite | Strict passes | Supported exact | Correct negative outcome | Wrong accepted | Hosted calls |
| --- | ---: | ---: | ---: | ---: | ---: |
| v7 baseline | 9/10 | 6/6 | 3/4 | 0 | 16 |
| v8 baseline | 8/10 | 6/6 | 2/4 | 0 | 17 |
| v8 challenge | 16/20 | 11/14 | 5/6 | 1 | 33 |
| v9 baseline | 9/10 | 6/6 | 3/4 | 0 | 16 |
| v9 challenge | 16/20 | 11/14 | 5/6 | 0 | 32 |
| v10 challenge | 18/20 | 14/14 | 4/6 | 0 | 34 |

Every version ran once, with every failure retained in
[measurements](../../tests/nativejson/testdata/measurements). Generic admission errors
are not scored as correct unsupported/clarification responses. Supported-query
refusals are failures, not accuracy wins. The v9 guard removes the captured wrong
answer, but does not by itself make that supported query available.

The [v10 challenge](../../tests/nativejson/testdata/measurements/native-intent-v10-challenge-model-initial.json)
answers all 14 supported questions exactly, including the reverse join, missing
field and explicit null checks. No wrong accepted answer was observed in this run.
Two unsupported questions still fail strict grading: NOT is labeled clarification,
and string-version ordering proposes an invalid null filter that admission rejects.
Neither executes. This remains an 18/20 **failed** strict suite, not a 100% claim.
The v10 ten-case baseline was tested locally, not rerun against the hosted model.
Do not combine different revisions or count local scripted cases as model successes.

[Machine-readable ledger](../../tests/nativejson/testdata/measurements/native-accuracy-growth-checkpoint-v1.json)
retains all six hosted runs: 148 calls total, no automatic retries. The final
[local race-enabled checks](../../tests/nativejson/testdata/measurements/native-intent-v10-local.log)
pass, including both scripted question sets, captured mistake replay, catalog
boundaries and all 18 population checks. The preceding combined authority/query/
metadata regression also [passes](../../tests/nativejson/testdata/measurements/native-intent-v9-regressions.log).
Final image: `sha256:4bfcbbe521af83abd032223a6e711e30fd9f5ba21d5a6457a4ab67f71c833d48`.

## Data-growth result: actual integrated path, not horizontal capacity

Executable population test (retired source),
[first report](../../tests/nativejson/testdata/measurements/native-intent-population-v1.json).
Six actual captured v7 model interpretations are replayed at three population
sizes. There are **zero fresh model calls in this test**. Each Ask still reads
maintained metadata, validates both captured interpretations, compiles a query
and executes against the real database. Inputs must remain byte-identical.

Every added record goes through `Authority.Write`, including durable admission,
schema maintenance, native publication and acknowledgement. Eight concurrent Go
writers, one existing Doris BE/FE; no direct bulk-load bypass. Linked records are
independently replicated with adjusted IDs. Array traps and orphan devices remain.
Some existing text fields receive 32 KiB payloads without adding schema fields.

| Queried fixture records | Raw JSON bytes | New-write elapsed | Checks |
| ---: | ---: | ---: | --- |
| 10 | 848 | seeded baseline | 6/6 exact |
| 100 | 303,392 | 1.858 s for 90 new records | 6/6 exact |
| 1,000 | 3,329,732 | 18.279 s for 900 new records | 6/6 exact |

All 18 checks returned the expected counts, sums, IDs and byte-exact raw records.
Model-context hashes were identical per question at every population size;
context stayed about 1.1–1.8 KiB. No raw profiling was performed. The outbox was
empty at every completed stage. These local durations are observations, not SLOs.
Concurrent unrelated qualification workloads and warm caches confound capacity
interpretation; this test deliberately makes **no throughput scale-out claim**.

Maintained-metadata reads still grew while more lanes became occupied: the IT
scope grew from 5 shards / 6,501 bytes to 121 shards / 157,875 bytes. That is bounded
by the current two-collection/64-lane layout, not zero metadata work. All scoped
rows still participate in coverage checks; array and join queries remain the raw
scan baseline. Constant model input does not mean constant database cost.

## Explicit limits found, not hidden by the growth test

Executable boundary checks (retired source):

- At most **two selected collections** in the native qualification query path.
- At most **64 queryable fields** in model context; 65 refuses the whole request.
- At most **256 accumulated schema fields**, including structural nodes, in the
  conservative merge. Overflow marks metadata incomplete. Empty/deleted input
  does not restore completeness; historical schema reclamation is not implemented.
- No multi-hop joins, grouping/averages, transformed join keys, nested-array
  queries or arbitrary logical expressions in this compiler yet.
- Per-record publication and one PostgreSQL metadata head per identity are not
  qualified for massive ingestion or distributed control-plane capacity.
- No 1/2/4 independent execution-worker comparison, rebalance, long-running
  compaction equilibrium, durability/restore or 50 TB cost qualification.

These are **current implementation/product limitations**, not a demonstrated
fundamental limit of the underlying database. They prevent claiming the user's
massive, varied-JSON goal is complete today.

## Next implementation gates tied to the goal

1. **Separate full metadata storage from per-request model context.** Replace the
   collection-wide accumulated-field ceiling with paged/sharded per-field catalog
   entries in the existing control store. Provide bounded lookup/description of
   paths and relationship endpoints. Do not simply increase token budgets, silently
   truncate fields, or let one historical wide document disable unrelated fields.
   Acceptance: 64, 65, 256, 257 and 10,000 distinct paths; selective questions still
   find every required field with bounded context, and omitted/ambiguous conditions
   refuse explicitly. Metadata lifecycle must remain bounded under replacements.
2. **Broaden supported relational semantics deliberately.** Preserve typed,
   same-statement coverage and exact raw output while adding multi-collection
   planning, grouping and aggregates. Publish the supported contract; unsupported
   operations must not be silently approximated with a narrower query.
3. **Qualify ingestion and physical query costs.** Measure per-record protocol
   overhead versus bounded native batches without weakening revision/conflict or
   recovery guarantees. Qualify selective array/join access paths and compatibility
   coverage costs against the existing exactness oracle. More data alone does not
   demonstrate cheap selective querying.
4. **Run identical mixed workloads on 1/2/4 independent execution workers.**
   Include increasing populated bytes, schema diversity, hot tenants, simultaneous
   replacements/deletes, worker loss/rebalance and sustained compaction. Record
   CPU/memory/topology, database work, pending metadata/writes, completed answers,
   refusals and latency. Fit-for-purpose hardware is required before a throughput
   verdict; container counts on one constrained laptop are not horizontal proof.
5. **Continue accuracy evaluation on new, frozen domains/questions.** Keep all
   observed failures as regressions. Track wrong accepted answers, supported exact
   answers, false refusals, clarification and cost separately. Preserve a truly
   independent holdout before further model/prompt optimization.

These gates supersede another open-ended round of tuning the same ten questions.
The OpenAI Docs skill informed the evaluation separation and response contracts:
[evaluation best practices](https://developers.openai.com/api/docs/guides/evaluation-best-practices),
[Structured Outputs](https://developers.openai.com/api/docs/guides/structured-outputs).
