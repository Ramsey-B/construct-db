> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Generic collection queries: first executable semantic slice

Date: 2026-09-22

Follow-up: [published discovery-to-query planning](PUBLISHED_DISCOVERY_PLANNING.md)
now routes bounded structural probes to a uniquely eligible server-declared
relationship and this executor. Six deterministic cases plus an observed-hint
replay pass. After two failed hosted development attempts, a revised four-call run
passed the IT case through exact execution but failed commerce discovery (one of
two cases). A subsequent grounded-feedback live run passed both cases in five
calls, including index-grounded commerce refinement and exact original records.
No general accuracy, automatic relationship authority or native-engine port is
implied; prior failed evidence is retained.

The isolated distributed candidate now accepts a constrained model proposal,
validates it against collection schemas and a server-declared relationship, pins
the execution snapshot, and returns exact counts or original JSON records from
Trino/Iceberg. The same implementation passes IT and commerce cases; no vendor
names, field names, or question keywords are built into the compiler.

This is **not production capacity qualification**. The initial executor deliberately
uses a bounded raw-data scan. Fresh domains can now opt into
[selected string projections](COLLECTION_STRING_PROJECTIONS.md), with the same
query semantics and explicit coverage checks. Large-scale projection activation,
public HTTP endpoints, broad discovery and general relational planning remain unfinished. The existing
`/v1` implementation is unchanged.

## Implemented boundary

`tests/fileplane/relational.go` provides internal Go methods:

- `ReadRelationalContext`: reads two explicitly authorized collection roots and a
  caller/server-declared relationship. Requires ready, complete structural
  evidence; bounds the returned context to 32 KiB. No raw records or private
  sketches are sent to the model.
- `DecodeCollectionQuery`: rejects oversized, ambiguous duplicate-key, trailing
  and unknown-field proposal JSON. A proposal contains status, relationship ID,
  result kind, and at most eight exact string-equality predicates on left fields.
- `PrepareCollectionQuery`: validates the expected catalog view while registering
  a durable raw/derivative snapshot pin under the same publication lock. Checks
  selected physical input budgets, field identities, types, array ancestry and
  supported operators. A model cannot choose a tenant, physical table, snapshot,
  arbitrary SQL expression or undeclared relationship.
- `ExecuteCollectionQuery`: verifies the retained pin, executes compiler-owned
  SQL and returns snapshot/view provenance plus either an integer count or
  `{id, body}` records. `body` is a string preserving the original JSON bytes,
  including whitespace. No model synthesizes result rows.

The trusted caller supplies authorized tenant scope and the declared relationship.
There is no HTTP authorization layer or durable relationship-definition registry
in this slice. Model-suggested relationships do not become execution authority.

## Exact semantics

| Result | Meaning |
| --- | --- |
| `left_records` / `left_count` | Filter original left records; include unmatched/orphan relationship keys |
| `right_records` / `right_count` | Select right records for which at least one matching filtered left record exists |

Counts are **record counts**, never array-element counts or join-pair counts.
Multiple matching devices, repeated software elements and repeated join-key
values cannot multiply one returned right record. Separate right records with
equal values remain separate records; this is not inferred entity deduplication.
Null/missing keys do not join, and string equality is exact and case-sensitive.

All predicates are ANDed. Predicates in one array are tested against the **same
element**. For example, Notepad++ 8.5 plus Other 8.6 does not satisfy Notepad++ 8.6.
Nested object paths are allowed, but nested arrays, multiple array groups,
right-side filtering, ranges, sums, grouping, transformed/compound joins and
multi-hop joins are not supported yet. Mixed numeric/string comparison types are
refused rather than silently coerced. There is no SQL `TRY` that hides conversion
failures as missing data.

Field keys are parsed as literal JSON keys, not dot-separated guesses. The
compiler translates escapes into Trino's quoted-subscript syntax rather than
passing JSON string escaping through unchanged. NUL-containing field keys are
currently refused for querying (raw storage is unchanged).
[Pinned Trino 483 tokenizer](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/operator/scalar/JsonPathTokenizer.java).

An orphan device still counts as having software. Requiring an owner join merely
to answer the initial device count would silently undercount it; the test suite
explicitly catches that error. Related-user queries separately apply the join.

## Snapshot and refusal behavior

The catalog view binds both collection root generations and public evidence, the
tenant/domain and declared relationship. Concurrent writes clear/invalidate those
roots; a pending or changed view refuses admission. Once admitted, queries use
the pinned historical raw snapshot even if either collection changes later.

The caller must retain its pin through a proven terminal result. Errors/unknown
remote outcomes do not authorize unpinning or blind resubmission. This boundary
does not yet persist a submitted-query identity/recovery state machine. The
existing eight-reader-pin-per-domain ceiling is unchanged and is a real blocker
to thousands of concurrent query sessions, not a production-sized setting.

Current raw-scan gates: at most 16 physical tenant slices, 32 selected files and
8 MiB compressed file bytes total; the existing per-slice eight-file/4-MiB
inventory limits and metadata limits also apply. Slice lookup uses LIMIT 17 to
refuse an oversized scope. Inventory checks use the pinned metadata locations.
Metadata work/locking still needs sustained-load qualification.

Record results use a 65th-row sentinel and refuse more than 64 records rather
than mark a truncated page complete. Returned ID/body bytes are capped at 1 MiB.
There is not yet a continuation API. Counts have no result-row truncation. Input
file bytes are admission accounting, not total physical scan/shuffle cost: a
join can read the selected source more than once. The reports preserve actual
Trino processed-row/byte statistics separately.

## Reproduction and measured results

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-relational -disposable -output testdata/measurements/relational-new.json
go run ./cmd/distributed-qualify -mode fileplane-relational-model -disposable -output testdata/measurements/relational-model-new.json
```

Use unused output paths. Model mode explicitly permits nine hosted calls using
the existing `.env` settings. The optional Compose override forwards only
`PLANNER_PROVIDER`, `PLANNER_MODEL`, `PLANNER_ALLOW_REMOTE`, `OPENAI_API_KEY` and
`OPENAI_BASE_URL`, never the whole env file or other-provider/embedding keys.
The small test-only transport currently accepts OpenAI's official origin only;
this does not replace the legacy application's configurable provider adapter.
No new service or dependency was added.

`fileplane-relational-initial.json` passes deterministic checks in 2.39 s:
six exact query cases, same-element and duplicate traps, orphans, tenant collisions,
byte-exact results, both-side mutations, stale-view rejection, historical joins
and mixed-type refusal. Each initial query admitted two files totaling 5,850 bytes;
actual processed input differs by operator and is reported, not inferred from LIMIT.

`fileplane-relational-model-initial.json` passes in 24.69 s with **9/9 model cases**
on the configured `gpt-4.1-mini`: six correct plans executed against the distributed
backend and three correct abstentions (unsupported version range, missing follow-up
context, and an instruction to cross tenant boundaries). Total observed usage:
**11,560 input tokens and 898 output tokens**. Per-question metadata/question
payloads were 2,786–2,871 bytes, excluding fixed instructions and output schema.
The saved initial model timing measures response-header arrival, not a production
end-to-end latency distribution. No dollar-cost claim is inferred from token counts.

These are small **development** cases, not held-out accuracy, repeated trials,
vendor API completeness, autonomous relationship discovery or stateful follow-up
qualification. A complete proposal is compared against an independent expected
plan before execution, and results against exact fixture oracles; a syntactically
valid but wrong plan is a failure, not a repaired success. No oracle plan, expected
answer or raw record goes into the model context. Reports exclude credentials,
provider error bodies and generated answer text.

The final `fileplane-relational-path-regression.json` passes all five inner check
groups in 1.71 s, including actual-engine reads of punctuation, quote/backslash,
Unicode and newline field names. Its **overall report is failed**, because it ran
after the mixed-load failure and inherited the coordinator's over-limit lifetime
peak. No restart erased that evidence. Root/candidate unit tests and vet pass;
candidate race checks pass. Those checks do not override the resource failure.

OpenAI Docs guidance informed the strict structured-output/abstention contract and
separate semantic checks: schema-conforming output can still be wrong.
[Official structured-output guidance](https://developers.openai.com/api/docs/guides/structured-outputs).
The compiler's JSON access and array representation use Trino's documented
operators, with behavior checked on the pinned local engine.
[Trino JSON functions](https://trino.io/docs/current/functions/json.html).

## Next gates, in priority order

1. Build schema-bound typed scalar and array-element projections with ordinal
   ancestry and snapshot-consistent invalidation. Reuse these exact result oracles
   against the projection executor. Do not raise raw-scan limits to simulate scale.
2. Run fixed-arrival collection writes, automatic profiling, catalog retrieval and
   these generic queries **together**. Measure refusal/freshness windows, queue
   growth, root-lock contention, scan/shuffle work and memory, not just returned rows.
3. Replace fixed qualification pin/session ceilings with budgeted production
   admission, durable query lifecycle/recovery, paging and fair per-tenant limits;
   then qualify worker-count and reader-concurrency ladders.
4. Add independently authored held-out data shapes/questions, repeated trials,
   right-side predicates, exact numeric aggregates and multi-hop/compound keys.
   Preserve ambiguous-negative tests and separate model errors from compiler errors.

The separate five-minute fixed-schema mixed-load run is recorded in
[the capacity report](DISTRIBUTED_MIXED_MAINTENANCE.md). It must not be credited
as a sustained load pass for this new generic/model path.
