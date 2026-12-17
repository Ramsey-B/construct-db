> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Maintained structure and semantic admission

2026-09-25. Follow-up to [the scoped pipeline](NATIVE_PIPELINE_QUALIFICATION.md),
under [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md). Implemented in the native
qualification adapter, **not the public API or a production migration**. No new
service, database product or embedding pipeline.

Current default admission is now [catalog-bound with explicit answerability and
contradiction rejection](NATIVE_CATALOG_ADMISSION.md). This supersedes the model
contract below; the v2 evaluation remains available as an explicit historical
reference. Current code has local regression coverage, not a passing hosted score.

Follow-up: [columnar type evidence and cost](NATIVE_TAG_COST.md) now implements
VARIANT tags, measures two bounded layout comparisons and retains passing native
regressions. This supersedes the unmeasured tag-cost status below, not its broader
scale limitations. The subsequent [first hosted v2 run](NATIVE_MAINTAINED_LIVE_EVAL.md)
passes 7/10 development cases with no incorrect accepted results observed, but
still fails qualification. The implementation-time notes below preserve what was
and was not measured then; the linked report supersedes the pending-live status.

## What changed

The default `NativePipeline.Ask` no longer profiles the selected raw collections
and no longer requires every physical revision to remain unchanged during model
latency. The frozen v1 test explicitly retains that reference path; its first
hosted score remains **6/10**, not replaced by a scripted v2 score.

1. Authority admission derives bounded per-record structural evidence with the
   existing JSON profiler. Original JSON is unchanged. Private `schema_tags`
   encode the original types of paths, including object/array ancestry.
2. The existing PostgreSQL admission transaction merges a conservative schema
   into one of 64 collection metadata shards, selected by the existing record
   authority lane. Metadata commits with the outbox before native publication.
   There is no collection-wide lock or additional raw-data publication protocol.
3. The worker writes raw, projection and tags in the **same native row**. Retry,
   process-death recovery and visibility verification include those tags.
4. `Ask` reads at most 64 indexed metadata rows per selected collection, rather
   than scanning its records. It builds the existing bounded schema context.
5. A structurally valid proposal must have grounded string/numeric literals and
   pass a separate semantic review before SQL execution. Execution checks type
   compatibility in the **same statement** that computes the answer.

Implementation: maintained.go (retired source),
semantic.go (retired source), pipeline.go (retired source),
query.go (retired source), tests (retired source).

## What metadata means—and does not mean

This is **ever-admitted structural discovery**, not an exact current-state
statistical catalog. Type and recognized-format entries are presence flags.
Value changes and repeated array elements do not grow the catalog. Original
values, record samples, raw bodies, tenant IDs and private type tags do not go
to the planner or reviewer. Current frequencies and cardinality estimates are
omitted rather than incorrectly merging replacement/deletion sketches.

Metadata can lead native visibility: an admitted but pending row can introduce a
field before the row is queryable. This cannot create an answer row; only native
execution produces results. Current-state queries need not wait for all admitted
writes. Existing completed-write acknowledgement semantics are unchanged.

Deletion does not erase discovery history. A historical mixed type can therefore
keep a field out of newly planned typed queries after the incompatible record
has been deleted. Budget-exceeded catalog shards remain unavailable. These are
conservative availability limitations; incremental current statistics, safe
reclamation/rebuild and catalog generations remain required work. This version
does not pretend to have solved them with an append-only cardinality sketch.

Maintenance is automatic **during writes**, not a manually triggered profiler or
an asynchronous full-corpus job. Bounded parsing occurs before database locks;
only the schema merge occurs under a shard-row lock. Existing autonomous outbox
workers publish the admitted row. Unchanged schema state avoids a metadata UPDATE,
but admission still reads/locks its shard. Ingest overhead and contention are
not yet qualified at scale.

## Compatibility instead of “nothing changed”

For every predicate, join key and sum operand, the compiler checks the field and
each required structural ancestor against private tags. Missing/null remains
distinct from an incompatible type. For example, replacing an `owner` object
with a string or an `items` array with an object cannot become a false zero.
All elements contribute type evidence, including elements that do not satisfy
the predicate. The guard covers the query's live collection scope, not just
matching rows. Tombstones do not obstruct current-state queries.

Value-only updates, compatible inserts/deletes and unrelated added fields can
pass without replanning. Incompatible changes to consulted types refuse before
accepting an answer. Scalar counts/sums can retain their native subcolumn path;
the real plan includes the tag column and excludes raw. Arrays, joins and raw
output still use the exact raw-JSON execution baseline. Zero *profiling* bytes
does not mean zero raw reads for those queries.

This proof requires exclusive authority writes and correctly derived row tags.
Direct/native writes outside that boundary, arbitrary metadata edits, and mixed
old/new writers are not supported. The new fixture schema adds `schema_tags`;
old retained test databases are not silently migrated. Old rows/intents without
the required evidence must not be promoted as compatible. No existing data or
volumes were wiped to make the tests pass.

## Semantic reliability

`verified`, `clarification`, `unsupported` and `mismatch` are distinct review
outcomes. Invalid reviews, transport errors, unsupported plans and ungrounded
literals accept no data. There is no automatic repair/retry loop. A valid empty
database result remains allowed after admission; a rejected question is not
represented as an empty answer.

The reviewer receives the original question, bounded catalog and candidate plan,
but no answer, record bodies or planner rationale. It checks answerability first,
then requested filters, aggregate, output side and relationship semantics. This
uses the existing provider/client, with at most two calls for a ready proposal.
Boolean language is reviewed semantically; string/numeric literals additionally
must appear with token boundaries in the question. That conservative rule can
reject valid paraphrases or number words; conversation bindings and normalization
are not silently invented.

The OpenAI Docs skill informed the explicit refusal states and separation of
schema validity from semantic judgment: [Structured Outputs documentation](https://developers.openai.com/api/docs/guides/structured-outputs).
Two correlated model judgments can still both be wrong. This gate is a mitigation,
**not a proof of semantic correctness or a demonstrated live-model improvement**.
No hosted calls were made for this implementation. Measure cost/latency, wrong
accepted answers and over-refusals before promoting it.

The transport now distinguishes sanitized timeout errors from other transport
failures without exposing URLs, keys, headers or provider bodies. The v2 frozen
evaluation can retain bounded synthetic proposal/review outputs locally, unlike
the initial live run whose missing proposals limited diagnosis.

## Evidence and limits

- All native opt-in regressions passed under `-race` in 23.959 seconds: engine
  probes, authority crash/retry recovery, query exactness, old reference pipeline,
  maintained compatibility and the new scripted evaluation.
- The maintained concurrency probe returned 12/12 exact answers while five
  value-only writes completed in that race run. Earlier Compose run: six writes.
  Both are short correctness tests, **not throughput/capacity benchmarks**.
- The two-domain frozen suite also passes through the new path with scripted
  proposal/review providers: 16 provider calls, zero hosted calls and zero raw
  profiling bytes. This does not supersede the 6/10 first hosted result.
- The scalar EXPLAIN check verifies no raw scan slot, with tag coverage present.
- Repeated value replacements leave the clean test collection's schema at 530
  serialized bytes. A new authority adapter reads the same durable metadata.
- A later fixture observation had 197 live raw bytes versus 1,585 uncompressed
  tag bytes. These tiny records exaggerate relative overhead, but the overhead
  is real. Compressed disk size, bytes scanned and CPU costs are **unmeasured**;
  do not extrapolate cheap storage or querying at 50 TB from this result.
- Root shared planner/profiler/transport race tests and static checks pass. The
  existing macOS planner linker warning remains; it does not fail the tests.

Logs: [initial Compose run](../../testdata/measurements/native-maintained-v2-initial.log),
[all native regressions](../../testdata/measurements/native-maintained-v2-regressions.log),
[final verified Compose run](../../testdata/measurements/native-maintained-v2-compose.log),
[structured evidence](../../testdata/measurements/native-maintained-v2.json). Final Compose
compatibility test: 2.18 seconds, 12 exact concurrent answers / six writes. The
scripted ten-case evaluation: 0.64 seconds. Final unit race tests: 1.679 seconds.
The [format-test failure](../../testdata/measurements/native-maintained-v2-format-test-failure.log)
is retained: a newly added test incorrectly assumed email-format detection. The
test was corrected to existing UUID/date inference; no frozen LLM case changed.

Hard budgets: 256 fields / 64 KiB per schema shard and merged collection view;
at most 64 shards per collection; one/two selected collections; at most 64 field
cards / 32 KiB model context. They bound work and fail closed, but are not a
solution for unbounded schema diversity. Indexed field/collection discovery and
safe metadata lifecycle remain open. Tags also add O(record field count) storage
and verification work. The query still scans coverage metadata over its scope;
indexed row elimination, tag encoding/compression and distributed growth need
measurement. No blanket capacity claim or production recommendation follows.

## Next gates

1. Run the separate v2 hosted evaluation once, preserve all outcomes, and compare
   with the unchanged first-run baseline. Add held-out paraphrases, valid empty
   answers and adversarial counterexamples before claiming reliability.
2. Measure actual tag storage/read/CPU cost and admission overhead on varied,
   populated collections. Qualify compact/columnar type evidence and array/join
   access paths; do not simply increase scan budgets.
3. Add a safe lifecycle for conservative schema history and current statistics,
   bounded catalog discovery, then multi-node mixed ingest/query qualification.

## Local reproduction

Use the existing native engine and authority PostgreSQL, preserving old volumes.
No `.env` or model credentials are needed for these tests:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline build qualification
OPENAI_API_KEY= PLANNER_API_KEY= PLANNER_PROVIDER=disabled \
DORIS_PIPELINE_MODEL=0 DORIS_MAINTAINED_MODEL=0 \
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline run --rm --no-deps -T \
  qualification -test.v \
  -test.run '^(TestMaintainedSchema|TestSemanticReview|TestMaintainedPipeline|TestNativeMaintainedEvaluation)$' \
  -test.timeout=5m
```

Hosted v2 evaluation has its own `DORIS_MAINTAINED_MODEL=1` opt-in and
`^TestNativeMaintainedEvaluation$` selector (at most 20 calls for ten questions).
It is not enabled by the old `DORIS_PIPELINE_MODEL` switch, and is not an implicit
unit-test side effect. Transfer scope includes synthetic questions, inferred
schemas and the candidate plan for review; never raw records or tenant IDs.
