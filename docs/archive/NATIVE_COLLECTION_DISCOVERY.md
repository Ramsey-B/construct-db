> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native collection discovery

Follow-up: [scoped description discovery](NATIVE_DESCRIPTION_DISCOVERY.md) adds
optional description-word lookup and request-local notes for unfamiliar physical
names. The original exact-name evidence below is retained; description-assisted
execution and hosted semantic accuracy are separate qualifications.

Follow-up to [the capacity checkpoint](NATIVE_COMPUTE_CAPACITY.md). Earlier
100/1,000-collection tests explicitly supplied the right collection pair. That
does not qualify navigation of an unfamiliar catalog. This change connects a
bounded discovery step to the existing native metadata/intent/compiler path.

## Contract

`NativePipeline.AskDiscovered(ctx, tenant, declarations, question)` is opt-in;
existing explicit-scope `Ask` is unchanged. There is no new service, model
dependency, vector index or raw-data scan.

1. The provider sees only the question and a bounded structured-output contract.
   It proposes at most eight exact collection names or field leaf names. Neither
   tenant, raw values, the complete catalog nor physical table names are sent.
2. The existing PostgreSQL catalog resolves each hint inside the trusted namespace
   and tenant. Two new indexes support field-to-collection seeks and gap checks.
   Seek pagination skips duplicate field paths/lanes rather than decoding all
   postings for a common field. Each hint resolves at most 17 collection hits.
3. Results are a complete lexical union, never top-k selection. A missing hint,
   more than 16 total matches, incomplete metadata, ambiguous two-collection
   relationship or more than two selected collections refuses. Lexical overlap
   never authorizes a join; declarations still come from trusted server policy.
4. The selected scope uses the existing bounded field lookup, independent intent
   agreement, typed compiler, same-element array handling, compound relationship
   equality, snapshot coverage and native result checks.
5. After execution, discovery repeats before exposing the result. New candidates
   or metadata gaps invalidate the answer and clear returned data. This relies on
   the append-only historical field catalog; it is not a cross-database transaction.

The request does not force a single interpretation of ambiguous metadata. Refusal
is preferable to a confident count from only one of several matching collections.

## Deliberate limits

In the original field/name slice, names are exact and case-sensitive. It does not solve unfamiliar
names, synonyms, descriptions, value search, inferred relationship admission,
multi-hop joins or cross-collection unions. A model may omit or misinterpret a
hint; independent intent agreement is useful but is not a proof of understanding.
Hosted-model evaluation with held-out paraphrases remains necessary. An empty
lookup does not establish absence of the requested real-world data.

Metadata describes ever-admitted structure, not current row counts. Deleted or
renamed fields can conservatively retain ambiguity. An incomplete schema anywhere
in the tenant refuses automatic discovery; explicit-scope querying remains
available. Larger/deeper documents can trigger this limitation. Solving it requires
bounded metadata repair or better localized coverage, not ignoring gaps.

Index construction is performed by the candidate's bootstrap DDL. On an existing
large catalog, deploy indexes using a planned online migration before worker
restart; startup index creation is not a production migration strategy. The extra
index consumes storage/write work and still needs capacity measurement.

## Qualification

`DORIS_COLLECTION_DISCOVERY=1` enables `TestNativeCollectionDiscovery` against the
existing isolated native fixture and control PostgreSQL. It writes through the
authority, grows 100→1,000 tenant collections and 64→512 queried entity records,
and calls `AskDiscovered` without caller-selected collections. Exact scalar,
array, compound-join and cold-field aggregate oracles check results, along with
array counts and byte-exact raw record output. Duplicate
join targets must not multiply parent totals; a foreign tenant must not leak.

The provider is scripted to isolate execution/discovery integration. This is not
LLM accuracy, sustained concurrent traffic, independent-node scaling or TB evidence.
Negative cases include broad fields, unknown/case-mismatched names, missing hints,
ambiguous scope, metadata gaps and a candidate inserted after discovery but before
query execution. Each accepted result must use bounded metadata and zero raw
profiling bytes. Results and any failures are retained in the measurement folder.

The added-compute capacity checkpoint predates these extra catalog indexes.
Do not combine the two results into a claim that the integrated discovery path
has passed the sustained offered-rate capacity gate. That remains a separate
combined-workload qualification, including metadata-index write costs.

## Measured result

`native-collection-discovery-v3.json/.log` passes all twelve end-to-end cases:
six query shapes at each population. Planner context is unchanged across growth,
683–1,723 bytes for the aggregates, 882 for array counts and 696 for raw records.
Discovery adds one scripted call; complete queries use four calls including field
selection and independent intent agreement. Collection search plus post-query
recheck uses four logical probes for single-collection cases and eight for joins.
There are zero raw profiling bytes. Metadata fetched for the sum cases grows
from roughly 30–50 KB to 181–210 KB as more of the fixed 64 schema lanes fill;
it does not all enter model context. These are bounds, not constant storage cost.

Actual PostgreSQL `EXPLAIN ANALYZE` evidence uses the discovery index for both
initial and subsequent seeks, at most one collection per seek. The narrow field
returns one collection with ten shared-buffer hits; the broad field stops at 17
with 88 hits and refuses. Both happen to be cache-resident; this is not cold-cache
latency or a guarantee that physical I/O is constant as the catalog grows.

All refusal/tenant/drift controls pass. The final default race suite passes in
21.234 s (`native-collection-discovery-unit-v3.log`); `go vet ./...` passes.
No fixture OOM or restart occurred. The earlier v1 integration also passes.
The strengthened v2 attempt fails because its scripted count proposal requests an
unused sum field; the existing required-field guard correctly refuses it. The
provider fixture was corrected without weakening the guard, and v2 remains saved.
The first default-suite attempt is a sandbox socket-bind failure, not a database
failure; the permitted reruns pass.

Cleanup: removed only this turn's disposable discovery container, its two native
data volumes and project network after saving evidence. Synthetic native records
can be regenerated; their test control metadata remains. All seven original
application containers are healthy, VM allocation is restored to four CPUs/16 GiB,
and about 29 GiB disk is available. Pre-existing fixture/application volumes remain.

Next: broaden to held-out semantic discovery, descriptions and declared relation
catalog lookup; vary current data and collect exact accepted-answer/refusal scores
under concurrent writes and added capacity. Do not report a scripted integration
pass as completion of the user's general natural-language accuracy goal.
