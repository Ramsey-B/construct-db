> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Replace the bespoke mutable file plane: qualification decision

2026-09-24. Status: isolated replacement experiment, **not production cutover**.

2026-10-01 deployment policy: [self-hosted first, optional Aurora](BACKEND_PORTABILITY_PLAN.md).
Doris remains the current self-hosted candidate. A future Aurora execution adapter
may reuse the Go semantic layer and tests if its complete write/read contract and
implementation cost qualify. It is an alternative deployment, not another engine
to run alongside Doris. This adds no AWS dependency or immediate backend pivot.

2026-09-25 direction reset: [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md)
now governs next work. Freeze unrelated file-plane tuning. Separate mandatory
single-query correctness from the unconfirmed historical-follow-up requirement;
existing API pin promises are unchanged. Qualify the engine, then one integrated
metadata/model/query path, then horizontal scaling. Do not combine unrelated
component passes into a production-readiness claim.

Latest: [maintained metadata and semantic admission](NATIVE_MAINTAINED_METADATA.md)
pass local compatibility/regression tests. Automatic schema shards replace raw
profiling on Ask; native row-type guards survive value-only writes. The reviewed
model path still needs live evaluation, and tag overhead/current statistics/
schema-history lifecycle/horizontal scaling remain open.

Previous: [scoped same-backend integration](NATIVE_PIPELINE_QUALIFICATION.md) passes
scripted write/profile/plan/execute checks and scalar-column exactness/pruning.
The first approved hosted run passed 6/10 development cases; two required refusals
became accepted empty answers, so model reliability remains unqualified.
The subsequent implementation above replaces its full-scope on-demand profiling
and revision-fence defaults without claiming production scale.

Write-authority follow-up: [native per-record authority](NATIVE_RECORD_AUTHORITY.md)
adds durable bounded admission/recovery through existing PostgreSQL, with real
conflict, crash, expired-label and Compose-worker tests. The original direct-load
harness remains pre-authorized; do not interpret its receipts as this adapter's
write contract. Outbox bandwidth, batching and horizontal scaling are unqualified.

Query follow-up: [validated native query compiler](NATIVE_QUERY_CONTRACT.md) now
enforces typed predicates, same-element arrays, compound equality joins,
parent-distinct aggregates/raw results and same-statement coverage/output budgets.
Its live correctness regressions pass. It currently parses scoped raw JSON;
do not mistake that baseline for a qualified scalable physical access path.

Independent answer-quality track: [schema growth and planner accuracy](SCHEMA_PRESSURE_ACCURACY.md).
The scope-before-ranking fix and its live tests exercise the legacy planner, not
Doris. Storage throughput and bounded LLM context are separate gates; neither
proves semantic retrieval, joins or accurate answers at massive catalog scale.

[Indexed collection discovery](INDEXED_COLLECTION_DISCOVERY.md) now adds automatic
structural postings to the existing PostgreSQL catalog candidate. This is metadata
work, not a reversal of the storage-engine decision or a Doris planner integration.

## Why the architecture needs to change

The product idea remains sound: varied JSON in collections, lossless retrieval,
inferred structural/relationship metadata, and validated database execution of
model-generated plans. The mutable analytical storage implementation is the risk.

[Optimistic repair](OPTIMISTIC_SLICE_REPAIR.md) still fences a domain's table
pair. An unrelated publication invalidates a prepared replacement and causes an
exclusive retry. More workers cannot remove that dependency. The earlier
[rewrite probe](DISTRIBUTED_FILEPLANE_MAINTENANCE.md) found increasing metadata
preparation work for unchanged selected work. Splitting domains reduces the scope
but leaves us implementing mutation, compaction, uniqueness, migration and recovery
in every domain. These are weaknesses of **our protocol**, not universal limits of
Iceberg/Trino. Stop making more file-plane tuning the primary path to production.

## Replacement candidate

Qualify Apache Doris as the mutable storage/execution layer. Do not permanently
add it alongside Trino/Iceberg or dual-write the application. The first slice is
[an isolated Go module and one Compose service](../../tests/nativejson/README.md).
Existing APIs, production code and data remain unchanged. Retain the previous
backend's exactness tests as oracles; do not port the application before qualification.

One native unique-key row per `(tenant, collection, record)` contains original JSON,
revision, tombstone, optional queryable `VARIANT`, and explicit projection coverage.
Arrays remain in their parent row: no application-owned raw/items publication pair.
Engine-owned merge-on-write, sequence ordering and compaction replace that machinery.
This relocates responsibility into a maintained engine; it does not mean the engine
has no commit coordination, tablet contention or scaling limits. See
[unique-key tables](https://doris.apache.org/docs/4.x/table-design/data-model/unique/)
and [sequence ordering](https://doris.apache.org/docs/dev/data-operate/update/unique-update-concurrent-control/).

Keep the Go inferred catalog, scoped descriptions, evidenced relationship discovery,
compound declarations, validated planner and held-out LLM evaluations. Native schema
inference does not establish business meaning or prove join cardinality. The LLM
still reasons over bounded metadata, never the whole data corpus.

## Compatibility gates: do not silently relax these

1. **Lossless JSON and completeness.** Native VARIANT is not byte-preserving; the
   first probe rejected duplicate keys. Store raw independently in the same row.
   The harness classifies unsupported projections as raw-only, including duplicate
   keys and numeric representations outside its conservative int64 envelope.
   Queries must never treat unprojected data as absent. Budgeted fallbacks, richer
   typed support and bounded completeness proofs remain unfinished.
   [VARIANT reference](https://doris.apache.org/docs/4.x/sql-manual/basic-element/sql-data-types/semi-structured/VARIANT/).
2. **Array/join correctness.** Preserve same-element predicates, parent distinctness,
   nested array ancestry, missing/null distinction, type drift, compound keys and
   tenant authorization. A numeric-to-string cast does not establish identity.
   Test SQL is not a production compiler or an LLM accuracy evaluation.
3. **Write authority.** Sequence ordering prevents older deliveries winning; it
   does not implement revision-CAS or reject equal-revision conflicting payloads.
   Preserve per-key authoritative admission, immutable operation/revision bindings,
   unchanged-write suppression and bounded recovery. Do not replace the current
   lock with a new tenant/table-wide lock. Harness revisions are pre-authorized.
4. **Ambiguous outcomes.** Validate native receipts and every loaded/filtered count,
   not HTTP 200 alone. The harness fails on Publish Timeout, existing labels and
   network uncertainty, with content-bound labels and no new-label retry. Production
   reconciliation after response loss or label expiry remains a gate.
   [Stream Load](https://doris.apache.org/docs/4.x/data-operate/import/import-way/stream-load-manual/).
5. **Historical consistency.** Doris documents READ COMMITTED, not reusable
   historical pins. A current-statement result cannot be called a historical
   snapshot. Test raw return within the query, not subsequent unpinned hydration.
   Follow-ups, paging and concurrently changing related collections need a viable
   bounded snapshot strategy. Materializing one result does not preserve arbitrary
   historical joins. If compatibility requires another bespoke storage engine,
   reject this candidate or seek a product decision; never silently weaken pins.
   [Transactions](https://doris.apache.org/docs/4.x/data-operate/transaction/).
6. **Object storage and lifecycle.** This experiment uses local volumes, not S3.
   Separated-storage Doris adds a metadata service, recycler and FoundationDB.
   Qualify that operating/cost tradeoff before selecting it for 50 TB. Measure
   raw/projection duplication, compression, indexes, head metadata, compaction,
   tombstone retention, reclamation and backup/restore. An immutable raw-object
   locator instead of an inline string is an alternative to measure, not a free
   reduction in cost or consistency work.
   [Deployment topologies](https://doris.apache.org/community/developer-guide/all-in-one-image/).

## Qualification sequence and stop rules

1. Native semantics: exact original JSON, collection identity, replacement/delete,
   stale deliveries, same-element arrays, joins/aggregates and explicit incompatible
   document handling. Preserve failures as well as successes.
2. Fixed-cadence mixed ingestion/query runs over growing populated data. Report
   offered/accepted writes, publication lag, exact-query counts, refusals, bytes,
   CPU/memory, physical storage and compaction backlog; check a full final revision
   oracle. Compare matched workloads/resources before claiming relative speed.
3. Native process/crash recovery, response-loss reconciliation, conflicting same-key
   writes, finite history and pin compatibility. Stop before API migration if any
   exactness contract remains unresolved.
4. Multi-node 1/2/4 independent worker qualification with replicas, skewed keys and
   tenants, increasing bytes/metadata, simultaneous joins/compaction, worker failures
   and rebalancing. A one-BE container does not prove horizontal scaling. Qualify
   many unrelated collections and rapidly changing paths, with explicit native
   subcolumn/metadata budgets. Do not assume a single ever-widening VARIANT table,
   eight permanent hash buckets, or one table per collection is the production
   layout. Require an engine-supported growth/rebalance strategy before promotion.
5. Adapt the generic compiler/profile worker only after the early gates. Re-run
   held-out model tests across IT, commerce and other heterogeneous data. Evidence
   invalidation must not force whole-collection reprofiling or refuse every fresh
   query after an unrelated write. Autonomous indexing stays budgeted/reversible.
6. Test the object-store topology with data exceeding cache and long-duration mixed
   load. Publish scaling curves, throughput/freshness SLOs and compute/storage cost,
   not “unlimited scale.” Broad exact joins still cost work proportional to data
   touched; cheap model context does not make all database queries cheap.

Reject or reassess if correctness requires global serialization, unsupported data
is silently lost, compaction cannot keep up, or extra workers cannot improve the
target workload. A short pass earns the next experiment, not production approval.

## Precedence

This supersedes the **next-work direction**, not historical evidence or product
contracts, in the distributed architecture/write-plane plans. No existing backend
has been promoted or removed. Results and precise limitations are recorded in
[the experiment README](../../tests/nativejson/README.md). Do not add another scheduler,
model or ancillary service to conceal an unqualified data plane.

First evidence: native semantic and 131,072-record mixed tests passed. The default
million-record profile failed its BE memory limit; a separate reduced-thread-cache
profile passed the same workload and unchanged CPU/memory budgets after restart,
then passed a second million-record run without another restart.
Both reports are retained. This earns continued bounded qualification, not a switch
to Doris. Historical pins and write-authority compatibility remain hard gates even
if the next capacity tests pass.
