> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Self-hosted first, optional Aurora backend

2026-10-01. Planning decision only; no new dependency, cloud deployment, runtime
configuration or supported backend is introduced by this document. Complements
[architecture go/no-go](ARCHITECTURE_GO_NO_GO.md) and the
[product milestone](PRODUCT_MILESTONE.md); it does not reorder their accuracy and
scale work. Neither the current native candidate nor Aurora is production-qualified.

## Decision

- A complete self-hosted deployment remains a first-class requirement. Local
  development and its default test suite must run through Docker Compose without
  AWS accounts, IAM, Glue, Aurora or hosted model access. Hosted model evaluation
  remains separately opt-in.
- Continue qualifying Doris as the current self-hosted storage/execution candidate.
  Preserve the option of Aurora PostgreSQL as an alternative hosted execution
  backend, not a mandatory service beside Doris.
- Share the Go product/semantic layer and correctness tests. Isolate only the
  engine-specific operations we actually need. Do not build a general plugin
  framework, universal SQL translator or multi-engine query federation system.
- One configured backend owns a deployment's dataset. No automatic cross-backend
  routing, fallback to AWS, permanent dual writes or requirement to operate both.
  Endpoint/credential environment settings select provisioned, qualified resources;
  changing an environment variable is NOT a data migration or proof of compatibility.
- Supporting both cheaply is a design objective, not an established estimate.
  If Aurora requires a second mutation/compaction coordinator, product semantics
  changes or substantial new infrastructure, stop and reassess before building it.

## Shared behavior and the small adapter boundary

| Keep shared in Go | Isolate behind a backend adapter |
| --- | --- |
| Tenant/collection/record identity, API contracts, lossless raw-record semantics | Physical record layout, write publication, replacement/delete and recovery |
| Inferred catalog model, scoped descriptions, relationship evidence and approvals | Bounded source reads/change checkpoints and backend-specific statistics |
| Metadata navigation, model field choices, validated logical query plans | Typed SQL generation, parameter binding, execution and cancellation |
| Required array/null/type/join semantics, exact result contracts and refusal rules | Snapshot/visibility mechanisms, coverage checks and native type representations |
| Query budgets, evaluation oracles and optimization policy | Cost/scan measurements, indexes, compaction and resource controls |

The seam is a validated logical plan plus explicit read/write guarantees, not
an assumption that the same SQL or table layout runs everywhere. Existing native
Go types are inputs to extracting this seam, not an already portable interface.
Keep current code concrete where there is only one implementation; extract small
interfaces when implementing a real second adapter, rather than preemptively
refactoring the entire repository.

Each adapter must report verified capabilities and relevant limits for raw reads,
mutation visibility, revisions/retries, query operators, snapshot/pagination
behavior, coverage, cancellation and supported physical optimizations. Required
semantics cannot silently degrade to the intersection of two engines. Missing
capabilities must reject the affected operation before execution; a read-only
integration is not advertised as a complete writable product backend.

Keep logical catalog/relationship definitions exportable and independent of AWS
resource names. Physical locators, snapshot tokens, coverage receipts and caches
remain backend-specific and must be rebuilt or invalidated during migration.
Do not promise common on-disk storage formats: requiring Doris to use our old
Iceberg publication protocol would undo the purpose of the native experiment.

The existing PostgreSQL control store is a separate concern from the analytical
backend. Hosting that control store on Aurora, if its migrations and transaction
behavior qualify, is not the same as supporting Aurora lake-query execution.
Keep model-provider choice independent of either hosting decision.

## What Aurora contributes—and what still needs design

AWS announced PostgreSQL access to S3 Iceberg/Parquet, including joins with local
Aurora tables, embedded DuckDB execution and pruning/caching. Treat this as an
optional execution candidate, not evidence of our workload's scale or correctness.
[AWS announcement](https://aws.amazon.com/blogs/aws/amazon-aurora-postgresql-now-supports-direct-querying-of-apache-iceberg-and-parquet-data-in-your-data-lake/)

The documented lake foreign tables are read-only. Schema inference reads existing
Parquet/Iceberg metadata; it does not convert our arbitrary zstd JSON into that
representation. Source schema changes also need corresponding foreign-table
updates. These leave an ingestion/mutation/lifecycle design to qualify.
[Foreign-table documentation](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-analytics-foreign-tables.html)

Before implementing an Aurora adapter, identify ONE maintained, supportable write
path that provides the same record identity, replacement/delete, raw retrieval
and freshness contract. Native Aurora tables versus an externally maintained
Iceberg representation are alternatives to investigate, not a selected hot/cold
architecture. If a hosted profile combines both, it must prove which version wins,
how readers avoid double counting, how deletes propagate and how failures recover.
Do not resurrect our bespoke mutable file plane to fill this gap.

Likewise, do not infer a globally consistent cross-store snapshot from the ability
to issue one SQL statement, or distributed single-query execution from the ability
to add reader instances. Those are separate qualification questions. Any retained
historical/pagination API promise needs an explicit implementation or a product
decision, never silent weakening.

## Qualification and sequencing

1. **Now: preserve the boundary, keep the current priorities.** Record this plan;
   avoid new AWS assumptions in shared logical contracts. Continue fixing exact
   answers, relationship discovery recall and end-to-end scaling in the current
   self-hosted candidate. This is not permission to provision AWS or change defaults.
2. **Later: one bounded Aurora feasibility spike, when explicitly scheduled.**
   Use a separate opt-in test target against an actual supported Aurora cluster,
   with explicit credentials, synthetic fixtures and a spending limit. A local
   PostgreSQL/DuckDB substitute cannot certify Aurora compatibility. First resolve
   the write-path gate, then compile and execute a small set of existing validated
   plans. Estimate adapter, provisioning, migration and ongoing maintenance work.
   Do not port the application or add a fleet of AWS services for this spike.
3. **Only if viable: extract/reuse the narrow interfaces and run conformance.**
   Run the same logical fixtures, reference answers and negative tests on both
   adapters: raw fidelity; replacement/delete/retry ordering; missing versus null;
   mixed types; duplicate/split array elements; parent-distinct joins/aggregates;
   compound declared joins; tenant isolation; schema drift; incomplete coverage;
   timeout/cancellation; and reads during writes. Keep deterministic execution
   checks separate from live-model tests and preserve all failed runs.
4. **Qualify capacity independently of parity.** At increasing data, collection
   and field cardinalities, test simultaneous ingestion, queries and metadata
   refresh. Add resources and measure backlog, visibility lag, p95/p99 latency,
   scan/transfer bytes, storage amplification and cost. Distinguish replica-based
   query concurrency from scaling one broad join/aggregate. Use the 5-TB/100-
   collection and 50-TB/1,000-collection goals as deployment targets, not claims
   achievable on the local fixture. Track supported-query availability as well as
   wrong accepted answers; growing ambiguity must not disappear from reports.
5. **Promote only with evidence.** Publish a capability/version matrix, deployment
   instructions and honest limits. Backend migration is explicit, with preserved
   logical IDs/raw data, verified results and rebuilt physical evidence. No data
   moves merely because a connection string changes. Keep the self-hosted profile
   fully functional and maintained if an Aurora profile is added.

The scope of a cheap addition is an adapter, deployment-specific setup and the
shared conformance suite—not a second semantic pipeline or storage engine we
maintain ourselves. If that scope is insufficient, leave Aurora optional/unqualified
and return to the main mission rather than letting portability become another
multi-week diversion.
