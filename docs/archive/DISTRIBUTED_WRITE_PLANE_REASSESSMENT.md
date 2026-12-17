> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Write-plane reassessment: stop treating microbatch SQL as the final ingestion design

Next-work override (2026-09-24): [native mutable-engine qualification](NATIVE_JSON_ENGINE_DECISION.md)
supersedes further custom file-plane tuning. Retain the evidence and exactness
requirements below; the application is not being switched by this experiment.

Decision basis: [native grouped recovery and sustained-load qualification](DISTRIBUTED_GROUP_RECOVERY_AND_SOAK.md),
[memory qualification](DISTRIBUTED_MEMORY_QUALIFICATION.md), and the retained
publication-cost experiments. This is a targeted architecture review, not a claim
that the complete system is production-ready or that an alternative is proven.

## Assessment

The overall split remains worth pursuing: Go for ingestion/control/inference,
PostgreSQL for bounded coordination/catalog state, object storage plus columnar
tables for bulk data, and a distributed SQL engine for exact joins/aggregates.
The current **literal-heavy SQL MERGE writer is a qualification/reference path,
not yet a credible final massive-ingestion boundary**.

The 15-minute fixed-cadence soak now supplies a concrete stop signal: 32 of 226
requests were refused, accepted requests fell from 75/75 in the first window to
49/76 in the last, and publication-lag p95 rose from 12.87 to 28.13 seconds.
Correctness held and engines stayed within memory limits, but 1,643 current
data/delete files represented only about 2.9 MB of file data. Of these, 462 files
belonged to the two internal receipt slots. This does not isolate every source
of latency, but it rules out calling the present path a demonstrated sustained
ingestion solution even at this local operating point. Full evidence and scope
are in the [soak results](DISTRIBUTED_GROUP_RECOVERY_AND_SOAK.md#sustained-result-correct-but-not-keeping-up).

These limits justify changing that boundary before more micro-optimization:

- Publication serializes an entire table pair, not just a single key or tenant.
  Adding workers does not remove that serialization or the fixed sequence of
  two mutations, attribution, validation and registry activation. Increasing
  input bytes also increases SQL compilation work in the current representation.
- Receipts now recover proven commits after history loss, but missing outcomes
  still cannot be retried safely under cooperative-only ownership. A preflight
  head check is not an atomic stale-writer fence at the storage commit boundary.

These are properties of our chosen protocol, **not universal limits of Trino or
Iceberg**. The small local benchmarks do not establish an engine's maximum scale.
Do not abandon exact results, add a vector store, or change models to conceal a
write-plane limit. The generic JSON, replacement/delete, tenant identity, arrays,
schema inference, semantic descriptions and relationship requirements remain.

## Next bounded architectural experiment

The [first file-plane implementation](../../tests/fileplane/README.md) now passes
local Go-written Parquet/equality-delete interoperability, exact raw/array reads,
commit-time stale-writer fencing and fresh-process recovery. It uses the existing
JDBC catalog with a scoped PostgreSQL commit guard; receipts commit with the
metadata pointer, not as singleton data rows. This earns the next scale experiment,
not a broad port. The [first 15-minute file-plane soak](DISTRIBUTED_FILEPLANE_SOAK.md)
then published all 226 requests (721-ms lag p95), with 632 passing concurrent
exact checks and passing full-state/memory gates. Read p95 grew from 2.44 to 7.51
seconds alongside logical data growth, ending with 920 tiny current data/delete
files. This supports keeping the candidate, not unbounded scale or a causal claim
that deletes alone explain latency. The [identical-content layout comparison](DISTRIBUTED_FILEPLANE_LAYOUT.md)
now shows query p95 of 8.05 seconds accumulated versus 2.30 seconds bulk-written,
with full raw/array equality and passing memory gates. That supports investing
in bounded online maintenance; the offline baseline is not its implementation.
The unresolved Trino manifest-metadata API issue is retained explicitly.
The [partitioned maintenance probe](DISTRIBUTED_FILEPLANE_MAINTENANCE.md) now
demonstrates bounded target-file reading but unbounded rewrite preparation:
16/61/397 metadata opens for identical target work as unrelated partitions grow.
This fails the bounded-maintenance gate. Fix or replace that library-level
preparation primitive before an automatic scheduler or production port; the
existing guard and exactness requirements remain. Production is unchanged.

Keep the current reader and exact-oracle fixtures. Replace the ingestion boundary
in one isolated experiment before deciding on a broad port:

1. Go stages bounded immutable, checksummed Parquet batches in the existing
   object store. Preserve original JSON bytes, stable tenant/record identity,
   source sequence, replacement/delete intent and typed projection versions.
   Batch data and changed keys travel as rows/files, not one SQL literal per value.
2. Use a maintained Iceberg implementation to prepare native data/delete files
   and manifests. Do not implement a new table format or query engine. Do not
   assume file append alone implements replacement, deletion or array shrinking.
   Prove bounded old-key/old-array lookup too: use randomly distributed opaque
   IDs and tenant skew, not just ordered fixture IDs with favorable file bounds.
   File-based ingestion does not itself solve selective-update amplification.
3. Require expected-base and operation-identity validation **at the actual
   catalog commit boundary**. Exercise two writers from the same base, an old
   writer returning after ownership changes, and loss of all commit responses.
   No automatic rebase of a stale replacement plan onto a newer table version.
   Prefer an operation receipt in the same atomic snapshot/commit metadata over
   a singleton data-row marker. Prove identity binding and bounded lookup after
   response loss; moving a receipt outside the atomic commit is not sufficient.
4. Preserve the published raw/array snapshot-pair contract. Staged artifacts may
   exist before publication; readers see neither partial projections nor
   duplicate revisions. A committed operation identity must be discoverable
   after client/engine restarts without scanning all historical data.
5. Qualify finite history and maintenance with pinned-reader and unresolved-write
   protection. Prove compaction/expiration do not erase required evidence. Bound
   abandoned staging objects as well as old record versions.
6. Compare the same exact workload with larger byte-bounded batches. Report
   accepted uncompressed bytes/s, actual file sizes/counts, publication and query
   lag, planning/commit cost, amplification, concurrency and memory—not only
   record counts or a successful short run.

There is a Go-first candidate to investigate without adding another service:
the [Apache Iceberg Go project](https://github.com/apache/iceberg-go) currently
lists SQL catalog support, file append/rewrite and row-delete operations. Its
current development README requires Go 1.25+, while this repository declares
1.24. This is a **feasibility lead**, not a pinned/tested dependency recommendation.
Verify a specific release, JDBC catalog compatibility, delete-file semantics,
decimal handling and commit-conflict behavior before changing dependencies.

The current [Go SQL catalog source](https://github.com/apache/iceberg-go/blob/main/catalog/sql/sql.go)
uses a conditional metadata-location update and reports conflicts to a higher
retry loop. That is a useful primitive, not proof of our stale-writer fence:
the pinned implementation must preserve the original expected base and operation
identity across retries instead of silently rebasing a prepared replacement.

The [Iceberg specification](https://iceberg.apache.org/spec/#optimistic-concurrency)
grounds concurrency in atomic metadata replacement; the catalog supplies that
operation. Merely using Iceberg files does not prove our ownership protocol is
fenced. This is why the next experiment must test the actual commit implementation.

Trino's [add-files procedure](https://trino.io/docs/current/connector/iceberg.html#add-files)
could help test file-based inputs, but is not a complete replacement/delete
protocol and does not validate file schema compatibility. It must not be adopted
as an unchecked ingestion shortcut.

## Stop/go criteria

- **Correctness stop:** any silent wrong result, stale-writer overwrite, duplicate
  application, tenant leak, decimal/array loss or publication of an incomplete
  pair rejects the candidate regardless of speed.
- **Recovery stop:** ordinary response loss or worker death requires manual
  guesses/cleanup to restore writes. Do not label fail-closed blocking as full
  automatic recovery; either prove fencing/reconciliation or change the boundary.
- **Scale stop:** planning/control memory grows with unrelated data or key count;
  metadata/tiny-file cost dominates; or more resources/concurrency do not improve
  the measured bottleneck. Investigate the causal limit, not just a larger queue.
- **Complexity stop:** the experiment needs another stack of services or a custom
  storage engine to preserve correctness. Reassess the backend choice instead.
- **Go:** exact fault/maintenance tests pass and measured ingestion/query cost
  improves at fixed resources, with a demonstrated scaling dimension and explicit
  remaining limits. Only then port generic inference and LLM evaluation onto it.

50 TB is a storage volume, not enough information to specify ingest/update/query
capacity. Keep rates, record/array widths, selectivity, tenant skew and freshness
as independent test axes. No linear extrapolation from these local fixtures is
a production sizing promise.
