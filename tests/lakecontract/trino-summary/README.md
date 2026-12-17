# Trino count-summary transition gate

This covers T0 and the first T1 slice of the [active transition](../../../ROADMAP.md#execution-cost-decision-gate),
not an application backend switch. Reuses PostgreSQL, Lakekeeper and MinIO from
`compose.lake-services.yaml`; no JDBC catalog or legacy file-plane services.
The single Trino node has a 2-CPU/2-GiB container cap, 768-MiB JVM heap and
256-MiB query memory. This is a semantic gate, not a scale deployment.

## T3 local distributed prerequisite

Merge `compose.trino-capacity.yaml` **after** the lake-services, trino-summary and
trino-application overlays. Build `Dockerfile.capacity` twice with `ROLE=coordinator`
and `ROLE=worker`, tagging `json-storage-trino-capacity-coordinator:483` and
`json-storage-trino-capacity-worker:483`. Both inherit the existing pinned
application warehouse image and use the same bucket/catalog. No checkout mount,
new persistence service or JVM fork is required. Use `--env-file /dev/null` and
the existing synthetic local image overrides; never inherit model credentials.
Set `COLLECTION_QUERY_EXECUTOR=trino` and a unique `TRINO_APPLICATION_TENANT`.

Scale `trino-worker` to two or four; coordinator execution is disabled. The frozen
resource envelope and acceptance boundary are in ROADMAP T3. A native fixture is
created once in a unique schema and reused unchanged, including snapshot IDs:

```sh
TRINO_CAPACITY_PHASE=prepare TRINO_CAPACITY_SCHEMA=t3_unique_run \
TRINO_CAPACITY_WORKERS=2 TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
go test ./internal/execution/trino -run '^TestCapacityNativeQuery$' -count=1 -v -timeout=13m

# Repeat with 2 or 4 only after checking the actual cluster topology.
TRINO_CAPACITY_PHASE=measure TRINO_CAPACITY_SCHEMA=t3_unique_run \
TRINO_CAPACITY_DOCKER_CONTEXT=colima-json-capacity \
TRINO_CAPACITY_WORKERS=2 TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
go test ./internal/execution/trino -run '^TestCapacityNativeQuery$' -count=1 -v -timeout=10m
```

Preparation never overwrites an existing schema. It writes the shared logical
fixture at 32/32,768/65,536 copies, with fixed buckets and 25% hot keys. Each measured
logical query includes all integrity, coverage and type guards, exact count/sum
decoding and per-statement diagnostics. It rejects mutated fixtures and the wrong
active worker count. Record logs; do not rerun preparation between worker sizes.
Prepared sources are intentionally retained for comparison, not automatically
deleted after a successful test. Tests have no LLM calls.

The built-application matrix is separate: run `TestApplicationQueryMatrix` and
`TestApplicationQuestionPublicationRace` in `tests/lakecontract/trinoapplication`
with `TRINO_APPLICATION_EXPECT_WORKERS=2` or `4`, a fresh collection prefix and
`TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR=trino`. That exercises real HTTP writes,
inferred metadata, protected execution and publication-race orchestration.
Neither the native prepared-data timing nor the small API matrix alone closes
T3's matched lightweight comparison, durable publication, bucket/cgroup accounting,
worker-loss and concurrent-ingestion requirements.

Measurement now requires Linux cgroup-v2 bucket memory-pressure accounting via
the explicit Docker context (`TRINO_CAPACITY_DOCKER_BINARY` overrides the local
default `/usr/local/bin/docker`). Missing metrics fail; a full-stall avg10 above
1% rejects before scans, and more than 5% full-stall time invalidates a rung.
The initial run exhausted the MinIO container's 512-MiB cap without an OOM kill.
The shared local bucket profile now sets `MINIO_MEMLIMIT=256MiB` to reserve kernel/cache
headroom **inside that unchanged container budget**. Retain the failed run and
rebaseline both worker counts; do not compare old/new storage configurations.
This is supported by the [pinned MinIO memory-limit implementation](https://github.com/minio/minio/blob/RELEASE.2025-04-22T22-12-26Z/cmd/common-main.go)
and its [cgroup default](https://github.com/minio/minio/blob/RELEASE.2025-04-22T22-12-26Z/cmd/handler-api.go).

## Integrated cost and concurrent-publication checks

### Early query-engine decision screen

`TestQueryEngineDecision` is the user-requested early go/no-go comparison in T3,
before further Trino tuning. It reuses the retained `t3_20261108a` source tables;
never regenerate them between engines. Build `Dockerfile.decision` as
`json-storage-query-decision:local` and append `compose.query-decision.yaml` after
the two-worker capacity overlays. This allocates 3 CPU/6 GiB to the DuckDB runner,
matching Trino coordinator plus two workers, and measures the seven-service stack
unchanged in both arms. The background server remains on the pinned base image;
only the in-container test runner is new. No production default changes.

Get explicit permission to pause and restore the separate qualification VM first.
Do not execute a claimed clean comparison while its MinIO consumes several cores.
Use a fresh application tenant/prefix and freeze the limits from ROADMAP:

After restarting MinIO, initialize its omitted-until-used traffic counters with
one authenticated `ListObjectsV2` request (`max-keys=1`) on the fixture bucket,
outside measurement. This does not execute either engine's query or warm its
source scans. Verify request/sent-byte counters are present before starting; a
missing-counter preflight is a setup failure, not an engine result. Preserve that
log separately if encountered.

```sh
QUERY_DECISION_TEST=1 TRINO_APPLICATION_TEST=1 \
TRINO_APPLICATION_TENANT=query-decision-unique TRINO_APPLICATION_PREFIX=qd_unique \
TRINO_APPLICATION_EXPECT_WORKERS=2 TRINO_CAPACITY_ACCOUNTING=1 \
TRINO_CAPACITY_DOCKER_CONTEXT=colima-json-capacity \
go test ./tests/lakecontract/trinoapplication \
  -run '^TestQueryEngineDecision$' -count=1 -v -timeout=40m
```

The application Compose tenant must match. Three serial workload pairs use
360,448/720,896 raw records and the shared compound-array/multihop exact-sum and
grouping oracle. A fourth pair runs two readers during 20 HTTP writes per engine,
checks schema readiness and original bytes, and waits for background derivation
to drain before the next arm. Writes target a separate collection, not the pinned
query tables. Every query has 180 seconds; all failures are retained. These are
native guarded executions plus real ingestion contention, not HTTP question
latency, model accuracy or a new current-head concurrency qualification. The
production 20-second ordinary query limit is not changed. Snapshot proofs must
match across arms. DuckDB operator profiles and Trino statement profiles accompany
whole-stack accounting. Follow the frozen decision rule in ROADMAP; no tuning
loop or automatic profile change follows a disappointing result.

**2026-11-08 result: NO-GO for the current Trino transition.** The isolated screen
passes all ten exact answers and eight accounting arms, but DuckDB wins every
workload. The double sum is 5.155 vs 61.598 seconds; the loaded readers are
9.788–9.860 vs 64.426–72.282 seconds. Both write cohorts verify all 20 original
records and schema coverage, then drain background derivation. No winning-arm
repeat or further tuning follows. See the
[measured decision, costs and alternatives](../trino-query-decision-2026-11-08.json)
and retain the separate setup-preflight failure log. Native exactness passing
does not make the architecture benefit decision pass.

### Prepared query-engine decision screen

`TestPreparedQueryEngineDecision` is the release-relevant follow-up. Unlike the
retained raw screen, it charges production raw-to-typed preparation, native
registration, exact query execution, concurrent writes/background derivation and
dependency-ordered physical cleanup. It hard-fails raw/mixed query fallback and
requires the same typed artifact proof across engines. Build both the current
application and the decision runner so the background workers and child test use
the same checkout:

```sh
docker --context colima-json-capacity build --network=none \
  -f tests/lakecontract/Dockerfile.collections \
  -t json-storage-count-cost:local .
docker --context colima-json-capacity build \
  -f tests/lakecontract/Dockerfile.decision \
  -t json-storage-query-decision:local .

QUERY_PREPARED_DECISION_TEST=1 TRINO_APPLICATION_TEST=1 \
TRINO_APPLICATION_TENANT=prepared-decision-unique \
TRINO_APPLICATION_PREFIX=pd_unique \
TRINO_APPLICATION_EXPECT_WORKERS=2 TRINO_CAPACITY_ACCOUNTING=1 \
TRINO_CAPACITY_DOCKER_CONTEXT=colima-json-capacity \
go test ./tests/lakecontract/trinoapplication \
  -run '^TestPreparedQueryEngineDecision$' -count=1 -v -timeout=45m
```

**2026-11-09 result: PASS for the prepared architecture; NO-GO for a Trino
default cutover.** Preparation creates 96 typed files for 360,448 and 720,896
records in 32.16 and 41.45 seconds. Both engines return exact sum/grouped answers
from identical immutable artifact proofs. DuckDB completes the doubled sum in
3.21 seconds versus Trino's 14.54. During 20 paced writes, two DuckDB reads take
5.41–5.62 seconds versus 15.93–16.11 for Trino; both arms accept all writes,
preserve all raw bytes and drain derivation. Cleanup removes native/artifact state
without deleting shared raw payload. The gate also exposed and fixed a real
collection/field-value lock inversion instead of retrying the benchmark. DuckDB
remains default; Trino remains opt-in pending an actual distributed crossover.
See [prepared evidence](../prepared-engine-decision-2026-11-09.json).

### Summary publication comparison

The prepared-source matched comparison is `TestMatchedSummaryCost` in
`tests/lakecontract/trinoapplication`. Build `tests/lakecontract/Dockerfile.cost`
as `json-storage-count-cost:local` and append `compose.trino-cost.yaml` to the
two-worker capacity overlays. This adds the test binary and rebuilds its count
libraries/replacement helper from the checkout; the background server stays on
the pinned base image and resource caps do not change. Run:

```sh
MATCHED_COST_TEST=1 MATCHED_COST_PREFIX=mc_unique_run \
TRINO_APPLICATION_EXPECT_WORKERS=2 TRINO_CAPACITY_ACCOUNTING=1 \
TRINO_CAPACITY_DOCKER_CONTEXT=colima-json-capacity \
go test ./tests/lakecontract/trinoapplication \
  -run '^TestMatchedSummaryCost$' -count=1 -v -timeout=14m
```

Preparation creates immutable occurrence sources at 32 and 4,096 copies, isolated
control metadata and uniquely named tables. A fresh prefix is mandatory: existing
tables are never overwritten. DuckDB then Trino must publish from the same source
proof and return every expected membership/occurrence count and all seven field
statistics, including full row identities. Source preparation/compilation are
outside measurement; capture, protection, production build, durable publication
and protected readback are inside it. The child runs **inside the app cgroup**,
so DuckDB and its maintenance helper are accounted. All seven services, including
idle Trino during the DuckDB arm, remain included. Order is fixed, caches are not
flushed, and this is neither an optimized deployment price comparison nor an HTTP
ingestion, live-model or scan-dominated scaling test. Derived hashes are synthetic
count-fixture keys, not a qualification of raw extraction or relationship discovery.
Spill and intermediate-file amplification require separate instrumentation before
the full T3 cost gate can close. Keep the logs, including failed preparation runs.

The capacity overlay exposes existing MinIO metrics without authentication **only
in this synthetic loopback-bound test profile**; object access remains authenticated.
Do not copy that setting into production. No Prometheus service or SDK dependency
is added. The Go test collector reads the explicitly selected Docker Unix socket
through read-only endpoints and the local MinIO v3 API request endpoint.

```sh
# Application Compose must use this same NEW tenant. AutomaticSummary checks all
# of its collections; reusing a matrix tenant is rejected before any writes.
TRINO_APPLICATION_TEST=1 TRINO_APPLICATION_TENANT=unique_cost_tenant \
TRINO_APPLICATION_PREFIX=unique_cost_run \
TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR=trino TRINO_APPLICATION_EXPECT_WORKERS=2 \
TRINO_CAPACITY_ACCOUNTING=1 TRINO_CAPACITY_DOCKER_CONTEXT=colima-json-capacity \
go test -race ./tests/lakecontract/trinoapplication \
  -run '^TestApplicationAutomaticSummary$' -count=1 -v -timeout=360s

# Afterwards, use the same tenant and a new collection prefix.
# Keep the same environment above and select:
# -run '^TestApplicationConcurrentPublication$'
```

`capacity_stack_cost` reports cumulative CPU and throttling deltas for every
worker, coordinator, application, control database, catalog and bucket service;
memory includes page cache and is explicitly a **sampled** peak, not an exact
kernel high-water mark. A two-second parallel scrape includes its own elapsed
overhead and maximum sample gap. CPU/memory and bucket observation windows are
reported separately. Host VM/hypervisor/test-driver costs are not included.
Counters reset, containers restart/disappear, topology changes, missing data or
changed caps invalidate the measurement; failures are never zero cost. Expected
worker-loss tests must distinguish their fault window from steady-state accounting.

The [pinned MinIO v3 loader](https://github.com/minio/minio/blob/RELEASE.2025-04-22T22-12-26Z/cmd/metrics-v3-api.go)
reports server-wide S3 counters, including all clients, retries and metadata
traffic—not only Parquet payloads or a selected tenant. The
[metric encoder](https://github.com/minio/minio/blob/RELEASE.2025-04-22T22-12-26Z/cmd/metrics-v3-types.go)
omits zero series: new API/receive-byte counters start at zero; existing counters
may not decrease/disappear. Require positive read/request evidence at startup.
Global empty/unauthorized/unsupported responses are rejected, not called free I/O.

AutomaticSummary includes HTTP admission, inference, actual durable Trino
statistics publication/readback, replacement/deletion, raw queries and pages.
ConcurrentPublication verifies six HTTP replacements becoming exact current sums
while twelve retained raw selections preserve original bytes. These small gates
qualify accounting/concurrency semantics, not scale-dominated throughput, an
isolated-host comparison, automatic relationship quality or live-model accuracy.

The image loads only Iceberg, PostgreSQL and PostgreSQL's required `geospatial`
type plugin through `/etc/trino/constructdb-plugins`. Its catalog directory is
`/etc/trino/constructdb-catalog` (only `lake` and `control`; `system` is native).
The application overlay replaces `lake.properties` in that same directory.
Upstream binaries remain unchanged; unused bundled plugins/default demonstration
catalogs are not initialized. This limits connectors, not collections, JSON fields
or query coverage. Add required plugins explicitly when extending this deployment
profile. Compose waits for `starting=false`, not just HTTP availability.

## In-flight host crashes

The process-kill suite now has seven boundaries: pre-submit, queued registration,
scope commit, assembly creation/append commit, and two actually running native
queries (normal cancellation reply and lost reply). The latter pause the real
PostgreSQL connector using a namespace-scoped advisory lock in a temporary test
view wrapper. Trino must report RUNNING and PostgreSQL must show a blocked reader
before SIGKILL. The exact view is restored and the test function removed afterward;
these shared-view tests run serially. Production SQL is unchanged.

A fresh production host discovers the abandoned job and permanently fences it.
While the query still runs, all four source holds remain and work acknowledgment
stays zero. The host requests native cancellation; only a later final-query lookup
authorizes retirement and automatic re-enrollment. Lost cancellation replies follow
the same path. No test caller enrolls, repairs leases, cancels, or drains the query.
The final five value rows, three field rows and all seven statistics must be exact,
including historical readback after source advancement.

```sh
GOCACHE=/tmp/json-storage-go-cache \
COUNT_TASK_CONTROL_TEST=1 \
LAKE_POSTGRES_DSN='postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable' \
COUNT_TASK_CATALOG_ENDPOINT=http://127.0.0.1:18181 \
TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
go test -race ./internal/lakerecords -run '^TestTrinoSummaryProcessKill$' -count=1 -v -timeout=180s
```

The initial experiment exposed an orphan in FINISHING until the coordinator's
30-second abandoned-client timeout. Fenced cancellation removes that wait without
treating acknowledgment as terminal evidence. The two focused in-flight cases pass
in 18.47 seconds combined (fixtures included). Adapter tests additionally retain
protection for missing history, nonfinal tasks, cancellation failure and unsupported
retry policy. This is count-host recovery over prepared native occurrences, not a
new HTTP-ingestion, live-model or distributed-throughput run.
The full integrated race regression passes in **177.665 seconds**, including all
seven kill cases (60.22 seconds) and the exact 513-source lifecycle (48.61 seconds).
The adapter race suite passes in **2.534 seconds**; `go vet` passes both packages.
The same coordinator has zero restarts/OOMs and unchanged resource limits.
[Evidence](../trino-summary-inflight-2026-11-07.json).

## Native private-assembly history

The host checks both assembled heads after their durable write receipts. At 32
snapshots, it journals native Trino 483 expiration on each table, retaining the
newest two before checkpointing. Incomplete maintenance blocks that checkpoint;
lost commit/verification replies reconcile from unchanged UUID/head/row count and
bounded history. No blind mutation retry or Go file deletion. The zero-age session
override is private to these owned-table commands; the catalog default is unchanged.
New tables use native metadata-file deletion from creation, retaining four prior
metadata JSON versions. Existing immutable version-zero job bindings stay readable.
Only the final head of each separate generation is published, so intermediate
assembly expiration never deletes a user-visible historical generation.

```sh
GOCACHE=/tmp/json-storage-go-cache \
COUNT_TASK_CONTROL_TEST=1 \
LAKE_POSTGRES_DSN='postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable' \
COUNT_TASK_CATALOG_ENDPOINT=http://127.0.0.1:18181 \
TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
TRINO_SUMMARY_TEST_OBJECTS=http://127.0.0.1:19000 \
TRINO_SUMMARY_HISTORY_TEST=1 \
go test -race ./internal/lakerecords -run '^TestTrinoSummaryNativeHistory$' -count=1 -v -timeout=180s
```

This finite gate creates 35 distinct physical cuts/collections, then uses two real
hosts to plan, count, assemble, expire, publish and clean scratch automatically.
It injects a catalog transport failure immediately after a native expiration
commit; the same admission must recover. Exact seven-statistic rows and explicit
historical-snapshot SQL after source churn remain required. The observed history
maximum is 32; final history is five snapshots after three subsequent appends.
The final fault-enabled run takes 67.53 seconds, with 100,482 bytes peak REST
metadata, 70 exact value rows and 35 exact seven-statistic rows.
Scoped MinIO inventories require at most five metadata JSON files per final table,
with live Parquet files intact. No fabricated history or manual maintenance trigger.
Component fault tests additionally reject changed output heads/UUIDs/rows, prevent
unknown mutation replay, and recover failed maintenance-receipt COMMITs. Earlier
two-write journal bindings remain byte-for-byte stable.

The broad Trino/control race suite passes in 138.481 seconds, including all five
worker-kill scenarios (31.73 seconds), empty generations, the 513-source fixture,
published scratch cleanup and pinned reads. The full adapter race suite passes in
2.883 seconds. Resource limits and REST's 8-MiB budget are unchanged. Historical
serving-generation retirement, already-untracked old metadata/orphans, versioned
bucket deletion and distributed throughput remain separate qualifications.
[Evidence](../trino-summary-history-2026-11-07.json).

## Published scratch maintenance

The production host now quiesces completed scope/index/count/assembly jobs after
publication/source release, then purges one owned scratch table per turn. It does
not retire the published admission or delete final serving tables, their snapshots,
or immutable source-reference entries. Older completed host rows receive indexed,
one-at-a-time idle backfill. There is no caller-triggered maintenance requirement.

`TestTrinoSummaryPublishedCleanup*` covers rejection and upgrade queue selection.
`TestTrinoSummaryHostPublicationParity` requires autonomous scratch completion.
The existing `TestTrinoSummaryPhysicalReclamation` additionally purges scratch from
two published generations while current/historical readers are active. It injects
ownership-COMMIT failure, a lost native purge reply and progress-COMMIT failure,
restarts the admission object every turn, and checks exact source pagination and
statistics afterward. No test-client file deletes are used.

```sh
GOCACHE=/tmp/json-storage-go-cache \
COUNT_TASK_CONTROL_TEST=1 \
LAKE_POSTGRES_DSN='postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable' \
COUNT_TASK_CATALOG_ENDPOINT=http://127.0.0.1:18181 \
TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
TRINO_SUMMARY_TEST_OBJECTS=http://127.0.0.1:19000 \
go test -race ./internal/lakerecords -run '^TestTrinoSummaryPhysicalReclamation$' -count=1 -v -timeout=240s
```

The physical lifecycle passes in 75.03 seconds: each published generation loses
five scratch tables, 26 objects and five Parquet files (298,141 bytes combined).
Native purge waits are 9.360/8.890 seconds; all protected serving objects stay
unchanged. The same fixture still checks retired-unpublished output reclamation
and the autonomous 513-source host. Resource limits are unchanged. This scratch
gate is distinct from the native assembly-history gate above.
The subsequent broad Trino/control race regression passes in 132.541 seconds,
including all five worker-kill boundaries (31.32 seconds) and another exact
513-source lifecycle. Adapter race tests with PostgreSQL pass in 2.262 seconds;
`go vet` passes for both packages. No AWS or model calls were made.
[Evidence](../trino-summary-published-scratch-2026-11-07.json).

## Metaspace lifecycle diagnostic

`TestTrinoSummaryMetaspaceLifecycle` reuses the four-source/two-cut exact
publication oracle for 3 rounds of 10 lifecycles on one coordinator. After each
it records native `jcmd VM.metaspace`, `jstat -class`, classloader block/chunk
attribution and built-in compiler-cache load/hit metrics. It adds no monitoring
service. All seven field statistics and source-advance/pinned-generation assertions
remain active. There is no forced GC, coordinator restart or resource adjustment.
The opt-in test targets the isolated `colima-json-capacity` container and defaults
to `/usr/local/bin/docker` (`TRINO_SUMMARY_DIAGNOSTIC_DOCKER` can change the binary).
Native diagnostic commands have 15-second limits; the test stops above 240 MiB used
or 252 MiB committed Metaspace, or on any failed exactness assertion.

```sh
GOCACHE=/tmp/json-storage-go-cache \
COUNT_TASK_CONTROL_TEST=1 \
LAKE_POSTGRES_DSN='postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable' \
COUNT_TASK_CATALOG_ENDPOINT=http://127.0.0.1:18181 \
TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
TRINO_SUMMARY_METASPACE_TEST=1 \
go test -race ./internal/lakerecords -run '^TestTrinoSummary(MetaspaceLifecycle|FixtureCatalogs)$' -count=1 -v -timeout=16m
```

The original 55-plugin-loader profile crossed the safety threshold after six
correct lifecycles (246,670 KiB used); explicitly labeled diagnostic GC did not
materially reclaim it. Its plugin-loader blocks alone occupied 100,494,120 bytes
before queries. The selected three-plugin profile passes 30 lifecycles in 115.93 s,
ending at 193,365 KiB used with 925 classes naturally unloaded. The columnar filter
compiler performed 288 loads, exceeding its unchanged 256-entry cache bound.
This is retained-resource lifecycle evidence, not distributed throughput or LLM
accuracy. JVM heap/Metaspace, container CPU/RAM, cache and query-history limits
are unchanged. [Evidence](../trino-summary-metaspace-2026-11-07.json).

Two subsequent broad Trino/control race-suite passes (`-count=2`, diagnostic opt-in
unset) also pass in 280.662 seconds on that same coordinator. This includes both
513-source lifecycles, ten actual worker kills total, retirement/publication faults,
empty generations and exact current/historical reads. Final usage is 200,056 KiB
used / 204,032 KiB committed Metaspace after 1,335 completed queries, with 1,281
classes unloaded naturally. Container identity/start time are unchanged, restart
count zero. The original failure remains in its earlier evidence file.

## Start the isolated coordinator

From the repository root:

```sh
docker compose -f tests/lakecontract/compose.lake-services.yaml \
  -f tests/lakecontract/compose.trino-summary.yaml \
  up -d --build --wait --wait-timeout 60 trino

TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
TRINO_SUMMARY_TEST_CATALOG=http://127.0.0.1:18181 \
TRINO_SUMMARY_TEST_OBJECTS=http://127.0.0.1:19000 \
go test ./internal/execution/trino -run '^TestCountSummaryTrinoIceberg$' -count=1 -v -timeout=190s
```

Choose the appropriate Docker context. In the existing capacity VM, use
`COUNT_TASK_POSTGRES_IMAGE=count-capacity-postgres:local` and
`COUNT_TASK_MINIO_IMAGE=minio/minio:RELEASE.2025-04-22T22-12-26Z` to reuse the installed
test images: the original MinIO registry reference could not be pulled during
this run. No user/model credentials are used. Fixture credentials are disposable.
Ports bind loopback only. Build copies configuration to avoid requiring VM host
filesystem mounts. Require adequate disk headroom before pulling Trino.

For the cross-engine test, additionally set `LAKE_EXTENSION_DIRECTORY` to signed
DuckDB extensions matching the repository's DuckDB version/platform and run:

```sh
# With the same endpoint environment variables as above:
go test -tags trinointerop ./internal/execution/trino \
  -run '^TestCountSummaryDuckDBInterop$' -count=1 -v -timeout=130s
```

As of 2026-11-06, this test verifies exact DuckDB → Trino → DuckDB business data,
then **fails** its `ManifestMetadata` subtest: Trino 483 throws
`Cannot invoke "java.util.List.size()" because "summaries" is null` on the
DuckDB-written table's `$manifests` view. Do not skip the assertion to claim T0
complete for all SQL metadata views. The implemented recovery adapter explicitly
uses authoritative REST load-table metadata instead: marker, schema, UUID,
single committed snapshot and row count. The upstream diagnostic stays visible;
the production adapter does not depend on it. No private engine fork is needed.

## Durable recovery and publication

The overlay exposes the disposable control database at loopback port 15432.
After the first computation fixture provisions the `trino-summary` warehouse:

```sh
TRINO_SUMMARY_TEST_CONTROL='postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable' \
go test -race ./internal/execution/trino -count=1 -timeout=90s

COUNT_TASK_CONTROL_TEST=1 \
LAKE_POSTGRES_DSN='postgres://lake:count-task-local-test@127.0.0.1:15432/lake_control?sslmode=disable' \
COUNT_TASK_CATALOG_ENDPOINT=http://127.0.0.1:18181 \
TRINO_SUMMARY_TEST_ENDPOINT=http://127.0.0.1:18080 \
go test -race ./internal/lakerecords -run '^Test(TrinoSummary|FieldValueCaptureCollectionLocalCleanup$|CountSummaryPagedSourcesControl$)' -count=1 -v -timeout=360s
```

This path uses actual PostgreSQL admission/source retention and journal, Trino
CTAS/INSERT, REST ownership verification and shared serving publication. The
single-source and four-collection/two-cut exact-statistic oracles now run through
the paged admission, scope, planning, assembly and publication APIs. Repeated
identifiers, quoted names, an empty collection and an unadmitted shared-shard
collection remain covered. The larger fixture below injects lost engine replies
and transaction faults. These are deterministic faults, not subprocess-kill tests.

The superseded inline Trino enrollment/publication APIs and their table-creation
code are removed. Existing retired control rows/holds and historical evidence are
not dropped or replayed. Shared version-2 source references remain supported; new
Trino publications use a distinct version-3 scope-ordered source proof. There has
been no application backend switch. The integrated fixtures retain isolated
catalog/control state. A separate compiler test maps 1,000 collection predicates
onto eight physical scans; it does not benchmark that population.

## Paged admission gate

`TestTrinoSummaryAdmission*` uses real PostgreSQL and a fake catalog loader to
qualify control behavior beyond the old inline budget: 513 collections and
4,442,277 bytes of source definitions. Append/read pages are capped at 128 rows
and 1 MiB; entries at 64 KiB. The SQL reader applies the byte bound before sending
rows to Go. Scope-ID keyset pagination avoids sorting by long collection names.
The test restarts the admission object each capture turn, replays lost acknowledgments,
compares roots with different page sizes, rejects source changes, races identical
appends, and abandons holds in bounded batches. Queue-only changes do not restart it.
The initial overlong-name fixture was correctly rejected by the public 4,096-byte
identity contract; the passing fixture uses valid names without relaxing validation.

Set `COUNT_TASK_SQL_TRACE=1` to report bounded aggregate SQL timings for the large
admission fixture; query arguments are not logged. The 2026-11-07 diagnosis found
per-collection capture repeatedly scanning the shared shard's pins and filtering
other collections during coverage lookup. Point capture now uses existing scope
indexes and collection-local pin cleanup. `TestFieldValueCaptureCollectionLocalCleanup`
locks an unrelated expired pin while capturing the target collection, checks that
unused local pins are removed while active uses survive, and verifies exact tenant
identity for both occurrence and posting capture. The 120-second large-admission
deadline and resource caps are unchanged.

The multi-source real-engine regression also captures four actual protected
REST/MinIO cuts in two-source pages and compares their complete source proof. It
abandons those pre-execution holds before running a fresh paged generation through
serving publication. Admission alone cannot authorize execution or publication,
including a zero-source sealed admission. Scope handoff fences abandonment before
submission.

## Sealed inventory handoff and scoped counts

`TestTrinoSummaryScopeHandoff` checks transactional ownership transfer, deferred
COMMIT failure, concurrent replay, stale input rejection and continued source holds
after worker release. An abandoned or partially captured admission cannot execute.

`TestTrinoSummaryScopeBeyondInlineBudget` captures 513 real occurrence-source scopes
through REST and transfers about 4.5 MB of definitions with a 660-byte job
reference. Trino reads the sealed metadata view and writes one private scope table
to Iceberg/MinIO. The test loses the successful CTAS reply, reconstructs admission
and worker state, and recovers without another CREATE. Bidirectional EXCEPT ALL
checks every exported column, not merely total cardinality. It now derives a cut
index through Trino, also injects a lost successful index CTAS reply, and uses the
actual planner to enroll two count jobs from two keyset pages. No source list or
manual count-job enrollment is provided. The seven expected statistics in each
batch are `[2,7,3,2,1,2,2]`, despite an unadmitted collection with 99 occurrences
sharing a physical table and an additional 1,000 occurrences committed after capture.
There are two populated collections with repeated identifiers and 511 empty ones.
Source publication advances while the planner keeps its protected old cuts.
This tests large metadata plus exact small data, not large-corpus speed. The same
fixture now continues through serving publication/readback and a second, autonomously
scheduled 513-source generation with exact output parity below.

`TestTrinoSummaryPlanPagingAndRollback` separately uses real PostgreSQL with scripted
index receipts/pages. It enrolls 257 physical cuts in three batches (maximum encoded
definition 15,911 bytes), injects deferred COMMIT failure, races identical enrollments,
restarts admission and checks replay without another engine read. Skipped cursors,
uncommitted index receipts and a cardinality-inflated final page cannot seal planning.
`TestTrinoSummaryBatchAdaptsStatementBudget` uses a valid 4,096-byte tenant ID: the
128-cut page becomes two 64-cut batches, retaining the full suffix. Index readers
validate exact ordinals, identifiers, UUIDs, counts and >2^53 snapshot integers.
The helper tests are not additional live-engine capacity measurements.

The test provisions a disposable `trino_scope_reader` PostgreSQL role with USAGE on
`lake_admission` and SELECT on `trino_summary_scope_export` only. It proves underlying
pin-table reads and export-view writes are denied. No records or values go into
PostgreSQL; the view exposes existing control metadata. `control.properties` adds
the connector inside the existing Trino process, not another service. Its 128-row
fetch setting is supported by the pinned [Trino 483 connector configuration](https://github.com/trinodb/trino/blob/483/plugin/trino-postgresql/src/main/java/io/trino/plugin/postgresql/PostgreSqlConfig.java).
Production provisioning must use its own role and injected credentials, network/TLS
controls and the same restricted grants. The engine service is trusted across the
namespaces it operates; this is not an end-user query endpoint. Scope CTAS output
is private metadata, never publication authority. Successfully published source
holds have bounded cleanup; obsolete unpublished attempts now use the separate
retirement path below. Unqualified unknown query identities remain protected. Fixture
tables remain retained except for the explicitly retired unpublished targets exercised
by the separate owned-output cleanup gate below.

The regular test checks complete value counts and all seven field statistics
against an independent map oracle, repeated occurrences across physical writes,
types/digest-key/tenant/namespace isolation, >2^53 integers, pinned old/new reads
after deletes/writes, and rejection of contradictory noise classifications.
Unit tests also cover invalid identifiers, missing observers, lost replies at
each stage, and stopping before further work when receipts cannot be recorded.

Successful fixtures drop only their unique tables/schema. Failed fixture schemas
are retained for diagnosis. Stop the four test services when finished (without
`down -v`); preserve existing bucket volumes and failed measurement files.

## Private batch assembly

The same `TestTrinoSummaryScopeBeyondInlineBudget` gate now continues through
production assembly APIs. Two completed batches become one private values/fields
pair: the first uses CTAS, the second INSERT SELECT. Every query names one pinned
batch, never the tenant's full source list. No data rows cross the Go boundary.
The fixture checks all rows in both directions against the original batch union,
including the seven field statistics, and verifies earlier Parquet file paths
remain after append. Assembly adds one copy of derived data, not repeated prefix
recomputation or zero-copy registration.

It loses successful CREATE and INSERT replies, takes over with a new fenced
worker, rejects stale workers and partial pairs, races enrollment, injects deferred
enrollment/checkpoint COMMIT failures, and replays a historical step after the
head has advanced. Exactly two CREATEs and two INSERTs occur. Recovery requires
the recorded query ID, exact parent snapshot, table identity/ownership/schema and
added/total rows. Trino 483 records its query ID in snapshot summaries through
[its Iceberg commit implementation](https://github.com/trinodb/trino/blob/483/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergUtil.java#L1179-L1183).
The standalone journal test also proves an unresolved INSERT is not resubmitted.
Assembly completion alone remains private; all 513 source holds stay protected
until serving publication explicitly authorizes cleanup.
See [assembly evidence](../trino-summary-assembly-2026-11-07.json).

## Paged serving publication and readback

The same fixture rejects publication of the obsolete captured generation, then
builds and publishes two fresh generations around another source update. A
513-source inventory produces a 976-byte descriptor, with no inline source list.
REST verifies the complete assembly before a short transaction commits the
immutable receipt, shared descriptor and cleanup authority together. Deferred
publication COMMIT failure leaves none of those changes visible. Concurrent
publication returns one receipt; retrying the old receipt cannot replace a newer
serving head. Uncheckpointed output and changed catalog row counts reject.

Shared pins bind the source-reference version and both output snapshots. Indexed
point lookup and pages of at most 128 rows/1 MiB preserve exact source metadata
after replacement. An active durable use keeps an expired pin valid; without that
use the expired pin rejects. The old/new pinned SQL results remain exactly
`[3,1007]` and `[4,1012]` for keyed records/occurrences. Version-2 source references
retain point/page compatibility; version-3 roots are not relabeled version-2 roots.

The restartable cleanup entry point finds pending work through a partial index,
releases at most 128 source uses per transaction and checkpoints its cursor
atomically. Five pages drain the published 513-source generation. Injected cleanup
COMMIT failure retains both holds and cursor. Immutable source metadata survives;
unpublished attempts cannot use this cleanup path. This host entry point is not
yet an autonomous scheduler. See [serving evidence](../trino-summary-publication-2026-11-07.json).

## Empty batches and empty-result replacement

`TestTrinoSummaryEmptyGenerations` uses two actual occurrence tables and one
physical cut per batch. It covers `[0,0]`, `[0,1]` and `[1,0]` input-row shapes.
Zero-row CTAS outputs have real Iceberg snapshots. Lost empty assembly CREATE
replies recover after worker takeover without duplicate writes. Empty suffixes
verify both cuts and journal no-write receipts, retaining the output snapshots
while advancing cut/source coverage; no INSERT reaches Trino for those steps.

Shared publication accepts a verified zero/zero pair, never a negative or
half-empty pair. Source lookup and cleanup retain both collections. Empty→populated
and populated→empty replacement preserve exact old/current pinned counts. A real
PostgreSQL/component test additionally injects empty-receipt COMMIT failure, rejects
wrong source/target evidence and stale workers, and proves restarted no-op work
and completed historical replay submit zero queries. These are empty *results*
over admitted sources, not authority to execute a zero-source tenant inventory.
See [empty-generation evidence](../trino-summary-empty-2026-11-07.json).

## Unpublished source retirement

`TestTrinoSummaryRetirementLiveTerminal` checks actual coordinator evidence for a
failed write and a committed scope CTAS whose response is lost. The latter table
is retained and still queryable after source retirement. A control gate proves
an unsubmitted job can drain; an unqualified unknown-ID intent cannot release its hold.
The 513-source fixture now also retires its obsolete generation through indexed
scope/index/count/assembly phases and five source-release pages. A deferred cleanup
COMMIT failure rolls back releases/cursor. Published generations reject retirement;
the current serving descriptor remains unchanged.

The journal permanently fences retiring jobs. Known unresolved queries require
matching final `FINISHED`/`FAILED` evidence with retry NONE. Its component/PostgreSQL
gate checks nonfinal/missing history, stale workers, failed terminal-state COMMIT,
and replay from persisted evidence. Unknown reads never resubmit under an old
query ID. Legacy rows without the new protocol marker remain conservative.
See [retirement evidence](../trino-summary-retirement-2026-11-07.json).

## Qualified queued-registration fence

`NewQueuedClient(ctx, endpoint)` opts into the pinned Trino 483 protocol; the
ordinary `New` client and arbitrary wrappers do not assert it. The constructor
requires a ready 483 coordinator, and the client requires an observer plus an
initial queued response. Only fresh journal intents record this capability.
Trino's initial POST registers the statement; no first continuation GET is sent
until the fenced query-ID observer commits. Closing the job first makes even a
delayed sender unable to dispatch, so a qualified missing-ID intent can retire.
Existing rows are never upgraded. A recorded ID still requires terminal evidence.

`TestTrinoSummaryQueuedRegistrationRetirement` uses real PostgreSQL, the real
coordinator and bucket catalog with a test-only transport fault proxy. It pauses
before POST, pauses after coordinator registration and loses the POST reply.
All three send zero continuation GETs, create no table and safely release their
source hold. A successful control creates and retains its table after terminal-
verified retirement. Component tests reject version mismatch and nil/failing
observers; PostgreSQL tests cover observer COMMIT rollback, legacy intent replay
and known-ID protection. These are deterministic transport faults, not process kills.
The proxy does not fetch continuations or forward identity headers; the runtime
adds no proxy service. Keep the coordinator version pinned, do not route through
mixed versions, and requalify before upgrades. [Evidence](../trino-summary-queued-2026-11-07.json).

## Retired unpublished output cleanup

`TestTrinoSummaryOutputCleanupControl` injects failed UUID-checkpoint and progress
commits, lost purge acknowledgment and never-created targets. The concurrent control
forces two workers to inspect the same target before either can checkpoint ownership;
only one advances. `TestSummaryOutputPurgeOwnership` rejects foreign markers, wrong
schemas, replacement UUIDs, wrong namespaces, unauthorized responses and proxy 404s.

The 513-source gate now retires its obsolete unpublished generation while current and
historical readers remain protected, then removes its ten scope/index/count/assembly
tables through native REST purge. It loses a successful native purge reply, restarts
the cursor on every turn, checks every table absent, and reruns exact current and
historical snapshot queries. The native catalog adapter shares execution schema
definitions and never accepts a caller-provided arbitrary cleanup table in the
admission API. Only a fully retired generation can enter. [Evidence](../trino-summary-cleanup-2026-11-07.json).

Private names require exclusive ownership and permanent non-reuse; REST DELETE has
no UUID CAS. No raw/source or serving-generation tables are targets.

`TestTrinoSummaryPhysicalReclamation` adds direct physical verification using
`TRINO_SUMMARY_TEST_OBJECTS=http://127.0.0.1:19000` with the other explicit isolated
Trino/control/catalog settings. It reuses the 513-source lifecycle oracle, requires
an unversioned fixture bucket, checks REST UUID ownership and inventories only each
exact private table root (bounded pages). One unregistered test upload is placed
inside a retired root. Only the production native catalog purge deletes objects;
the test never invokes object deletion or inventories the whole bucket. All ten
roots must become empty within 45 seconds, while current serving inventories remain
identical and current/historical query oracles remain exact. The measured hard-delete
profile reclaims 61 objects / 12 Parquet files / 284,463 bytes, including the probe;
the final purge wait is 9.744 seconds. The full lifecycle fixture passes in 62.08
seconds. This does not qualify versioned-bucket physical reclamation, global orphan
cleanup or snapshot-history retention. Published scratch has a separate passing
extension above. No retention settings were changed.
[Evidence](../trino-summary-reclamation-crashes-2026-11-07.json).

## Autonomous admitted-work host

`NewTrinoSummaryHost` is an opt-in library entry point, not a new application default.
Its config supplies admission/control, Trino endpoint, catalog/schema/control-catalog,
REST tables URL/client, page size (1–128), workers, lease, turn timeout, polling/retry
delays and concurrency-safe error reporting. `Run` owns and joins its lanes;
`RunNext` discovers one bounded turn. `BeginTrinoSummaryAdmission` enrolls a complete
tenant request. No caller supplies the physical-cut or job list.

`TestTrinoSummaryHostPublicationParity` reuses the exact single-/multi-source semantic
oracle with two independent in-process host instances, a recreated host after two turns, qualified
submission checks and automatic source release. `TestTrinoSummaryScopeBeyondInlineBudget`
also runs a fresh 513-source generation through those hosts, comparing both entire
values/fields tables by bidirectional EXCEPT ALL against verified output. Claim tests
cover disjoint work, stale takeover and per-admission retry fairness. Heartbeat tests
cover real PostgreSQL job renewal past the initial lease, renewal failure cancellation,
and normal completion while a renewal is in flight. Unknown legacy attempts cannot
be completed or lose protection. `TestTrinoSummaryHostCleanupLive` discovers retirement,
native terminal proof, source release and cleanup for actual failed/lost-reply writes.
These are controlled restart/transport tests, not process kills or scale slopes.
[Evidence](../trino-summary-host-2026-11-07.json).

## Automatic dirty-tenant enrollment

`AutomaticEnrollment` adds the existing dirty-tenant queue to `Run` (one bounded
enrollment lane). `RunEnrollmentNext` is its deterministic single-turn test port.
It durably saves an attempt before admission and acknowledges only a published
request revision. `TestTrinoSummaryQueueControl` verifies restart reuse, concurrent
write revisions, abandoned-attempt retry, incompatible-profile rejection, legacy
claim exclusion and late-publication fencing. Its state transitions are controlled
test inputs, not real engine publication. `TestTrinoSummaryQueueSavedRequestAndEmpty`
covers loss before Begin and a no-source no-op without an invented empty result.
`TestTrinoSummaryQueuePublicationParity` exercises actual Trino/REST/MinIO publication
from the dirty queue with the four-source exact seven-statistic oracle and two
independent in-process hosts. It does not invoke the application HTTP ingestion API.
[Evidence](../trino-summary-queue-2026-11-07.json).

The application and collection Compose settings expose
`COLLECTION_COUNT_SUMMARY_WORKER=trino`, `COLLECTION_TRINO_ENDPOINT` and optional
`COLLECTION_TRINO_CONTROL_CATALOG=control`. The existing warehouse must also be
configured in Trino's `lake` catalog. Stop old workers first; activation persists
and refuses a live old lease. There is no automatic rollback to the legacy publisher.
The isolated test coordinator is not automatically attached to the application stack.

## Actual process-kill recovery

`TestTrinoSummaryProcessKill` forks this package's test executable, running the
production automatic-enrollment host against real PostgreSQL/Trino/REST/MinIO.
A transport-only proxy pauses before POST, after registration before the reply,
or after a successful scope CTAS, assembly CTAS or assembly INSERT before its
terminal reply. It preserves integer JSON values exactly while rewriting continuation
URLs, including snapshot IDs above 2^53. The test sends
SIGKILL, checks that four source holds remain and the request is unacknowledged,
then starts a fresh process directly against the coordinator. Lease expiry is
natural: no SQL lease edits, manual Begin, retirement or queue repair. All five
cases must drain and pass the existing exact seven-statistic multi-collection
oracle, including pinned historical reads after source advancement.

The committed cases must retain the original admission; undispatched cases must
retire it and publish a new one. Unresolved outcomes now enter host-fenced
retirement after reconciliation fails. Release still requires the existing
native/qualified quiescence proof; a stale host cannot initiate retirement.
The enrollment turn no longer inherits a five-minute builder lease. Its lease
is max(5 seconds, configured host lease), with a deadline below that lease.
[Evidence](../trino-summary-process-2026-11-07.json).

The assembly cases also require a pending durable query receipt at the kill and
catalog-reconciled completion afterward. Killing between the values and fields
writes cannot duplicate the append or publish a half-complete pair. The expanded
five-case run passes in 46.16 seconds, including fixtures and exact readback.
[Expanded evidence](../trino-summary-reclamation-crashes-2026-11-07.json).

The subprocess entry is test-only and receives bounded configuration on stdin;
it does not inherit model/cloud credentials. This is not a deployed application
HTTP-ingestion test or a process kill during every possible statement/assembly
phase. The application Dockerfile now copies `internal/execution`. Its build-space
failure is resolved by expanding the local VM data disk, preserving existing
volumes and leaving engine CPU/memory limits unchanged. The separate application
gate below covers the built image and HTTP ingestion.

## Built application / HTTP ingestion

Foreground queries may now be selected independently with
`COLLECTION_QUERY_EXECUTOR=trino` (default `duckdb`). Set
`TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR=trino` on the test client to assert
foreground execution-journal activity, rather than accidentally qualifying the
lightweight engine. The HTTP gate also traverses one-record signed pages and
checks their exact raw union. Both selectors use the configured coordinator;
there is no error-triggered engine fallback. Recovery runs even on an API-only
replica with discovery disabled. Keep the coordinator endpoint/profile available
until its unresolved remote reads are retired; unavailable history retains holds.

For a bounded outstanding-cursor restart check, first run verify-only with
`TRINO_APPLICATION_CURSOR_PREPARE=1` and
`TRINO_APPLICATION_CURSOR_FILE=/tmp/<unique-test-cursor>.json`. This creates a
private, exclusive synthetic test artifact, not a production credential file.
Recreate the application, then rerun verify-only with the same cursor file and
without `CURSOR_PREPARE`; the exact saved response must replay and the cursor is
closed. Complete both phases within the existing five-minute cursor lifetime.

`tests/lakecontract/trinoapplication` uses an independently running application;
it does not import the admission/occurrence implementation or seed control jobs.
Five raw HTTP records in two collections contain repeated array values, shared
parent IDs across collections, strings, booleans, small integers and null. The
application automatically derives schemas/occurrences and publishes Trino count
summaries. A raw-JSON oracle checks all seven statistics for all four indexed string
fields. Booleans/null and below-floor integers intentionally are not relationship
index entries; their raw bytes and ordinary API results still must be preserved.
Every write is retried with its operation ID. Replacement and explicit deletion
must publish a new exact generation. Both sources must be covered, the dirty queue
acknowledged and lifecycle cleanup finished. API record/count results and returned
query traces are checked independently. Verify-only mode proves persistence after
application recreation without writing records or manually advancing any worker.

Use the same isolated stack, not an existing production application namespace.
The application overlay selects its own `trino_application` warehouse and
`trino-application` bucket, without changing the earlier component-test warehouse.
It packages the catalog route so no host source bind mount is needed. Models and
embeddings are disabled. The application and Trino each retain 2 CPUs / 2 GiB.

From the repository root, with the preflight/base Trino images already built:

```sh
export DOCKER_CONTEXT=colima-json-capacity
export COUNT_TASK_POSTGRES_IMAGE=count-capacity-postgres:local
export COUNT_TASK_MINIO_IMAGE=minio/minio:RELEASE.2025-04-22T22-12-26Z
# Choose a fresh tenant per full run; reuse it for read-only restart checks.
export TRINO_APPLICATION_TENANT=trino-application-your-run
export TRINO_APPLICATION_PREFIX=app_your_run
docker build --network=none -f tests/lakecontract/Dockerfile.collections -t json-storage-collections:trino-test .
docker build --network=none -f tests/lakecontract/trino-summary/Dockerfile.application -t json-storage-trino-application:483 tests/lakecontract/trino-summary
docker compose --env-file /dev/null -f tests/lakecontract/compose.lake-services.yaml -f tests/lakecontract/compose.trino-summary.yaml up -d --pull never --wait trino
# Provision this synthetic bucket once; do not delete existing bucket data.
docker exec json-storage-count-stream-test-objects-1 curl --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user count-task-test:count-task-local-test -X PUT http://localhost:9000/trino-application
docker compose --env-file /dev/null -f tests/lakecontract/compose.lake-services.yaml -f tests/lakecontract/compose.trino-summary.yaml -f tests/lakecontract/compose.trino-application.yaml up -d --pull never --wait --wait-timeout 130 collections-trino
TRINO_APPLICATION_TEST=1 go test -race ./tests/lakecontract/trinoapplication -count=1 -v -timeout=360s
docker restart json-storage-count-stream-test-collections-trino-1
# Wait for healthcheck success before this read-only phase.
TRINO_APPLICATION_TEST=1 TRINO_APPLICATION_VERIFY_ONLY=1 go test -race ./tests/lakecontract/trinoapplication -count=1 -v -timeout=360s
docker stop json-storage-count-stream-test-collections-trino-1 json-storage-count-stream-test-trino-1 json-storage-count-stream-test-catalog-1 json-storage-count-stream-test-control-1 json-storage-count-stream-test-objects-1
```

Optionally set `TRINO_APPLICATION_EXPECT_GENERATION` in verify-only mode to the
final logged generation to require identity preservation. The host API defaults
to port 18093; `TRINO_APPLICATION_PORT` changes Compose publication and
`TRINO_APPLICATION_API` changes the client origin. Check for another Docker runtime
already listening on that port. `TRINO_APPLICATION_DSN` and
`TRINO_APPLICATION_ENGINE` permit a Docker-network test client. Credentials shown
here are synthetic fixture credentials. Do not load the project's `.env`.

This small lifecycle gate is not a latency/throughput benchmark. The first run
observed the existing one-minute schema-prerequisite backoff twice. Keep that
measurement visible; do not shorten the test by manually waking the queue or
changing production retry policy just to pass. A durable collection-local readiness
wakeup now preserves that backoff for missing schemas while waking dependencies
after schema completion; it does not aggressively poll the whole catalog.
The final race-enabled fresh-tenant run passes in 205.33 seconds and its read-only
restart check in 4.94 seconds with the same generation. Both complete generations
and the source-drift retirement finish autonomous hold cleanup.
[Application evidence](../trino-summary-application-2026-11-07.json).

The two-worker capacity overlay's rebuilt application passes a bounded readiness
gate: set `TRINO_APPLICATION_MAX_VERIFY_SECONDS=30` when running
`TestApplicationAutomaticSummary` on a fresh tenant. This bounds each complete
initial/replacement verification, including exact statistics and raw-data checks,
not merely the first HTTP response. Both phases pass in 23.520 / 10.546 seconds;
the separate concurrent gate retains all 6 current sums and 12 historical reads.
The optional bound accepts 1–120 seconds. PostgreSQL race/rollback controls live
in `TestFieldValueSchemaReadyWakeup` (enable `COUNT_TASK_CONTROL_TEST=1` and set
`LAKE_POSTGRES_DSN` for the isolated control database).
[Readiness evidence](../trino-schema-wakeup-2026-11-08.json).

Production work still required:
remaining active-query kill qualification, bounded safe handling
of unqualified/legacy unknown intents, and additional
retention/versioned-bucket reclamation profiles. Assembly commit/reply-loss kills and
physical purge of owned retired roots now pass; neither establishes all these cases.
The admitted-work host already selects the qualified client and bounded cleanup ports.
A missing table after
an uncertain submission stays protected and is not blindly retried. CTAS table
existence is never publication. The multi-source integration is not a default
backend switch, and it cannot publish a partially covered tenant generation.
Delete the old count runtime when that replacement gate passes, not beforehand.
No claims about 2→4 worker slope, product latency or live-model accuracy come from
these small fixtures.
Assembly commits serialize within a generation; their distributed cost remains
unqualified. Native snapshot/metadata history now passes the finite gate above,
without raising the REST parser's 8-MiB limit.
