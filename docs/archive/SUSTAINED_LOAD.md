> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Open-loop writes and guarded queries

The [recovery follow-up](MAINTENANCE_RECOVERY.md) makes `sustained-compaction`
exercise the optional completion journal and assert its final released state.
The workload and capacity thresholds are unchanged; prior reports retain their
original journal-free behavior.

The [automatic compaction follow-up](AUTOMATIC_COMPACTION.md) adds a separate
`sustained-compaction` runner mode, preserving this workload and capacity gate.
New samples include `ActiveDataFiles`; historical registered file counts are not
physical storage usage or proof of reclamation.

**Latest capacity follow-up:** [publication windows, scoped metadata attachment,
and bounded worker reuse](CAPACITY_QUALIFICATION.md) now complete all 480 queries
and 720 writes in the unchanged local sustained workload. The harness additionally
requires zero rejection/expiry/failure, query p95 ≤1 s and write p95 ≤100 ms per tenant.
This is a local capacity gate, not 50-TB or production approval. Historical failure
and safety-only results below remain intact.

**Current outcome: the pinned upgrade clears the reproduced native churn failure.**
DuckDB 1.5.5 with the recorded DuckLake bundle passes the write-only reduction,
core/fault regressions and sustained runs on both candidate and final images.
The checked-in dependency and final-image verification are recorded below.
This is a correctness/reliability fix,
not throughput, retention or production approval. Earlier failed evidence is retained.

This adds a bounded mixed-load qualification to the isolated backend, not a
production API or a 50-TB capacity claim. The earlier
[mixed harness](ARCHITECTURE_QUERY_QUALIFICATION.md) offers queries independently
but waits for publication after every write. This harness offers **both** writes
and queries on independent clocks and uses the actual admitted reader executable.
The latest workload uses `ReaderPool`: at most four registered processes, fresh
query transactions, 32 requests per worker and one-second idle retirement. Earlier
reports use one process per request. See the capacity follow-up for that explicit
lifecycle-contract change and its fault tests.
No new service, provider integration or LLM call was added. The engine qualification
below upgrades the existing Go driver and its matching native bindings.

## Workload and accuracy

[`sustained_test.go`](../../tests/architecture/sustained_test.go) uses two tenants with
colliding IDs. Each starts with 64 generic records and one stable anchor. Queries
select current records with metadata `loadset=items`; this is a bounded collection,
not an unbounded scan implementation. Each mutation touches 16 records, alternating
replacements, explicit deletes and recreation over a hot subset. Arrays contain
duplicate matches, nulls, missing fields, empty arrays and adjacent exact decimals.
Tenant B's numeric values deliberately do not match tenant A's query value; its
anchor still matches so the field always exists.

For every accepted write, an independent Go oracle computes current revisions,
live-record count and exact element matches. For every successful query, it checks
the complete ordered record/revision/array-ordinal results against the oracle for
the returned tenant-bound publication snapshot. Mixed snapshots, lost duplicates,
stale deleted matches and cross-tenant answers fail the run. This test does not
exercise joins; the existing compound-relationship and cross-reference tests remain
separate required regressions.

One writer per tenant has its own oracle synchronization. There is no global lock
around writes and no waiting for publication during offered traffic. Oracle history
is deliberately bounded by the finite test profile; it is test state, not a proposed
production data structure. Queries can use a consistent published snapshot older
than the latest accepted write. This does not establish a read-your-writes API;
the final queries must include every acknowledged change after publication drains.

## Checked-in local assumptions

| Setting | Smoke | Sustained |
| --- | ---: | ---: |
| Fixed offered-traffic window | 10 s | 60 s |
| Total offered queries/sec | 4 | 8 |
| Total offered write batches/sec | 4 | 12 |
| Guarded reader processes | 2 | 4 |
| Query waiting slots | 8 | 8 |
| Write waiting slots per tenant | 8 | 8 |
| Outbox cap per tenant | 16 batches / 1 MiB | 16 batches / 1 MiB |
| Request deadline, including queue time | 5 s | 5 s |

Both streams use a deterministic 3:1 tenant skew. Requests are scheduled independently
of completions; delayed generator wakeups retain/count every original arrival.
Full queues reject immediately. Offered work must equal completed + queue rejected
+ capacity rejected + expired + failed, separately for writes/queries and each tenant.
Successful-only p50/p95/p99 include queue time and worker startup, but exclude the
post-response oracle check. Always interpret them alongside rejection/error counts.
A timed-out write fails qualification because its commit outcome may be ambiguous;
the harness never invents oracle state for it.

The [sustained profile](../../tests/architecture/sustained_profile.json) is embedded and
bounded. Smoke uses explicit smaller overrides in the test. These are diagnostic
assumptions, not customer SLOs. The test image is not race-instrumented; host helper
tests are checked with Go's race detector.

## Measurements and pass conditions

Once per second, plus before traffic and after drain, `SUSTAINED_SAMPLE` records:

- Per-tenant accepted/published prefixes, pending bytes/batches, and the oldest
  outstanding acknowledgment's observed age (not an exact publication-latency percentile).
- Durable reader registration count; probe-cgroup current/peak memory, PID count,
  memory events and CPU/throttling counters. This includes the publisher/test parent
  and reader children, **not** PostgreSQL/MinIO memory or CPU in separate containers.
- Authority/catalog relation bytes including indexes/TOAST, and catalog-registered
  data/delete files and bytes including history. It excludes object-store inventory,
  unregistered orphans, WAL, backups, replicas and temporary spill.

The sample queries themselves add some load and are not one atomic cross-service
measurement. One-second sampling can miss brief registration/backlog peaks; cgroup
peak memory is a kernel counter rather than the maximum of periodic RSS samples.

The harness verifies exact answers, finite request accounting, progress for both
tenants, observed outbox bounds, bounded final publication drain, final freshness,
and zero registrations after confirmed reader exit. Earlier safety/correctness
passes allowed rejections. The current named local profile additionally enforces
the capacity thresholds above; rejecting excess work is no longer a capacity pass.
Neither test establishes arbitrary-load production throughput or latency.
No maintenance or physical GC is enabled: storage growth is measured, not declared
bounded merely because accepted publication backlog drains.

## Run safely

Use the [approved disposable VM](LOCAL_QUALIFICATION_VM.md), never the shared
Docker Desktop kernel. Start its existing test dependencies and confirm health plus
bucket-init exit zero. Run sequentially with new report paths:

```sh
docker --context colima-json-qualification compose --env-file /dev/null -f tests/architecture/compose.yaml build probe
go run ./cmd/runtime-qualify -context colima-json-qualification -mode sustained-smoke -workers 4 -timeout 3m -disposable -output /tmp/sustained-smoke-new.json
go run ./cmd/runtime-qualify -context colima-json-qualification -mode sustained -workers 4 -timeout 4m -disposable -output /tmp/sustained-new.json
```

The host's `-workers 4` selects the fixed suite profile; actual reader count is in
the embedded workload/report. The host watchdog caps logs, saves failed evidence,
and removes only its labeled probe container. Test service volumes remain intact.
Do not build or run other sweeps simultaneously with measurement traffic.

## Initial harness correction

The [first smoke run](../../testdata/measurements/sustained-smoke-run1.json) failed because
it requested a fixed list of IDs while deleting some of them. Numeric execution
correctly rejects incomplete explicitly requested record sets; its checks were not
weakened. The workload now uses a metadata-selected current collection, so deleted
records leave membership. The [corrected smoke](../../testdata/measurements/sustained-smoke-run2.json)
passed all 40 offered writes and 40 queries, with no rejection or query errors.
Keep the failed record: it is a harness contract error, not a kernel stall or a
database wrong-answer result.

## Sustained result and write-only reduction, 2026-09-09

The [60-second run](../../testdata/measurements/sustained-run1.json) failed, with the host
report preserving the native exception/abort and successful container cleanup:

| Traffic | Offered | Completed | Queue rejected | Outbox-capacity rejected |
| --- | ---: | ---: | ---: | ---: |
| Queries | 480 | 335 | 145 | 0 |
| Write requests | 720 | 244 | 0 | 476 |

All completed query answers matched their published-snapshot oracles. Successful
query p95 including queue time was 2,420 ms for tenant A and 2,303 ms for tenant B;
these exclude rejected work and are not acceptable-throughput claims. Publication
ceased progressing around the 37-second sample at tenant prefixes A=106, B=101.
Accepted prefixes ended at A=122, B=117: 16 unpublished batches per tenant. Both
30-second drain waits expired. Seven completed writes were unchanged operations,
so completed request counts are not the same as new publication-batch counts.

Probe cgroup peak memory was 258,965,504 bytes (about 247 MiB), and recorded memory
events showed no OOM. Data-file count grew from 10 to 830 before publication stopped;
registered data/delete-file bytes rose from 10,501 to 837,455. These include history
and internal tables, not only live JSON. No physical history cleanup ran.

The native diagnostic reported an invalidated database after an integer conversion
of `-107380` to an unsigned range, with a DuckLake stack. Native disconnect/rollback
then aborted the process. The daemon stayed responsive; this was not the prior
LinuxKit kernel stall. Read-only PostgreSQL inspection found publication retry
counters at 32 for both tenants. Committed table/file size statistics inspected
were nonnegative; that does not establish which internal value became invalid.

[`TestPublicationChurn`](../../tests/architecture/publication_churn_test.go) removes
readers, offered-load queues, simultaneous writes and supervisor retries, retaining
the same small replacement/delete shapes. It reproduced the integer-conversion
failure at zero-based round 112 (after two seed batches), in about 6.3 seconds,
with `-125247` in the native diagnostic. See the
[write-only report](../../testdata/measurements/publication-churn-run1.json). This narrows
the reproducer; it does not identify a source-level fix or prove that every similar
upstream issue has the same cause.

The failing workload image was
`sha256:38696179fb3646815489fd42b0897999ef0c57cff834db2cbd76c641f9dee4c4`;
the reduction image is
`sha256:ba2893a959e1e0e0e200c33d2b83e6abab49b1651dd50680795688b160b3ff57`.
Both used the isolated Ubuntu kernel `6.8.0-117-generic`. Failed fixture namespaces
are retained in the reports. Do not overwrite catalog statistics, clear outbox
state, acknowledge failed batches, or call the run successful because queries
continued serving an older valid snapshot.

Reproduce only on the disposable context:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification -mode churn -workers 4 -timeout 3m -disposable -output /tmp/publication-churn-new.json
```

## Supervisor correction (not an engine fix)

The supervisor previously retried the invalidated native engine as if the failure
were transient. It now classifies typed DuckDB fatal/internal errors (including
wrapped/joined errors) as `native_engine_unusable`, returns `ErrLakeUnusable`, and
stops publication without rescheduling that error. Transaction and I/O errors keep
their existing retry classification. Unit tests cover those boundaries and ensure
arbitrary error text cannot masquerade as a typed fatal error.

This does not cure the native defect or make closing an invalidated C++ connection
safe: the reduction still demonstrates an abort during teardown. Process isolation,
confirmed exit, safe recovery from durable authority, and version/fix qualification
are still required. No automatic restart, takeover, acknowledgment or catalog repair
was introduced. Future sustained samples also include the supervisor's safe state,
retry counters and last-error code so publication failure is visible directly.

After that correction, the existing [core regression](../../testdata/measurements/sustained-core-regression.json)
and [reader-fault regression](../../testdata/measurements/sustained-fault-regression.json)
passed on the final reduction image. Host race tests and static checks passed.
The [final smoke rerun](../../testdata/measurements/sustained-smoke-final.json) also passed
with supervisor status included in resource samples.
These short regression passes do not supersede the failed sustained/reduction
reports and do not establish that fatal native teardown is recoverable in-process.

## Engine upgrade qualification, 2026-09-09

The checked-in driver is now `github.com/duckdb/duckdb-go/v2 v2.10505.0`
(DuckDB 1.5.5), with native bindings `v0.10505.0`. This matches the
[official driver version mapping](https://github.com/duckdb/duckdb-go).
The tested extension bundle is DuckLake `d8a1881e`, httpfs `827222f`, and
postgres_scanner `41223e5`. Both the image-build extension check and the core
regression reject different versions, so an uncached build cannot silently qualify
a different bundle. These checks are version guards, not cryptographic artifact
verification; retain each report's resolved image digest for exact replay.

The [unmodified workload on the first candidate](../../testdata/measurements/churn-duckdb155-candidate.json)
completed all 400 churn rounds in 32.5 seconds; the old engine failed at round 112.
The upgrade changes the engine **and** its compatible extensions. It does not isolate
a particular upstream commit as the cause/fix, and is not a repair of the failed
catalog or authority state.

The [first candidate core run](../../testdata/measurements/core-duckdb155-candidate.json)
then caught a separate compatibility error during rewrite maintenance: its table
scan outlived its transaction. The driver
[prepares before executing](https://github.com/duckdb/duckdb-go/blob/v2.10505.0/connection.go),
and the versioned DuckLake source
[rejects an expired scan transaction](https://github.com/duckdb/ducklake/blob/d8a1881e/src/storage/ducklake_scan.cpp).
The probe now wraps each maintenance call in an explicit Go SQL transaction,
keeping preparation and execution in the same transaction. Execution and commit
errors still fail the test. No maintenance assertion was removed: all three passes
must execute, at least one must advance the snapshot, and concurrent pinned/current
readers plus a reopened engine must still return exact results. The corrected
candidate recorded commits in all three passes.

After that correction, the [core suite](../../testdata/measurements/core-duckdb155-tx-candidate.json),
[reader-fault suite](../../testdata/measurements/faults-duckdb155-tx-candidate.json), and
[60-second sustained run](../../testdata/measurements/sustained-duckdb155-tx-candidate.json)
passed on image `sha256:97ec60069d6de6803e1645fa559ca92090b4be1afc0835046e19e35fee7412bd`.
The sustained candidate completed 288/480 queries with 192 queue rejections and
218/720 write requests with 502 outbox-capacity rejections. There were no failed or
expired requests, every completed answer matched the oracle, and publication
drained in 2.17 seconds after traffic/queued requests finished. This is substantial
overload: a passing safety result is **not** acceptance of these throughput/latency
numbers for production.

### Final pinned-image verification

The normal Compose build (no candidate dependency override) produced image
`sha256:975adc6400265119e28f7d07891543c611c452d55b615d757b36bf335121baa8`.
All five host-supervised runs used that same resolved image on the isolated VM:

| Test | Result |
| --- | --- |
| [Churn](../../testdata/measurements/churn-duckdb155-final.json) | All 400 rounds passed, 41.0 seconds |
| [Core](../../testdata/measurements/core-duckdb155-final.json) | 27 top-level tests passed; one subprocess helper skipped; all three maintenance passes committed |
| [Reader faults](../../testdata/measurements/faults-duckdb155-final.json) | Five top-level tests passed; one subprocess helper skipped |
| [Smoke](../../testdata/measurements/smoke-duckdb155-final.json) | All 40 queries and 40 writes completed; no rejection, expiry or failure |
| [Sustained](../../testdata/measurements/sustained-duckdb155-final.json) | Exact-answer and final-drain checks passed; overload remains below |

The final sustained run completed 272/480 queries, rejecting 208 at the bounded
queue, and completed 223/720 write requests, rejecting 497 at the outbox cap.
No requests failed or expired. Successful-query p95 was 2,878 ms for A and 2,905 ms
for B, including queue time; rejected requests are excluded. Accepted publication
prefixes drained completely to A=107/B=106 in 1.83 seconds after traffic and queued
requests finished. Final registration count was zero and the supervisor reported
zero retries and no error. Unchanged writes do not create publication batches.

Probe peak memory was 332,447,744 bytes (about 317 MiB), with no recorded OOM.
Registered data files grew from 10 to 854; registered data/delete bytes grew from
10,644 to 872,413. This includes internal tables and retained history. It confirms
that tiny-file/history growth remains unresolved, not that live-record storage is
bounded. The resource measurement exclusions above still apply.

Host `go test -race ./...`, `go vet ./...`, and `go mod verify` all passed with the
new pin. The macOS linker emitted native `LC_DYSYMTAB` warnings without failing the
tests. Host opt-in external probes were skipped; the Docker reports supply those
integration results. Host regression work overlapped part of final qualification,
so elapsed-time comparisons are diagnostic, not a controlled performance A/B test.
Every diagnostic container was confirmed removed by the watchdog; volumes remain.

All runs use fresh fixture schemas/prefixes on the existing isolated VM. Original
failed fixtures, reports and service volumes are preserved. The running `/v1`
application was not rebuilt/restarted. Compatibility with existing DuckLake catalogs
and downgrading their format has **not** been qualified: do not attach the new engine
to old/failed catalogs as an implicit migration or alternate old/new binaries on
one catalog. Use fresh fixtures for qualification; a real upgrade needs its own
backup/restore and format-migration tests. Native fatal/internal errors remain
terminal, and physical GC remains disabled in the workload.

## Remaining scale decisions

The immediate priorities are reducing per-publication/per-query overhead and
qualifying a layout/maintenance policy that does not accumulate tiny files and
unbounded history. The upgrade alone did not meet the offered workload. Keep the
same open-loop accounting and oracle when evaluating batching or worker reuse;
do not hide saturation by making producers wait or relaxing answer completeness.

These tiny, warm collections do not test partition pruning at large size or exceed
a worker's cache. Next qualification needs an offered-load sweep with explicit SLOs,
latency windows as metadata/history grows, cold larger datasets, independent service
resource budgets, and maintenance progress across retention cycles. Admission
fairness across many tenants, safe orphan recovery and finite physical retention
remain prerequisites before API cutover. Keep exactness checks active through
every optimization; a faster incomplete answer is a regression.
