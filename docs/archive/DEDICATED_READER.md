> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Dedicated admitted readers and bounded concurrency

Follow-up: [bounded reader reuse](CAPACITY_QUALIFICATION.md) is an opt-in alternative
with fresh per-request snapshots and lifetime process registration. The one-shot
contract and historical qualification below remain the reference path.

Date: 2026-09-09

This extends the [guarded query protocol](GUARDED_QUERY_WORKER.md) with a real
`cmd/json-reader` executable and a fixed-configuration `ReaderClient`. It adds no
service or Go dependency and does not migrate the running `/v1` application.
**Physical history cleanup remains disabled. All-reader enforcement is not complete.**

Later runtime follow-up: the approved [isolated Colima VM](LOCAL_QUALIFICATION_VM.md)
passes the focused dedicated-reader test and two consecutive complete core/fault
regressions with the same probe filesystem artifacts. The Docker Desktop failure
documented below remains unresolved; these are separate runtime results, not a
root-cause fix, a sustained-load result or approval to enable physical cleanup.

## What is enforced now

`NewReaderClient(guard, process, slots)` copies trusted executable/argument/environment
configuration and exposes only `Query(ctx, tenant, ReaderQuery)`. A request cannot
replace that configuration. The client has no lake handle and no in-process fallback.
It requires an explicit environment rather than silently inheriting application
credentials. Local slots (1–64) cover request preflight through response validation;
overload returns `ErrCapacity` immediately, with no accumulating queue or retry loop.

The persisted guard still enforces the ownership domain's shared capacity across
independent clients/coordinators. Local slots do not replace this cross-process
limit. Capacity includes overdue/orphan registrations, so a lost supervisor cannot
silently free a slot while a child might still be reading.

For every launched process the guard replaces any inherited/caller value of
`JSON_STORAGE_READER_TOKEN` with the freshly committed registration token. The
dedicated executable validates the request and queries PostgreSQL for that token,
its tenant, deadline, authority binding and supported control/guard versions
**before opening DuckDB or attaching the lake**. Missing/fake/overdue registrations
fail closed. An already registered worker may start while admission is draining;
its existing registration continues to block quiescence.

The worker uses a private engine with creation-time thread/memory limits. Runtime
extension installation and implicit extension loading are disabled. The image
bundles the required extensions; the test deployment explicitly sets their directory.
There is no startup migration, new catalog creation, SQL shell, or model call.

The lake is attached using DuckLake's
[read-only connection mode](https://ducklake.select/docs/stable/duckdb/usage/connecting).
The test deployment additionally grants real restricted credentials:

- A separate PostgreSQL login can read its guard/control tables and lake metadata
  schema, but cannot mutate those tables or read authoritative raw heads.
- A separate MinIO identity can read/list the synthetic bucket, but cannot write
  objects. The policy is [checked in](../../tests/architecture/reader-policy.json).
- Temporary projections remain private to the worker's in-memory engine. The
  existing schema inspection, exact array-number comparisons and compound-key
  evidence tests now use the dedicated executable for their successful queries.

One process handles one bounded batch, closes its engine and exits. The parent
withholds results until successful exit, registration release and protocol
validation. This is bounded process concurrency, not a reusable native-engine pool.
The executable logs only a generic failure. Exit codes distinguish admission (2),
lake setup (3), invalid configuration/protocol (4), and other failures (1), without
printing connection strings or record payloads.

## Reader coverage: the remaining gap is explicit

| Entry point | Current path | Enforcement status |
| --- | --- | --- |
| New `ReaderClient.Query` | Durable guard → dedicated worker → pinned typed batch | Enforced within this configured path; no fallback |
| Direct `OpenQuerySession` / `OpenLearningQuerySession` / `ReadExactNumbers` | Low-level Go library and qualification callers | Still callable outside the worker; deployment migration required |
| Authority point `Read` | Authority head plus lake fallback | Not yet ported to a guarded point-read protocol |
| Publisher, profiling/learning maintenance, backup and restore | Dedicated ownership mechanisms or future deployment work | Not all protected by this query guard; coordination still required |
| Existing `/v1` app | Original embedded-store prototype | Unchanged, not a deployment of this replacement backend |

The worker and its configuration are trusted. This is not a sandbox for hostile
executables, nor proof that an operator with storage credentials cannot bypass it.
Credentials are domain/bucket-scoped in the lab, not per-tenant credentials or row
level security. Authentication and tenant authorization must be established by the
future service adapter before it invokes `Query`. A registration token is private
launch evidence, not a general credential to distribute or reuse for more readers.

The dedicated executable currently uses query-local projections. Its isolated
PostgreSQL reader role deliberately cannot write optional learning telemetry.
The separate durable-learning library tests remain, but connecting learning demand
to this restricted worker requires a bounded control-plane reporting path rather
than granting the reader broad write access.

## Worker configuration

These are trusted process environment settings, not fields accepted from an LLM.
Tests construct an explicit environment and do not load `.env` or any model keys.

| Setting | Meaning/default |
| --- | --- |
| `READER_PG_DSN` | Required restricted PostgreSQL connection |
| `READER_NAMESPACE` | Existing authority namespace |
| `READER_BINDING` | Existing lake metadata schema/domain binding |
| `READER_DATA_PATH` | Existing `s3://bucket/prefix/` location |
| `READER_S3_ENDPOINT`, `READER_S3_KEY`, `READER_S3_SECRET` | Required object endpoint and restricted credentials |
| `READER_S3_REGION` | `us-east-1` |
| `READER_S3_TLS` | `true`; isolated Compose explicitly uses `false` |
| `READER_EXTENSION_DIRECTORY` | Optional absolute bundled-extension directory; test image uses `/root/.duckdb/extensions` |
| `READER_THREADS`, `READER_MEMORY_MB` | Defaults 2 and 256 decimal MB; existing validated bounds apply |
| `JSON_STORAGE_READER_TOKEN` | Injected by the guard; never set by a query caller |

The executable uses the existing default whole-query budget and a local deadline.
The supervisor's separately configured hard lifetime still kills/reaps the process.
No timeout, disconnected supervisor, or `READ_ONLY` option is proof of process death.
Container CPU/RSS limits, spill bounds, global fairness and PostgreSQL connection
budgets still require deployment-level qualification.

## Qualification

The new `TestAuthorityReaderGuardDedicatedWorker` is in the fresh-process guard
test group. It uses 32 selected records per tenant with exact adjacent decimals
and array ordinals, plus an unselected record updated during each concurrency wave.
It exercises two independent store/guard/client instances sharing the same domain.

Checks include a successful real read before permission-negative tests; denied
PostgreSQL mutations and raw-head reads; denied object creation; no output from
direct launches with absent/fake tokens; replacement of a caller token; four held
registrations rejecting a fifth request from another coordinator; exact results
in 1/2/4-worker waves; publication triggered while registrations exist; and an empty
drain after all workers exit. The existing compound-key query-boundary tests now
run successful requests through this real executable too.

The first focused run failed with the worker's stripped environment. Explicitly
configuring the bundled extension directory resolved the startup failure; no writer
privilege was added to make reads work. Focused concurrency qualification then
passed on image `c784e49eb443`. After disabling runtime extension autoload/install
and routing the existing successful query-boundary tests through the executable,
the final image `8eaf484dd5ad` passed the core group and query-boundary test, but
the dedicated concurrency case **stalled and did not complete**. Host race tests
and changed-package vet passed. Do not report this as a full-suite pass.

At 2026-09-09 21:33:54 UTC the Docker VM's `6.10.14-linuxkit` log recorded an RCU
self-detected stall and backtraces across CPUs running `json-reader`, including
softirq/scheduling and file-read paths. PostgreSQL showed client waits, not a lock
wait. A sampled Docker statistic reported 276.7 MiB / 2 GiB and 156 PIDs; that
single reading neither proves the absence of memory pressure nor explains the
stall. The memory-event read itself did not complete. SIGQUIT produced no dump,
and Docker reported that SIGKILL did not produce a container exit event. The
original app's readiness endpoint still returned HTTP 200 at the final check.

This establishes a repeated runtime failure, not its root cause or an exoneration
of application/native-library behavior. At failure, the stalled test container
could not be confirmed stopped. Full concurrency qualification remains blocked.

Recovery was subsequently authorized and completed. Graceful Docker quit left its
backend/UI running, so their verified processes were terminated before relaunch.
Docker recovered with engine 28.0.1 and the same `6.10.14-linuxkit` kernel. The
interrupted disposable probe container is absent; the qualification services remain
stopped. The original app and MinIO were started from their existing containers
(no rebuild or configuration replacement), both became healthy, and `/readyz`
returned HTTP 200. All four application/qualification data volumes remain present;
no volumes or stored fixtures were deleted. Available Docker disk space was
13,812,584 KiB after recovery. No concurrency load was replayed.

This operational VM recovery neither fixes the kernel stall nor implements durable
generation-bound orphan reconciliation. Reader registrations were not manually
cleared or treated as authorization for physical cleanup.

Evidence: [record](../../testdata/measurements/dedicated-reader.json),
[focused pass](../../testdata/measurements/dedicated-reader-focused.log),
[interrupted full run](../../testdata/measurements/dedicated-reader-interrupted.log),
and [kernel excerpt](../../testdata/measurements/dedicated-reader-kernel.log).

Timing samples include process start, PostgreSQL admission/validation, native engine
attachment, tiny query work, process exit and registration cleanup. They are not
steady-state pool latency, statistical percentiles, a throughput benchmark, large
scan qualification or evidence for a thousand-user/50-TB deployment. Publication
was initiated while readers were registered; this alone does not establish that
each lake commit overlapped a particular native statement.

```sh
go test -race ./...
go vet ./internal/authority ./tests/architecture ./cmd/json-reader
docker compose -f tests/architecture/compose.yaml build probe
sh tests/architecture/run-qualification.sh
```

The full runner now fails before starting Docker work unless
`ARCHITECTURE_RUNTIME_QUALIFICATION_ACK=1` is explicitly set after selecting a
disposable qualification runtime. This prevents an accidental repeat on the shared
VM; it does not skip the failing test or grant a pass. The bare Compose probe remains
core-only and is never a full qualification result. Do not replay load immediately
after recovery without an isolation/version investigation plan.

The existing two-process separation is insufficient to qualify the expanded suite.
Next gates are guarded point reads and remaining reader migration, bounded demand
reporting, aggregate resource/fairness qualification, and durable generation-bound
orphan recovery coordinated with publication, backup and restore. None permits
physical expiration/deletion until every protected reader path is accounted for.
