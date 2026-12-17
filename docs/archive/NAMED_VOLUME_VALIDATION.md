> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Local deployment and named-volume validation

## Outcome (2026-09-09)

The updated app is deployed at `http://localhost:8081` and reports ready/healthy.
Its effective settings are periodic reclamation enabled, a 15-minute interval,
and startup-forced rebuilding disabled. The previously archived smoke-test record
still reads with its original revision, hash and exact numeric payload.

The deployment initially hit the configured 512-MiB disk floor after building.
Unused, untagged images labeled for this project and old build-cache steps whose
descriptions explicitly referenced `json-query` were removed. Cache cleanup reported
15.93 GB reclaimed; the app then started without lowering the disk guard. Those
build artifacts are rebuildable. The application and MinIO data volumes were not
deleted. No credentials or model configuration were changed.

## Experiment

The dedicated `json-storage-validation` Compose project uses a named volume for
both the catalog and local Parquet/raw archives. It does not use the application's
data volume, tmpfs, or the disposable container layer for database storage. The
test launches the actual built app binary with background flush, eviction,
optimization, retention, and periodic reclamation enabled.

The dataset is intentionally small and domain-neutral: 32 stable archived records
with an exact decimal and correlated object arrays, four independently written
tenant records, and a final crash-recovery sentinel. A disposable padding table is
grown and dropped while retaining a tail allocation to create interior free space
that survives startup. Reclamation uses the normal 16-MiB size floor, 1-MiB/20%
savings requirements and one-hour cooldown. The test shortens timer intervals only.

Four writers and four readers run three workload phases. Each writer performs 40
writes per phase, immediately retries each idempotency key, and verifies its own
latest payload/revision. Readers alternate tenant-scoped counts, exact-decimal
filters and a correlated `A/Admin` array predicate that must remain false, plus
point reads of stable archived data. Every response must succeed and match the
known answer; unexpected status codes/timeouts are test failures, not discarded
samples or silently retried operations.

The app receives SIGKILL between phases, then restarts against the same volume.
Each restart checks acknowledged revisions and retries. After the third phase a
final write is acknowledged, the report is synced, and the app is killed again.
The first container is removed. A fresh container reopens the same volume and
checks final writer revisions/payloads, retry hashes, the archived anchor, final
sentinel and unchanged active generation. This passed.

## Measured successful run

| Check | Observation |
| --- | ---: |
| Concurrent clients | 4 writers + 4 readers |
| Workload phases | 3 |
| Workload writes | 480, each immediately replayed |
| Final revision per writer | 120 |
| Successful measured HTTP requests | 3,402 |
| p50 / p95 / maximum request latency | 52.365 / 165.405 / 321.620 ms |
| Workload/check elapsed time | 42.075 s |
| Deliberate idle window in phase one | 750 ms |
| Automatic switch observed during workload | Yes |
| Retired source removed | Yes |
| Fresh-container recovery verified | Yes |

The raw report is in
[named-volume-concurrency-baseline.json](../../testdata/measurements/named-volume-concurrency-baseline.json).
Latency measures HTTP requests and response-body reads, excluding readiness probes,
client think/idle time and the separate-container verification phase. The machine
was shared with other tests. This is one fixture/run, not an SLA, throughput limit,
multi-tenant capacity claim, or a 50-TB extrapolation.

## Important finding: background work can starve

An initial run without the coordinated idle window completed its three phases and
correctness checks but did not activate a new generation. Its activation assertion
failed: the foreground queue remained busy enough to keep reclamation deferred.
The existing scheduler deliberately admits background work only when foreground
work is idle. The same policy can defer archive maintenance too.

The successful run is explicitly **bursty**, not proof of progress under continuous
saturation. Its clients pause issuing requests for 750 ms after the first second
while all workload goroutines remain active, giving automatic maintenance an idle
admission opportunity. Requests then resume normally. The production scheduling
policy was not changed or disguised by weakening the savings/size guard.

Before relying on autonomous reclamation under sustained high load, implement and
test a bounded-progress policy: track deferred age, reserve a controlled maintenance
opportunity without violating foreground queue/time budgets, and measure write
backpressure, query latency, and recovery behavior. Quiet-period reclamation alone
does not provide that guarantee.

## Reproduce

```sh
docker compose build app test
docker compose up -d app
docker compose -f tests/compose.volume.yaml run --rm validation
docker compose -f tests/compose.volume.yaml run --rm -e VOLUME_TEST_PHASE=verify validation
```

The validation project mounts the repository read-only for test source and uses the
built test image's app binary. Rebuild images after production code changes. Each
run creates its own `concurrency-*` directory; `LATEST.json` identifies the most
recent completed run for verification. Reports and failed-run data remain available
on `json-storage-validation_validation-data` for inspection. There is no default
opt-in test execution in the ordinary suite and no external API/model call.

Additional subprocess interruption cases can run on the same storage class:

```sh
docker compose -f tests/compose.volume.yaml run --rm -e TMPDIR=/storage validation go test ./internal/records -run 'TestPeriodicCatalogProcessExit|TestManagedCatalogProcessBoundaries|TestReclaimedCopyInterruptedProcess' -count=1 -v
```

These cover copy/selector boundaries, writes to the new generation, interrupted
retirement and cleanup retries. They remain process-interruption tests: neither a
SIGKILL nor recreating a container simulates host power loss, dropped fsyncs, damaged
storage or a different production filesystem. Longer mixed-workload soak tests,
peak-space measurements and actual storage-failure injection remain necessary.

All of those named-volume interruption cases passed in this validation round, as
did the full host race suite, Go static checks and the full Linux/MinIO regression
suite. The opt-in load fixture runs separately from the ordinary regression suite.

To discard this validation project's disposable data after inspection, use only:

```sh
docker compose -f tests/compose.volume.yaml down -v
```

That removes the dedicated validation volume, not the app or MinIO volumes. Its
test data/reports have no automatic recovery after deletion; the fixture can be
regenerated by another run.
