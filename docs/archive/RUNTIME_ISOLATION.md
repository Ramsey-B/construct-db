> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Runtime isolation before capacity qualification

Status: diagnostic harness implemented; production runtime gate **open**.
The earlier native-reader stall is unresolved. No production API migration,
physical garbage collection, or capacity approval follows from this change.

Follow-up: a [separate local qualification VM](LOCAL_QUALIFICATION_VM.md) is now
installed with user approval. Its native reductions and focused guarded-reader
test pass, and both complete regression groups passed twice consecutively. See
that document for evidence and remaining gates; the Desktop kernel issue remains open.
The subsequent [sustained workload and engine upgrade](SUSTAINED_LOAD.md) record a
separate DuckLake churn failure and its qualified replacement bundle on that VM.
Do not confuse clearing the engine reproducer with fixing the Desktop kernel.

## What runs

[`cmd/runtime-qualify`](../../cmd/runtime-qualify/main.go) runs on the **host** using Go's
standard library and the existing Docker CLI. It adds no service or dependency.
Unlike a VM-local test timeout, its watchdog does not depend on the guest kernel
remaining responsive. Stopping the Docker client does **not** prove that a stuck
container or its native processes terminated.

| Mode | Work performed | Dependencies |
| --- | --- | --- |
| `process` | Launch/exit diagnostic child processes; no engine opened | None; network disabled |
| `engine` | Add private DuckDB open, exact sum, close | None; network disabled |
| `extensions` | Add explicit bundled DuckLake/Postgres/httpfs loads | None; network disabled |
| `guarded` | Existing dedicated-reader test: restricted credentials, admission, 1/2/4-worker waves, concurrent publication | Isolated architecture PostgreSQL and MinIO |
| `core` | Complete core selection from the architecture shell runner, in a fresh process | Same isolated services |
| `faults` | Complete reader-guard fault selection, including the dedicated reader | Same isolated services |
| `sustained-smoke` / `sustained` | Fixed [open-loop write/query workload](SUSTAINED_LOAD.md), with live correctness and resource measurements | Same isolated services |
| `churn` | Bounded sequential write-only reduction of the sustained native failure, no readers | Same isolated services |

The process executable links the native driver; it is not a pure-Go replacement
for the test binary. Engine/extension reductions do not attach a lake and are not
reproductions of the original failure. A passing reduction only narrows investigation.

The host runner requires an explicit Docker context, resolves the existing image
to a digest, records daemon identity/kernel, and never implicitly builds or pulls.
Native modes require `-disposable` and reject `6.10.14-linuxkit` even with that flag.
This rejects the known problematic kernel; it does not certify other kernels.
The older full-suite shell runner remains acknowledgment-gated, not kernel-gated.
Do not use it to bypass this restriction on the shared runtime.

Limits: four CPUs, 2 GiB container memory, 256 PIDs, Go scheduler 1–4, 1–4 workers,
1–2 native threads per engine, 256 decimal MB per engine, 1–100 cycles. The PID cap
is a **new diagnostic variable**, not part of the previous stalled run. Preserve it
and record any later controlled change; do not attribute different outcomes solely
to the kernel. Guarded mode uses its fixed existing profile, including all three
worker waves, and accepts only workers=4, cycles=1, threads=2, gomaxprocs=4.
Core and faults also require this fixed profile; use host timeouts of 5m and 3m
respectively for their 240s and 120s internal test timeouts.

The host deadline applies to the attached Docker run. Metadata and cleanup each
have separate bounded calls (10 seconds plus a one-second pipe wait allowance).
Evidence is capped at 4 MiB; overflow or absent completion markers fail the run.
The report is written after execution/cleanup to a new owner-only file; an external
kill of the host runner can leave an empty report. It is not a crash-safe journal.
Reports contain phase/process samples and initial cgroup counters, not continuous
resource measurements or a complete kernel trace. No peak-capacity claim is valid.

Cleanup checks the uniquely named container's ownership label before removing it.
An unverified label or unresponsive daemon fails cleanup and the run. It never
removes volumes, resets databases, or restarts Docker. Guarded fixtures are retained.

## Use on the current host

From the repository root, build the image without starting the qualification suite:

```sh
docker --context desktop-linux compose -f tests/architecture/compose.yaml build probe
go run ./cmd/runtime-qualify -context desktop-linux -mode process -workers 1 -cycles 3 -output /tmp/runtime-process-new.json
```

The output path must not already exist. Go is needed **on the host** for this
diagnostic command, unlike the ordinary Compose app workflow. Do not move the
watchdog inside the VM being tested.

For native investigation, first provide an explicitly disposable Docker context
with a different kernel. Build the image on that daemon, record its digest, and
change only one variable at a time: process → engine → extensions, initially one
worker/one cycle, then repeated cycles, then worker counts. Stop on any failed
stage; retain evidence. Do not keep rerunning a daemon that has stalled.

Guarded mode additionally needs the existing `json-storage-architecture` Compose
network, PostgreSQL, MinIO, and completed bucket/reader-policy initialization on
that same daemon. The runner does not provision them. Its credentials are the
fixed synthetic architecture-test credentials, not `.env` credentials. Once those
dependencies are ready, use the exact guarded profile described above. Passing
that test still requires the complete core/fault suite and repeated sustained runs.

## Verification, 2026-09-09

- `go test -race ./...`: passed; opt-in native architecture tests skipped.
- `go vet ./...`: passed.
- Host-runner tests exercise a genuinely hung fake Docker subprocess, bounded
  logging, incomplete evidence, profile bounds, kernel gating, and refusal to remove
  a container without the expected label. They do not reproduce a guest-kernel stall.
- [One worker, three process cycles](../../testdata/measurements/runtime-process-w1.json): passed.
- [Four workers, three process cycles](../../testdata/measurements/runtime-process-w4.json): passed.
- Both used image `sha256:c01eb90b48132dbd6ef9f95bbabd04d37b19263d54c42b3ac1364d4e2b0ad5a9`
  on Docker 28.0.1 / Linux 6.10.14-linuxkit. Both disposable containers were removed.
- A proposed native-mode invocation intended to verify preflight rejection was
  denied by the execution safety review before execution. No native-mode evidence
  report was produced, and no retry or alternative replay was attempted. The
  blocking branch is verified by unit tests, not a live native invocation.

These initial Desktop results verify the diagnostic baseline, **not** the analytical
engine under concurrency. The [dedicated-reader failure](DEDICATED_READER.md) remains
the latest full native result on Docker Desktop; the later
[Colima results](LOCAL_QUALIFICATION_VM.md) are a separate runtime qualification.

## Production exit criteria

Use the existing [architecture gates](PRODUCTION_ARCHITECTURE.md#implementation-sequence-and-stopgo-gates)
as the implementation order. Do not replace them with a large-data smoke test:

1. Repeated runtime/core/fault passes on the intended deployment runtime, including
   kill/reap and recovery; no unexplained stalls or accumulating processes.
2. Broad-scope physical pruning and projection coverage that avoid the bounded
   1,000-record raw fallback as a general query strategy. Exact array ancestry,
   missing/null/type distinctions, compound joins and decimal semantics must agree
   with independent oracles under replacements/deletes.
3. Measured open-loop ingestion and queries together, with tenant skew, cold reads
   and joins. Record offered/completed/rejected load, p95/p99, freshness, CPU,
   memory/spill, object requests, authority/WAL and metadata costs. Establish the
   load envelope and bottleneck before selecting a production size or cost estimate.
4. All reader routes guarded; conservative process-generation recovery; safe
   retention and physical bytes stabilizing through repeated churn. Do not enable
   deletion merely because registrations have expired.
5. API cutover with unchanged or explicitly versioned consistency, authenticated
   tenant isolation, least privilege, coherent backup/restore and upgrade drills.
6. Held-out model/query evaluations against that backend. Discovery remains
   advisory: unsupported, ambiguous, stale or over-budget questions must fail or
   ask for clarification, not produce confidently incomplete exact answers.

50 TB must be defined as live logical data, compressed objects, or retained data;
record sizes/counts, tenant skew, update rates, retention, latency and recovery
targets also need explicit benchmark profiles. Local Compose stays the development
environment. It cannot by itself establish 50-TB capacity or host-loss resilience.
