> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Disposable local qualification VM

Created 2026-09-09 with user approval. This is a test runtime, not a production
deployment, and does not replace Docker Desktop or the application's Compose stack.

Later qualification found a [native publication failure under sustained churn](SUSTAINED_LOAD.md),
reproducible in this VM with sequential writes alone. That report now records an
engine-upgrade fix and its fresh-fixture qualification. The initial results below
refer to older artifacts; neither set establishes production-scale capacity.

## Installed and isolated

- Native ARM Homebrew packages: Colima 0.10.3 and its Lima 2.2.0 dependency.
  No Kubernetes, QEMU, replacement Docker CLI, or login service was installed.
- Profile `json-qualification`, context `colima-json-qualification`.
- Apple Virtualization.Framework, ARM64, 4 vCPUs and 8 GiB configured RAM.
- 60 GiB virtual data disk plus Colima's default 20 GiB virtual root disk.
  These are logical disk capacities, not measured physical host consumption.
- Guest: Ubuntu 24.04.4 LTS, kernel `6.8.0-117-generic`, Docker 29.5.2.
- Only `/Users/ramseybland/code/json_storage/tests/architecture` is shared from
  the host, read-only via virtiofs (verified with `findmnt`). No project-root or
  home-directory share, SSH-agent forwarding, or application `.env` mount.
- Docker Desktop remains the active context. Its application containers and
  volumes were not migrated, restarted, or deleted.
- Test PostgreSQL and MinIO have their own volumes in this daemon. No application
  service ports are published. Bucket/policy initialization uses synthetic credentials.

Use an explicit context for **every** Docker command. Identical Compose project
and volume names in different daemons refer to different storage.

## Lifecycle

The host's default PATH finds Intel Homebrew first. Use native ARM tools explicitly;
these command-local PATH settings do not change the user's shell configuration.

```sh
PATH=/opt/homebrew/bin:$PATH /opt/homebrew/bin/colima start json-qualification --activate=false
docker --context colima-json-qualification info --format '{{.KernelVersion}}'
docker --context colima-json-qualification compose --env-file /dev/null -f tests/architecture/compose.yaml up -d postgres minio bucket-init
docker --context colima-json-qualification compose --env-file /dev/null -f tests/architecture/compose.yaml ps -a
```

Wait for PostgreSQL/MinIO health and bucket-init exit code zero before suite modes.
Stop the VM to release RAM without deleting test data:

```sh
PATH=/opt/homebrew/bin:$PATH /opt/homebrew/bin/colima stop json-qualification
```

For a fresh installation, the creation command used was:

```sh
PATH=/opt/homebrew/bin:$PATH /opt/homebrew/bin/colima start json-qualification --runtime docker --vm-type vz --arch aarch64 --cpus 4 --memory 8 --disk 60 --activate=false --ssh-agent=false --ssh-config=false --binfmt=false --mount /Users/ramseybland/code/json_storage/tests/architecture --mount-type virtiofs
```

The profile configuration and VM disks live under Colima's user data directory,
not in the repository. No automatic deletion/reset is configured. Colima's
[profile and configuration documentation](https://colima.run/docs/configuration/)
describes those settings; retain the recorded versions when comparing results.

## Artifact identity

The probe was transferred using Docker image save/load, not rebuilt or upgraded.
All five uncompressed filesystem layer hashes matched across daemons. The exposed
image ID differs between the Docker image stores:

- Desktop: `sha256:c01eb90b48132dbd6ef9f95bbabd04d37b19263d54c42b3ac1364d4e2b0ad5a9`.
- Colima: `sha256:7f90a0984481cd2f9f149c03a78f67be70770bd8203eadd99810b7dc93e9a2bb`.

PostgreSQL was pulled by the Compose-pinned manifest digest; MinIO and mc were
transferred from the existing test images. Application credentials/data were not
part of these transfers. Rebuilding may resolve different extension artifacts and
is a new qualification, not this same comparison.

## Host-supervised tests

The [runtime harness](RUNTIME_ISOLATION.md) remains on the Mac. It saves bounded
reports and verifies cleanup. It does not rely on a guest timer to stop a stalled
guest. For example (each output path must be new):

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification -mode guarded -workers 4 -disposable -output /tmp/qualification-guarded-new.json
go run ./cmd/runtime-qualify -context colima-json-qualification -mode core -workers 4 -timeout 5m -disposable -output /tmp/qualification-core-new.json
go run ./cmd/runtime-qualify -context colima-json-qualification -mode faults -workers 4 -timeout 3m -disposable -output /tmp/qualification-faults-new.json
```

Run sequentially and stop on failure. `core` and `faults` preserve the shell runner's
test selections and separate process lifetimes, adding the outer watchdog and the
diagnostic 256-PID cap. Their internal timeouts are 240 and 120 seconds; the host
deadlines above allow evidence collection. All suite modes have fixed profiles.
Both groups, not just a focused guarded test, are required for a full regression.

## Evidence and limitations

The process/engine/extension one-worker initial checks passed. Engine and extension
reductions then passed ten cycles each at 1, 2 and 4 workers (140 child engine
lifecycles total, plus the initial single-worker checks). Reports are in
`testdata/measurements/colima-{process,engine,extensions}-*.json`.

The first [guarded-reader pass](../../testdata/measurements/colima-guarded-run1.json)
recorded peak registrations 1/2/4, concurrent publication in each wave, exact-answer
checks, read-only credential checks and cross-coordinator admission. Query times
in that tiny synthetic fixture were 226 ms, 330–332 ms, and 639–690 ms respectively.
They are diagnostic observations, not performance SLOs or fleet capacity estimates.

Both complete regression groups then passed **twice consecutively**, with fresh
containers and retained service volumes between runs:

| Group | First run | Repeat | Top-level results per run |
| --- | --- | --- | --- |
| Core | [report](../../testdata/measurements/colima-core-run1.json) | [report](../../testdata/measurements/colima-core-run2.json) | 27 passed, one helper entrypoint skipped |
| Reader faults | [report](../../testdata/measurements/colima-faults-run1.json) | [report](../../testdata/measurements/colima-faults-run2.json) | 5 passed, one helper entrypoint skipped |

All diagnostic containers were confirmed removed. PostgreSQL and MinIO remain
healthy and the VM is running for continued testing; test volumes are retained.
Docker Desktop remained active and the original app readiness endpoint returned
`status=ready`. Host `go test -race ./...` and `go vet ./...` passed; the host suite
skips opt-in architecture integration tests, which are covered by the VM reports.
The macOS linker still emits its existing `LC_DYSYMTAB` warnings.

The new kernel, Docker version/image store, VM CPU allocation and diagnostic PID
cap differ from the earlier failed environment. Passing here does **not** isolate
a kernel defect or prove a DuckDB fix. Retain the prior failed-run evidence.
Sustained open-loop load, retention/physical storage bounds, restore, all-reader
enforcement, API migration and production sizing remain separate open gates.
