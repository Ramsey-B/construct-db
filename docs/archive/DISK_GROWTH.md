> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Disk growth and free-space safeguards

## What this establishes

Logical raw-payload eviction works, but it is not immediate physical file reclamation.
In the measured macOS fixture, the database file grew from 8.012 MiB after the first
ingest checkpoint to 17.012 MiB after the second replacement/retention cycle, despite
zero resident raw payloads after eviction. Internal free blocks increased. Closing
and reopening at the intermediate phase did not shrink the file.

These are small synthetic observations, not evidence of unbounded steady-state
growth, a capacity ratio to extrapolate, a complete attribution of database space,
or a production sizing recommendation. The new free-space watermark is useful
admission protection; it cannot substitute for a verified reclamation strategy.

## Reproduce

The experiment uses only Go, DuckDB, and local files in a disposable test directory.
It neither fills a disk nor reads/writes the app or MinIO volumes. There are no LLM
calls, external datasets, or additional services.

```sh
JSON_STORAGE_DISK_GROWTH=1 go test ./internal/records -run '^TestDiskGrowthLifecycle$' -count=1 -v
docker compose --profile test build test
docker compose --profile test run --rm --no-deps -e JSON_STORAGE_DISK_GROWTH=1 test go test ./internal/records -run '^TestDiskGrowthLifecycle$' -count=1 -v
```

Ordinary tests skip this experiment unless the environment variable is set.
Each `DISK_GROWTH` JSON line contains the fixture/phase, platform, payload count and
size, database/WAL apparent and allocated bytes, archive apparent and allocated
bytes, logical resident bytes, and DuckDB internal used/free blocks.

The fixture has 128 records, each with a 4096-byte blob plus small scalar/array
fields. One variant uses repeated text; the other uses seeded pseudorandom bytes
encoded as base64. Both first generations have 530,333 canonical payload bytes
(0.506 MiB). Metadata timestamps and archive IDs vary between runs.

Steps: ingest generation 1; checkpoint; publish; evict; checkpoint; replace with
generation 2; publish/evict; retain only current revisions via compaction;
checkpoint; close/reopen and verify exact counts; repeat with generation 3 and
checkpoint. Three generations do not coexist indefinitely: history retention is
zero in this fixture. Optimizer builds are not enabled. Checkpoints are explicit
measurement steps, not a newly enabled production policy.

## Measured macOS baseline

Observed 2026-09-09 UTC on darwin/arm64 with this repository's pinned
`duckdb-go/v2 v2.5.6` and bindings `v0.3.5`. Values below are MiB (2^20 bytes),
rounded to three decimals. This table is the opaque fixture; database length and
allocated-byte measurements were the same for the compressible fixture in this run.

| Phase | Resident payload MiB | DB length MiB | DB allocated MiB | WAL length MiB | Archive lengths MiB | Internal free blocks |
|---|---:|---:|---:|---:|---:|---:|
| ingested | 0.506 | 0.012 | 0.012 | 1.338 | 0.000 | 0 |
| ingested_checkpoint | 0.506 | 8.012 | 8.262 | 0.000 | 0.000 | 0 |
| published | 0.506 | 8.012 | 8.262 | 0.007 | 0.771 | 0 |
| evicted | 0.000 | 8.012 | 8.262 | 0.012 | 0.771 | 0 |
| evicted_checkpoint | 0.000 | 10.012 | 10.262 | 0.000 | 0.771 | 7 |
| retained_checkpoint | 0.000 | 13.762 | 14.262 | 0.000 | 0.771 | 13 |
| reopened | 0.000 | 13.762 | 14.262 | 0.000 | 0.771 | 13 |
| second_cycle_checkpoint | 0.000 | 17.012 | 17.262 | 0.000 | 0.771 | 26 |

At final checkpoints, the compressible archive was about 0.014 MiB versus 0.771 MiB
for opaque data. Archive totals include both raw and Parquet representations and
their manifests. They are not bucket billing estimates. The intermediate close/
reopen created a 99-byte WAL, which rounds to 0.000 MiB above.

Internal used blocks were 42 after retention and after the second cycle; free
blocks grew from 13 to 26. This does not prove which future writes will reuse them
or that filesystem blocks have been returned. Apparent length and allocated blocks
are deliberately reported separately; neither is a unique-media-ownership metric.

## Measured Compose comparison

The same fixture was repeated on linux/arm64 using the test image's Go 1.24.13.
The host run used Go 1.24.1. Both used the pinned driver/bindings above. All exact
count and residency checks passed on both platforms.

| Phase | macOS DB length MiB | macOS allocated MiB | Linux DB length MiB | Linux allocated MiB |
|---|---:|---:|---:|---:|
| ingested_checkpoint | 8.012 | 8.262 | 8.012 | 8.012 |
| evicted_checkpoint | 10.012 | 10.262 | 10.012 | 10.012 |
| retained_checkpoint | 13.762 | 14.262 | 13.762 | 13.762 |
| second_cycle_checkpoint | 17.012 | 17.262 | 16.762 | 16.762 |

Both Linux fixtures reached zero resident raw payload bytes after eviction.
Linux internal free blocks increased from 13 after retention to 25 after the
second cycle, with 42 used blocks at both points. Database length and allocated
bytes matched each other in this Linux run; the macOS run reported more allocated
space than apparent length. These are observations of these filesystems/runs,
not a general platform performance comparison.

Full phase measurements, including WAL and archive allocations, are preserved in
[testdata/measurements/disk-growth-baseline.json](../../testdata/measurements/disk-growth-baseline.json).
They are evidence snapshots, not byte-exact golden expectations for future runs.

## Interpretation and limits

- The logical payload limit protects only counted resident revision bytes. It
  excludes head duplication, profiles, numeric companions, revision metadata,
  tombstones, retry keys, maintenance metadata, WAL, and temporary work.
- The physical watermark samples available space on the catalog filesystem before
  foreground mutations and before commit. It does not reserve space or predict
  transaction write amplification.
- Phase samples miss peak WAL/temporary usage during work. Test-local archive sums
  are not MinIO measurements. Docker tests use the container's disposable writable
  layer, not the application's named volume or a production storage class.
- Reads can spill and recovery workers can allocate space. Other processes can
  consume filesystem capacity between samples. No ENOSPC guarantee is claimed.
- No automatic checkpoint, forced shrink, database replacement, or new purge
  policy was enabled based on these measurements.

The follow-up [twelve-cycle experiment and verified offline copy builder](RECLAMATION_AND_STEADY_STATE.md)
now measure repeated replacements, table-level bookkeeping growth, and fresh-copy
sizes, with restart and exact-query checks. Those fixtures show fluctuating file
sizes rather than growth on every cycle. Longer mixed-workload runs, temporary
high-water measurements, named-volume tests, and crash-safe live activation still
precede automatic physical reclamation.
