> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# File-plane growing-table qualification

Follow-up to the [file-plane commit/fault experiment](../../tests/fileplane/README.md).
Production ingestion, generic inference and LLM planning remain unchanged.

## Method

`fileplane-soak` offers 226 requests of 128 mutations, one every four seconds,
over 900 seconds. Every fifth request inserts 32 array elements per new record;
others insert two. Each request replaces one existing record and explicitly
deletes another key. Replacements rotate through 8,192 background records using
opaque hashed IDs. New IDs are also hashes; another tenant owns a colliding ID.
Four owner records support compound account/owner joins.

Two closed-loop readers repeatedly pin the actual PostgreSQL-published raw/array
snapshot pair. They compare tenant counts, array/parent counts, decimal sums and
department-level compound joins with an independent Go reference. That reference
is updated only for changed keys; it is not a proposed production key index.
Each reader waits 100 ms after a successful query. Reader request rate therefore
falls if queries slow; this is **not** a fixed-arrival or thousand-user read test.

The harness admits at most four requests / 1 MiB of encoded payload, including
in-flight writes. The publisher groups already available requests without waiting
for a batch to fill, capped at 512 KiB, 2,048 operations and 16,384 input array
elements. The admission queue is **in-memory test machinery**, not the durable
production ingest queue. The catalog fence/receipts/published pair are durable.

The final audit compares every raw JSON body and revision against the independent
reference in bounded result pages. A full `EXCEPT ALL` comparison checks the
array projection, including duplicates and decimals, against those verified raw
records. Online aggregate checks are exact for the questions asked, but are not
full-row comparisons of every intermediate snapshot.

All tables, snapshots, delete files and staging objects remain in place during
the test: no compaction, expiration, cleanup, forced GC or planned engine restart.
The existing host runner checks engine identities and samples cgroups every five
seconds, rejecting restarts, OOM/limit events or excessive lifetime peak memory.
The writer reports its own kernel cgroup peak/events under its 3-GiB/2-CPU cap.
Engine caps remain 1 CPU / 1,536 MiB each. These gates assess a run, not production
admission control. `scale_qualified` remains false.

## Comparison limits

The offered cadence, operation count, heavy-array frequency and background size
match the earlier SQL-writer soak's broad shape, but this is not a controlled A/B:

- This writer uses unpartitioned tables and equality deletes; the earlier path
  used native identity partitions and SQL MERGEs.
- Replacement keys rotate rather than hitting one hot key; IDs/owner references
  and serialized input byte sizes differ.
- There is one global arrival scheduler and an in-memory bounded queue rather
  than the earlier four producers and PostgreSQL admission queue.
- The new Go writer runs under an explicit container cap. The earlier writer
  ran on the host and performed additional SQL changed-key checks per group.
- Reader queries differ, though both exercise pinned joins and exact aggregates.

Report acceptance, publication lag, actual bytes, query work and memory together.
Do not turn the ratio of two short measurements into a backend speedup claim.
The three reported arrival-index windows correspond to five-minute windows in
the long run; the final boundary arrival belongs to the third window. Read
window summaries are grouped by the pinned request index, explicitly not by
query finish time. Raw observations permit alternative window analysis.

## Metadata compatibility issue found before load

The [first smoke report](../../testdata/measurements/fileplane-soak-smoke-initial.json)
failed before offering traffic, after its exact seeded-data query passed. Trino
483's `$manifests` metadata table threw a null-pointer exception while writing
partition summaries. [Retained diagnostic](../../testdata/measurements/fileplane-trino-manifests-incompatibility.json).

The [Iceberg spec](https://iceberg.apache.org/spec/#manifest-lists) makes manifest
partition summaries optional. The Go writer produced null summaries on these
unpartitioned manifests. This is an unresolved compatibility issue, not evidence
of a successful full engine integration or a fixed backend. The soak explicitly
reads manifest counts/lengths/null-summary counts using pinned Iceberg Go, while
Trino still supplies file/snapshot metrics and all data-query results. No backend
or emitted file format was patched to conceal the issue.

## Smoke result

The [measurement-adapted smoke](../../testdata/measurements/fileplane-soak-smoke-metadata.json)
passed: 16/16 requests published at one-second cadence, zero refusals, 343-ms
publication-lag p95, 329-ms group-service p95 and 2,014-ms read p95. Final full raw
and array oracles passed. This is only a 15-second arrival-window plumbing check.

## Fifteen-minute result: writes keep up, finite growth still unqualified

The [full report](../../testdata/measurements/fileplane-soak-15m.json), namespace
`fp_1789678817679396199`, passed correctness and memory gates on 2026-09-17 UTC.
All 226 requests / 28,928 mutations published: zero refusals, zero remaining
backlog, peak pending one request and 260 ms to drain after the final due time.
Input was 22,374,356 encoded JSON bytes: approximately 32.13 operations/s and
24.85 kB/s including drain. This is the **offered operating point**, not measured
maximum throughput. The largest admitted request was 261,653 encoded bytes.

| Arrival-index window | Accepted/published | Publication lag p95 | Group service p95 | Read p95 | Exact reads |
| --- | ---: | ---: | ---: | ---: | ---: |
| First five minutes | 75/75 | 440 ms | 425 ms | 2,437 ms | 368 |
| Middle five minutes | 75/75 | 697 ms | 686 ms | 4,702 ms | 166 |
| Last five minutes | 76/76 | 812 ms | 798 ms | 7,505 ms | 98 |

Overall publication lag p95 was 721 ms, group service p95 708 ms and read p95
6,661 ms. All 632 concurrent checks passed. The final full audit passed for
36,673 current raw records and their complete array projection. No old Parquet
reads were observed on the write path. Each measured group made 20 observed
FileIO opens; that fixed count does **not** imply fixed bytes or total object-store
requests, since metadata objects grow and catalog FileIO is separately resolved.

After the run, the two tables held 458 data files and 462 equality-delete files:
920 current files containing only 7,108,088 bytes (about 6.78 MiB). There were
920 retained snapshots and 920 current manifests, the latter totaling 3,595,820
bytes. Current metadata JSON grew from 18,790 bytes combined to 884,515 bytes.
These counts exclude old metadata/manifests, manifest lists and other retained
objects: **7.1 MB is not total bucket usage**. Every current manifest still had
null partition summaries, retaining the metadata compatibility issue above.

Writer peak was 180,436,992 bytes (172.08 MiB) under its 3-GiB cap. Engine lifetime
peaks reached 1,345.48 / 1,265.41 / 1,255.18 MiB under unchanged 1,536-MiB caps;
worst headroom was 12.40%. No OOM/limit-hit events, process or cgroup changes were
observed across 600 samples. Peaks increased substantially from the start, so
this does not establish a memory plateau. No forced GC or engine restart occurred.

Read p95 grew about threefold, but the logical dataset also grew. Mean reported
processed rows per query rose from 160,385 to 819,100 between first and last
windows; mean processed bytes rose from 17.50 to 89.03 MB. These are engine query
work counters, not compressed S3 transfer bytes. The combined broad aggregate/join
query scans multiple inputs, and this run does **not** isolate delete, metadata,
file-count or increased logical-data contributions to latency. Closed-loop read
counts dropping from 368 to 98 are a warning against claiming fixed read capacity.

Decision: retain the file-based writer candidate; it kept up with this offered
load while preserving exact results. Do not broad-port it yet or claim arbitrary
scale. The next experiment should compare identical logical contents and identical
queries in the accumulated layout versus a fresh bulk-written baseline, with
the same resource caps. That separates unavoidable data work from layout/history
overhead before selecting partitioning/maintenance changes. The subsequent
[identical-data comparison](DISTRIBUTED_FILEPLANE_LAYOUT.md) now does this:
query p95 fell from 8.05 to 2.30 seconds at the same resource limits, with all
raw/array equality checks passing. This supports bounded-maintenance work but
does not isolate individual layout factors. Prove maintenance with growing
metadata and pinned readers; a fast bulk copy alone is not an online compaction
protocol.

The earlier SQL soak refused 32 requests, whereas this run refused none, but the
comparison limits above still apply. The old failed OOM fixture retains its four
fenced pending requests; the prior SQL soak remains drained. Neither was replayed
or changed. Production inference, endpoints and LLM evaluation remain unchanged.

Root regression/static checks and nested-module race/static checks also pass.
The live container workload was a normal build, not race-instrumented. A separate
unit regression checks refused requests, groups spanning windows and the final
boundary arrival in report summaries; it was added after the running image was
built and verified locally without changing the load workload.

## Reproduce

Build before starting the timed host runner (run from the repository root):

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -disposable -mode fileplane-smoke \
  -output testdata/measurements/fileplane-smoke-local.json
go run ./cmd/distributed-qualify -disposable -mode fileplane-soak \
  -output testdata/measurements/fileplane-soak-local.json
```

Use new output filenames. The host runner uses the previously built image, does
not upgrade dependencies or restart engines, and retains failed fixtures. Never
run the engine-restarting recovery modes alongside a load run.

## Next decision gates

Keeping up with offered writes is only the first gate. Query work, manifest
count/bytes, metadata JSON and global equality-delete processing must also remain
affordable as the table grows. File-based input removes SQL literal compilation;
it does not automatically bound those other costs.

Before enabling automatic maintenance, qualify a fenced maintenance operation
with bounded input/output bytes and reader/receipt retention protection. Removing
a global equality-delete file is safe only if all live data files it can affect
are covered—not simply because one compacted file no longer needs it. The spec
describes unpartitioned equality deletes as global, so this layout makes that
coverage proof especially important. [Delete applicability](https://iceberg.apache.org/spec/#scan-planning).

The pinned Go library exposes `ReplaceFiles`, but its validation enumerates the
snapshot's data/delete entries. That is not yet a bounded selective-maintenance
primitive. Measure that metadata work, qualify partition-aware scope and preserve
exact pinned views before any broad port. Do not assume more application domains
mean unlimited independent commits to the same table, or restore a SQL-table-per-
slice / enormous UNION plan as a shortcut.
