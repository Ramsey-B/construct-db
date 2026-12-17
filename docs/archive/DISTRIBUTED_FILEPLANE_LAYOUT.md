> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Identical-logical-data layout comparison

Follow-up to the [growing-table soak](DISTRIBUTED_FILEPLANE_SOAK.md). This is an
isolated qualification test, not a production writer or online compaction port.

## Question and controls

How much of the final read cost can be avoided by rewriting the **same logical
contents** into fewer files without equality deletes? The comparison retains the
original soak namespace, replays its deterministic inputs into an independent
reference, and verifies every current raw JSON body/revision plus the complete
array bag. A fresh `fl_*` namespace is then built from that reference using the
same pinned Iceberg Go writer, Parquet compression, schema and unpartitioned
table format. Full bidirectional `EXCEPT ALL` checks compare both raw and array
tables, including duplicate multiplicity, before timing begins.

The fresh baseline appends at most 1,024 parents / 32,768 fixture array elements
per Arrow batch, with the existing input-byte bound also enforced. It never
writes equality deletes. Rows are ordered by tenant/opaque ID, unlike the
arrival-ordered source. Thus file count, clustering, metadata/history and delete
work all change together. **This does not isolate deletes as the sole cause.**
The independent full-state map and sort are bounded fixture machinery, not a
proposed production rewriter or a scalable in-memory record index.

Both arms use the identical broad aggregate/compound-join SQL, with only table
names and explicit snapshot IDs changed. Two concurrent queries run per arm per
round. Arm order alternates each round; two warm-up rounds are recorded but
excluded from summaries, followed by ten measured rounds (20 queries per arm).
There is no ingestion during timing. No engine restart, forced GC, cache flush,
resource increase or cleanup occurs. This is a warm, small-sample comparison,
not a cold-cache benchmark or a confidence interval for production latency.

The runner checks source publication and catalog heads remain unchanged. The
existing engine identity/cgroup gates cover setup, correctness and measurement;
the Go container separately reports its peak/events. All fixtures are retained.
Trino's unresolved `$manifests` null-summary incompatibility is unchanged, so
manifest metrics continue to use Iceberg Go, explicitly labeled in the report.

## Results

The [completed comparison](../../testdata/measurements/fileplane-layout-comparison-stdin.json)
passed on 2026-09-17 UTC. Source `fp_1789678817679396199` remained unchanged;
the independent baseline is `fl_1789681588488089585`. All 36,673 current raw
records and 231,172 array rows matched exactly, including multiplicity. All 48
queries (eight warm-up, forty measured) returned the independent expected answer.

| Metric | Accumulated | Fresh bulk |
| --- | ---: | ---: |
| Measured queries | 20 | 20 |
| Query latency p50 | 7,467 ms | 1,986 ms |
| Query latency p95 | 8,050 ms | 2,300 ms |
| Reported query CPU p50 | 1,947 ms | 488 ms |
| Reported processed rows p50 | 998,032 | 998,032 |
| Reported processed bytes p50 | 108,399,617 | 106,662,968 |
| Current data files | 458 | 72 |
| Current equality-delete files | 462 | 0 |
| Current data/delete file bytes | 7,108,088 | 3,248,997 |
| Current manifests / retained snapshots | 920 / 920 | 72 / 72 |
| Current manifest bytes | 3,595,820 | 285,131 |
| Current metadata JSON bytes | 884,515 | 60,497 |

The bulk layout's p95 was 3.5 times lower, and its paired-round mean latency was
lower in every one of the ten measured rounds, whether it ran first or second.
Both arms report the same processed row count and nearly the same processed
bytes; the full equality checks, rather than these counters alone, establish
identical logical inputs. Query counters are not compressed object-store traffic
or a direct measure of delete/manifest reads.

The Go container peaked at 194,277,376 bytes (185.28 MiB), below its unchanged
3-GiB cap. Engine lifetime peaks reached 1,348.28 / 1,277.96 / 1,268.95 MiB,
below the unchanged 1,536-MiB caps; worst headroom was 12.22%. All 138 cgroup
samples passed, without OOM/limit-hit events or process/cgroup changes. These
shared lifetime peaks cover the entire experiment, not isolated per-arm memory.

**Decision:** the accumulated layout has material avoidable cost at this local
operating point. Preserve the file-based writer candidate and prioritize bounded
online maintenance. This comparison does not establish which single layout
factor dominates, a production latency SLA, or a bound as data/history grows.
The bulk files are still small (about 45 kB average); they are not proposed as
production target file sizes. No compaction, retention or scheduling mechanism
has been implemented by this offline comparison. The metadata API incompatibility
also remains unresolved in both arms.

A launch failure was retained in
`testdata/measurements/fileplane-layout-comparison.json`: the isolated Docker
daemon could not bind the host report file. It stopped before opening the catalog
or creating data. The runner now validates the local report file and streams it
to the test container over stdin; it requires no host-workspace mount.

Root regression/static checks and nested-module unit/race/static checks pass.
The live comparison uses the normal, non-race-instrumented image. Source data,
old failure evidence and the new baseline are all retained; no data was deleted.

## Reproduce

Build the image before running. Supply a complete successful 226-request soak
report whose retained source tables still exist and match the final fixture.
The report is read-only input, SHA-256-bound into the new evidence.

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -disposable -mode fileplane-layout \
  -source-report testdata/measurements/fileplane-soak-15m.json \
  -output testdata/measurements/fileplane-layout-local.json
```

Use a new output path. Do not run competing ingestion, benchmark or
engine-restarting jobs alongside this comparison.

## Maintenance decision gates

The [implemented partitioned rewrite probe](DISTRIBUTED_FILEPLANE_MAINTENANCE.md)
now passes exact data/old-reader checks but fails bounded metadata preparation.
The worker reads a fixed three Parquet files; preparation grows to 397 opens with
128 unrelated partitions. The library-level preparation path must change before
the scheduler/production port, not just the physical data layout.

A materially faster identical-data baseline supports investing in bounded
maintenance; it does not mean the offline copier is a maintenance implementation.
The baseline deliberately uses new, unregistered tables and is never published
as an online replacement. Existing catalog fences are not weakened or bypassed
on the source.

The next online slice must:

1. Bound one rewrite's input bytes, output bytes, files, partitions, memory and
   metadata-planning work. Measure how planning changes as unrelated manifests
   grow. The pinned Go `ReplaceFiles` implementation validates against a scan of
   snapshot data/delete entries; do not call it bounded merely because the
   rewritten data batch is small.
2. Establish delete coverage. Removing a global equality-delete file while an
   affected live data file remains unrewritten can resurrect records. Qualify
   native partition-aware delete scope inside bounded logical tables, preserving
   tenant/ID replacement and array shrinking. Avoid one SQL table per tiny slice.
3. Commit maintenance through expected-base/epoch/operation fencing and publish
   a coherent raw/array pair. Test response loss, takeover and replacement/delete
   races; a conflict must not silently rebase a stale rewrite.
4. Preserve explicitly pinned reader snapshots and unresolved-operation receipts.
   Rewriting current files is separate from expiring old snapshots and deleting
   physical objects. Test old readers and recovery across retention boundaries
   before allowing reclamation; ambiguous objects remain protected.
5. Rerun growing-table load with automatic, budgeted scheduling. Show that read
   latency, metadata/files, memory and maintenance backlog reach an acceptable
   bound without starving ingestion or requiring manual triggers. Fail closed
   on missing coverage/resource evidence, but report stalled maintenance honestly.

If planning still scales with the whole table, revisiting the table-management
implementation is necessary before broad API/inference porting. Larger queues,
more models or a vector database do not fix that storage boundary.
