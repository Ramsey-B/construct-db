> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Partitioned maintenance: bounded data work, unbounded metadata preparation

Follow-up: the [native Trino compaction probe](DISTRIBUTED_NATIVE_MAINTENANCE.md)
finds a route past the manifest-entry scan using the existing engine with implicit
manifest merging disabled. It holds native metadata requests at 11 across
1/16/128 unrelated partitions and preserves exact old/new snapshots. Metadata
bytes still grow and fenced online integration remains unqualified. The failed
Go implementation measurements below remain valid and retained.

Decision: **do not port the current Go rewrite implementation into automatic
production maintenance unchanged**. Exact local compaction works; its metadata
preparation grows with unrelated table contents. Adding a scheduler or more
workers does not remove that work. Keep the generic JSON / Go / object-storage /
distributed-SQL direction, but change or improve the table-management primitive
before claiming scalable maintenance.

This follows the [identical-data comparison](DISTRIBUTED_FILEPLANE_LAYOUT.md),
which established substantial avoidable layout cost. No production APIs, schema
inference, LLM planner, catalog guard or existing datasets were changed here.

## What was implemented

`fileplane-maintenance` creates fresh disposable `fm_*` table pairs in the
existing Compose stack. Each table uses a single native identity partition spec
on `tenant`; the cases add 1, 16 and 128 unrelated partitions inside the same
logical table, not separate SQL tables or UNION branches.

Every target has the same two data files and one partition-scoped equality-delete
file. The fixtures cover full replacement, explicit deletion, array shrinking to
one and zero, duplicate array values, exact decimals and a colliding record ID
in unrelated tenants. The expected target remains three raw records and four
array elements. Full ordered raw/array comparisons run before compaction and
against both new and old pinned snapshots afterward. The old physical files are
not deleted or expired.

The current test uses maintained Iceberg Go v0.6.0 APIs:

- `Scan(WithRowFilter(...)).PlanFiles` selects the target partition.
- `ExecuteCompactionGroup` reads those actual files, applies equality deletes
  and writes consolidated output. It does not reconstruct output from the test
  oracle. The worker rejects reads outside the selected data/delete file set.
- `NewRewrite(...).Apply(...).Commit` stages the change, followed by the actual
  transaction/catalog commit. Equality-delete removal is explicitly supplied
  after checking the fixture's single-spec, whole-partition coverage.

The library's public compaction API leaves equality-delete cleanup to its caller;
the pinned rewrite builder ultimately calls `ReplaceFiles`. See the
[API documentation](https://pkg.go.dev/github.com/apache/iceberg-go@v0.6.0/table)
and [pinned rewrite builder](https://github.com/apache/iceberg-go/blob/v0.6.0/table/rewrite_files.go).

The fixture bounds selected data/delete files to eight and their compressed
bytes to 4 MiB, and rejects mixed/global or non-equality delete coverage. This is
not a general spec-evolution or partial-partition coverage algorithm. The worker
has a separate 32-open limit and checks output file count/size afterward; an
after-write output check is not a storage-write admission limit. Compressed input
bounds are not, by themselves, a generic decoded-memory bound.

An instrumented library FileIO records object opens, unique objects, Parquet
opens and the sum of opened object sizes. Repeated opens count repeatedly.
These are **not** downloaded bytes, total S3 requests, or catalog-wide IO counts;
the catalog can resolve a separate FileIO. Timing includes instrumentation and
is not a production latency claim. Candidate selection and rewrite preparation
are measured separately, and metadata/table loading remains outside these counters.

## Measured result

The [actual-executor report](../../testdata/measurements/fileplane-maintenance-executor.json)
passes the exactness/resource assertions, but explicitly reports
`bounded_prepare_gate_passed: false`, `online_maintenance_qualified: false` and
`scale_qualified: false`. That first report predates the stricter root-runner
gate: its `capabilities_passed` status means the probe's assertions passed,
**not** that bounded maintenance passed. The
[gate-enforced repeat](../../testdata/measurements/fileplane-maintenance-gate.json)
now reports root status `failed` and exits nonzero with the explicit reason
`bounded maintenance preparation gate failed; correctness assertions passed`.
The runner no longer allows this known scaling failure to produce a green report.

The [final live-file repeat](../../testdata/measurements/fileplane-maintenance-live-files.json)
also verifies Trino's actual live-file metadata: each table ends with exactly
`unrelated partitions + 1` data files and zero live delete files. This closes the
gap between a delete becoming inapplicable and actually leaving the live snapshot.
It reproduces 16/61/397 preparation opens and the failed scale gate, while all
exactness and resource assertions pass. Physical old files remain for pinned
snapshots; no reclamation was attempted. Its Go peak was 147,775,488 bytes.

Counts below were identical for raw and array tables:

| Unrelated partitions | Target data + delete files | Candidate metadata opens | Worker Parquet opens | Rewrite preparation opens | 32-open preparation budget |
| ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 2 + 1 | 4 | 3 | 16 | Fits |
| 16 | 2 + 1 | 4 | 3 | 61 | Rejected safely |
| 128 | 2 + 1 | 4 | 3 | 397 | Rejected safely |

The raw worker's selected data stayed at 5,102 bytes plus an 820-byte equality
delete file. Array data stayed at 6,165 bytes plus the same-size delete file.
Output was one file per target: about 2.5 kB raw and 3.1 kB arrays. Worker file
opens and opened-size totals stayed constant across unrelated growth.

In contrast, raw rewrite preparation's summed opened metadata sizes grew from
56,372 to 235,194 to 1,570,235 bytes; arrays grew from 60,345 to 254,560 to
1,704,362 bytes. Unique preparation objects grew from 5 to 20 to 132. No Parquet
files were opened by preparation itself. Candidate selection retained four opens,
but its opened metadata bytes also grew (raw 14,086 to 19,860), so even successful
manifest pruning does not establish constant-size manifest-list work.

The capped preparation attempts reject before a 33rd open; the library propagates
the error, no transaction commit is submitted, and the catalog pointer is verified
unchanged. An **uncapped reference probe**, only on these small disposable tables,
then demonstrates exact successful compaction and quantifies the defect. It is
not a fallback allowed for production maintenance. All old snapshots remain exact.

The Go job peaked at 163,106,816 bytes (155.55 MiB) under its unchanged 3-GiB cap.
The host engine memory/identity gate passed; no OOM/limit events or restarts were
needed. The initial lower-level [ReplaceFiles probe](../../testdata/measurements/fileplane-maintenance-scaling.json)
is also retained. It used staged oracle-generated candidate files and observed
20/65/401 opens across its rewrite observation interval; the actual-executor
report above is the stronger current result with separate preparation counters.

Root regression/static checks and nested-module race/static checks pass. Live
Compose probes use normal builds, not race instrumentation. No files/volumes or
retained measurements were deleted. The earlier manifest-metadata compatibility
issue has not been fixed by this work.

## Architectural consequence and required fix

The pinned [`ReplaceFiles` implementation](https://github.com/apache/iceberg-go/blob/v0.6.0/table/transaction.go)
walks the snapshot's file inventory to validate removals and additions. The
builder changes rewrite isolation semantics but does not remove that inventory
walk. The observed growth is therefore not fixed by merely switching to the
higher-level compaction API, larger queues, or another model.

The next implementation target is a **manifest-scoped rewrite preparation path
in a maintained Iceberg implementation**:

1. Bind each selected old data/delete file to the expected base snapshot, spec,
   partition and containing manifest. Validate those bindings at preparation and
   preserve expected-base/epoch checks at the real catalog commit boundary.
   Do not simply delete validation to obtain a better benchmark.
2. Read/rewrite affected manifests and carry unrelated manifests forward without
   scanning every unrelated entry. Preserve file sequence numbers, equality-delete
   applicability, schema/spec evolution and accurate snapshot summaries. Validate
   new-file identity without relying on an unbounded scan or a new global key index.
3. Measure manifest-list and table-metadata bytes as well as entry opens. Metadata
   consolidation/retention needs its own bounded policy; constant open counts
   alone are insufficient. Do not claim native partitions make each catalog
   commit independent or make an ever-growing tenant partition bounded.
4. Reuse this exact growth probe and add wrong-base/file/partition rejection,
   concurrent delete/rewrite races and response-loss/takeover recovery. Then
   integrate fenced maintenance intents and coherent raw/array publication.
5. Only after that gate passes, qualify automatic scheduling, backlog/admission
   limits and physical reclamation with pinned-reader and unresolved-receipt
   protection. The eventual scheduler must run autonomously; none is enabled yet.

Prefer an upstream-compatible library improvement or another maintained commit
implementation over inventing a table format or dropping exact query semantics.
The present evidence rejects this **implementation path unchanged**, not every
Iceberg deployment. If the maintained primitive cannot meet the bounds, revisit
the table-management boundary rather than broad-porting it and hoping scale helps.

The `fm_*` probe tables are deliberately unregistered with the ingest commit
guard and have one test writer. This does **not** qualify production maintenance
fencing, concurrent raw/array publication, retention, schema inference or LLM
accuracy. Tenant identity partitioning is a diagnostic fixture, not the chosen
layout for every tenant or arbitrary JSON workload.

## Reproduce

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -disposable -mode fileplane-maintenance \
  -output testdata/measurements/fileplane-maintenance-local.json
```

Use a fresh output path. No source report is required; each run creates new
fixtures and retains both old and newly compacted snapshots.
