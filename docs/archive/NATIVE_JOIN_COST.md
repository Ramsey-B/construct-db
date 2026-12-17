> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Narrow columnar joins: measured execution improvement

Follow-up: [array-subtree execution](NATIVE_ARRAY_COST.md) now qualifies an optimized
subset of array count/sum/join queries. Array-baseline statements below describe this
historical checkpoint. Null/missing predicates and raw-record output still fall back.

2026-09-26 local work (final measurement timestamps cross into 2026-09-27 UTC).
Native qualification adapter only. **Not production, horizontal capacity, or new
LLM accuracy qualification.** No new service, dependency, or model call.

## Change

The reference compiler parses raw JSON and carries whole documents through
filtering, distinct operations and joins. Even count/sum queries therefore pay
for unrelated payload fields. The new `native_columnar_semijoin` strategy reads
only required native scalar subcolumns and type evidence, and uses a semi join
instead of generating all matching pairs and deduplicating them afterward.
Each output parent contributes once, including when multiple target records match.

Eligibility is deliberately narrow: one declared equality relationship (including
compound keys), maintained type evidence on both sides, ready projections, scalar
string/integer keys and predicates, and count or integer sum output. Sum arithmetic
uses DECIMAL(38,0) and returns the exact decimal string. Both output directions
work. Full reference-plan validation runs before physical strategy selection.

Arrays, null/missing predicates, boolean operands, unsupported key spellings,
unready historical projections and raw-record output retain the existing reference
strategy. No language feature was removed. Unknown model intent is not repaired or
weakened to obtain a faster query.

Every eligible query still checks **all live rows in both selected collections**
for projection/type compatibility in the same statement. A nonmatching bad row
blocks even an otherwise-empty result. CAST is not type discovery or proof.
The design uses documented concrete casts of native subpaths, not direct VARIANT
join keys; see [Doris VARIANT operations](https://doris.apache.org/docs/4.x/sql-manual/basic-element/sql-data-types/semi-structured/VARIANT/).
Actual pruning is verified against the pinned 4.1.3 engine with EXPLAIN, not
inferred from current documentation alone.

Implementation: columnar join compiler (retired source),
validated strategy selection (retired source),
cost and exactness suite (retired source).
The shared scalar comparison builder keeps operator/literal validation identical
between reference and optimized joins. Public application endpoints are unchanged.

## Experiment

[Complete final artifact](../../tests/nativejson/testdata/measurements/native-join-cost-v1-qualified.json)
and [completion log](../../tests/nativejson/testdata/measurements/native-join-cost-v1-qualified.log).
Two sizes: 2,048 and 8,192 records **per collection** (4,096 / 16,384 total).
The final fixture has 68,735,573 raw bytes. Each record contains a 4 KiB unrelated
synthetic payload. Two-column keys, duplicate targets and duplicate array elements
exercise parent-distinct semantics. Array traps split name/version across elements.

The same table serves reference and optimized queries. Three interleaved executions
per strategy/case/size; query caches disabled, page cache not flushed. Final repetition
profiled. Seven strategy/case combinations per size give 42 exact measured results.
EXPLAIN asserts no raw scan slot for every optimized query. No statistical confidence
interval, cold-storage claim or production latency target follows from three trials.

At 8,192 records per collection:

| Case | Strategy | Median wall time | Profiled scanner CPU | Profiled uncompressed read |
| --- | --- | ---: | ---: | ---: |
| Left parent count | Raw reference | 147.409 ms | 133.970 ms | 83.73 MB |
| Left parent count | Columnar semi join | 52.163 ms | 38.871 ms | 2.26 MB |
| Left parent sum | Raw reference | 133.781 ms | 98.699 ms | 72.76 MB |
| Left parent sum | Columnar semi join | 59.493 ms | 15.817 ms | 2.42 MB |
| Right parent sum | Raw reference | 130.455 ms | 77.726 ms | 69.98 MB |
| Right parent sum | Columnar semi join | 37.169 ms | 14.016 ms | 2.42 MB |
| Same-element array join/count | Raw reference only | 135.820 ms | 93.609 ms | 70.04 MB |

Scanner CPU/read totals sum the captured scanner instances; displayed read sizes
are rounded engine units, not physical disk traffic. Page-cache and compaction state
vary within the run. This fixture shows approximately 96–97% less uncompressed
read volume and 2.2–3.5x lower median latency for eligible joins, **not** an arbitrary
workload speedup. The unchanged array path is retained as a measured remaining cost.

Bulk fixture creation uses direct bounded Stream Load. It is an execution experiment,
not admission throughput or sustained mixed-load qualification. Mutating correctness
controls do use durable `Authority.Write` and native revision sequencing.

## Accuracy checks and failures retained

The final suite additionally checks six coverage refusals: integer/object/duplicate
target keys on nonmatching rows, each through both compilers. Tombstone removal
restores exact empty results. Null/missing keys must not become the literal string
`null`; a wrong-account target must not match; the sum `9007199254740993` must remain
exact. A plan captured before a sum operand changes to a string refuses afterward
under both strategies. These are deterministic database checks, not model grading.

The [combined regression run](../../tests/nativejson/testdata/measurements/native-join-cost-v1-regressions.log)
passes authority recovery/concurrency, native query checks, and both existing
scripted paged-planner question suites. Unit race tests and `go vet .` pass.
The first attempt's unit fixture used the forbidden namespace `test`; corrected
to `nativejson_test` without changing the namespace validation rule. Its cost
subtest had passed, but the overall run failed and is retained in
`native-join-cost-v1-initial.log`. Early console logs can be truncated; use the
complete on-disk final JSON for physical comparisons, not those partial reports.

A later unchanged measurement attempt hit the shared VM's disk safety limit, and
a retry failed table creation before enough headroom had been reclaimed. Both
are documented in [disk diagnosis](../../tests/nativejson/testdata/measurements/native-join-cost-v1-disk-diagnosis.md).
The misleadingly named `native-join-cost-v1-final.json` is that **failed partial**
run; `native-join-cost-v1-qualified.json` is the successful complete run. About
3.9 GB of inspected, rebuildable Go/BuildKit cache was removed with exact-ID filters.
No database/bucket volumes or measurement files were deleted, and no disk-safety
threshold was relaxed. This is also evidence that fixture retention needs a budget.

Final Compose image:
`sha256:f9fae94e1493572e7e34f620eb9eff354d9a67f8d14200f731cb5616f66ff423`.
The final cost run used the same source through host Go; container image build
passed. All hosted model scores remain historical; this turn made zero model calls.

## What remains architectural work

1. Arrays still parse whole raw documents. Qualify a narrow array-subtree strategy
   with same-element, mixed-type, null/missing, duplicate and mutation oracles before
   promoting it. Do not flatten arrays into independent value lists.
2. Every accepted query still pays a full selected-scope coverage scan. Column
   pruning reduces bytes but not that O(rows) work. Eliminating it requires a
   transactionally sound compatibility summary/index tied to current native state;
   an asynchronously maintained catalog alone cannot replace the guard.
3. Measure sustained concurrent ingest/queries, control-plane writes, compaction,
   joins with skew/high fanout, memory/spill and failure recovery on 1/2/4 workers.
   This one-BE, eight-bucket test establishes neither throughput scaling nor 50 TB
   economics. Retain an exact answer oracle at each stage.
4. Semantic catalog search, omitted-condition accuracy, current statistics and
   migration remain open as documented in [paged catalog](NATIVE_PAGED_CATALOG.md).
   Faster SQL does not make an incorrectly interpreted question correct.

Run against the existing local native/PostgreSQL fixtures with adequate disk space:

```sh
cd tests/nativejson
go test -race . -count=1
go vet .
DORIS_JOIN_COST=1 NATIVE_JOIN_REPORT=/tmp/native-join-cost.json \
  go test -race . -run '^TestNativeJoinCost$|^TestColumnarJoinSelection$' -count=1 -v
```

`compose.pipeline.yaml` also exposes `DORIS_JOIN_COST` and the local FE metrics URL.
The optional report file is generated by the test to avoid console truncation.
Use a fresh report filename to preserve prior runs. No external model credentials
are required; build/run Compose with `--env-file /dev/null` for this suite.
