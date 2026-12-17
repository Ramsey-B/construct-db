> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Array-subtree execution: preserve element boundaries, prune unrelated data

2026-09-27 UTC qualification. Implemented in the native adapter under
`tests/nativejson`, not a public API cutover. **No production, horizontal-capacity,
or new LLM-accuracy claim.** No new service, dependency, model call, or data deletion.

Follow-up: [field-local projection](NATIVE_FIELD_PROJECTION.md) removes the unrelated
decimal fallback for eligible new admissions. This report's cost measurements
remain the original integer-only fixture results; they have not been rerun or
reinterpreted as decimal-workload performance.

## Implemented

The `native_array_subtree` strategy reads the required array subtree from native
storage rather than parsing each complete raw document. It expands that subtree
once and applies every array predicate to the **same element**. Matching rows are
deduplicated by parent identity and required scalar operands before aggregates or
semi joins. Repeated apps therefore do not inflate counts/sums, and a name in one
element cannot combine with a version in another.

The common guarded aggregate compiler now handles a single collection or one
declared equality relationship, including compound keys and either output side.
An eligible query can filter one array on each side. Non-array operands still use
the existing narrow scalar projection contract. Sum returns an exact decimal string.
Full reference-plan validation still happens before selecting a physical strategy.

All live rows in both selected scopes retain same-statement projection/type checks,
including nonmatching records. A bad array container, incompatible element/leaf,
or unprofileable record cannot disappear into an accepted empty answer. Original raw
storage and retrieval are unchanged.

Array object-field equality/comparison is eligible, including nested object fields,
strings, booleans and integers. Null/missing predicates, raw-record output, primitive
array-root operands, unsupported native path spellings and unavailable projections
retain the reference path. Do not infer that these fallbacks are now optimized.

The approach uses concrete casts of native subpaths plus the existing JSON element
predicate functions. Current [Doris VARIANT documentation](https://doris.apache.org/docs/4.x/sql-manual/basic-element/sql-data-types/semi-structured/VARIANT/)
describes subpath access/casting, but the pinned **4.1.3** engine's observed behavior
is the qualification basis; no newer parsing functions or array-index conventions
were adopted. EXPLAIN verifies that eligible queries do not scan the raw column.

Code: shared aggregate compiler (retired source),
strategy selection (retired source),
array exactness controls (retired source),
shared physical-cost harness (retired source).

## Evidence and measured costs

The [initial run](../../tests/nativejson/testdata/measurements/native-array-subtree-v1-initial.json)
and [repeat](../../tests/nativejson/testdata/measurements/native-array-subtree-v1-repeat.json)
each passed all **48 measured queries**: four cases, two strategies, two population
sizes, three interleaved repetitions. Sizes are 2,048 / 8,192 records per collection,
with 4 KiB unrelated payloads, duplicate matching array elements, split-element traps
and duplicate relationship targets. Final raw fixture size: 68,735,573 bytes across
16,384 records. These are database oracles, not model-graded answers.

Repeat run at 8,192 records per collection:

| Case | Raw median | Subtree median | Raw uncompressed read | Subtree uncompressed read |
| --- | ---: | ---: | ---: | ---: |
| Single-collection count | 97.583 ms | 36.578 ms | 43.02 MB | 1.23 MB |
| Single-collection sum | 91.017 ms | 41.920 ms | 43.16 MB | 1.49 MB |
| Compound-join count | 148.882 ms | 75.118 ms | 39.36 MB | 2.55 MB |
| Reverse-join sum | 130.963 ms | 55.015 ms | 69.66 MB | 2.80 MB |

Approximately **93–97% less uncompressed data read** and **2.0–2.7x lower median
latency** in this fixture. Scanner CPU totals also fell: 65.728 to 22.140 ms,
62.104 to 26.836 ms, 59.203 to 13.263 ms, and 82.213 to 13.192 ms respectively.
Read/CPU totals sum the last repetition's scanner counters. Rounded engine read
units are not physical disk traffic. Query caches were disabled; page caches were
not flushed and compaction/storage layout varied. Three repetitions do not establish
a latency guarantee or statistical confidence interval.

Large fixtures use direct bounded loads to isolate execution cost, not authority
throughput. Mutation/edge controls use real `Authority.Write`. No new hosted calls
were needed to compare SQL physical strategies; prior model scores are unchanged.

The [final edge suite](../../tests/nativejson/testdata/measurements/native-array-subtree-v1-controls.json)
passes 22 exact executions across both compilers, eight expected coverage refusals,
and deletion recovery. Cases include null/missing distinctions on the fallback path,
duplicate parents, orphans, wrong-account compound matches, nested element fields,
arrays on both join sides, boolean values and the integer `9007199254740993`.

It also passes **30 reads during 20 replacements** of an array and its parent amount.
Only two count/sum pairs are legal. The test rejects mixed-revision answers such as
an old matching array combined with a new nonmatching record's amount. The repeat
cost run independently passed the same concurrency test before the last two edge
cases and primitive-array fallback were added. No failures were observed in these
three array runs; all artifacts are retained.

Final Compose qualification image build passed:
`sha256:c6693d11180c13230a43b150d84ec35bea4b4f00197de2a6d261b78de57cb087`.
The recorded database executions used host Go against the local containers.

[Combined regressions](../../tests/nativejson/testdata/measurements/native-array-subtree-v1-regressions.log)
pass authority recovery, existing native query checks, and both scripted paged-planner
suites. Final `go test -race .` and `go vet .` pass. The final controls-only run does
not repeat the large benchmark; its zero observation count is intentional.

## Important remaining limits

- **This does not yet accelerate arbitrary integration JSON.** The current admission
  projection excludes documents containing a fractional/out-of-int64 numeric value,
  even if unrelated to the query. For example, the existing Intune fixture's
  `battery: 0.95` makes it ineligible. Its query still runs through raw JSON. Historical
  collection-level raw-fallback flags can also keep the fast path disabled after a
  problematic record is removed. Per-field projection/type evidence and lifecycle
  recovery need their own migration and exactness tests; do not loosen the guard.
- Only one array per side is supported, with object-relative field predicates in
  the optimized path. Nested-array/multi-array correlations remain outside it.
  Large arrays themselves still cost proportional to the elements examined; this
  avoids unrelated document data, not array expansion or the need for indexes.
- Every query still checks compatibility across the entire selected live scope.
  This remains O(rows). A stale asynchronous catalog cannot safely replace that
  check. A production replacement needs engine-snapshot-consistent evidence that
  handles replacement, deletion, failure recovery and schema change atomically.
- Single BE, eight buckets, small synthetic data and low concurrency do not prove
  50 TB economics, many-user throughput, skew resistance, spill behavior or 1/2/4-worker
  scaling. Broader metadata discovery and correlated language errors also remain open.
- Test disk headroom is limited because the VM retains earlier project fixtures.
  This turn deleted no data or cache. Budget retained fixtures and build artifacts
  before larger tests; do not relax database disk-safety thresholds.

## Next work, ordered by relevance to the product

1. Make projection eligibility field-local so an unrelated decimal does not force
   an entire collection back to full raw scans. Version the write/type-evidence
   contract; prove exact integers, original raw fidelity, mixed arrays, replacements
   and old pending-intent behavior before migrating anything.
2. Design and test snapshot-consistent coverage evidence to avoid full-scope scans.
   Compare it with the current guarded compiler under concurrent writes/deletes
   and injected recovery failures. Do not accept cached metadata as a correctness
   certificate just to improve a benchmark.
3. Qualify sustained mixed loads and 1/2/4-worker execution using the same exact
   oracles, realistic schema diversity, large-array distributions and skewed joins.
   These gates, not additional prompt tuning, determine architectural viability.

Run against the existing local native/PostgreSQL Compose fixtures:

```sh
cd tests/nativejson
DORIS_ARRAY_COST=1 NATIVE_ARRAY_REPORT=/tmp/native-array-cost.json \
  go test -race . -run '^TestNativeArrayCost$' -count=1 -v
DORIS_ARRAY_COST=1 NATIVE_ARRAY_REPORT=/tmp/native-array-controls.json \
  go test -race . -run '^TestNativeArrayControls$|^TestArrayColumnSelection$' -count=1 -v
```

Choose fresh output filenames to preserve previous reports. The Compose qualification
service now exposes `DORIS_ARRAY_COST`; no model credentials are needed.
