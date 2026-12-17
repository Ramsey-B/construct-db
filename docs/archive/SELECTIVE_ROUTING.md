> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Snapshot routing cost under equal write load

This follows [batched maintenance](SELECTIVE_MIXED_LOAD.md). The change is in the
architecture qualification harness, not the production `/v1` path. No service,
dependency, external model call or coverage cache was added.

## Change

The existing eligible index route executes separate statements to read source epoch
and index coverage. `readCoverage` combines these into one statement, with two
aggregate subqueries inside the caller's transaction. Both must contain exactly
one matching authority row; matching revisions, definition fingerprint and a true
completeness marker are still required. Missing/duplicate source epochs are errors.
Missing, duplicate, stale, incomplete, null-completeness or wrong-definition index
coverage selects the typed fallback. `max()` in the aggregate is not permission
to choose one row from ambiguous metadata.

The route exposes the revision it actually read so the harness can choose the
independent expected answer without an additional oracle-only epoch query. **That
extra query is removed from BOTH comparison paths.** Comparisons with the older
mixed report therefore include a harness-overhead change and must not attribute
all differences to combined routing.

The logical query compiler and index execution SQL are unchanged. Unsupported
shapes still bypass index metadata. Coverage is never reused between transactions;
the selected route and executed query remain in one snapshot. The two-statement
route remains the default: measurements below did not establish a convincing
benefit from consolidation. The candidate remains an explicit test option, not
a separate production API.

## Controlled test

The new `scale-selective-routing` profile uses the existing one-million-source,
100,000-target fixture, two readers, eight queue slots, 50 fixed scheduled read
arrivals/second and 64-record batched publications targeted once/second. It runs
four 30-second phases: legacy, combined, combined, legacy (ABBA). Each phase resets
the hot set and rebuilds its active index. Source-file/catalog history and caches
remain; ABBA reduces fixed-order bias but is not randomized cold-cache testing.

Every phase must commit all 30 publications WITHIN its read-offer interval. Missing
that target fails the comparison, even if queries stay correct: the reader cannot
appear faster by starving writes. Read rejections remain separately reported and
do not turn a correctness pass into a throughput pass.

Per-query timers separate queueing, transaction begin/end, logical compilation,
metadata lookup and answer execution. Metadata includes native planning and I/O,
not just PostgreSQL server time. Stage p95 values must not be summed to estimate
end-to-end p95. Every answer is checked against a precomputed independent Go oracle
for the revision actually observed. A read snapshot may legitimately see an older
publication; it must never see an internally mixed publication.

Both paths also run nine coverage-equivalence cases in private rolled-back
transactions: valid, missing coverage, stale coverage, wrong definition, incomplete,
null complete, duplicate coverage, missing epoch and duplicate epoch. Existing
pinned-snapshot, replacement/delete, tenant, array and compound-join regressions
remain in the enclosing test.

### Integrity-check correction

Review found the previous bounded mixed profile called its raw/typed integrity
checker before each load phase, not after the writes as the earlier prose claimed.
Those reports establish pre-load integrity and revision-specific count correctness,
not a post-write document comparison. This profile retains the pre-load check and
also compares complete changed raw/typed documents after EVERY phase, with the
writer stopped. Duplicate-parent rejection is exercised at both points. Prior
reports are preserved; their evidence is not retroactively expanded.

## Initial routing results

[Initial ABBA report](../../testdata/measurements/scale-selective-routing-initial.json)
passed in 209.9 seconds with peak probe memory 1,377,026,048 bytes. Its image was
`sha256:3cb7ad7d1ea62cabfa9138ed7c9d770ff98bb5dae2148204f54220e4a73d2afb`;
namespace `selective_1789094693358734656` is retained.

| Phase | Reads completed / offered | Rejected | End-to-end p95 | Mean metadata | Mean execution | Writes committed within offer |
| --- | --- | --- | --- | --- | --- | --- |
| Legacy 1 | 1,500 / 1,500 | 0 | 68.5 ms | 13.93 ms | 20.52 ms | 30 × 64 |
| Combined 1 | 1,500 / 1,500 | 0 | 71.7 ms | 14.14 ms | 21.82 ms | 30 × 64 |
| Combined 2 | 1,500 / 1,500 | 0 | 75.0 ms | 14.51 ms | 22.39 ms | 30 × 64 |
| Legacy 2 | 1,500 / 1,500 | 0 | 158.4 ms | 15.43 ms | 23.29 ms | 30 × 64 |

All 6,000 reads were exact, and all 7,680 scheduled record changes committed
within the corresponding four 30-second intervals. This establishes the specified
short, warm mixed load, not sustained production capacity. Compilation averaged
roughly 25 microseconds; metadata and execution consumed orders of magnitude more.
The last phase had greater queueing, and retained history/cache/order effects mean
the p95 difference alone cannot establish a consolidation benefit. The mean
metadata times overlap closely. **The combined candidate is not selected by
default.** No extra service or new metadata cache is justified by this experiment.

The former mixed harness reread the epoch solely to select an oracle. Reusing the
route's already validated revision removes that unnecessary statement while
preserving snapshot checking. Both routes now meet the 50-QPS/64-change-per-second
target here, so prior rejections must not be attributed entirely to production
query/update contention. The older reports remain accurate for the instrumented
workload they ran; this comparison has lower verification overhead.

## Parent-filtered delta follow-up

The next candidate moves tenant/parent-ID filtering into the parent relation
BEFORE lateral array expansion during maintenance. Rebuilds keep their full-source
shape. The profile compares old and candidate extraction in ABBA order and checks
every returned element, including parent identity, ordinal, root keys, child
values and hash bucket, against an independent Go map. Operator cardinalities
and elapsed times are retained so reduced array work is demonstrated rather than
inferred from SQL appearance. The same mixed-load test then exercises the candidate
writer, including post-write raw/typed checks and snapshot-bound queries.

The [first parent-filter run](../../testdata/measurements/scale-selective-parent-filter.json)
FAILED its post-write integrity check after the first phase. That phase completed
1,500 exact reads and all 30 publications; subsequent phases did not run. The
engine could not allocate 32 MiB with 212.2 MiB of its 244.1-MiB (256 decimal MB)
budget already used. The failure was outside the timed workload, but still fails
the whole correctness qualification. The integrity query now materializes the
ID-filtered, at-most-257-record relation before constructing typed JSON, instead
of merely limiting the final response. No memory limit was raised.

Before that failure, all four extraction comparisons returned the same 55 exact
element rows for 64 requested parents. The legacy form read 50 parent files;
the candidate read 32, with measured extraction times 180.7/106.3 ms versus
69.4/69.3 ms. Both plans reported 55 rows at the `unnest` operator: **this does not
support a claim that the old path unnested all 833,335 elements.** Its extra work
was upstream parent processing, including a scan without the pushed tenant/ID
predicates. The candidate still processed substantial parent data and is not an
indexed parent lookup or a bound independent of total dataset size.

The [materialization-only retry](../../testdata/measurements/scale-selective-parent-filter-bounded.json)
also FAILED after its first mixed phase. Stage-specific diagnostics localized the
memory error to fetching wide `join_events` records in the integrity checker;
materializing a 256-ID `IN` query did not fix it. The current checker retrieves
the entire hot set in groups of four explicit ID equalities, materializes at most
five records per group before JSON construction, and rejects duplicates/overflow.
These are verification queries outside the timed workload, not a claimed scalable
production point-read implementation. The completed fixture loader's final
20,000-document temporary `ingest` table is also dropped before mixed testing;
it is no longer needed after schema inference and fixture publication. Data in
the lake is retained. Limits remain unchanged, and both failed reports are kept.

## Final candidate qualification

[Final report](../../testdata/measurements/scale-selective-routing-qualified.json) passed
its correctness/equal-write-target gate in 240.8 seconds. Peak probe memory was
1,416,093,696 bytes. Image:
`sha256:23c8428bea1ec57aa4bcdb10ce0de6d0634b4f2a37235ab1d13e9b8fe5769d23`.
Retained namespace: `selective_1789095524912397614`.

| Phase | Completed / offered reads | Rejected | Read p95 | Write p95 per 64-record publication | Publications within offer |
| --- | --- | --- | --- | --- | --- |
| Legacy 1 | 1,500 / 1,500 | 0 | 60.9 ms | 377.0 ms | 30 |
| Combined 1 | 1,500 / 1,500 | 0 | 61.0 ms | 389.9 ms | 30 |
| Combined 2 | 1,500 / 1,500 | 0 | 60.5 ms | 369.1 ms | 30 |
| Legacy 2 | 1,497 / 1,500 | 3 | 93.4 ms | 430.6 ms | 30 |

All **5,997 completed reads were exact**; all **7,680 scheduled record changes**
committed within their respective 30-second intervals. The last phase had one
generator-lateness rejection and two queue-saturation rejections. This is NOT a
strict zero-rejection throughput pass across all phases, despite the report's
passing correctness status. The results still do not justify switching to the
combined metadata candidate. No new service or cross-snapshot metadata cache was
introduced.

The final extraction comparison returned 55 identical element rows on every pass.
Legacy times were 166.4 and 84.9 ms; parent-filtered times were 64.2 and 62.9 ms.
File reads remained **50 versus 32**. These are single profiled observations with
warm/cache/order effects, not a universal speedup ratio. The candidate parent
filter is retained for delta maintenance; the full-source rebuild plan is unchanged.

All nine coverage-equivalence cases, the four element-set comparisons, full
raw/typed checks before AND after each mixed phase, duplicate-parent rejection,
batch rollback, and existing tenant/array/compound-join/pinned-snapshot/stale-coverage
regressions passed. The enclosing test also completed 80 concurrent index/typed
comparisons during ten further mutations. The checker fix and staging cleanup
landed together; this run does not isolate which change relieved the memory error.
It does not validate the previously failing broad wide-record checker.

`go test ./...`, targeted race-enabled tests and `go vet` passed. The native
workload is opt-in and is separately evidenced by the Docker report. All failed
and successful reports/data namespaces remain; the watchdog removed only its own
disposable container.

## Next architectural gate

The [record-locator implementation and qualification](RECORD_LOCATOR.md) now
tests a stored placement key with a versioned PostgreSQL lookup. Virtual DuckLake
row-ID pruning failed; the stored-key candidate reads one source file for 64
nearby IDs. A [separate integrated publication path](LOCATED_INDEX_PUBLICATION.md)
now connects location to raw/typed/element-index maintenance and durable locator
reconciliation. It does not change the historical routing results here; metadata
footprint, dispersed-read costs and old index-entry routing remain scale gates.
The final locator run also verifies indexed PostgreSQL resolution, full returned
payloads, publication-gap refusal and a real bounded compaction. Its retained
failures include virtual-row-ID non-pruning, unbounded-compaction OOM and a full
local test disk; none changes the older mixed-load results reported here.

Targeted parent lookup remains the material scale constraint: retrieving elements
for 64 IDs still reads 32 source files. Repeating that pattern over 50 TB is not
an acceptable update strategy. The next implementation should reuse the existing
catalog/publication machinery to locate changed parents in bounded files or
segments, with snapshot/version binding and replacement/delete invalidation. It
must measure dispersed as well as hot-set IDs, growth beyond cache, and lookup
maintenance/storage cost. Hash partitioning alone is not enough if one random
batch touches many partitions. Preserve fallback/refusal for incomplete lookup
coverage, and keep LLM-visible logical field and relationship semantics unchanged.

## Reproduce

With the existing qualification Compose dependencies running:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-selective-routing -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-selective-routing-new.json
```

The four-CPU/2-GiB probe and 256-MB per-engine managed-memory limits are unchanged.
PostgreSQL and MinIO are outside the probe memory limit. All fixture namespaces and
reports are retained; only the watchdog's labeled probe container is removed.

## Limits

This tests one index and a 256-record hot set, not broad dispersed mutations or
many tenants/indexes. Thirty-second phases are not a durability soak. Neither
coverage consolidation nor bounded metadata changes how much a broad data query
must scan. Higher concurrency, data exceeding VM cache, distributed execution,
retention, schema drift, arbitrary LLM questions and production integration remain
separate qualification gates. No 50-TB or general model-accuracy claim follows.
