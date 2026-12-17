> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Common-value, compaction and mixed-load qualification

The subsequent [append-overlay qualification](APPEND_OVERLAY_QUALIFICATION.md)
records the retirement of the original and integer-only failed fixture copies.
Their measurement reports remain; newer fresh/batch comparison fixtures remain.

**Follow-up:** [fresh publication qualification](FRESH_PUBLICATION_QUALIFICATION.md)
tests 7,680 different IDs, not the repeated 512-ID hot set below. Correctness
checks complete, but the fresh workload fails capacity even with three readers.
The warm-hot-set result below must not be used as evidence of sustained fresh-
update capacity. The follow-up also records shared-scan savings and rejected
`DELETE RETURNING` / equality-filter experiments.

This is a local architecture qualification, not a `/v1` migration or a 50-TB
approval. It uses the existing Go/DuckLake/PostgreSQL/MinIO stack, with no new
service, embedding, or paid model call. The executable is
`tests/architecture/scale_index_skew_test.go`.

## Workload and correctness

One million JSON parents and 100,000 compound-key relationship targets. A common
array value (`active`) matches 800,000 parents. Rare values, duplicate array
elements, empty/null arrays, and misleading values on different array elements
exercise the same logical query compiler. Initial independent Go answers are:

| Question shape | Exact count |
| --- | ---: |
| Rare value with same-element state | 100 |
| Common value with same-element state | 800,000 |
| Related targets through two keys | 80,000 |
| Common value scoped to one account | 200,000 |
| Independent array predicates | 100,000 |

The fixture has compact JSON payloads; it does not pretend to store 50 TB. The
initial anchor-sorted multi-file layout is explicitly built in bounded stripes,
with coverage false during construction. This fixture builder is not a fenced
online production rebuild.

The latest sweep uses 120 publications of 64 records (7,680 changes), revisiting
512 dispersed IDs with
full replacements, deletes, empty arrays and same-element traps. The oracle
precomputes every expected source revision before readers start. Each query pins
coverage/revision with its data and compares against that exact revision. An old
reader stays pinned across writes and compaction. Final validation compares the
complete changed raw/typed payloads and indexed element sets, including ordinal
and placement. Any wrong answer fails the test even if later queries are correct.

## Candidate implementation

`elementIndex.PhysicalIdentity` is opt-in. Covered indexes can count distinct
positive integer placement keys and use those keys for independent-array semi-
joins instead of variable-length caller IDs. Rebuild ordering uses anchor, then
placement, keeping frequently repeated values locally ordered for deletion.
Logical IDs, result semantics and compound relationship keys do not change.

Coverage fingerprints include this choice. Rebuilds check unique non-null IDs and
unique positive placements; null, zero or duplicate placement is refused. Located
publication verifies replacement placements and removes the old version before
coverage advances. The legacy unverified maintenance path refuses this candidate.
Same-snapshot ABBA comparisons run integer and string identity SQL on one validated
generation. The candidate remains qualification-only; the results below do not
approve a production cutover.

## Compaction and load limits

- Four bounded native merge attempts separate the first two phases; additional
  checks run automatically after each ten publications in the final two phases while
  independent readers continue. There is one publication/maintenance owner.
- Each attempt preflights at most 513 eligible metadata rows and refuses more than
  512 input files or 32 MiB compressed input. Eligible files are below 1,000,000
  bytes; target output size is 4 MB with 2,048-row groups. One native output group
  per attempt is not assumed to bound input work. No snapshot or object is expired.
- Merge timings, eligibility, processed files, and before/after rare/common query
  and deletion file-read profiles are recorded. Fewer total files alone is not
  evidence of faster selective queries or preserved clustering.
- Two independent reader engines initially, then a third in the final comparison;
  eight waiting query slots. Fixed arrivals at 10, 10, 25 and 25 QPS for 30 seconds
  each, with one scheduled 64-record publication per second. The third reader is
  added without increasing the container CPU/memory limits. All phases share
  evolving data and are not randomized causal A/B
  compaction trials. Maintenance delays subsequent writes and is not timed away.
- Two-second query deadlines include queuing. Per-phase acceptance requires zero
  rejections/errors/late writes, query p95 at most one second, and scheduling
  lateness at most 100 ms. Late write means completion over one second after its
  scheduled arrival. All scheduled writes are drained and elapsed time is reported.
- Current candidate warms each query on each reader before load; initial profiles
  remain separate. These are short warm-load sweeps, not a cold-storage or long
  production soak. The original control did not warm reader engines, so its load
  timings cannot isolate the integer-key change.
- Fixed 4-CPU/2-GiB probe container, 256-MB managed memory and two threads per
  engine; the existing dedicated VM and external PG/MinIO services are unchanged.
  Upload buffers/open files use the previously qualified bounded settings. These
  limits are not a bound on total deployment memory or object-store traffic.

The completion marker records `capacity_gate_passed`; a failing capacity gate
also fails the native test. Completed diagnostics are not called passed capacity.

## Preserved control failure

`testdata/measurements/scale-index-skew-initial.json` failed. Its first 10-QPS phase
offered 300 queries: 265 completed exactly, 25 were rejected and 10 timed out.
Query p95 was 1.744 seconds, with 19 late publications and write p95 8.297 seconds.
The common-value initial query read 19 files. One small parent deletion read 12
files despite the exact-old-value route: common values expose the limitation of
the prior rare-value test.

Four merge attempts processed 14/5/5/6 files into one file apiece, but common-query
reads remained 27 and the rare query remained 9 after churn. The independent-array
query dropped from 38 to 31 files. Therefore simply merging more files did not
repair the dominant common-value work.

The run subsequently stopped on an object-store HTTP connection error during
publication. MinIO and PostgreSQL were still healthy and had not restarted, with
2.9 GiB disk free when checked. That connection error is unresolved, not evidence
of a successful retry, data corruption, or a proven server crash. This run never
completed its final integrity/remaining load gates.

## Integer-key comparison and remaining transport failure

`scale-index-skew-integer.json` also failed, but supplied a useful controlled SQL
comparison. On the same validated generation, warm common-parent counts took
53.8/55.2 ms with integer identity versus 66.8 ms in the warm reverse string pass;
independent-array predicates took 40.3/41.5 ms versus 51.9 ms. The first string pass
was colder and is not used to claim a multiplier. File reads were unchanged:
integer keys reduce hashing/join work, not the number of matching parents scanned.

Ordering a frequent value's entries by placement reduced the `s42` deletion from
12 to 2 files, including after the four merges. It still has two different indexed
values, so one file is not a universal minimum. The first warmed 10-QPS phase
completed all 300 answers exactly with zero query errors/rejections and query p95
154.4 ms, but 15 writes missed their one-second deadline (write p95 5.842 seconds).
The combined read/write capacity gate correctly remained failed.

The same HTTP connection failure recurred after compaction. MinIO showed zero
restarts and was not OOM-killed. The next candidate enables
`httpfs_connection_caching=true` only for this qualification mode and records
socket counts and the ephemeral port range at phase boundaries, every ten writes,
and on write failure. It does not raise retries, deadlines, memory or CPU, and
does not blindly replay a write with an unknown outcome.

The upstream [HTTPFS connection-caching issue](https://github.com/duckdb/duckdb-httpfs/issues/316)
reports similar connection errors and motivates this diagnostic; it does not
establish that our pinned bundle has the same cause. Socket exhaustion remains a
hypothesis until measured. Connection reuse also changes connection-establishment
cost, so a successful run alone would not prove that compaction caused the fault.

## Completed connection-reuse run

`scale-index-skew-connection-reuse.json` finished all three phases, 5,760 changes,
old-snapshot checks, and full changed-record integrity checks. It **failed the
overall capacity gate**, not correctness: startup writes and the higher offered
query rate still exceeded the defined budgets.

| Phase | Offered QPS / readers | Exact / offered | Rejected | Query p95 | Late writes / 30 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Initial | 10 / 2 | 300 / 300 | 0 | 112 ms | 11 | 2,907 ms |
| After four bounded merges | 10 / 2 | 300 / 300 | 0 | 112 ms | 0 | 315 ms |
| Automatic maintenance | 25 / 2 | 704 / 750 | 46 | 451 ms | 0 | 419 ms |

No query errors or wrong completed answers were observed. The final check covered
all 512 changed IDs and 640 live array elements; the old pinned snapshot stayed
exact. Peak probe memory was 920,215,552 bytes. Socket samples stayed at 14 TCP
connections in use and 0–1 TIME_WAIT connections; the previously recurring
connection failure did not recur. This supports connection reuse for this pinned
qualification profile, but does not establish the exact cause of the earlier
failures or prove arbitrary-duration transport reliability.

Three automatic merge checks during the final load phase processed eight files
each, taking roughly 21–52 ms. Publication stayed within its deadline in that
phase. This is evidence for bounded maintenance scheduling, not evidence that
merging alone accelerates frequent-value queries. The next comparison adds a
third reader under the same overall limits and traces the first eight publication
stages to identify initial write backlog. No read deadline or write SLA is relaxed.

The retained lake/locator pair is `index_skew_1789498982656587933` /
`locator_skew_1789498992850296170`; earlier failed skew fixtures also remain.

## Final reader-capacity comparison

`scale-index-skew-reader-capacity.json` completed in 223.2 seconds, image
`sha256:4143423049fa26706199536bfb2008f7323c915bbbd2a310c80a0b1093f202c3`.
It retained the **failed overall capacity status** rather than hiding the initial
write backlog or the two-reader overload:

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Late writes / 30 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Initial scattered updates | 10 / 2 | 300 / 300 | 0 | 106 ms | 10 | 2,591 ms |
| Revisited records after initial merges | 10 / 2 | 300 / 300 | 0 | 107 ms | 0 | 307 ms |
| Automatic maintenance | 25 / 2 | 709 / 750 | 41 | 446 ms | 0 | 431 ms |
| Automatic maintenance, extra reader | 25 / 3 | 750 / 750 | 0 | 261 ms | 0 | 509 ms |

All 2,059 completed load queries were exact, with no query errors. All 7,680
changes completed. The old snapshot and final 512 changed-record payloads / 640
indexed elements matched. Peak probe memory was 1,006,694,400 bytes under the
unchanged 2-GiB cap; CPU remained capped at four cores. The last phase therefore
passes its **short warm 25-QPS/64-offered-changes-per-second profile**, with no
rejected queries or late publications and automatic maintenance enabled.

That is not a claim that an extra reader always gives this improvement: the
phases are sequential, the same 512 IDs are revisited, and maintenance/data/cache
state evolves. Replacements move those records into newer, more concentrated
files. This is materially easier than continuously visiting fresh scattered IDs
throughout a huge dataset. No CPU/memory limit, queue capacity, query timeout, or
write deadline was raised for the third reader.

First-publication tracing locates the remaining gate: each of the first eight
64-record batches required 1.166–1.374 seconds of service, producing cumulative
scheduled latency up to 3.090 seconds. For batch 7, raw identity verification took
88 ms, typed verification 90 ms, old-value routing 225 ms, index deletion 286 ms,
and insertion 22 ms. Source mutations, commit and locator publication account for
the remaining elapsed work and are not individually timed in this report. Faster
query hashing or a larger reader pool cannot remove that write amplification.

Next architecture work should bound source/index file work for **fresh dispersed
updates**, including the source-write/commit/locator stages, and test against
growing file/metadata counts. Do not substitute more hot-set repetitions, broad
compaction, or increased deadlines for that gate. Large common-value aggregations
still scan matching entries; integer keys are a constant-factor improvement, not
an exact pre-aggregation strategy or 50-TB proof. Long-duration/cold/multi-tenant
and model-driven accuracy qualification also remain open.

The final retained pair is `index_skew_1789499340354374509` /
`locator_skew_1789499350260563509`. Repository tests, static checks, and targeted
race-enabled oracle/identity tests passed. After the measured run, point-read
integrity validation was additionally hardened to count duplicate source rows;
its window-count SQL was checked in the local native in-memory engine. That
additional assertion is not retroactively claimed as part of the recorded image.

## Reproduction and retained data

Build the pinned probe with `tests/architecture/compose.yaml`, then:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-index-skew -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/scale-index-skew-new.json
```

Reports must use fresh filenames. No credentials are loaded from `.env` by this
mode. The obsolete rejected-range fixture
`located_mixed_1789495432233877101` / `locator_mixed_1789495458306320938` and its exact
object prefix were removed for disk headroom (about 2 GiB objects plus locator
metadata). Reports and the latest default-layout fixture remain. Removed data can
be regenerated, not undeleted.
