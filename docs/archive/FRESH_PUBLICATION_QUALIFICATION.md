> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Fresh scattered publication: qualification and next gate

**Follow-up:** [batch-size qualification and overlay prototype](BATCH_AND_DELTA_QUALIFICATION.md)
completed the 64 / 256 / 1,024-record service curve. Batching reduces work per
record but all 42 original batches miss the visibility budget. The next design
test has therefore moved to bounded base-plus-delta publication; its current-
record semantic kernel is implemented locally, not yet scale-qualified.

This is architecture qualification, not a production `/v1` migration, an LLM
evaluation, or evidence of 50-TB capacity. No additional service or model call is
introduced. The existing Go, DuckLake, PostgreSQL and local object-store stack is
tested under the same four-CPU/two-GiB probe limit.

## Why this test is harder

The earlier skew test revisited 512 IDs. Once replaced, those records occupied
small recent files, so later updates were substantially cheaper. The new
`scale-index-fresh` mode uses 120 batches of 64 distinct IDs: **7,680 different
records**, each touched once. A tested permutation puts every batch across at
least 49 of the original 50 source files. The data still contains one million
parents, 100,000 compound-key targets, common/rare values, duplicate elements,
empty/null arrays and same-element traps.

The workload retains fixed one-second write arrivals, 30-second query phases,
the one-second publication budget, bounded query queues and the existing query
deadlines. Slow writes are drained and counted late; the arrival clock is not
reset to conceal backlog. The query oracle is precomputed for every revision.
An old snapshot remains pinned across updates and compaction.

Final integrity checking is batched in groups of 128 IDs for efficiency. This
does not sample: every changed raw record, typed record, locator entry and indexed
element is checked, including duplicates, ordinals, deletes and full payloads.
The test measures compiled query execution, not natural-language interpretation.

## Retained implementation

`verifyTypedRoute` reads old typed identities and old array anchors together.
It verifies the exact caller-ID/placement mapping, rejects missing or duplicate
rows, and preserves parents with empty/null arrays. Raw identity verification
remains separate. The resulting proof is bound to the transaction, tenant,
source definition, source revision and exact old parent mapping. Only old values
can narrow index deletion; replacement contents cannot supply that proof.

Distinct anchor values are retained only within 1,024 values / 256 KiB. On budget
exhaustion, all buckets continue to be collected and the value predicate is
discarded completely, never truncated. Stale coverage cannot become a complete
route. Source and index changes, coverage and the pending locator journal still
commit together; locator publication/recovery semantics are unchanged.

The candidate is opt-in in the qualification publisher. It is not wired into
the production publisher or unverified legacy maintenance path. Reading arrays
as JSON here is tested with compact fixture documents; arbitrarily large arrays
and heterogeneous typed-anchor conversions need separate memory/shape gates.

Publication tracing now also measures raw/typed deletes, source inserts, lake
commit, locator lookup and locator publication/journal clearing.

## Experiments, including rejected approaches

`scale-index-fresh-returning.json` preserves the first failed experiment. Local
DuckDB tables support `DELETE ... RETURNING`, but the pinned DuckLake backend
rejects it. No returning-based lake publication path remains. Its aborted fixture
`index_skew_1789500839177319986` / `locator_skew_1789500849775842108` was removed:
55 MiB of local objects plus its metadata, all regenerable. The report remains.

`scale-index-fresh-equalities.json` completed the full workload in 235.5 seconds,
image `sha256:597dd853387888030d0f3aede1137e55e57c4d5c2f402bbb723785ac3209eee2`.
Before load, six rollback comparisons run baseline / shared scan / shared scan
plus explicit anchor equalities, then reverse that order on the same fixture.

| Warm comparison | Source-file visits across statements | Index files | Delete-path time |
| --- | ---: | ---: | ---: |
| Baseline, reverse-order control | 245 | 229 | 591 ms |
| Shared scan, two passes | 196 | 229 | 493 / 488 ms |
| Shared scan plus equality predicates | 196 | 229 | 511 / 532 ms |

These are delete-path timings, not complete publication latency. File visits
sum repeated statement reads, not unique files or network requests. The first
baseline took 1,477 ms before the cache was warm; comparing only that number to
the warmed candidate would overstate the improvement. The shared scan removes
one source pass. Explicit equalities do **not** improve pruning and are retained
only as a comparison control, not enabled in the final publication path.

The equality experiment's complete load result was:

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Late writes / 30 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Initial fresh scatter | 10 / 2 | 300 / 300 | 0 | 137 ms | 29 | 6,838 ms |
| Fresh scatter after merges | 10 / 2 | 300 / 300 | 0 | 147 ms | 30 | 8,502 ms |
| Automatic maintenance | 25 / 2 | 545 / 750 | 205 | 630 ms | 30 | 14,324 ms |
| Automatic maintenance, third reader | 25 / 3 | 599 / 750 | 151 | 644 ms | 30 | 20,179 ms |

All 1,744 completed queries were exact, with no execution errors. All 7,680
changed-record payloads and 9,600 indexed elements matched, as did the old
snapshot. Peak probe memory was 991,186,944 bytes. **All four capacity phases
failed.** Extra readers did not reproduce the earlier hot-set success. Scheduled
write latency includes backlog and is not the duration of one SQL statement.
The retained pair is `index_skew_1789501165018131508` /
`locator_skew_1789501175854801071`.

For batch 7, complete publication service took 1,416 ms. Raw verification took
99 ms, shared typed verification/routing 157 ms, raw deletion 204 ms, typed
deletion 188 ms, index deletion 436 ms, lake commit 157 ms and locator
publication/clearing 29 ms. Other staging, metadata and insertion work accounts
for the remainder. Locator lookup itself was about 1.5 ms. This is file mutation
and commit work, not a reason to add embeddings, more LLMs or another metadata DB.

## Final retained-path verification

`scale-index-fresh-shared-proof.json` reruns the full workload with shared
verification enabled and the original `IN` predicate retained. It completed in
234.6 seconds, image
`sha256:8659e01173ba9cbc47b33c5db876cd89859daed8368c927573d0f22c3e41b76d`.
The warm delete-path comparison reproduced the saving: 586 ms for baseline
versus 487 / 495 ms for the shared scan. Index file reads remained 229.

| Phase | QPS / readers | Exact / offered | Rejected | Query p95 | Late writes / 30 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Initial fresh scatter | 10 / 2 | 300 / 300 | 0 | 140 ms | 29 | 6,806 ms |
| Fresh scatter after merges | 10 / 2 | 300 / 300 | 0 | 150 ms | 30 | 8,624 ms |
| Automatic maintenance | 25 / 2 | 536 / 750 | 214 | 654 ms | 30 | 14,810 ms |
| Automatic maintenance, third reader | 25 / 3 | 576 / 750 | 174 | 677 ms | 30 | 19,381 ms |

All 1,712 completed queries, all 7,680 changed-record payloads, all 9,600 indexed
elements and the pinned old snapshot were exact. No query execution errors were
reported; 388 requests were rejected by bounded admission and 119 of 120 writes
missed the one-second publication budget. Peak probe memory was 996,315,136 bytes.
The overall gate remains **failed**, including all four capacity phases. This
second run confirms the limitation; differences between separate runs are not
evidence that changing predicate syntax causes the load-level variation.

Batch 7 took 1,158 ms of publication service (2,331 ms from its scheduled arrival).
Raw verification / shared typed proof took 89 / 161 ms, raw / typed deletes
144 / 183 ms, index deletion 320 ms, lake commit 95 ms, and locator publication
22 ms. Locator lookup was 1.3 ms. The fixture remains at
`index_skew_1789501555865291808` / `locator_skew_1789501566669916709`.

The final repository suite, targeted race tests and static checks passed. Native
qualification deliberately exits nonzero for the failed capacity gate despite
completed correctness checks. The production API and backend are unchanged.

## Next architecture gate

The shared scan is a useful constant-factor reduction, not a scalable write-path
solution. Keep production cutover blocked. The next bounded experiment should
measure the existing planned microbatch publisher's service curve at 64, 256 and
1,024 fresh records, tracking total source/index file visits, bytes, commit cost,
per-record cost and end-to-end freshness under fixed arrivals. Preserve complete
API-batch atomicity and order; do not acknowledge publication before the data,
required indexes and recovery evidence are committed.

Batching may amortize repeated file work but cannot be called a pass by silently
increasing the current freshness deadline. If its measured service curve cannot
meet the gate, stop tuning this in-place scattered-mutation layout and qualify
a bounded hot-delta/base-generation design using the existing storage components.
That alternative would need exact current-state union/anti-join semantics before
array expansion, aggregation or relationship joins; a proven watermark across
data and metadata; explicit pending-data limits/backpressure; and snapshot-safe
compaction/reclamation. It is a proposed next design test, not implemented or
approved behavior. Do not solve backlog by giving the LLM stale counts.

Growing file/metadata counts, cold caches, large documents, multi-tenant fairness,
long-run maintenance, failures and model-driven question accuracy remain separate
gates. Neither one million records nor the absence of wrong completed answers
proves capacity or 50-TB economics.

## Reproduce

Build the pinned probe with `tests/architecture/compose.yaml`, then use a fresh
report filename:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-index-fresh -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/scale-index-fresh-new.json
```

The host watchdog enforces the timeout and disposable-container cleanup. This
mode does not read `.env` or make paid calls. Unit/regression tests additionally
exercise wrong/missing/duplicate typed identities, stale index coverage, null
anchors, Unicode values, anchor-budget fallback and rollback.
