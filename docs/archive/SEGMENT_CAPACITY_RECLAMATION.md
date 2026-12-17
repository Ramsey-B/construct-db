> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Segmented concurrent load and physical reclamation

**Scale decision:** [matched control and growth results](SCALE_LIMITS_AND_DECISION.md)
identify current implementation ceilings and keep production blocked. Both v5
capacity arms fail acceptance; the four-million-parent diagnostic preserves exact
answers but shows increasing work. Horizontal execution is now the next gate.

**Latest follow-up:** [generation pruning](SEGMENT_PRUNING_QUALIFICATION.md)
reduces retained-history file reads and passes 120 exact historical-view
comparisons. Concurrent acceptance remains blocked: one v5 run rejects one
10-QPS request; its repeat passes both 10-QPS phases but rejects 492/750 at
25 QPS. All writes meet their deadlines in those two runs. Lifecycle and cleanup
checks pass. These results do not establish repeatable 10-QPS acceptance.

**Earlier follow-up:** [scan-cost qualification](SEGMENT_SCAN_QUALIFICATION.md) removes
redundant computed-bucket work. Two new runs pass both 10-QPS phases,
including 12 committed rebases per run at that rate; both still fail at 25 QPS. Historical
shared-hot failures below remain unchanged. Production cutover is still blocked.

## Scope and acceptance

This extends the [segment lifecycle qualification](SEGMENT_REBASE_QUALIFICATION.md),
not production `/v1`. A correct small lifecycle test did not establish capacity:
the first integrated million-record run **fails every load phase**. Do not use
the earlier append-only capacity result to approve this maintenance layout.

The qualification reuses the existing fixed-arrival load runner: two readers at
10/10/25 QPS, then three at 25 QPS; each phase offers 30 seconds of queries and
30 scheduled 64-record publications. Admission has eight queued requests and a
two-second query deadline from scheduled arrival. Query p95 must be at most one
second, publications must finish within one second of scheduled arrival, and
errors/rejections/late publications must be zero. Limits stay at four CPUs and
2 GiB for the probe, with two native threads and 256 decimal MB managed memory
per engine. PostgreSQL and object storage are outside that cap.

The workload has one million arbitrary string IDs, 100,000 immutable targets,
correlated/independent array predicates, compound relationships and fresh
scattered replacements/deletes. A Go oracle precomputes expected counts for every
publication revision. No result cache, model calls, new service or dependency is
used. The adapter still uses opaque string identities, **not** the earlier
numeric-placement directory; targets and schema definitions remain fixed.

## Implementation

- A bounded batch publisher validates up to 64 inputs, including duplicate-ID
  rejection, and publishes raw/typed images, tuple memberships, per-generation
  coverage, a tenant epoch and a retry receipt atomically.
- Coverage checks read a bounded manifest/generation bundle in one round trip,
  rejecting missing, duplicate, incompatible or inconsistent rows.
- Before a batch, the owner may rebase **one** segment with at least 64 hot
  versions. The hard allowance remains 256 hot versions per segment. Rebase,
  retirement and exact bag validation are inside publication latency. There is
  no additional writer thread or rescheduled freshness timer.
- The existing 80-record single-write lifecycle retains its original small
  limits. Segment count and row/hot bounds are included in coverage fingerprints.
  This is configurable fixed segmentation, **not online splitting or migration**.
- Every tenth scheduled publication attempts physical reclamation in the same
  owner loop. Its cost delays subsequent scheduled writes and is not removed
  from the workload. Busy native readers defer reclamation.
- The current follow-up uses separate cold and shared-hot tables, described
  below. Both remain in the same DuckLake catalog and publication transaction;
  this adds no service or dependency. The earlier base/hot partition experiments
  and their failed capacity reports remain intact.
- The visible membership relation is not materialized wholesale for independent
  existential groups. Each branch can push predicates into the scan without
  dropping correlation, deduplication, visibility or coverage checks.

## Physical reclamation contract

[DuckLake snapshot expiration](https://ducklake.select/docs/stable/duckdb/maintenance/expire_snapshots)
removes historical catalog references, while
[file cleanup](https://ducklake.select/docs/stable/duckdb/maintenance/cleanup_of_files)
removes the subsequently scheduled objects. Neither operation alone establishes
that application readers have finished.

The private fixture owner shares a process-local read/write barrier across all
its engines. Registration happens **before** beginning a native transaction and
is released only after transaction rollback/completion. Cleanup requires an
exclusive barrier; it never uses a guessed reader timeout. Logical leases still
protect their generations from row retirement, so an old logical view remains
available in the latest native snapshot even after older native snapshots expire.

Cleanup expires at most 256 exact old snapshot IDs, retaining the latest one.
It dry-runs scheduled-file cleanup, requires every candidate to belong to the
owner-bound private fixture prefix, and verifies actual object-set differences
before/after deletion. Untracked/orphan files are **not** deleted. Returned
file/object lists are capped at 4,096 entries; native enumeration can still do
work before that cap is checked. This is not a production paginated cleanup API.

The barrier is deliberately **not distributed fencing**. It is safe only for
these private fixtures, whose complete reader/writer population is controlled
by the test. A second unregistered process would invalidate that guarantee.
Production still needs durable reader ownership/fencing, crash recovery and
physical-backlog admission. An indefinitely pinned native reader can defer GC;
this test does not establish bounded bucket growth under arbitrary reader stalls.

The current load fixture starts its reader engines without a separate five-plan
warmup; the older append-membership benchmark warmed them before offered load.
Do not attribute the entire difference between those benchmarks to segmentation.
The within-turn layout experiments share this initialization, and their isolated
post-load profiles independently show substantial scan/maintenance costs.

## Evidence: initial eight-segment load

`testdata/measurements/segment-load-initial.json` fails in 270.554 seconds.
Image: `sha256:69bf9b3377c8432110be24b7fcb5de5b42f8b3121745c24ff5261293f44a7567`.
Retained binding: `segment_load_1789513156983751639`.

| Phase | Readers / QPS | Exact / offered | Errors | Rejected | Late writes / 30 | Query p95 | Write p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2 / 10 | 54 / 300 | 84 | 162 | 23 | 2.503 s | 21.312 s |
| 1 | 2 / 10 | 38 / 300 | 94 | 168 | 30 | 2.504 s | 27.018 s |
| 2 | 2 / 25 | 28 / 750 | 105 | 617 | 30 | 2.504 s | 27.338 s |
| 3 | 3 / 25 | 60 / 750 | 94 | 596 | 30 | 2.503 s | 33.894 s |

All 180 successfully completed queries are exact; timed-out/rejected requests
are not successes. Phase-boundary current/old-view checks also pass. The test
performs 100 rebases and removes 2,223 retired objects. The initial seed was
scattered in 20,000-record input pages across eight roughly 125,000-record
segments, creating many small files. Small publications repeatedly rewrite large
segments. This layout is **not acceptable** for the stated capacity goal.

The follow-up uses 64 segments capped at 16,384 base rows and builds one packed
seed partition at a time from a lightweight fixture routing table. That changes
both segment size and initial file layout; it is not an isolated single-variable
benchmark. All workload/resource/deadline limits remain unchanged. A failed lower
load gate now stops escalation to higher offered load, while preserving the
failure report and final correctness checks. Isolated operator/file profiles
run outside the capacity windows and cannot turn failures into successes.

## Evidence: packed 64-segment follow-up

`testdata/measurements/segment-load-packed-64.json` fails in 61.993 seconds.
Image: `sha256:c699cd1cb67688a776c3d6552a00c4603f3b9d9af871d6cf3561b2a7ad2b734a`.
Binding: `segment_load_1789513805527930415`.

The first 10-QPS phase completes 53/300 exact requests, with 88 deadline errors
and 159 rejected requests. Query p95 is 2.502 seconds. All 30 writes finish on
time, with 478.926-ms write p95. **No rebase occurs before this gate fails**, so
that write result does not prove that rebase latency has been solved. Higher
load phases are not offered. Post-load checks verify all 1,920 changed raw/typed
images and membership tuples; native rollback/lost-ack/reopen retry also passes.
Cleanup removes 389 retired objects after registered readers finish.

Isolated profiles identify file fan-out as an important remaining cost:

| Query shape | Elapsed including metadata | File-read events |
| --- | ---: | ---: |
| Rare correlated tuple | 240 ms | 1,786 |
| Common correlated tuple | 418 ms | 2,074 |
| Compound related count | 423 ms | 2,075 |
| Root-scoped count | 227 ms | 1,784 |
| Independent array groups | 1,197 ms | 2,196 |

These are file-read events, not necessarily unique paths. They are isolated
post-load profiles, not successful offered-load latency. The independent-group
profile also spends substantial time filtering/projecting a materialized
intermediate. This motivates the hot-only merge and non-materialized adapter
above. This fixture is a different physical path from the earlier warm
numeric-placement append test.

`testdata/measurements/segment-load-hot-merge.json` then fails in 53.058 seconds,
with image `sha256:0e2c6db85807f3fade5c8735378f82203c64aa2b05b46916af8258e373fa57b0`
and binding `segment_load_1789514116343808604`. At 10 QPS, 127/300 requests are
exact, 43 error, 130 are rejected, and three writes miss their deadlines.
File-read events fall to 261–389. The independent-array isolated query drops to
245 ms, but the offered-load gate still fails; no rebase occurs. Merge turns add
approximately 1.5–1.8 seconds of owner-loop work. All changed-record/tuple and
recovery checks pass; 2,737 retired objects are deleted.

That report's merge `processed`/`created` fields describe only the first returned
partition summary, not totals. The native operation processes multiple
partitions. The implementation now consumes every summary and checks aggregate
input/output budgets; the first-summary fields must not be used for throughput
claims. Base-file identity checks covered the whole table in that run.

### Final fully accounted run

`testdata/measurements/segment-load-hot-merge-accounted.json` fails in
55.365 seconds, using
`sha256:e2d0fad48be76bc0859b1cd452f2e26641ce1d354b158d583afeea37ee7064bf`.
Binding: `segment_load_1789514516150469899`.

At two readers / 10 QPS, 80/300 queries complete exactly, 69 have deadline
errors, and 151 are rejected. Four of 30 publications are late; write p95 is
1.282 seconds and query p95 is 2.502 seconds. Higher phases are not offered and
no rebase occurs. All 1,920 changed raw/typed images and membership tuples are
exact, as are old-view checks and native batch recovery checks.

The complete merge summaries show raw turns consuming 413 / 456 / 480 hot files
and creating 64 each, and membership turns consuming 275 / 377 / 379 files and
creating 59 / 63 / 64. Every base file identity/path remains unchanged. Combined
merge turns take 1.71–1.94 seconds; concurrent readers defer physical cleanup
until the final quiet turn. That cleanup removes 2,769 retired objects, reducing
the fixture from 3,076 to 307 objects. It does not remove the live old generation.

Isolated file-read counts remain 261 / 261 / 262 / 261 / 389 across the five
shapes; corresponding elapsed times are 373 / 287 / 348 / 185 / 256 ms. Thus the
file-work reduction repeats, but acceptable offered-load performance does not.
Do not average failed runs into a passing capacity claim. Local repository tests,
targeted race tests and static checks pass; the **native capacity gate fails**.

## Evidence: private reclamation

`testdata/measurements/segment-gc-initial.json` passes in 10.427 seconds, using
the same initial image. Binding: `segment_gc_1789513113965027541`.
It removes 63 files (273 to 210 objects), verifies a retained logical old view
through an independent engine, then removes another 46 files after releasing
that view. Six cleanup attempts while a native reader holds its transaction are
refused without expiring snapshots or deleting objects. Retrying after injected
failure between snapshot expiration and object deletion succeeds.

These are retired disposable test objects, physically removed and not recoverable
from this bucket. Live generation data and report files remain. This is neither
compliance purge nor historical-backup retention.

`testdata/measurements/segment-gc-delete-retry.json` also passes, in 8.459 seconds.
Image: `sha256:c699cd1cb67688a776c3d6552a00c4603f3b9d9af871d6cf3561b2a7ad2b734a`.
Binding: `segment_gc_1789513700331294746`. It adds failure **after physical
deletion but before catalog commit**: 46 objects are already gone, the scheduled
deletion metadata rolls back, and retry succeeds with zero additional removals.
The retry observes 198 objects both before and after. The fault result's
`objects_after` field is unmeasured/default zero, not evidence of an empty bucket.
This prevents missing already-deleted paths from permanently blocking cleanup.
The test again preserves old logical views and removes 109 retired objects total.
These are injected transaction boundaries, not operating-system process death.

The final hot/base partition layout repeats those reclamation checks in
`testdata/measurements/segment-gc-hot-layout.json`, passing in 9.821 seconds.
Image: `sha256:e2d0fad48be76bc0859b1cd452f2e26641ce1d354b158d583afeea37ee7064bf`.
Binding: `segment_gc_1789514457029085333`. It again removes 109 retired objects,
blocks expiration/deletion for active native readers, and preserves the leased
old generation through both retry boundaries.

## Evidence: shared hot buffer

The shared-hot image is
`sha256:f3554fb5926df0a28cc511f55cb47b747e66e53281f8cfbe0103e5fa6cf7d684`.

`testdata/measurements/segment-rebase-shared-hot.json` passes in 35.953 seconds.
The original small lifecycle again preserves all 132 cold files of seven
untouched segments and passes its 95 query checks. The new shared-buffer fixture
proves one file per hot table per eight-segment batch, merges two files into one,
and passes 15 additional query checks plus complete raw-view comparisons.
An intermediate hot-head lease survives the merge and repeated generation
retirement. After that lease is released, retiring segment zero's old hot rows
leaves all 14 hot versions in the other seven segments intact.
Bindings: `segment_rebase_1789518640184614234` and
`segment_rebase_1789518668270078682`.

`testdata/measurements/segment-gc-shared-hot.json` passes in 9.289 seconds.
Binding: `segment_gc_1789518713513337634`. The active native reader blocks
expiration/deletion; the old logical view survives physical cleanup; both
expiration/delete retry boundaries pass. As before, 109 retired objects are
permanently removed from this private fixture. This is not distributed fencing.

`testdata/measurements/segment-load-shared-hot.json` **fails** in 51.379 seconds.
Binding: `segment_load_1789518752760828971`. It uses the same one-million-parent,
64-segment fixture, two-reader 10-QPS arrivals, no separate warmup and unchanged
resource/deadline limits as the prior accounted hot-merge run.

| Measurement | Per-segment hot partitions, accounted run | Shared hot buffer |
| --- | ---: | ---: |
| Exact / offered queries | 80 / 300 | 251 / 300 |
| Query errors / rejected | 69 / 151 | 0 / 49 |
| Query p95 | 2.502 s | 1.337 s |
| Late writes / 30 | 4 / 30 | 0 / 30 |
| Write p95 | 1.282 s | 289 ms |
| Paired hot merge time | 1.71–1.94 s | 71–89 ms |
| Post-load query file-read events | 261–389 | 71–136 |

Each hot table merges 10 or 11 input files into one; exact cold file identities
remain unchanged. Final cleanup removes 453 retired objects (634 → 181).
The full 1,920 changed raw/typed images and membership sets are exact, and
native rollback/lost-ack/reopen retry passes. Old logical view queries remain
exact. Higher load phases are not run after the failed first gate.

Isolated rare/common/related/scoped/independent queries take approximately
101/269/311/150/248 ms, with 71/71/72/71/136 file-read events. Native scan operator
time dominates these profiles; the change fixes the observed hot-file fan-out,
but does not eliminate the remaining cold membership scan/visibility work.
Operator time is not a precise attribution between object I/O, decompression,
filtering and CPU; do not claim an unmeasured root cause such as hashing alone.

**No rebases occur in this failed early-stop load run.** On-time writes here
do not establish on-time steady-state rebasing. The small rebase correctness
pass and this capacity failure are deliberately separate evidence.

The fresh-fixture repeat, `testdata/measurements/segment-load-shared-hot-repeat.json`,
also **fails**, in 51.361 seconds, with the same image. Binding:
`segment_load_1789518842295810840`. It returns 241 exact answers out of 300,
has zero query errors, rejects 59 requests, and records query p95 1.370 seconds.
All 30 writes meet the deadline (write p95 283 ms). Paired hot merge time is
56–98 ms; file-read events remain 71/71/72/71/136, and isolated query times are
104/265/320/148/251 ms. Cold files, 1,920 changed images/tuple sets, native retry
and old logical views remain correct. It removes another 453 retired objects
from its own fixture, again with zero load rebases.

Across both runs: **492 exact / 600 offered, 108 rejected, zero query errors,
60/60 on-time publications**. Neither run passes. The measured hot-layout
improvement is repeatable; adequate read capacity and steady-state maintenance
capacity are not established. Full Go tests, `go vet ./...`, and focused
segment/membership race tests also pass.

## Current layout and next architecture gate

Keep production cutover blocked. The shared-hot layout is now implemented in the
qualification adapter, not production routes:

- `segment_raw` / `segment_members` hold cold generations, physically partitioned
  by tenant, segment and generation.
- `segment_hot_raw` / `segment_hot_members` hold hot versions, physically
  partitioned only by tenant. A batch spanning many segments can create one
  file per hot table rather than one per touched segment.
- Reads logically union cold and hot memberships. Shadow heads scan only hot
  raw rows; tombstones and empty arrays still shadow earlier memberships.
  Generation, tenant, revision, coverage and distinct/correlated tuple semantics
  are unchanged. No raw data are discarded and no answers are cached.
- Rebase stages one cold segment plus its matching rows from the shared hot
  buffer. This no longer claims a segment-only physical input: hot files may
  contain other segments and retained generations. The logical hot bound is
  `segments × retained generations × hot versions/generation`: at the load
  settings, at most 49,152 raw versions / 192 MiB of raw JSON. Typed/projection
  overhead, membership expansion and obsolete physical objects are additional;
  this is not a production memory or bucket-size guarantee.
- Retirement deletes matching tenant/segment/generation rows from all four
  tables. Logical leases retain old hot heads as well as cold generations.
- Maintenance merges only the two hot tables, with one output-file budget per
  call. Admission retains the 2,048-active-entry and 32-MiB compressed-hot-input
  checks; exact cold file IDs/paths must remain unchanged. A large or fragmented
  backlog can cause refusal; this is not yet production backpressure.
- Coverage fingerprint `segment-membership-v4-shared-hot` separates this layout
  from earlier fixtures. No existing catalog or fixture is migrated.

The focused shared-buffer test packs updates across all eight small-test
segments, pins an intermediate hot head, merges, then repeatedly rebases and
retires one segment. Full raw views and all five query shapes must remain exact;
other segments' hot versions must survive retirement. Native catalog checks
require exactly one hot file per table per initial eight-segment batch.

Capacity still requires evidence from the unchanged offered-load gate. Compare matched
warmup/layout controls; retain exact per-revision Go answers, whole changed
payload/tuple verification, leased views, bounded rebase inputs, publication
deadlines and real cleanup costs. The 64-segment failed early-stop runs have no
rebases: a passing steady-state test must explicitly observe them before any
capacity claim. No model upgrade or extra service fixes this physical-work gate.

The next bounded experiment should separate cold membership scan cost from
visibility/join cost, preserving the exact query plans and workload. Evaluate
physical pruning/order and the existing numeric-placement path where supported;
do not infer identities from caller ID syntax or relax array/relationship
semantics to get a lower latency. After the read gate passes, the same test must
continue long enough to exercise rebases and cleanup under offered load.

## Reproduce

Build `tests/architecture/compose.yaml`, then run one probe at a time:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode segment-gc -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-gc-new.json

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode segment-load -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-load-new.json
```

The modes require explicit completion markers, never load `.env`, and preserve
failed evidence. End-to-end LLM interpretation accuracy, heterogeneous schemas,
mutable relationship targets, multi-writer operation and 50-TB economics remain
separate, unproven gates.
