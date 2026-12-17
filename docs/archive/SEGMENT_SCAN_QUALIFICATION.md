> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Segmented scan-cost qualification

**Follow-up:** [generation pruning](SEGMENT_PRUNING_QUALIFICATION.md) now removes
historical cold-file amplification with a composite routing key. Its final
candidate preserves exact answers but does not yet achieve repeatable concurrent
acceptance. The v4 results below remain historical evidence, not a v5 pass.

This follows [shared hot-write qualification](SEGMENT_CAPACITY_RECLAMATION.md).
It changes only the qualification compiler/adapter, not production `/v1`, and
adds no service, dependency, model call, stored index or answer cache.

## Targeted change

The segmented membership layout partitions cold files by tenant/segment/generation
and hot files by tenant. It does **not** store or partition by the earlier
numeric index's anchor hash bucket. Its old adapter nevertheless computed
`substring(sha256(label),1,1)` and filtered that value on every read, in addition
to exact label equality.

The compiler now has a server-owned unbucketed access path. It retains the exact
anchor equality and all other field predicates but omits the redundant derived
bucket predicate and projection. Existing physically bucketed indexes keep their
original compiler path. No caller/model option can disable semantic validation.

Tenant scope, generation/head coverage, tombstone/empty-array shadowing,
correlated versus independent arrays, full-tuple uniqueness and compound joins
are unchanged. The count-star optimization still requires equality on **every**
indexed child; otherwise distinct-parent counting remains mandatory.

The on-disk shared-hot layout and its v4 coverage fingerprint are unchanged;
this is equivalent query execution, not a catalog migration. Tests explicitly
exercise distinct values with the same hash bucket, proving the exact-value
predicate remains authoritative.

## Isolated experiment

`testdata/measurements/segment-scan-unbucketed.json` passes in 17.590 seconds.
Image: `sha256:e21dadf6e85beaff416c7eb25cdbf78c72d92acf788aaf898aadb21ac52ef1b4`.
Binding: `segment_scan_1789522762345400152`.

The fresh fixture contains one million parents, 100,000 immutable relationship
targets, 64 segments and no hot versions/old generations. Five query shapes are
run with/without the derived hash, and with/without visibility joins, in two
rounds with reversed execution order. All **40 results match the Go oracle**.
The cold-only variant is a diagnostic, not an eligible replacement read path:
it is valid only under the fixture's explicitly checked no-hot/single-generation
precondition. Real queries retain visibility and coverage checks.

The second round is warmed in all variants; the first query in round one reads
cold objects and must not be used to inflate the claimed improvement.

| Query shape | Old full visibility | Unbucketed full visibility | Unbucketed cold-only diagnostic |
| --- | ---: | ---: | ---: |
| Rare value | 109 ms | 105 ms | 33 ms |
| Common value | 271 ms | 131 ms | 38 ms |
| Related records | 313 ms | 174 ms | 75 ms |
| Scoped common value | 152 ms | 126 ms | 34 ms |
| Independent array groups | 419 ms | 248 ms | 114 ms |

Full-visibility file-read events remain 65/65/66/65/129 with either predicate
form. This is evidence of avoidable hash/filter work, **not** improved physical
file pruning. The cold-only comparisons also show remaining cost from the
visibility plan and its additional catalog/planning/scan work; operator totals
alone do not precisely assign all of that elapsed time to hash joins.

These timings are isolated diagnostics, not concurrent throughput or 50-TB
evidence. They do not warm the separate fixed-arrival capacity fixture.

## Capacity and sustained-maintenance acceptance

The capacity test retains four probe CPUs, 2 GiB, two native threads and 256
decimal MB managed memory per engine, an eight-request queue, a two-second query
deadline and a one-second query-p95/publication-freshness gate. PostgreSQL/MinIO
resources are outside the probe cap. Offered phases remain 10/10/25/25 QPS with
30 scheduled 64-record publications each, stopping after a failed lower phase.

Rebase accounting now derives committed generation switches from the published
manifest at each phase boundary. Successful staging calls are logged separately:
recovery probes that later roll back can no longer satisfy the sustained-rebase
requirement. This measurement fix does not change timing or admission budgets.

### First concurrent run

`testdata/measurements/segment-load-unbucketed.json` finishes in 138.123 seconds
with an overall **failed** capacity gate. Image:
`sha256:9a0ea635f21677cb3afad66e795573ebb05810c5862c06ec16bce2c67a43de41`.
This differs from the isolated-diagnostic image only by committed-rebase
accounting. Binding: `segment_load_1789522864680549426`.

| Phase | Readers / QPS | Exact / offered | Errors / rejected | Late writes / 30 | Query p95 | Write p95 | Committed rebases, cumulative |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2 / 10 | 300 / 300 | 0 / 0 | 0 / 30 | 457 ms | 243 ms | 0 |
| 1 | 2 / 10 | 300 / 300 | 0 / 0 | 0 / 30 | 657 ms | 779 ms | 12 |
| 2 | 2 / 25 | 231 / 750 | 0 / 519 | 7 / 30 | 1.710 s | 1.023 s | 42 |

Both 10-QPS phases pass unchanged acceptance checks, including 12 committed
rebases under offered load in phase one. All successfully completed queries are
exact. The 25-QPS phase fails; the three-reader phase is not run after this
failure. This does not establish a sustained 25-QPS or production SLO.

All 5,760 changed records pass full raw/typed/membership-set verification.
Old logical views and commit/reopen retry remain exact. The final staged-rebase
counter is 44, but only **42 committed switches occurred during offered load**:
one additional recovery staging is rolled back and another commits after load.
Neither is credited to the capacity result.

Hot merges remain small (52–94 ms per raw/membership pair). Cleanup removes
453 retired objects at the end of phase zero and 717 after load, 1,170 total,
while busy native readers defer other attempts. Deletion is permanent within
this disposable fixture; live objects and evidence reports are retained.

Current-view file-read events increase from 71/71/72/71/136 after phase zero,
to 83/83/84/83/160 after 12 rebases, to 115/115/116/115/222 after 42. The related
query's isolated time grows from 177 to 265 ms. Post-recovery catalog inspection
shows 64 generation-one and 43 generation-two cold files per table: history is
correctly retained for the original lease, but current reads should not need
all of it. File-event totals are consistent with insufficient generation
pruning; they do not identify every actual file read. A matched composite
tenant/segment/generation pruning experiment is the next targeted read test.

### Fresh-fixture repeat

`testdata/measurements/segment-load-unbucketed-repeat.json` finishes in 132.202
seconds with the same image and an overall **failed** capacity gate. Binding:
`segment_load_1789523033958819987`.

| Phase | Readers / QPS | Exact / offered | Errors / rejected | Late writes / 30 | Query p95 | Write p95 | Committed rebases, cumulative |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2 / 10 | 300 / 300 | 0 / 0 | 0 / 30 | 313 ms | 237 ms | 0 |
| 1 | 2 / 10 | 300 / 300 | 0 / 0 | 0 / 30 | 307 ms | 743 ms | 12 |
| 2 | 2 / 25 | 233 / 750 | 0 / 517 | 0 / 30 | 1.592 s | 989 ms | 42 |

Across both runs, the four 10-QPS phases have **1,200/1,200 exact answers,
120/120 on-time publications, zero errors/rejections**, and 12 committed rebases
per run before raising the offered rate. This lower-rate improvement repeats
without warmup changes, extra capacity, skipped visibility checks or relaxed
deadlines. It is a short phase-controlled qualification, not a long-running
steady-state or multi-tenant production guarantee.

The two 25-QPS phases return 464/1,500 exact answers and reject 1,036 requests,
with seven late writes in the first run and none in the repeat. Neither overall
capacity gate passes. Both preserve all 5,760 changed images/tuple sets, pinned
old views and recovery semantics, and finish with 42 committed load rebases
(44 staging calls including recovery). The repeat permanently removes 1,170
retired objects from its own private fixture, using the guarded cleanup path.
Three-reader 25 QPS is intentionally not attempted after either lower-phase
failure.

### Lifecycle and regression verification

On the same final image, `testdata/measurements/segment-rebase-unbucketed.json`
passes in 33.640 seconds: 95 original lifecycle queries plus 15 shared-hot
checks remain exact, all 132 cold files of seven untouched segments are
preserved, and the pinned intermediate hot head survives merging and retirement.
Bindings: `segment_rebase_1789523209593196236` and
`segment_rebase_1789523235303640420`.

`testdata/measurements/segment-gc-unbucketed.json` passes in 9.170 seconds.
Binding: `segment_gc_1789523292086428903`. Active native readers block cleanup,
old logical views survive cleanup, and expiration/post-delete retries pass.
It permanently removes 109 retired objects; the fault log's `objects_after: 0`
is an unmeasured field, not an empty bucket. Full `go test ./...`,
`go vet ./...`, and focused segment/membership race tests pass. The macOS native
linker emits its existing `LC_DYSYMTAB` warning; race-test exit status is zero.

## Next gate

Keep production cutover blocked. Measure whether snapshot-bound composite
tenant/segment/generation predicates let current reads prune leased historical
files before scanning. Any optimization must use the already validated bundle
from the **same transaction**, preserve all old-view answers, and never cache
coverage across publications. Compare actual file work, query/freshness tails,
and rebase/cleanup cost on the unchanged fresh-update workload. Separately,
longer runs must establish stable physical backlog and bounded lease retention.

## Reproduce

Build `tests/architecture/compose.yaml` in the isolated qualification context,
then run one native probe at a time, with unused report paths:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode segment-scan -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-scan-new.json

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode segment-load -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-load-new.json
```

No `.env` is loaded and no paid model calls occur. Arbitrary schema evolution,
mutable relationship targets, LLM interpretation accuracy, distributed ownership
and 50-TB economics remain separate gates.
