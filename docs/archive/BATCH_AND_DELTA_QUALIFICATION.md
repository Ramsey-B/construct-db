> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Publication batching and the base-plus-delta decision

**Follow-up:** [native append/index overlay qualification](APPEND_OVERLAY_QUALIFICATION.md)
now implements atomic append publication and snapshot-bound merged-index reads.
All 120 fresh publications meet the deadline and both 10-QPS phases pass; 25-QPS
read admission still fails. Hot-file merging is automatic, but bounded base
rebasing/reclamation and production ownership integration remain open.

## Decision

Batching amortizes file work, but none of the tested sizes satisfies the existing
one-second visibility budget. Do not adopt larger flush sizes as the fix or
weaken freshness silently. Move the next architecture experiment to a bounded
hot delta over an immutable base, using the existing storage components.

This is not a production migration or proof of 50-TB capacity. The batch-size
measurement is native/local; the new overlay implementation is currently a small
in-memory semantic prototype, not a measured production-capacity improvement.

## Native batch-size result

Report: `testdata/measurements/scale-batch-curve-initial.json`, 78.4 seconds,
image `sha256:6bba334dedee1b8a76f5a92f8eff42078509257166d7ef63d5c0367b68bc92f7`.
The watchdog uses the existing four-CPU/two-GiB probe and pinned engine bundle.
PostgreSQL and object storage are outside that probe limit, as in earlier tests.

The fixture has one million parents and 100,000 compound-key targets. Forty-two
original batches of 64 records arrive at fixed one-second intervals. They are
coalesced, without splitting or reordering their contents, into publications of
64 / 256 / 1,024 / 1,024 / 256 / 64 records. All 2,688 IDs are different and
scattered; no hot-set recycling makes later writes cheaper. Two independent
readers receive 10 queries/second for a fixed 42-second window, with the existing
queue and query deadlines. Writes are drained after the offered window.

| Publication size | Service time, forward / reverse | Forward file visits | Minimum fill wait for oldest input | Observed oldest visibility, forward / reverse |
| --- | --- | ---: | --- | --- |
| 64 | 1.719 / 1.146 s | 418 | 0 s | 1.720 / 4.020 s |
| 256 | 1.727 / 1.736 s | 435 | 3 s | 4.727 / 6.515 s |
| 1,024 | 5.076 / 5.421 s | 438 | 15 s | 20.081 / 20.423 s |

Forward sizes have per-statement file profiles; reverse sizes have wall-clock
stage timing only. Unprofiled file/byte counters are emitted as zero with
`profiled:false`; that means **not measured**, not zero I/O. File visits sum
statement reads, not unique files or network requests. The forward byte counters
are about 20.44 / 0.93 / 0.54 MB respectively: cache effects make these unsuitable
for a storage-cost projection. This is a small sequential service-curve probe,
not a statistically controlled long-run throughput study.

Forward per-record service cost decreases from 26.9 to 6.75 to 4.96 ms. But a
1,024-record publication itself still takes over five seconds; throughput and
visibility are different measurements. Larger size targets also force waiting
for records that have not arrived. The later 256- and 64-record groups inherit
backlog rather than getting a reset clock. A deadline-aware publisher could flush
earlier instead of waiting for size, but would then lose that amortization; this
experiment does not prove every possible scheduling strategy impossible.

All 420 offered queries completed exactly, with zero errors or rejections and a
112-ms query p95. All 2,688 changed raw/typed payloads, 3,360 indexed elements,
locator mappings and the pinned old snapshot matched the independent oracle.
All **42 original batches** missed the one-second visibility budget; visibility
p95 was 19.081 seconds. Peak probe memory was 1,008,779,264 bytes. The report
correctly records **failed capacity**, despite completed correctness checks.

At 1,024 records, forward raw verification / typed proof took 663 / 717 ms,
raw / typed deletes 788 / 761 ms, index deletion 1,569 ms, lake commit 237 ms,
and locator publication 42 ms. Batching does not eliminate cold-file mutation.
Per-publication oracle checks also run between publications; their overhead can
contribute to the next group's queue wait and is not subtracted from visibility.
The last publication drains beyond the query-offer window, so not all its service
time overlaps active queries. No compaction runs during this short experiment.

Retained fixture: `index_skew_1789502487041429432` /
`locator_skew_1789502496865444784`. No fixture was removed in this work.

## Implemented overlay semantic kernel

`tests/architecture/overlay_semantics_test.go` implements and tests the proposed
current-record relation. It deliberately uses no additional service or model:

1. Rank only the bounded hot delta by tenant, record ID and revision, up to the
   pinned visible head. Do not rank or deduplicate the entire cold dataset.
2. Remove every shadowed parent from the immutable base, including parents whose
   newest hot record is a delete or has an empty/null array.
3. Union the surviving base with the newest non-deleted hot records.
4. Apply array predicates, counts and relationship joins to that current-state
   relation. Never filter out empty/deleted hot records before shadowing the base.

The tests cover replacement, deletion, resurrection, repeated array elements,
same-element versus independent predicates, a compound relationship, colliding
IDs across tenants and unpublished future versions. They reject duplicate
record/revision pairs, invalid delta generations, null deletion flags, missing
live payloads and a hot-version budget overrun. Resource limits reject the read;
they never truncate its answer. The bound includes unpublished retained rows.

The kernel assumes a validated immutable base generation and a server-owned
snapshot descriptor. It does not yet establish those facts via a durable
manifest, publish changes, merge a secondary index, compact, recover crashes or
serve `/v1`. Its local in-memory tests are not part of the recorded native batch
image. The prototype's row-count bound is not a byte/memory bound; production
admission must enforce both before acknowledging writes.

## Next implementation gate: append publication and exact index overlay

- Create a generation-bound manifest for base identity, visible delta revision,
  covered schema/index definitions and completeness. Read it in the same database
  snapshot as the data; refuse incomplete or incompatible coverage.
- Append complete replacement images or tombstones, corresponding typed/element
  data, and recovery evidence in one publication transaction. Advance visibility
  only when all required representations are complete. Do not rewrite scattered
  base source/index files on each incoming batch.
- For index execution, shadow **all** cold entries belonging to changed parents
  before combining current hot entries. Only the latest hot parent version may
  contribute elements. Empty arrays and deletes must suppress old matches even
  though they contribute no new index rows. Use the existing logical compiler and
  compare indexed execution with the exact current-record relation.
- Enforce retained-version and byte budgets, including pinned generations and
  unpublished writes. Apply admission/backpressure before acknowledgement, not
  an unbounded log that merely postpones the same scaling problem.
- Qualify bounded rebasing: build a new base plus compatible indexes, validate
  them, atomically switch the manifest, and retain the old generation until all
  readers/recovery references release it. Rebase cost and lag belong in the
  sustained-load test; no infinite duplicate retention.
- Inject failures before/after append commit, manifest switching and reclamation;
  prove retry idempotence and old/new snapshot answers. This must precede any
  production cutover or claim of operational recovery.
- Rerun fresh scattered updates with the existing one-second publication budget,
  fixed arrivals, independent exact query oracle, memory/CPU limits and rejected-
  request accounting. Then increase delta size, base file count, tenant skew,
  duration and document/array sizes. Do not claim success from the semantic kernel.

## Reproduce and verify

Build `tests/architecture/compose.yaml`'s pinned probe, then use a new report path:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-batch-curve -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/scale-batch-curve-new.json

go test ./tests/architecture -run 'Test(OverlayCurrentSemantics|CurveSchedule)$'
```

The native mode has its own completion marker and fixed resource profile. It
does not load `.env` or make model calls. These tests qualify data execution;
natural-language interpretation remains a separate accuracy suite.
