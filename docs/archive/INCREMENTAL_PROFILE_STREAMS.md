> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded incremental snapshot profiling

Implemented in the Go distributed qualification candidate (`tests/fileplane`),
not the production HTTP backend. This follows [migration packing](MIGRATION_PACKING.md):
packing fixed file amplification, but the profiler's total 1,024-record cutoff
prevented larger single-slice children from becoming query-ready.

## Design

Each worker step still reads at most **64 records / 128 KiB** from one pinned
snapshot. The existing eight-file / 4-MiB physical input admission, protocol-byte
budget and per-step deadline are unchanged. A page is profiled independently,
then merged into a bounded leaf accumulator with checked 64-bit counters.
The old total 1,024-record / 4-MiB decoded-stream cutoff is replaced by this
checkpointed page-processing contract; it is not replaced by a larger total cap.
The standalone one-shot profiler retains its record limit.

The accumulator contains only field/type/format counts, array ancestry, bounded
cardinality sketches and private string ranges. It does not retain documents,
page lists, or a growing set of distinct values. Limits remain 32 collections per
slice, 64 fields / 32 KiB structural metadata per collection, bounded sketches,
1 MiB public summary, 4 MiB private evidence and a 6-MiB checkpoint. Exceeding a
union budget refuses the profile, rather than silently omitting late fields.
Distinct estimates merge sketches; they are never added as if exact counts.

SQL keyset ordering, a strictly advancing `(collection, id)` cursor and the
immutable source pin establish disjoint pages. `jsonprofile.AppendLeafPage`
requires identical source, limits and partition and rejects routing-tree
aggregates as appendable pages. It does not independently certify storage
ordering: that is the worker's responsibility. All page rows and evidence unions
must validate before the in-memory cursor/evidence advance, and both persist in
one token-fenced checkpoint update.

**A partial checkpoint is not a ready catalog.** Only proven EOF permits final
publication, subject to the existing generation fence. A byte-short response is
not necessarily EOF; the existing candidate-count check remains. An oversized
single record still returns a refusal sentinel, never disappears from coverage.

## Recovery and unattended operation

- The existing background profiler and migration activation controller use this
  path automatically; no service, model or manual profile trigger is added.
- A crash before checkpointing replays the terminal read against the old cursor;
  a crash after checkpointing resumes the next page. Unknown/nonterminal query
  outcomes retain their pin and cannot be treated as finished.
- Prepared or proven-terminal work whose generation was invalidated is discarded
  between pages. New queued work survives; continuously changing slices can still
  lag and are not mislabeled ready.
- Version-1 checkpoints are validated under their original bounds, then upgraded
  without replaying consumed records. A partial index lets the worker automatically
  requeue one legacy `profile total row or byte budget` refusal at a time. Other
  budget refusals are not blindly retried.
- The per-domain advisory lock is explicitly released before discarding its
  connection, avoiding transient contention between successive steps.

## Qualification

The unit suite compares 4,097 records / more than 4 MiB of decoded input against
an independent uninterrupted profile. It resumes every page, rejects committed
page replay, checks late nested-array fields and source binding, and bounds its
fixture checkpoint below 64 KiB. Core merge tests independently cover exact
counts/types/formats/sketch estimates, immutable inputs, incompatible sources,
field-budget refusal, incomplete evidence and integer overflow.

The live `fileplane-profile-jobs` mode includes restart beyond 1,024 records,
legacy-refusal requeue, and discovery of a field appearing only in the final
record. The `fileplane-migration-growth` mode requires complete child catalogs,
activation and an exact cross-child join/count at 4,096 total records. These are
deterministic storage/catalog/query tests, not new natural-language model evals.

The [final live profiler report](../../testdata/measurements/fileplane-profile-streams-final.json)
passes 14 check groups. A 2,049-record fixture survives process death after a
committed 1,088-record checkpoint, then another death after a terminal page read.
It completes automatically, discovers the last-record-only nested-array field
and leaves no attempt/pin for that recovered fixture. The deliberate unknown
submission negative control retains its protected pin, as required.

The [initial growth report](../../testdata/measurements/fileplane-migration-profile-streams.json)
passes ten groups. Its final rung has 4,095 `objects` and one related `other`
record on the opposite child from the selected object. Both object catalogs
cover all 2,016 / 2,079 records, activation succeeds, and the cross-child query
returns byte-exact source JSON and a distinct related-record count of one.
The 4,096-record fixture is only 284,449 raw JSON bytes; its roughly 34-second
copy is not a sustained-throughput result.

The [final growth report](../../testdata/measurements/fileplane-migration-profile-streams-final.json)
repeats all ten groups with the autonomous activation controller. At 4,096 total
records its complete object catalogs cover 2,041 / 2,054 records, plus the separate
one-record relation endpoint. Twenty automatic packs keep the raw children at
five / seven files; copy takes 33.6 seconds. The controller finishes the remaining
catalog work and activates without a manual switch, after which receipt replay,
the exact cross-child raw result and count pass.

The [catalog regression](../../testdata/measurements/fileplane-profile-streams-catalog.json)
passes 17 groups, including stale-generation fencing, deletion/recreation,
incomplete evidence refusal and bounded metadata index work. The
[selected-column relational regression](../../testdata/measurements/fileplane-profile-streams-relational.json)
passes 13 groups covering same-element arrays, exact joins/counts, pinned raw
hydration, schema/type refusals and pruning across 31 populated routes.

These final live reports use runner image
`sha256:05a118d814ca8acaa4ff9a6b7013e0e76da2868f67ba5949b029a1b8676ad54c`.

Root tests/vet, reusable profiler race tests, and nested file-plane race
tests/vet pass. The successful reports retain the unrestarted engine lifetime
memory peak of 91.706%, below the unchanged 95% gate. No scan, page or memory
limit was raised. Only inspected rebuildable Go compilation cache and unused
runner images were removed for local disk headroom; databases, buckets and
measurement reports were preserved.

Reproduce against the isolated Compose environment using fresh report filenames:

```sh
go run ./cmd/distributed-qualify -mode fileplane-profile-jobs -disposable \
  -output testdata/measurements/new-profile-streams.json
go run ./cmd/distributed-qualify -mode fileplane-migration-growth -disposable \
  -output testdata/measurements/new-migration-streams.json
```

## Remaining scale work

This is incremental **processing of one snapshot**, not incremental maintenance
across replacements and deletes. Reprofiling a changed slice still starts from
its new snapshot; sketches cannot safely subtract deleted values.

The [native file-unit successor](NATIVE_PROFILE_MAINTENANCE.md) now replaces this
SQL paging path for new automatic attempts. It reuses unchanged file/delete
evidence across snapshots, replaces affected units, and keeps this implementation
for legacy checkpoint recovery. The remaining work below describes the limits
that motivated that successor, not its measured post-fix performance.

1. [The profiling load probe](PROFILE_LOAD_MEASUREMENTS.md) now measures repeated
   page scans, decoded bytes, checkpoint/WAL amplification and catalog freshness
   under concurrent ingestion and queries. At 4,096 records it measures 64.5×
   row-scan amplification; one fixed-schema replacement per second causes 99/100
   fresh query refusals and no completed profile during the minute of load.
   Replace repeated scans with bounded native file/row-group work and delete-aware
   coverage proofs, then fine-grained evidence replacement and query-local current
   admission. These are confirmed bottlenecks, not completed scale support.
2. Automatically subdivide or move physical slices before their file/byte budgets
   are exhausted. Profile streaming does not remove physical admission limits.
   Extend maintenance beyond private migration targets to active ingestion.
3. Add sustained-load retention/reclamation, bounded domain placement, and durable
   broad-query execution beyond the current ownership/source fanout limits.
4. Qualify schema-width growth, large individual documents and held-out natural
   language query accuracy. The current field/collection budgets still refuse
   sufficiently heterogeneous slices; they are not universal schema support.

No production, 50-TB, unlimited scale or sustained-throughput claim follows from
these small fixtures. The existing public API backend is unchanged.
