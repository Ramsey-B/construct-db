> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Adaptive relationship ranges and durable aggregation

Follow-up to [durable checkpoints](NATIVE_RELATIONSHIP_CHECKPOINTS.md). The
existing opt-in summary worker now splits oversized identity ranges and merges
their summaries through a persisted tree. This removes the previous requirement
that an entire fixed hash partition fit one 2,048-record / 8-MiB rebuild.
It does **not** complete relationship candidate discovery or qualify TB scale.

Follow-up: [resumable field pages](NATIVE_RELATIONSHIP_FIELD_PAGES.md) replace the
selected worker's all-fields blob with indexed entries and durable page cursors.
The 64-path / 4-MiB field-union limit described below is historical for v2;
v3 retains individual work/record limits and is not yet scale-qualified.

## Implemented behavior

There are still 256 top-level hash ranges per collection. Each starts as a leaf
and can split by the next hexadecimal identity-hash digit into 16 children. A
leaf exceeding the record-count or total-byte work budget splits automatically;
its children can split again. Empty children are explicit members of the
manifest, not silently omitted evidence. Hash depth is bounded by the 256-bit
record identity, not by a fixed number of leaves in process memory.

The worker performs one durable initialization, leaf rebuild/split, or parent
merge per turn. Leaves use indexed head ranges and bounded native ID fetches.
Parents read only their 16 direct child summaries, with no native JSON scan.
Each summary retains at most 256 value hashes per supported field. No full tree
is loaded into memory. A complete parent may represent more than the leaf work
budget while its persisted evidence remains bounded. The worker drains ready
work across bounded turns and uses its existing idle polling interval.

A replacement or deletion invalidates its leaf and ancestors in the same
transaction as durable write admission. Completion settles those pending
counters only after native visibility verification. A replacement rebuilds
summaries, rather than trying to subtract values from a lossy hash sample.
Unchanged siblings retain their states. A type conflict in any child quarantines
that field in the parent; correcting it rebuilds the evidence from all children.

## Consistency and topology changes

All new writers must run this protocol. Do not mix worker/writer binary versions
or silently migrate namespaces without complete historical write tracking.
The existing fully-tracked namespace marker and explicit legacy refusal remain.

- Initialization locks a top-level metadata row and requires zero pending writes.
  It creates a dirty root at the current generation; it does not trust an old
  checkpoint as a complete adaptive manifest.
- Admissions and completions briefly lock that same root before updating the
  affected ancestor identities. There are at most 63 possible prefix lookups,
  independent of collection size; no raw scalar values enter the control DB.
- Splitting requires the exact claimed generation, zero pending writes and the
  current lease token. Creating all 16 children and changing the parent from a
  leaf to an internal node is one transaction. A stale split cannot publish.
- Parent publication validates the ordered, exhaustive set of 16 child
  identities and their current built generations, as well as its own generation,
  pending count, node kind and lease. Topology changes and publication take the
  same short root lock as writes. No such lock spans native I/O or summary merge.
- A root summary and the existing partition snapshot are published atomically.
  Pending/dirty roots remain unavailable. A child in one branch can still finish
  while an unrelated branch changes; that does not make the whole root current.
- Topology, dirty work and leases persist in PostgreSQL. Restart needs no memory
  cursor. Saved range state binds its prefix, leaf/internal kind, tenant,
  collection, partition and generation. Missing/noncanonical child evidence
  refuses aggregation. Automatic repair of corrupt topology is not implemented.

The in-memory sketch package exposes `MergeDisjoint` for this adapter. Its name
is a precondition: the adapter must prove the record ranges are disjoint and
complete. Repeated values across children are expected; merging the same record
population twice would incorrectly double occurrence counts.

## Enabling and testing

No new service, dependency or configuration flag. In the existing worker,
`NATIVE_RELATIONSHIP_SKETCH_REFRESH=1` now uses the adaptive path with the same
`NATIVE_RELATIONSHIP_SCOPES` and refresh interval. Without that flag the existing
prefix-based candidate publisher is unchanged. The older fixed-range one-turn
method remains for its regression/fault tests, not as the selected worker loop.
Do not run both summary implementations over the same namespace concurrently.

`DORIS_RELATIONSHIP_ADAPTIVE=1` enables the database-backed integration test;
`NATIVE_RELATIONSHIP_ADAPTIVE_REPORT` records its result. It uses synthetic data
and no model calls. Run in the native module against the isolated local fixture:

```sh
DORIS_RELATIONSHIP_ADAPTIVE=1 go test -race . \
  -run '^TestNativeAdaptiveRelationshipRanges$' -count=1 -v
```

## What remains before the scale/accuracy goal is met

1. **Field work partitioning:** 64 observed paths, 64-KiB records, 4-MiB saved
   states and the scalar-type restrictions remain prototype limits. A wide
   schema or one oversized record refuses; subdividing record IDs cannot solve
   those cases. Do not endlessly split on an unsupported field or invalid record.
2. **Collection and candidate integration:** these aggregates terminate at each
   of the 256 roots, not at a collection-wide candidate manifest. Add bounded
   field-indexed aggregation across roots, complete collection-version fencing,
   candidate lookup and approval/query integration. Do not flatten every
   partition/field into each model request.
3. **Discovery recall:** small-source/large-target hash-sample skew is unchanged.
   Add targeted membership/refinement and evaluate precision and recall before
   switching off the prefix sampler. A sketch alone does not prove a join.
4. **Contention and availability:** the root row is still a shared write gate for
   its subtree; writes now also update ancestor counters. Tree splitting bounds
   leaf reads, not root lock contention. Measure offered-load overhead, pending
   ages, hot-root freshness and scaling with workers/resources. A continuously
   changing root can remain unavailable even when its leaf rebuilds progress.
5. **Metadata lifecycle and capacity:** disk usage grows with nodes and fields.
   Coarsening empty ranges, tombstone/head reclamation, control-plane distribution,
   field working-set budgets, fairness across scopes and query-plan/physical-I/O
   validation are not qualified. The scheduler's filtered/sorted SQL is not a
   proof of constant scheduling work at large node counts.
6. **Failure and model testing:** add process-kill tests for the new split/merge
   transactions and retained mixed-load tests through the actual query path.
   Simulated lease expiry and restart are not OS-death qualification. The earlier
   unresolved accepted wrong model answer is still open.

## Verification

The initial adaptive integration run passed under the race detector (60.769 s).
It automatically split 2,049 records, matched an independent full-record sketch,
and checked path-local replacement/deletion, stale split/aggregate refusal,
lease takeover, restart with nested topology and missing/corrupt child refusal.
The nested split was explicitly exercised at the storage boundary; the first
oversized split was triggered by the real production work budget.

The expanded full native race suite passed in 272.689 s with authority,
relationship/answer-contract, collection discovery, field catalog, legacy
checkpoint and adaptive gates enabled. It includes a 9,003,490-byte range split,
two worker loops, and cross-child type quarantine/restoration. The final
post-split batch assertions were added after this suite was compiled and are
verified separately, not retroactively credited to it.

Retained reports:

- [Initial adaptive integration](../../tests/nativejson/testdata/measurements/native-adaptive-ranges-v2-initial.json)
  and [expanded adaptive integration](../../tests/nativejson/testdata/measurements/native-adaptive-ranges-v2-expanded.json).
  The largest initial leaf contained 151 records after splitting 2,049.
- [Existing checkpoint regression](../../tests/nativejson/testdata/measurements/native-adaptive-checkpoint-regression-v2.json),
  [scripted answer regression](../../tests/nativejson/testdata/measurements/native-adaptive-answer-regression-v2.json),
  and [collection-discovery regression](../../tests/nativejson/testdata/measurements/native-adaptive-discovery-regression-v2.json).
  The answer/discovery reports exercise the existing candidate path, not a new
  sketch-backed query pipeline or live-model accuracy.

The [final adaptive run](../../tests/nativejson/testdata/measurements/native-adaptive-ranges-v2-final.json)
passed in 76.088 s with the additional post-split batch test. It checks both
ancestor paths are pending before native submission, every counter settles
afterward, and the rebuilt root still matches the independent oracle.

Core sketch race tests passed in 4.866 s; native and core `go vet` passed. The
full native race suite with the replicated batch gate passed in 44.512 s on the
proper one-FE/three-BE fixture, including the existing batch crash/recovery tests.
Those tests do not qualify process death at the new tree split/merge boundaries.

The [verification record](../../tests/nativejson/testdata/measurements/native-adaptive-verification-v2.json)
retains enabled gates and run scopes. Disposable native test containers/volumes
were removed; generated native records are regenerable, reports remain in the
repository, and control PostgreSQL retains test namespace metadata. Existing
application containers and the shared replicated-test network were preserved.
