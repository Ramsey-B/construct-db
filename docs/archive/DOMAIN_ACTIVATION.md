> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Verified domain activation and the measured file-growth blocker

Implemented in the Go distributed qualification candidate (`tests/fileplane`),
not the production HTTP API. No new service, embedding, model call or higher
scan/memory limit is required. This completes a bounded correctness step, **not
production capacity qualification**.

Follow-up: [automatic migration packing](MIGRATION_PACKING.md) now passes the raw
copy/read ladder through 4,096 records and recovers interrupted native rewrites.
The historical 512-record failure below is retained.
[Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) now also passes
complete catalogs, activation and exact cross-child queries at 4,096 records;
production capacity remains unqualified.

## Atomic switch

`ActivateDomainMigration(ctx, job)` locks the source and two children in namespace
order, then the query space and migration job. A ten-second deadline bounds the
attempt, including lock acquisition. It refuses unless:

- Initial copy finished, no batch/source read is unresolved, and the indexed
  dirty queue is empty under the source publication lock.
- The current complete ownership map still matches enrollment, the children
  retain their exact private claims, and replacing the parent produces a complete
  disjoint map within the existing 64-domain cap.
- None of the three domains has an active operation, an admission without a
  receipt, or an unclosed file intent. Indexed existence probes include
  logical-only admissions, which need not have a physical active operation.
- Published raw/items pairs exist; compatible collection/projection registries
  and publication-generation-bound coverage counters show complete projection
  coverage. Child live counts sum to the source per collection.
- Both child catalogs have ready, complete roots for every registered collection,
  with the correct scope/version/limits and record counts matching coverage.
  Pending routing/catalog splits refuse activation.

The transaction fences all three writer epochs and the migration worker token,
replaces only the parent membership, updates the ownership digest, and stores an
`activated` phase plus a durable `DomainActivation` receipt. Repeating the call
returns the original receipt, even after a later split changes current placement.

Correctness does not come from counts alone: the initial indexed traversal and
transactional dirty queue cover every source identity, and each acknowledged
batch has already verified exact child head identity, revision, hash, length and
deletion state. Counters add a cheap consistency/coverage check. No raw scan,
all-head comparison or engine request runs inside the activation transaction.

A writer publishing before the switch leaves dirty work and prevents activation.
A writer arriving behind the cutover lock sees retired ownership/changed epoch
and must reroute. Pending admissions prevent cutting over an unresolved earlier
writer. Collection registration now shares this domain lock as well.

Parent tables, claims and reader pins are retained. Existing prepared queries
continue using their historical ownership/source vector; new queries resolve the
children and execute global joins in Trino. This is still a pinned vector, not a
globally atomic snapshot across independently written domains.

Fresh targets get complete zero-record catalog roots at enrollment. Subsequent
writes invalidate them normally. This supports a collection with no records in
one child without treating missing metadata as evidence. An **entirely empty
physical child without a published snapshot pair still refuses activation**.

## Autonomous operation

After explicit enrollment, the existing worker can perform copying, catch-up,
child profiling and activation without manual step calls:

```sh
FILEPLANE_MIGRATION=your-enrolled-job-id FILEPLANE_MIGRATION_ACTIVATE=1 \
  docker --context colima-json-qualification compose \
  -f tests/fileplane/compose.yaml --profile migration up -d migration-worker
```

The Go entry point is `RunDomainMigrationWithActivation`. The default environment
value is `0`, preserving copy-only operation for existing jobs. Refused readiness
is retried; evidence is never bypassed. Activated copy workers become read-only
idle pollers. This does not automatically choose a split or provision children.
The optional error callback may be invoked by concurrent profiling workers.

## Measured scaling boundary

[The growth probe](../../testdata/measurements/fileplane-migration-growth-initial.json)
uses actual raw writes and the actual migration worker, one source slice, two
fresh children, 64-record batches, and **no compaction**:

| Source records | Raw body bytes | Copy batches | Child raw files observed | Point read |
| --- | ---: | ---: | --- | --- |
| 128 | 8,484 | 2 | 4 / 2 | Passed |
| 256 | 17,188 | 4 | 6 / 4 | Passed |
| 512 | 34,596 | 8 | 8 / at least 9 | Refused before engine |

The over-budget inventory stops at the ninth file; it is not a complete file
count. The ladder stops at the first refusal, so 1,024 records were not tested.
Timings are tiny local probe timings, not sustainable throughput measurements.
The test passing means it identified and verified the fail-closed boundary;
`scale_qualified` remains false.

The limit is **file amplification**, not JSON volume or an Iceberg row-count
limit. Each small copy publication adds files, including equality-delete work.
At this layout, a handful of batches exhausts the eight-file-per-slice budget.
The replacement-heavy activation fixture also hit that limit on its source;
its initial failed report is retained. Explicit bounded source rebuilding is
used in the cutover correctness fixture, not disguised as autonomous capacity.

## Follow-up implementation sequence

1. **Implemented in the bounded candidate:** make migration destination packing/compaction autonomous and crash-safe,
   with pre-publication file/byte headroom admission. Trigger while the existing
   bounded rewrite can still admit its inputs, not after exceeding its budget.
   Preserve logical heads, exact raw bytes, projection coverage and old pins.
2. **Implemented for qualified recovery paths:** persist maintenance operation/base/epoch and outcomes alongside job progress.
   Unknown engine/commit outcomes retain protection and reconcile before retry;
   never guess completion or rebase an uncertain rewrite.
3. Control both source write file growth and child copy amplification. Consider
   packed/file-oriented initial-copy units separately from revision-aware
   catch-up, without dropping deletion or dedup semantics.
4. Repeat the ladder through and beyond the observed boundary, including
   sustained concurrent mutations, repeated migrations, pinned joins/aggregates,
   crash recovery, IO amplification and retained-object growth. Require measured
   catch-up headroom over admitted ingest rate.

Do not add tools or simply increase scan limits to claim this is solved. Native
metadata growth, old-parent reclamation, automatic placement, the 64-domain map,
wide/type-diverse automatic projections and durable broad-query jobs remain
separate scale gates. Concurrent jobs in one space are currently bound to the
same original map: another cutover makes stale jobs refuse; coordinated rebasing
or admission serialization is not implemented.

## Reproduce

```sh
go run ./cmd/distributed-qualify -mode fileplane-activation -disposable \
  -output testdata/measurements/new-activation-run.json
go run ./cmd/distributed-qualify -mode fileplane-migration-growth -disposable \
  -output testdata/measurements/new-migration-growth-run.json
```

Use a new output filename each time. Preserve failures and engine lifetime
memory history; neither restarting engines nor deleting evidence qualifies a fix.

## Qualification results

[Final activation report](../../testdata/measurements/fileplane-activation-final.json):
17 live check groups pass, including interrupted-transaction rollback, a real
writer blocked behind cutover, unresolved logical-only admission refusal,
unready/stale/incomplete child evidence refusal, durable activation retries,
historical raw results, cross-child joins, and a second autonomous split with
an exact three-domain related-record count. All fixture reader pins are released.
The final first-job phase is `activated`; no model was called.

Compatibility checks also pass:

- [Admission/recovery](../../testdata/measurements/fileplane-activation-admission-regression.json): 9 checks.
- [Ownership/pins](../../testdata/measurements/fileplane-activation-ownership-regression.json): 8 checks.
- [Projected filters/joins/counts](../../testdata/measurements/fileplane-activation-projected-regression.json): 13 checks.
- [Federated execution](../../testdata/measurements/fileplane-activation-federated-regression.json): 7 checks.

Root tests/vet and nested race tests/vet pass. Engines were not restarted, resource
limits were not increased, and their lifetime memory peak remains 91.71% against
the existing 95% gate. Only the disposable runner image and inspected rebuildable
compilation cache were replaced/reclaimed; stored data and reports were retained.

Earlier failures remain available: the
[initial run](../../testdata/measurements/fileplane-activation-initial.json) exposed the
source file budget; the
[next run](../../testdata/measurements/fileplane-activation-rebuild.json) correctly
rejected a test proposal using unsupported right-side filtering. The fixture was
corrected to the supported left-filter/right-record semi-join contract without
weakening compiler validation. Neither the passing correctness suite nor the
growth probe claims production capacity or new LLM accuracy.
