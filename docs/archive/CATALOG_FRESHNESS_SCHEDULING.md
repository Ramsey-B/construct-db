> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Catalog freshness under continuous updates

Successor: [independent freshness measurement and idle-queue cost](INDEPENDENT_FRESHNESS_AND_IDLE_QUEUES.md).
The historical writer-loop fractions below are not comparable to independent
sampling; that follow-up adds revision-level lag and stage-cost evidence.

Follow-up to [automatic partition growth](AUTONOMOUS_PARTITION_GROWTH.md).
This changes the isolated Go distributed candidate, not the public API backend.
No new service, embedding index, model, or larger engine budget is introduced.

## Scheduling change

The worker alternates one bounded profiling unit with a batch of at most sixteen
catalog steps. Previously, a catalog node waiting for a slice profile or child
reported that it had made progress merely because it updated its queue timestamp.
The batch could therefore spend all sixteen steps retrying blocked dependencies
before allowing the profiler to work on them.

A blocked node now rotates its queue position but reports no useful progress.
The batch stops, allowing the next profiling unit to run. Successfully rebuilt
nodes, split migrations and other useful catalog work retain bounded batching.
When neither path makes progress the existing polling interval applies. Rotating
blocked nodes prevents one collection from monopolizing the queue; this is not a
new global queue scan or an unbounded dependency search.

Publication still checks generation, incarnation and routing version under the
domain lock. Pending nodes expose no summary, sketches or pruning ranges. No stale
metadata is labeled current, and no query coverage checks are relaxed. Maintenance
still runs at most one concurrent bounded step in the existing worker process.

The load probe now reports catalog step/blocked/ready-attempt counts and elapsed
step time, plus separate profile-pending and catalog-pending observations. A ready
**attempt** is not necessarily a successful publication: a concurrent write can
invalidate it. These are qualification-only hooks, not scheduling inputs.

The native profiler also completes its bounded merge in the same turn that reads
the last missing unit, rather than re-claiming/re-planning the snapshot on another
turn just to discover that everything is cached. It still reads **at most one
physical file/delete unit per turn** and checkpoints that unit before merging.
Encountering a second missing unit yields; all existing source, generation, token,
byte, row and evidence-size limits remain. Crash-after-checkpoint recovery is
unchanged. A live regression checks both one-file immediate completion and a
two-changed-file replacement requiring exactly two turns, with exact live counts
and no retained reader pin.

## Regression discovered during verification

The [first catalog run](../../testdata/measurements/fileplane-catalog-yield-regression.json)
passed the new dependency-yield check but failed the pre-existing duplicate-key
JSON oracle. The native reader was returning immediately on `ErrIncomplete` and
its cache decoder required complete evidence. The SQL/page reader already kept
typed incomplete evidence and its reasons.

The native path now follows that same contract: rejected documents remain in
`records_seen`, are excluded from `records_profiled`, and retain the reason and
`coverage_complete=false` through cache decoding and merging. Invalid checksums,
source bindings and other errors still reject the evidence. An incomplete slice
cannot prove that an unobserved collection is absent, and compaction evidence
transfer still requires complete source coverage. The pre-existing incomplete-
coverage catalog oracle is retained rather than relaxing its expected behavior.

## Maintenance/admission race exposed by faster scheduling

The [first mixed run](../../testdata/measurements/fileplane-catalog-yield-load.json)
stalled after its automatic split. Read-only inspection found complete catalog
and profile jobs, sixteen queued maintenance entries and an unfinished admission
for `load-write-12`, with no prepared physical intent. The disposable runner was
stopped after 340 seconds; this is a failed run, not a freshness measurement.
Database, bucket and query-engine containers were left running.

The reservation query combined `FOR UPDATE` on the domain with `NOT EXISTS` checks
on admissions/intents. At READ COMMITTED, those checks can use a statement snapshot
from before the lock wait. An admission commits a separate row while holding the
domain lock, without necessarily modifying the domain tuple. Maintenance could
therefore miss the newly committed admission, reserve a rewrite, and invalidate
that writer's immutable base. Retrying against a changed base cannot reconcile
its saved digest; the remaining admission then prevents further maintenance.

Reservation now acquires and validates the domain lock first, then checks pending
admissions/intents in a **new statement** while still holding it. The new regression
holds the domain lock, observes maintenance actually waiting for it, commits a
valid admission, and verifies that maintenance refuses to reserve, preserves its
queue, and lets the writer finish with its original plan. It does not delete or
rebase uncertain admissions. The mixed probe now bounds each write/retry interval
to fifteen seconds and logs bounded worker errors so another stall fails promptly.

## Qualification

Use fresh report names, the isolated `colima-json-qualification` Docker context,
and unchanged engine resource limits:

```sh
go run ./cmd/distributed-qualify -mode fileplane-catalog -disposable \
  -output testdata/measurements/new-catalog-yield-regression.json
go run ./cmd/distributed-qualify -mode fileplane-profile-load -disposable \
  -output testdata/measurements/new-catalog-yield-load.json
go run ./cmd/distributed-qualify -mode fileplane-profile-units -disposable \
  -output testdata/measurements/new-catalog-yield-units.json
```

The workload uses the same 4,096 records, two sixty-second write phases, exact
current joins, historical counts, raw-byte revisions, autonomous maintenance and
final catalog convergence as the prior pressure-split measurements. No model is
called. Results below are local correctness/cost observations, not production SLOs.

The [catalog regression](../../testdata/measurements/fileplane-catalog-yield-regression-fixed.json)
passes eighteen groups, including blocked-node yielding, stale-publication fences,
split recovery, incomplete JSON coverage, schema deletion and bounded index work.
That run used runner image
`sha256:59fe4be0c20faf3da211896c8cc9894da174032999df79da2b6cc02de69e04bc`.
The [native-unit regression](../../testdata/measurements/fileplane-catalog-yield-units-final.json)
passes ten groups after the reservation fix, including the forced admission race,
process-death recovery, zero-read compaction evidence reuse and wide-record splitting.
Its runner is
`sha256:368ee8a24a1c51ff461e8ce57cdeb1a691d9462e7b3bb75d8f9854b734afe23c`.
Root tests/vet and nested file-plane race tests/vet pass. Build-cache cleanup was
limited to inspected disposable runner layers/contexts; no database or bucket data
was removed, and engine resources were not enlarged or restarted.

The [first completed mixed run](../../testdata/measurements/fileplane-catalog-yield-load-fixed.json)
includes yielding and the admission fix but not terminal-turn fusion. It passes
all exactness checks with one automatic split and 22/22 compactions carrying
evidence. At one attempted write per second it completes 59 writes, misses one
cadence slot, returns 63 exact fresh joins with one explicit refusal, and preserves
64 exact historical counts. Catalog readiness improves to 24/182 observations
(13.2%), but profiling is still pending in 154 observations. It reads 37,431 data
rows, with 1,663-ms write p95 and 486-ms fresh-query p95. This is not a satisfactory
freshness/latency result; it motivated removing the unnecessary terminal turn.

### Same-turn terminal publication

The [native-unit run](../../testdata/measurements/fileplane-catalog-terminal-units.json)
passes eleven groups, including the explicit one-unit-per-turn test. The first
[mixed run](../../testdata/measurements/fileplane-catalog-terminal-load.json) also passes
all exactness checks. At one attempted write per second:

| Measurement | Previous pressure-split repeat | Yielding + same-turn finish |
| --- | --- | --- |
| Catalog ready observations | 5 / 195 (2.6%) | 24 / 164 (14.6%) |
| Completed writes / missed slots | 60 / 0 | 59 / 1 |
| Write p95 | 1,477 ms | 1,705 ms |
| Fresh-query p95 | 442 ms | 487 ms |
| Exact fresh queries / refusals | 63 / 2 | 63 / 3 |
| Exact historical counts | 65 | 66 |
| Profiling data rows read during load | 41,034 | 33,827 |

The comparison is to the [previous repeated pressure-split run](../../testdata/measurements/fileplane-pressure-split-load-repeat.json).
The new run has one automatic split and 22 compactions, all preserving evidence.
Baseline profiling remains one data-row pass. The longest observed unready interval
is 15,898 ms, versus 34,606 ms in that previous run. However, profiling is still
pending in 132/164 observations. This is a modest freshness improvement, **not** a
latency win or adequate sustained freshness.

Sampling occurs in the writer's test loop, so delayed writes affect which instants
are observed; these fractions are not independent wall-clock availability estimates.
Queries are closed-loop and have explicit refusals. A successful report means the
admitted answers matched the exact oracles, not that the offered load met an SLO.
The final runner is
`sha256:500e5772840dfe3b4167767b0eb295166e2063e7c9227cc0989e9659235b359c`.

The [repeat on the same runner](../../testdata/measurements/fileplane-catalog-terminal-load-repeat.json)
also passes exactness, with one automatic split and 22/22 compaction profiles
preserved. Its one-second phase completes 58 writes and misses two slots. Catalog
readiness is 32/171 observations (18.7%), with a 7,347-ms longest observed unready
interval. It reads 33,336 data rows during load (33,581 including final drain),
returns 59 exact fresh joins with five explicit refusals, and preserves 64 exact
historical counts. Write p95 is 1,504 ms; fresh-query p95 is 517 ms. The complete
current catalog converges after writes stop, with exact raw revision and count
checks. Across the two runs, the measured readiness gain is real but modest and
offered-write cadence still fails. **This is not a throughput/freshness pass.**

On the final runner, the [catalog regression](../../testdata/measurements/fileplane-catalog-terminal-regression.json)
passes all eighteen groups again, and the [raw relational regression](../../testdata/measurements/fileplane-catalog-terminal-relational.json)
passes five groups covering IT/commerce joins, arrays, duplicate/orphan/tenant
semantics, current/pinned views and explicit mixed-type refusal.
The [selected-column relational regression](../../testdata/measurements/fileplane-catalog-terminal-projected.json)
also passes all thirteen groups, including split/rebuild survival, cross-leaf
joins, exact raw hydration, coverage rollback, tenant isolation and budget refusal.

## Remaining gates

This fixes wasted scheduling work, not arbitrary scale. The candidate still has
bounded profiling/schema budgets, physical-domain writer serialization, a limited
synchronous query scope and no general large-scope join/aggregate coordinator.
Long-running heterogeneous/schema-changing workloads, concurrent hot partitions,
independent-domain placement, retention and held-out natural-language accuracy
remain required before production promotion or any 50-TB claim.

Next freshness work should measure per-generation publication lag independently
of the writer loop and attribute profile time to metadata planning, raw decoding,
evidence merging and lock waits before changing more scheduling knobs. Stable
structural metadata and source-versioned value statistics may need different
refresh policies; any older metadata must remain a labeled planning hint, never
current evidence for pruning or exact counts. Broad joins/aggregates and physical-
domain placement remain separate architectural work, not solved by these changes.
