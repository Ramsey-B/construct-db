> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Pinned profiling plans and write-tail attribution

Successor: [optimistic slice repair](OPTIMISTIC_SLICE_REPAIR.md) allows unrelated
writes during private staging, with one exclusive fallback on a publication
conflict. This partially narrows exclusion; it does not resolve busy-domain or
hot-slice maintenance capacity. The measurements below predate that change.

Follow-up to [independent freshness and idle queues](INDEPENDENT_FRESHNESS_AND_IDLE_QUEUES.md).
This changes the isolated distributed Go candidate, not the public API backend.
It adds no service or model and raises no resource, file, row, or evidence limits.

## Reuse only within a pinned attempt

Previously every native profiling turn rebuilt the same partition inventory and
Iceberg scan plan, even while continuing one unfinished pinned attempt. The prior
one-update-per-second runs spent about 6.82–7.21 seconds on these two stages.

Each automatic worker now owns one in-memory plan entry. Its key binds namespace,
tenant, slice, historical prefix, durable reader identity, profile generation,
both metadata locations, both snapshot IDs and route version. Claim tokens still
rotate on every turn and remain publication fences; they do not identify a
different source when the durable attempt is unchanged.

Before a cache lookup, the worker still claims under the existing session/domain
locks, checks that the profile generation is pending, and resolves the historical
route. A superseded generation clears the entry and follows ordinary fenced pin
cleanup. Any changed binding replaces the entry; an idle worker clears it. A
restart has an empty cache and rebuilds the plan from the durable attempt and pin.
Cached plans are not durable checkpoints or evidence of successful publication.

A cache miss runs the original inventory and scan-plan checks, including dangling
equality deletes and exact file coverage. Inventory retains its admitted immutable
table metadata so task planning need not fetch/parse the same metadata object a
second time. The source location, schema and snapshot are checked before reuse.
The original limits remain: one-MiB table metadata, one-MiB metadata-planning reads
per pass, at most eight physical input files and four MiB compressed data. These
are input bounds, not an assertion that decoded Go heap equals input byte size.

The cache stores metadata and file descriptors only, not data-file contents, sketches,
connections or additional pins. It has one entry per worker, not one per record,
snapshot history or tenant. It is worker-local and used serially. Native reading
still admits at most one physical file/delete unit per turn, checkpoints durable
evidence before merging, and publishes only through the existing fences.

## Write-stage measurements

The ordinary `WriteCollection` path supplies no observer. The load qualification
uses an optional wall-time callback around admission budgets, admission, raw/items
recovery, preparation, commits, publication and receipt recovery. The fixture also
records base lookup, explicit retry waits, lifecycle closure, attempt counts and
backpressure/admission retry counts. At most 64 per-write traces are retained per
phase, with revision numbers and timings only—no raw JSON, credentials or keys.

`write_total` includes its inner write stages. `total_with_retries_and_close`
includes all attempts, explicit sleeps and lifecycle closure. Do not sum these
nested totals with their components. Measurements include scheduling, connection
and lock waits; they are not CPU samples. These observations do not change retry
semantics, backpressure thresholds, operation identities or uncertain-write rules.

## Correctness qualification

### Closing a maintenance scheduling gap

The new traces identify explicit admission backpressure as the main component of
the slowest writes. A separate scheduling gap was visible in the worker: the
maintenance goroutine reserved a write-blocking rewrite, returned, and depended
on the parent finishing a profile/catalog turn before it could execute the job.

An automatic maintenance turn now runs at most two existing fenced steps. After
the first reports progress, an indexed check for a durable reservation permits
one immediate continuation. That step reclaims/revalidates the job token, source
and pin through the original code. Errors stop the turn and preserve recovery
state. There is still only one maintenance goroutine and one profile/catalog
turn in flight; the existing 30-second context covers both maintenance steps.
This is not an unbounded queue drain or permission to admit writes during repair.

### Tests

The [native-unit run](../../testdata/measurements/fileplane-pinned-plan-units.json) passes
thirteen groups. The new regression shows that the second physical unit of an
attempt needs no new inventory or task plan. It then supersedes an unfinished
attempt, proves its cache is cleared, verifies the replacement replans, and checks
the exact live count and removal of a field belonging only to the old revision.
Other groups retain crash-after-checkpoint recovery, replacement/delete coverage,
compaction carry, writer/maintenance fencing and wide-document byte splitting.

Unit tests vary every cache-binding component independently and verify that
rotating a claim token alone does not invalidate an unchanged durable attempt.
Root tests/vet and nested file-plane race tests/vet pass.

The [combined native-unit run](../../testdata/measurements/fileplane-pinned-plan-continuation-units.json)
passes fourteen groups. Its added check proves a new reservation reaches the
rewrite preparation hook in the same automatic turn. An injected failure leaves
the source pin/reservation intact and still backpressures writers; resuming then
completes exactly one split and drains the job. Existing separate-step crash
tests still exercise intermediate recovery states through the same fenced steps.

## Plan-only measurements

The [first load run](../../testdata/measurements/fileplane-pinned-plan-load.json) and
[repeat](../../testdata/measurements/fileplane-pinned-plan-load-repeat.json), before the
maintenance-continuation change, both complete 60 offered writes with no missed
slots in the one-second phase. Both retain the exact current/historical query,
raw-byte and final-profile oracles; they are not general model-accuracy tests.

Inventory/task-plan time falls from 6.82–7.21 seconds in the previous two runs to
2.06 and 2.17 seconds, respectively. The runs need 74/75 plans and report 116/118
same-attempt cache hits. Write p95 is 931/783 ms; ready-catalog observations are
75.5%/76.4%, with 58/60 and 57/60 acknowledged revisions observed ready. Explicit
fresh-query refusals remain (three and one). This is a planning-cost improvement,
not uninterrupted freshness or a new proven capacity ceiling.

The first run's slowest write is 1,563 ms: 45 backpressure retries account for
1,143 ms of explicit retry waits. In the repeat, the slowest write is 1,158 ms,
including 813 ms waiting between 32 backpressure rejections. Ordinary successful
write work on those operations is about 308 ms. This distinguishes rejection/
retry delay from normal write execution, but does not on its own divide repair
time into scheduling, rewrite, adoption and cleanup costs.

These two runs use runner
`sha256:6e05d46858e26fa8d1a9a6a6f364e5f92becb7dbd57fa39b611a9bc633c3d340`.

## Combined continuation measurement

The [first combined run](../../testdata/measurements/fileplane-pinned-plan-continuation-load.json)
completes 60 writes with no missed slots, 795-ms write p95 and 1,296-ms maximum.
It returns 66 exact fresh joins with three explicit refusals, plus 69 exact
historical counts. Catalog readiness is 462/600 observations (77%); 58/60
acknowledged revisions are observed ready after ACK, with 540-ms lag p95. The
longest observed unready interval is 1,699 ms. Inventory/planning total 2.03 s,
with 75 plans and 118 cache hits.

There is one automatic split and 22 compactions; all 22 preserve complete
profiling evidence. The run reads 33,829 data-file rows during the high-rate phase.
The slowest write still spends 895 ms waiting between 34 backpressure rejections
and one admission retry. The deterministic test proves removal of the scheduling
gap, but these short, variable runs do **not** establish a consistent tail-latency
win from continuation alone. Backpressure remains an architectural constraint.

The [combined repeat](../../testdata/measurements/fileplane-pinned-plan-continuation-load-repeat.json)
again completes 60 writes with no missed slots. Write p95 is 875 ms, but maximum
latency is **1,680 ms**, worse than either plan-only maximum. Its slowest write
spends 1,334 ms in retry waits (51 backpressure rejections and one admission retry).
This reinforces the distinction between removing a provable scheduling gap and
demonstrating a tail-latency improvement: the latter is **not established**.
Inventory/planning remains low at 2.17 s (74 plans, 117 hits). It returns 63 exact
fresh joins with five explicit refusals and 68 exact historical counts. Readiness
is 451/600 observations (75.2%); 58/60 revisions are observed ready after ACK.
All 22 compactions again preserve profiling evidence. These results do not
justify claiming uninterrupted catalog availability or production scale.

The combined runner is
`sha256:ead725cdc832b2e2e1d2c99ee30148e8aeba46c3345d67808d301ce3908f97d0`.
Its [catalog regression](../../testdata/measurements/fileplane-pinned-plan-catalog.json)
passes eighteen groups and [profile-job regression](../../testdata/measurements/fileplane-pinned-plan-profile-jobs.json)
passes fourteen groups, including generation/incarnation fencing, incomplete
evidence, uncertain-query pins and legacy checkpoint/summary recovery. The
[growth run](../../testdata/measurements/fileplane-pinned-plan-growth.json) passes seven
groups: real process deaths around split publication, continued ingestion to
12,288 records, exact array-filtered counts and cross-collection raw joins,
historical/current replacement/delete behavior, original inventory budgets and
pin cleanup. Its elapsed test time is 106.95 seconds; this is a correctness run,
not a new production throughput qualification.
All runs use the same engine/container resource limits. Cleanup removes only
inspected rebuildable runner caches; no database/bucket data or service containers
are deleted or restarted.

## Scale boundaries

The cache reduces repeated planning; it does not remove per-source planning cost,
the one-hot-key/domain write serialization limit, metadata growth limits or query
admission bounds. Short 4,096-record runs cannot establish 50-TB capacity or LLM
accuracy. Keep exact-answer and raw-byte oracles, explicit refusals and measured
freshness while increasing independent keys/domains and query concurrency.

Use the per-write traces to distinguish maintenance/backpressure delays from
ordinary commit/publication cost before changing write scheduling. In particular,
do not raise file limits or relax admission merely to hide a maintenance stall.

The next architecture gate is maintenance/write exclusion: a repair currently
reserves the whole physical domain and rejects ordinary writes until repair and
cleanup complete. Faster polling or cached plans cannot remove that exclusion.
Measure admission delay and accepted throughput across independent keys/domains
and larger batches next, alongside concurrent exact joins/aggregates. If hot-domain
throughput is insufficient, design online repair with concurrent-write capture
and fenced reconciliation, or durable batched admission, before further tuning.
Neither is implemented by this change; neither may acknowledge data before its
required durability or silently query stale/partial views.
