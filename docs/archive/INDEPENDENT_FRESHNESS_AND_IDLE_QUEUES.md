> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Independent freshness measurement and idle-queue cost

Successor: [pinned profiling plans and write-tail attribution](PINNED_PROFILE_PLANNING.md).

This is a follow-up to [catalog scheduling](CATALOG_FRESHNESS_SCHEDULING.md)
in the isolated distributed Go candidate, not a production-capacity claim or a
change to the public API backend. No new service, model, embedding store, larger
engine allocation, or weaker correctness limit is introduced.

## Measurement contract

The old writer-loop readiness samples missed the time spent inside slow writes.
They are retained in historical reports, but must not be compared directly with
the new independent sampler's fractions.

The new qualification sampler runs every 100 ms independently of writes, with
at most 1,024 observations and a two-second deadline per SQL read. It reads the
hot record's current revision and profile/catalog readiness in one PostgreSQL
statement snapshot. Version 2 additionally counts queued catalog splits as
pending. It reports observation gaps and SQL latency, rather than pretending
the scheduler always samples exactly on time. Errors fail the qualification.

Each acknowledged revision is classified as observed current/ready after ACK,
ready only in a sample begun before ACK, or never observed ready during the load
window. A newer ready revision never credits a superseded revision. Latency is
ACK to completion of the first qualifying observation, **not** the internal
publication timestamp. Unobserved revisions may have had short ready windows
between samples; they are not assigned an invented zero latency. The last write
can be censored by the end of the load window. Post-write convergence is reported
separately. Readiness is metadata readiness, not an assertion that every query is
admissible or that the metadata is complete for every possible JSON shape.

Qualification-only profiling hooks measure bounded counts, total wall time and
maximum wall time for queue probes, claim/session locking, inventory, planning,
object fetch/validation, decoding/profiling/encoding, cached-evidence decoding,
merge and publication. Wall time includes waits. Total-step and total-unit timers
contain other stages and must not be added to them as exclusive costs. Nil hooks
do not persist telemetry or influence scheduling.

## Evidence-driven scheduling change

The [instrumented baseline](../../testdata/measurements/fileplane-independent-freshness-baseline.json)
passes the exactness checks but misses 8 of 60 offered one-second write slots.
During the ten-second-cadence phase, claim work takes 27.09 seconds across 1,525
calls; actual native decoding/profiling/encoding takes 2.20 seconds. During the
one-second phase, claims take 18.45 seconds and catalog steps take 20.48 seconds.
These are wall-time costs under the fixture, not CPU measurements or proof that
claim overhead is the only scaling bottleneck.

The worker now probes indexed queue eligibility before opening the profile
session fence or claim transaction. Catalog polling uses one statement to probe
split, empty-node, retry and pending queues, and enters only eligible existing
operations. Existing partial indexes cover these predicates. No metadata payloads
or raw objects are read by the probes, and no schema migration is needed.

The probe is a scheduling hint only. A positive result still goes through the
original authoritative re-read, locks, token/generation/incarnation checks and
publication fences. A negative result defers newly arriving work until another
poll; it is never cached, used as pruning evidence, or used to release a pin.
Unfinished attempts and supported legacy-evidence upgrades remain eligible.

## Regression and readiness-race correction

The [first unit run](../../testdata/measurements/fileplane-idle-queue-units.json) passes
the new idle-lock regression, crash recovery, exact replacement/deletion,
compaction carry and type-drift refusal checks. It fails the final wide-document
split check because the test helper can stop the worker before catalog convergence.
The failed artifact is retained.

The helper previously read profile/catalog jobs and maintenance in separate SQL
statements. A split between those snapshots could make both reads appear empty
even though no single quiescent state existed. It now reads all queues and refusals
in one statement and includes outstanding catalog splits. No answer oracle or
readiness requirement was relaxed.

The live idle-lock regression holds the domain's writer lock while both queues
are empty. Both polls must finish without waiting on that lock, and the profiler
must not enter its session fence or claim transaction. A subsequent real write
must be discovered by the automatic worker and converge to complete evidence.

## Measured results

The [corrected native-unit run](../../testdata/measurements/fileplane-idle-queue-units-fixed.json)
passes all twelve check groups. Root-module and nested file-plane race tests and
`go vet` also pass. The [first completed load run](../../testdata/measurements/fileplane-idle-queue-load.json)
passes all exactness checks with unchanged engine resources and no model calls.
The [catalog regression](../../testdata/measurements/fileplane-idle-queue-catalog.json)
passes eighteen groups, including generation/incarnation fencing, sparse splits,
explicit incomplete coverage and indexed metadata checks. The
[profile-job regression](../../testdata/measurements/fileplane-idle-queue-profile-jobs.json)
passes fourteen groups, including actual process deaths, uncertain-query pin
retention, legacy refusal recovery and automatic legacy-summary upgrades.

| One-second write cadence | Instrumented baseline | Indexed queue probes |
| --- | ---: | ---: |
| Completed writes / missed slots | 52 / 8 | 59 / 1 |
| Write p95 | 2,100 ms | 976 ms |
| Fresh-query p95 | 813 ms | 539 ms |
| Exact fresh joins / explicit refusals | 52 / 6 | 64 / 0 |
| Exact historical counts | 58 | 64 |
| Profile claim calls | 1,378 | 191 |
| Profile claim wall time | 18.45 s | 1.52 s |
| All profile-step wall time | 34.00 s | 17.68 s |
| Catalog-step wall time | 20.48 s | 3.69 s |

The changed probe reports 601 independent observations: 416 current/ready
(69.2%). It observes 56 of 59 acknowledged revisions ready after ACK; three are
not observed ready within the load window. Observed-revision lag p95 is 570 ms,
the longest observed unready interval is 1,800 ms, and the maximum sampling gap
is 212 ms. A final write can be censored by the load-window boundary. Post-write
drain is 55 ms. These figures do not meet an unstated universal freshness SLO.

The [repeat run](../../testdata/measurements/fileplane-idle-queue-load-repeat.json)
completes 60 writes with zero missed slots, 798-ms write p95 and 459-ms fresh-query
p95. It returns 66 exact fresh joins with two explicit refusals and 68 exact
historical counts. Claim time is 1.55 s, all profile-step time 16.62 s and catalog
time 3.38 s. The sampler observes 427/599 ready states (71.3%), and 58/60 revisions
ready after ACK, with 529-ms observed-revision lag p95. Two revisions are not
observed ready; the longest observed unready interval is 1,599 ms. Thus the
overhead reduction repeats, but uninterrupted current-metadata availability does
not. Both runs make one automatic split and 22 compactions, all carrying evidence.

Both successful runs and the corrected unit suite use runner
`sha256:114252f3d807d5bf6ef1fd90cde4b8d7d9d167947327bfb8c9974e3cdac2e74e`.
Cleanup only removed inspected disposable runner build layers/contexts, which can
be rebuilt; no database/bucket data or service containers were removed or restarted.

The baseline used sampler v1; the changed run uses v2, which additionally marks
queued catalog splits pending. Do not present their readiness fractions as a
strict apples-to-apples percentage improvement. Stage costs and write/query
measurements retain their meanings, although ordinary workload variability and
the corrected drain helper still apply. Closed-loop clients completed more
queries in the faster run, so total query count is not held constant across runs
even though query-client concurrency is unchanged.

In the ten-second-cadence phase, claim calls fall from 1,525 to 16 and claim wall
time from 27.09 s to 0.154 s. Catalog wall time falls from 20.39 s to 2.109 s.
Native profiling still reads 22,538 data-file rows in each run: the improvement
does not come from dropping data or weakening profiling coverage.

In the higher-rate run, inventory and native task planning now total about
7.21 seconds, versus 3.54 seconds decoding/profiling/encoding and 1.52 seconds
claiming. These identify the next profiling path to investigate: repeated
immutable metadata/manifest reads for the same pinned attempt. Any reuse must
remain source-bound, bounded in memory, and preserve dangling-delete inventory
checks and snapshot pinning. The write tail also needs attribution across
ordinary publication and autonomous maintenance; eliminating idle polling does
not establish which component now limits accepted writes.

## Remaining scale gates

This workload is still 4,096 records, one hot key, two collections, short runs and
closed-loop query clients. It does not demonstrate large-tenant throughput,
multi-domain fairness, arbitrary joins, model accuracy, or 50-TB operation.
Per-domain polling also still has a cost even when each probe is cheap; assigned-
domain growth needs its own measurement rather than extrapolating one namespace.

After this overhead fix, use the stage evidence to choose the next bottleneck,
not larger limits. Require repeated runs with no missed offered write slots,
explicit acceptable revision freshness and exact answer oracles. Then increase
independent keys, domains, data volume and query concurrency separately. Retain
explicit refusals, admission limits, historical pins and raw-byte checks at each
step. If incremental profiling cannot keep up, separate versioned structural
planning hints from current statistics; older hints must never authorize current
pruning, counts or join coverage.
