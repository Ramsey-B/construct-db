> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded waiting lanes and backend-capacity qualification

2026-09-29. Follow-up to [shared submission admission](NATIVE_SUBMISSION_ADMISSION.md).
This is still an isolated native-engine candidate, not a production/API migration.

Follow-up: [protected background capacity](NATIVE_PROTECTED_MAINTENANCE.md) adds
opt-in reserved recovery/expansion slots. The fixed-four-slot added-CPU comparison
also fails convergence; targeted crash/queue tests pass. See that report for the
new policy's separate load evidence and current next steps. Results below remain
historical, not a general scaling verdict.

## Implemented

The original `try` policy makes callers compete for any free slot and immediately
returns backpressure when none is available. Under sixteen writers it generated
97,328 copying-phase retries in one run and maximum acknowledgment gaps of 14–19 s.

New opt-in `fair` mode reserves one of a bounded set of PostgreSQL waiting seats,
assigns arrivals cyclically to native submission lanes, and waits on that lane's
row lock. A short allocator transaction ends before waiting. Slots and seats hold
no JSON or per-request history; they are reused. Cancellation/connection death
rolls back their locks. Normal native visibility and token-fenced acknowledgment
remain mandatory. Admission never acknowledges queued work.

This is **lane-based contention control, not strict global FIFO, tenant fairness,
or a starvation-free latency SLA**. Assignment and arrival at the lock can reorder;
a slow lane can have waiters while another lane is free. Recovery probes slots
nonblockingly and does not reserve foreground seats, so an autonomous worker can
continue maintenance when write capacity is full. Both paths still share the same
native slot limit. Orphan native operations after network loss remain outside the
cooperative cap, as before.

Waiting transactions use a separate, bounded, caller-owned PostgreSQL connection
pool. They cannot consume the control connections needed to finish writes. A
random advisory-lock probe verifies that admission and control connections target
the same PostgreSQL database, without privileged server-identity access. Bootstrap
refuses a missing pool or split database; live connection rebinding is refused.

Foreground connection acquisition, seat reservation, lane allocation and slot
waiting share a ten-second wait context. Transaction startup itself uses the caller
context, so ten seconds is **not a hard end-to-end admission deadline** under a
stalled database. The slot-holding transaction must outlive that short wait context
after a slot is acquired. A full
seat set or expired admission wait returns retryable backpressure before admission.
Recovery connection acquisition is limited to 100 ms. Caller/HTTP concurrency must
still be bounded: this is not a bound on all upstream callers waiting to obtain a
driver connection. Production clients need bounded backoff on refusal, not a
20-ms retry storm outside the waiting-seat budget.
Database/server-pool connection capacity must also leave room for completion;
separate Go connection pools cannot reserve capacity in an undersized external
transaction-pooling proxy. That deployment configuration is not qualified here.

Provision with `ConfigureFairSubmissionPool(ctx, pool, slots, capacity)` before
writes/other clients start, after `SetSubmissionDB`. Capacity counts active plus
waiting synchronous calls (not recovery probes); it must be at least the slot
count and at most 256. Both policies remain immutable startup provisioning;
online budget resizing and fleet-wide rollout enforcement are not implemented.
The standalone worker supplies an independent bounded connection pool and loads
the persisted policy. No database, broker, or other service was added.

## Tests and unchanged pressure gate

PostgreSQL race tests cover shared namespaces/clients, cyclic lane assignment,
bounded waiting capacity, cancellation, independent-lane progress, availability of
a one-connection completion pool, nonblocking recovery, policy mismatch, wrong
database and live-rebinding refusal. The fair smoke workload passes exact queries,
both expansions and full final raw/revision verification.

`NATIVE_SUBMISSION_MODE=fair NATIVE_SUBMISSION_SLOTS=4` enables the new policy in
the existing soak. The fixture uses 32 waiting seats. It now records individual
writer acknowledgment counts in addition to per-writer maximum gaps, phase query
and write percentiles, retry counts and exact-result oracles.

The full comparison retains 512.3 MiB raw data, four writable collections, sixteen
closed-loop writers, two readers, two maintenance workers, 2→8→16 growth and the
300-second foreground convergence deadline. No approximate answer, skipped final
oracle, or extended deadline counts as a pass. Initial seeding and final full
verification remain outside that foreground deadline.

First compare fair admission on the original four-CPU VM, one-CPU FE and one CPU
per BE, with four slots. Then increase backend CPU as well as frontend/VM compute
and the submission budget. `DORIS_BE_CPUS` now parameterizes the existing Compose
backend quota; its default is unchanged at one CPU. This is vertical capacity
qualification on one host, not independent-node horizontal scale evidence.

Original application services/data are preserved; disk capacity is checked before
both runs and baseline CPU settings are restored afterward.
Model/catalog accuracy, physical scan cost at much larger sizes, hot-collection
parallel copying, per-stage cost attribution and fleet-level fair admission remain
separate gates. This work does not prove 5-TB/50-TB production capacity.

## Four-CPU fair baseline: pass

`native-fair-pressure-4cpu-v1.json/.log` passes with unchanged four-slot/native
CPU and memory limits. All eight expansions complete at 266.889 foreground
seconds; traffic runs 275.015 seconds. Seeding takes 243.214 seconds, total test
559.05 seconds. All 1,616 foreground writes, 3,682 exact queries and final full
raw/revision verification pass; dirty markers are reclaimed.

Compared with the earlier four-CPU opportunistic run, copying-phase backpressure
retries fall from 97,328 to zero. Copying write p95 falls from 6.066–8.798 seconds
to 4.424–4.519 seconds; query p95 is 272–288 ms (previously 311–326 ms). Each of
the sixteen writers completes 92–106 writes. This supports better progress
distribution and lower retry overhead, not strict FIFO or a fairness SLA.

Worst acknowledgment gap is still **14.737 seconds**, versus 14.411 seconds in
the earlier four-CPU run: the extreme tail is not fixed. Worst sampled fence is
2.121 seconds. Maintenance refusals still occur around cutover and remain
retryable. Expansion completion improves only slightly, from 271.304 seconds.

The next matched run increases to eight VM CPUs, two FE CPUs and two CPUs per
backend, with six native submission slots and the same 32 waiting seats. Memory,
dataset, sixteen offered writers, read/query oracles and the 300-second deadline
remain unchanged. On this ten-CPU host the race-instrumented Go generator shares
physical CPU with the VM; eight virtual CPUs are not eight independent hosts or
a guarantee of eight uncontended physical cores.

## Eight CPUs and six slots: convergence failure

`native-fair-pressure-8cpu-6slots-v1.json/.log` **fails** the unchanged 300-second
foreground convergence budget. Seven of eight expansions complete. The last
sample at 295.8 seconds shows the remaining collection with bulk copy complete
but 89 dirty keys / 46,813,376 wire bytes still to catch up. The final full-data
oracle and dirty-marker reclamation check do **not** run; their absence is not a
pass. No checked query mismatch is reported before the timeout.

| Measurement | Fair: 4 CPUs / 4 slots | Fair: 8 CPUs / 6 slots |
| --- | ---: | ---: |
| Gate | Pass | Fail: convergence deadline |
| Completed expansions | 8/8 | 7/8 |
| Checked foreground writes | 1,616 | 2,274 |
| Exact scalar/array/join queries | 3,682 | 4,564 |
| Copying write p95, scope range | 4.424–4.519 s | 3.593–3.782 s |
| Copying query p95, scope range | 272–288 ms | 230–241 ms |
| Worst recorded per-writer ack gap | 14.737 s | 6.778 s |
| Worst sampled fence | 2.121 s | 1.299 s |
| Copying backpressure retries | 0 | 0 |
| Final full raw/revision oracle | Pass | Not reached |

The failed run seeded in 234.751 seconds and ended after 538.09 seconds total.
Each writer acknowledged 132–151 writes. Counts span different durations, so the
table is not a throughput-percentage comparison. Its report lacks the successful
run's final `traffic_ms` / `live_catchup_passes` fields; preserve this raw evidence
alongside the timestamped log rather than synthesizing a successful report.
Four `other` write attempts appear in the last scope's shutdown; the terminal
failure is the convergence deadline, not an accepted incorrect answer.

Raising CPU and allowed native write concurrency together improves observed
foreground service but does not establish maintenance headroom. Closed-loop
writers issue more replacements when service is faster, increasing catch-up
work. This is a plausible contributor, **not isolated causal proof**: CPU, slots,
VM scheduling and backlog all changed, and there is only one run per setting.
The six-slot setting is not a recommended default or production qualification.

## Next architectural gate

1. Isolate added compute with a fixed four-slot budget, then use controlled write
   arrival rates. Record accepted bytes/s as well as requests/s, copy bytes/s,
   dirty-backlog slope, and time in admission/native publish/visibility/control
   completion. Do not lengthen the deadline to make the failed run pass.
2. Budget foreground writes against maintenance capacity. Preserve autonomous
   recovery progress when foreground queues stay full: today's nonblocking
   recovery shares slots but has no reserved capacity or starvation guarantee.
   Test queued foreground work plus crashed pending intents and growth together
   before claiming a fleet-wide scheduling solution.
3. Measure the brief serialized per-pool lane-allocation UPDATE at higher arrival
   rates. Bounded row count does not imply unbounded allocation throughput. If it
   becomes limiting, partition admission by actual resource ownership without
   allowing independent clients to multiply the backend's budget.

Independent-node scaling, parallel work within a hot collection, large-catalog
model accuracy and physical scan cost remain separate required gates. This change
improves local contention behavior; it does not establish the user's 5-TB/50-TB
capacity-and-accuracy goal.

## Regression evidence

`native-fair-final.log` passes the race-instrumented native authority, live
expansion (including all ten controls), online expansion/corruption, byte-page,
busy-prefix, durable expansion, routed layout and both PostgreSQL admission
tests in 127.116 seconds. The new `submission_fair_budget` control holds the
native budget during a pending-intent cutover, confirms no premature replacement,
then releases it and verifies autonomous exact replay/cutover. That is not the
permanently saturated recovery-progress test listed above.

The optional online load sweep is explicitly skipped in this regression command;
the separate smoke and two pressure runs provide this turn's load evidence.
`go test -race ./...` passes the module's default tests (optional integration gates
disabled) in 2.337 seconds after allowing the local HTTP test server to bind.
The initial sandbox-only attempt failed on that port binding, not an assertion.
`go vet ./...` also passes.

Handoff: restored the VM to four CPUs / 16 GiB RAM, restored stopped native FE/BE
CPU quotas to one each, and verified all seven original application containers
healthy. The existing 200-GiB VM disk and all data volumes are retained; nothing
was pruned. Failed and passing measurement artifacts are both preserved.
