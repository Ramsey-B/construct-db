> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Protected background capacity

2026-09-29. Follow-up to [bounded waiting lanes](NATIVE_FAIR_ADMISSION.md).
Still an isolated native-engine qualification, not a production API migration.

## Change

`ConfigureProtectedSubmissionPool(ctx, pool, foreground, background, capacity)`
provisions two disjoint PostgreSQL row-lock budgets. Foreground writes keep the
bounded cyclic waiting lanes. Recovery and each `MaintainOne` step share reserved
background slots and probe them without waiting on a foreground lane. The total
cooperative operation budget is `foreground + background`; a bulk-copy step now
counts against it. Idle background slots are deliberately not lent to foreground
writes. No new service or external dependency is added.
Every participating namespace/client on the same native resource domain must
bind the same pool and control database; separate pool names would multiply the
budget. The cap counts cooperative operations, not native task fan-out or bytes.

Waiting writers use the independent admission connection pool. Protected background
permits use the control pool, so full foreground connection occupancy cannot deny
them a connection. Startup requires at least `2*background+2` bounded control
connections: each running step may hold both its permit and a maintenance
transaction, with room left for claim/completion. This is a client configuration
check, not a guarantee of capacity in an external database proxy or server.

Drain-phase replay reuses its maintenance permit, avoiding a second acquisition
that would deadlock a one-slot background budget. Exact native visibility, durable
intent/token fencing, revision-conditional dirty cleanup, and final raw-data checks
are unchanged. Cancellation/connection loss releases permits through transaction
rollback; it does not cancel an already orphaned native operation.

The existing autonomous worker loop already calls recovery and maintenance. The
new policy loads from the durable binding; it needs no operator trigger after
startup. Existing `try` and `fair` modes retain their behavior. Provision fresh
namespaces with matching-version clients: old binaries do not enforce the new
background policy. Mixed-version rollout, live policy resizing, per-tenant fairness,
and an automatic capacity tuner are not implemented.

## What this does not guarantee

A reserved operation slot is not a reserved CPU core, disk bandwidth, or native
query execution resource. Foreground work can still contend physically with
background work. Background callers also compete with one another; there is no
strict FIFO or guaranteed recovery latency among saturated background workers.
Different JSON sizes and copy-page sizes also have different physical costs;
fixed operation counts alone are not a general byte-rate governor.
Reads and provisioning operations are not counted as write/maintenance slots.
The previously documented admission-startup deadline caveat remains.

This removes foreground ownership of background permits. It does not prove that
catch-up service exceeds the incoming changed-byte rate, or that adding machines
preserves arbitrary query accuracy. Those remain measured gates, not assumptions.

## Tests

`TestNativeProtectedSubmissionPool` fills all foreground connections/seats, checks
background progress through the same Authority, verifies shared cross-client and
cross-namespace limits, tests cancellation release, and refuses policy downgrade
and an undersized control pool. All three PostgreSQL admission tests pass under
the race detector in `native-protected-pg-v1.log` (1.923 seconds).

`TestNativeProtectedMaintenance` kills a writer after durable admission, then holds
the foreground lane and its waiting connection while the ordinary worker loop
recovers the intent and finishes expansion. Every final record must match raw JSON
and revision exactly. A separate `submission_protected_budget` live control checks
pending replay from inside a maintenance step with only one background slot.
The native controls pass in `native-protected-controls-v1.log` (40.791 seconds):
the autonomous crash/queue test takes 3.36 seconds and all eleven live controls
pass, including protected nested replay. No hosted model calls are made.

## Capacity experiment

First repeat the existing fair-mode pressure gate with eight VM CPUs, two FE CPUs,
two CPUs per backend, and **four foreground slots unchanged**. This separates added
compute from the earlier six-slot write-budget increase. Next test protected mode
separately. Retain 512.3 MiB, sixteen closed-loop writers, two readers, two workers,
both expansion rounds, and the 300-second convergence budget. Failed reports now
retain traffic duration, live-catch-up count, and the deadline's exact scope/backlog
snapshot; no historical failure artifact is rewritten.

Opt-in soak configuration:

```
NATIVE_SUBMISSION_MODE=protected
NATIVE_SUBMISSION_SLOTS=4
NATIVE_BACKGROUND_SLOTS=2
```

Here `NATIVE_SUBMISSION_SLOTS` means foreground slots; total operation slots are six.
Old fair-mode comparisons cap write/recovery submissions but do not count bulk
copy against that pool. Keep this distinction when interpreting results. The VM
shares one physical host with the race-instrumented generator, so this is not
independent-node horizontal scaling evidence. Results and remaining work follow.
The load gate uses scripted scalar/array/join queries with stable business fields
and changing raw epochs. It does not add evidence for LLM planning accuracy or
arbitrary changing multi-table snapshot semantics.

## Fixed-budget added-compute result: fail

`native-fair-pressure-8cpu-4slots-v1.json/.log` fails at the unchanged 300-second
foreground deadline (585.38 seconds total, 280.030 seconds seeding). All four first
expansions complete at 142.949–164.609 seconds; none of the second round completes.
The final snapshot has 93, 107, 122 and 125 dirty keys respectively. Three scopes
have finished bulk copy; the fourth has reached its final key but not checkpointed
copy completion. There are 46 live catch-up passes, 1,221 checked writes and 4,128
exact queries; **final full raw/revision verification is not reached**.

Copying query p95 is 286–301 ms, write p95 6.367–6.578 seconds, worst recorded
writer acknowledgment gap 15.903 seconds, and worst sampled fence 2.186 seconds.
This does not reproduce the earlier four-CPU/four-slot pass. Resource point samples
show substantial native CPU activity (three BEs 164–191%, FE 144% on their two-CPU
quotas) and 59 GiB free disk during traffic. These are not stage profiles or proof
of one root cause. Retained fixture data, compaction, shared-host contention and
run-to-run variability are not isolated. Increasing CPU alone is **not qualified**
as a sufficient repair, and this experiment does not establish an architectural
size ceiling either.

The comparison motivates measuring physical work per write/copy/verification
stage rather than another unmeasured concurrency increase. The protected-mode
experiment below tests admission isolation separately, not that broader claim.

## Protected slots before scheduler repair: fail

`native-protected-pressure-8cpu-4plus2-v1.json/.log` also fails the unchanged
deadline: 945 checked writes, 3,701 exact queries, 50 live catch-up passes and four
of eight expansions complete. Seeding takes 258.096 seconds, foreground traffic
300.018 seconds, total test 561.12 seconds. The second round remains in bulk copy
at key 216/511 for all four scopes; final full-data verification is not reached.
Copying write p95 is 8.866–10.352 seconds, query p95 359–411 ms, maximum recorded
ack gap 22.067 seconds and sampled fence 3.844 seconds. This is not a throughput
improvement; no result mismatch is reported before the convergence failure.

## Catch-up scheduling repair

Code inspection found that the live catch-up branch committed its page without
advancing `ready_at`, unlike ordinary bulk-copy steps. A continuously dirty scope,
or a scope whose dirty records are all pending and therefore ineligible for live
copy, could retain the oldest scheduler position indefinitely. This is a concrete
starvation path, not proof that it alone caused either pressure failure.

The branch now yields for 100 ms **after** committing dirty cleanup. Updating the
scope gate inside the cleanup transaction would reintroduce a lock-upgrade cycle
with an admission waiting on a dirty row, so scheduling is a separate guarded
update. It only affects the same operation still in copying, preserves later retry
times, and never reopens a fenced/successor operation. A crash between checkpoint
and yield may repeat a turn; there is still no strict FIFO/time SLA.

`TestNativeLiveCatchUpYields` checks both acknowledged-dirty and pending-only pages:
the older catch-up job must move behind another ready collection, that collection
must create its target on the next step, and the ordinary loop must eventually
finish both with exact final records. The full pressure artifacts above predate
this scheduler repair; do not present them as measurements of the final revision.

## Final-revision regression evidence

`native-protected-final-v1.log` passes under the race detector in 189.588 seconds:
authority/crash replay, both catch-up-yield regressions, protected autonomous
maintenance, all eleven live controls, live and online expansion/corruption,
byte-bound pages, busy-prefix scheduling, protected frozen nested replay, durable
expansion, routed layout, and all three PostgreSQL admission controls. The optional
online load sweep remains explicitly skipped in this command.

`native-protected-yield-smoke-v1.json` passes all eight expansions, scripted exact
queries, full raw/revision verification and dirty-marker reclamation with the final
policy/scheduler combination (4.23 MB raw, 30.313 seconds foreground traffic,
41.35 seconds test duration). The smoke profile has four writers, not sixteen.
Default `go test -race ./...` passes in 2.267 seconds with optional gates disabled;
`go vet ./...` also passes. No hosted model tests were invoked.

The final large-pressure repeat retains the same eight-CPU allocation, four
foreground plus two background slots, sixteen writers and deadline. Its optional
Go CPU profile covers seeding as well as foreground traffic (and final verification
only if reached). It measures the race-instrumented host process, not native-engine
CPU stages, and adds profiling overhead. Do not use it as an unqualified engine
throughput or production cost estimate.

## Diagnostic profile and separate non-race measurement

The profiled final-revision run was **intentionally interrupted during seeding**
after 172.65 seconds by stopping only the native frontend, then restarting it.
This flushes the Go profile but causes the recorded EOF/invalid-connection failure.
It is neither a pressure pass nor an engine-capacity failure. The adjacent
`native-protected-yield-profile-v1-status.md` records the interruption explicitly.
No data was removed, and the raw failed artifact was not rewritten.

The profile contains 427.69 CPU-seconds over 172.84 wall seconds. Approximately
59.4% of flat samples are in the listed race/ThreadSanitizer functions. JSON
decoding/profiling is also prominent; cumulative stacks include record construction,
canonicalization, schema profiling and intent decoding. Cumulative percentages
overlap and must not be added. Native CPU point samples were below their quotas
at that time. This identifies substantial **host-side instrumented test cost**, not
proof of the production engine's bottleneck or of profiler overhead alone.

For that reason, the final capacity measurement is explicitly separated from race
qualification: same 512.3-MiB fixture, sixteen writers, four foreground/two background
slots, query/raw oracles, and 300-second deadline, but built **without `-race` and
without CPU profiling**. The report records `race_detector_enabled` from build
tags, not an operator-supplied claim. Race controls remain mandatory and passed
separately. Do not relabel the historical race pressure failures as passes, or
attribute a non-race speed difference solely to the scheduler repair.

## Final non-race pressure result: fail

`native-protected-yield-pressure-8cpu-release-v1.json/.log` also fails the unchanged
deadline. Seeding takes 226.027 seconds, foreground traffic 300.122 seconds, total
test 531.45 seconds. There are 657 checked writes, 1,242 exact queries and 44 live
catch-up passes. All four first expansions finish at 254.609–262.496 seconds; the
second round only reaches keys 92–123/511. Final full raw/revision verification is
not reached. Copying query p95 is 834–989 ms, write p95 10.320–10.808 seconds,
maximum recorded acknowledgment gap 19.490 seconds, sampled fence 3.614 seconds.

Therefore neither protected slots, scheduler yielding, nor removal of race
instrumentation establishes adequate sustained capacity on this retained fixture.
The controls demonstrate repaired starvation paths; they are not throughput proof.
The final non-race run follows a frontend restart and uses a different build from
the earlier race runs. Do not assign its regression or any improvement to one
change without repeatable, controlled cost evidence.

Native diagnostic evidence is retained in `native-protected-release-audit-v1.txt`.
It contains numerical audit fields only, no SQL/raw payloads. In this small sample,
512/528-row queries report hundreds of milliseconds with noticeable planning and
dispatch time. Two 30-row queries report 18.25–18.35 MB `ScanBytes` and 1.285–1.476 s
latency. These are mixed statement samples, not a complete stage attribution or
verified physical read-byte totals. A concurrent CPU sample shows BEs around
168–209% of their two-CPU quotas, FE 160%; one sampled young-GC pause is 67.942 ms,
with heap usage falling from 394 to 345 MiB of 1,024 MiB. That snapshot does not
support blaming multi-second frontend GC pauses for the whole failure.

## Next work, before another budget sweep

Follow-up: [stage cost attribution](NATIVE_STAGE_COSTS.md) implements the bounded
counters and removes a measured duplicate canonicalization pass. The smaller
diagnostic is not a substitute for the failed pressure gate. Its findings move
the next architectural experiment toward bounded publication/visibility batching;
server-side correlation and controlled arrival-rate checks below remain open.

1. Add bounded per-stage wall-time/byte counters for record preparation, control
   admission/claim/finish, native submission, visibility proof, key selection,
   copy insertion and exact comparison. Correlate native audit/planning/dispatch
   counters with those stages. Profile ordinary Go execution separately from
   race-detection correctness; keep both gates and all failed results.
2. Test controlled arrival rates and record backlog slope, accepted bytes/s,
   native commit/rowset/compaction work, and copy/proof bytes/s on a repeatable
   retained-data state. Isolate the cost before changing capacity limits again.
3. Based on that evidence, reduce repeated JSON preparation, evaluate bounded
   mutation batching and/or bounded parallel copy ranges. Preserve token-fenced
   replay, exact results and dirty-revision checks; no hash-only proof or relaxed
   timeout is justified by the current measurements.
4. Only after stable resource-to-throughput improvement, resume independent-node
   and large-catalog/model qualification. Production capacity remains **no-go**;
   no 5-TB/50-TB capacity or new LLM accuracy claim is made.

## Handoff

Restored the original four-CPU / 16-GiB VM, one-CPU quotas on the stopped native
FE/BE containers, and all seven original application containers verified healthy.
The 200-GiB disk, all volumes, and successful/failed/interrupted artifacts are
preserved. Final race-build compilation and `go vet` also pass after adding the
build-tag-based instrumentation marker. No production API deployment was changed.
