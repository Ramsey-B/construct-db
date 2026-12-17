> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Larger-byte, shared-worker expansion qualification

2026-09-28. This follows the [small live catch-up gate](NATIVE_LIVE_CATCHUP.md).
The first larger run **failed**, exposing both maintenance scheduling delay and
native result-serialization memory pressure. Earlier subsecond cutover results
must not be generalized to larger simultaneous expansions.

## Workload

`TestNativeMultiScopeExpansionSoak` uses one native namespace, four writable
collections, one duplicate-bearing shared relationship-target collection, two
ordinary authority maintenance workers and two query readers. Each writable
collection contains 512 records with 256-KiB deterministic distinct payloads:
**537,163,668 initial raw bytes**, about 512.3 MiB, excluding the small targets.
Every seed and replacement uses the normal authority write path. The `full`
profile has four closed-loop writers, one per collection; `pressure` has sixteen,
four disjoint-key writers per collection. `smoke` is a smaller harness check.

After a ten-second baseline, all four collections request 2 → 8 bucket growth.
After all finish and at least half the minimum traffic duration has elapsed,
they request 8 → 16. Foreground traffic lasts at least 180 seconds and five seconds
after the last cutover. The gate refuses to call the run successful if both rounds
have not completed within 300 seconds of foreground traffic. Seeding and final
raw verification are additional time. This is minutes of stress, not a day-long soak.

Every acknowledged write gets an exact raw/revision visibility check. Readers
cycle through exact scalar sums, same-element array filters and compound joins;
different per-collection sums detect crossed scopes. Business fields stay invariant
under replacement while epoch/raw bytes change, so aggregate expectations remain
exact despite interleavings. Final streaming checks compare every record with the
last acknowledged revision. This is compiler/storage accuracy, not held-out LLM
planning or arbitrary changing-aggregate snapshot qualification.

The observer polls PostgreSQL every 50 ms and retains 15-second snapshots of each
collection's phase, copy cursor, dirty keys/wire bytes, pending intents and exact
foreground counts. Sampling can miss brief transitions; reported fence intervals
are observations, not exact durable timestamps. This diagnostic aggregation is
fixture-bounded, not an O(1) production admission-path operation.

## Initial failure, retained

`native-multiscope-soak-v1.json/.log` uses the same one-FE/three-BE resource limits
as the preceding test: FE one CPU/2 GiB, each BE one CPU/3 GiB container and a
2304-MB native process limit, on one four-CPU VM. Existing volumes were retained.
It completed the first round for all four scopes in 151.8–153.6 seconds after
their requests. The second round failed during maintenance with `MEM_LIMIT_EXCEEDED`:
the native MySQL result writer attempted a 256-MiB allocation when process RSS
was approximately 2.10 GiB against its 2.25-GiB limit. That query's recorded peak
was about 208 MiB. This was a refused maintenance operation, not a wrong accepted
query or an acknowledged lost write. The run did not reach its final raw oracle
and is not a correctness/capacity pass.

Its first round also recorded fence intervals as long as **17.719 seconds**.
The two-second pre-replacement deadline does not itself schedule a worker to
service an expired fence: older ordinary copy work could occupy both workers.
No memory limits, deadline safeguards or exactness checks were relaxed in response.

## Implemented repairs

- Prefer already-fenced draining/verified jobs over ordinary copying. Separate
  indexed priority classes avoid a whole-catalog sort; busy advisory locks are
  skipped. A subsequent review also found that a fixed 16-candidate window could
  idle additional workers behind sixteen busy jobs. Keyset-paged lookup now walks
  past that prefix while retaining at most sixteen candidates at a time. Lock
  probes still cost O(busy prefix), and a single collection's copy remains serial.
  This is not preemption, guaranteed fairness or proven throughput scaling within
  one enormous collection. The caller's existing timeout bounds a worker turn.
- Bulk page selection now reads IDs and raw byte lengths, choosing at most 64
  records and 8 MiB of sampled raw JSON. Both online and frozen copy paths use it.
  Actual bytes can grow after selection; existing versioned dirty tracking and
  exact comparison still protect that race. Raw bytes are not native RAM cost.
- Copy and verification statements request `batch_size=8`, locally to those
  statements, to reduce wide native vector/result blocks without changing global
  query settings. Doris documents the throughput/memory tradeoff of
  [vectorized batch sizing](https://doris.apache.org/docs/4.x/key-features/vectorized-execution/).
  The pinned local runtime, not documentation alone, must pass the native tests.
- A deterministic scheduler control makes an ordinary copy older than a fenced
  job and verifies that drain, replacement and reconciliation get priority.
  A wide-page control verifies byte-based trimming and grows a selected record
  before comparison; all exact records must survive final replacement.

## Same-resource repeat

`native-multiscope-soak-v2.json/.log` **passes** both rounds for all four writable
collections, final exact raw/revision checks and complete dirty-journal reclamation.
There were **1,179 foreground writes and 3,818 exact queries** during 279.947
seconds of traffic, with 80 live catch-up passes. Each acknowledged write also
passed its raw/revision visibility check. Seeding took 337.087 seconds; the whole
test took 655.73 seconds, excluding the race detector's final exit delay.

| Collection | 2 → 8 duration | 8 → 16 duration | Observed fences, first / second | Maximum writer acknowledgment gap |
| --- | ---: | ---: | ---: | ---: |
| sources_0 | 94.917 s | 131.504 s | 2.859 / 4.162 s | 5.282 s |
| sources_1 | 92.491 s | 150.911 s | 1.681 / 1.609 s | 2.840 s |
| sources_2 | 109.043 s | 136.333 s | 0.854 / 4.031 s | 5.031 s |
| sources_3 | 106.558 s | 155.164 s | 1.091 / 0.972 s | 1.988 s |

Copying query p95 ranged from 291 to 309 ms; copying write p95 from 1.100 to
1.179 seconds. The widest sampled fence fell from 17.719 to 4.162 seconds, but
this is a single warm-cluster before/after comparison, not a latency guarantee.
Point samples during the second expansion showed roughly 1.74–1.84 GiB container
memory per BE and 94–96% of each assigned CPU; these are not measured peaks,
native query-memory profiles or per-namespace disk attribution. Memory/CPU limits
were unchanged, and historical volumes were retained. The seed phase was slower
than in the failed run; retained state and background work are confounders.

All eight live race/scheduler controls and the wide-page growth control pass in
`native-multiscope-controls-v2.log`. The preceding combined v1 control log contains
one incorrect *test expectation*: native replacement deliberately remains verified
until a separate identity-reconciliation turn. That assertion was corrected,
not the safety protocol; its original failed log is retained. Live crash recovery,
older online/corruption and frozen-expansion regressions passed in that combined
run, with separate JSON evidence. Full module race tests and vet pass.

## Higher-concurrency boundary: failed headroom gate

`native-multiscope-pressure-v1.json/.log` raises foreground concurrency to sixteen
writers without increasing resources. It **fails the unchanged 300-second
foreground convergence budget**. At the final retained sample (298.308 seconds),
all four scopes remain in their first bulk copy, at IDs 278–309 of 512, with
218–220 dirty keys each. No scope reached live catch-up, cutover or the second
expansion. This therefore does not measure high-pressure final-drain convergence.

It completed 900 foreground writes and 587 exact queries before cancellation;
all their immediate raw/revision and query checks passed. No native memory refusal
was reported in this run. **The final full-data oracle did not run**, so the failed
gate is not an end-to-end correctness pass. Query p95 during copying was
1.895–2.177 seconds; write p95 was 5.689–5.961 seconds. Maximum acknowledgment gaps
were 7.426–9.148 seconds, even though no cutover fence had begun. These are workload
latencies under contention, not fence durations. Initial seeding took 432.932
seconds; total test time was 737.14 seconds.

Two point samples showed FE CPU around 102–104% of a core at its one-CPU quota,
with uneven/high backend CPU use. BE memory remained roughly 1.65–1.81 GiB in
those samples. PostgreSQL's sampled sessions showed no lock waits (not proof of
zero waits throughout the run). The host had 64 GiB RAM, ten CPUs and zero swap
usage at the sampled instant; the qualification VM had four CPUs and about
16 GiB. The race-instrumented Go load generator itself sampled around 293% CPU
and 421 MiB RSS. Consequently, this is a **mixed-system headroom result**, not an
isolated proof that the FE is the sole bottleneck or the engine has a fixed size
ceiling. Warm retained state and increasing seed time also limit causal comparisons.

Follow-up: [shared submission admission](NATIVE_SUBMISSION_ADMISSION.md) implements
the competing-write control below. Its four-CPU sixteen-writer repeat passes all
eight expansions and the final raw/revision oracle; the unbounded failed result
above is retained. Added-compute and tail-latency evidence is recorded there.

Original next priority: measure/control competing write submissions so reads and maintenance
retain service, then repeat with explicit added frontend/worker compute and measured
queue/scan/ingestion work. Prove that added resources restore throughput and
completion before increasing byte counts again. If they do not, repair the shared
execution/admission bottleneck rather than extending timers or weakening exactness.
Per-collection serial copying and O(busy-prefix) scheduler lock probes remain
separate limits to qualify; more candidate workers are not automatically more
useful native compute. Independent-node capacity and model/catalog accuracy remain
required alongside this work.

Both load binaries preceded the final candidate-window pagination change; they
used two workers and four writable scopes. The seventeenth-job regression is a
separate test of that final scheduling repair, not a >16-worker throughput result.

The final race-enabled native regression run passes the seventeenth-job control,
all eight live controls, wide-page mutation, live crash recovery, earlier online
and frozen expansion, bounded lifecycle and routed query integration. See
`native-multiscope-final.log` and the separate `native-multiscope-final-*` JSON
reports. Full module race tests and vet pass. `native-multiscope-resources-v1.txt`
retains the resource samples and their limitations. No new service was added.
After qualification, the native fixture was stopped and all seven original local
application services were restored and checked healthy. Test namespaces, failed
jobs, reports and volumes were preserved; nothing was deleted.

Reproduction from `tests/nativejson`, with the preserved replicated fixture running:

```sh
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_EXPANSION_SOAK=1 NATIVE_EXPANSION_SOAK_PROFILE=full \
NATIVE_EXPANSION_SOAK_REPORT=/tmp/multiscope-full.json \
go test -race . -run '^TestNativeMultiScopeExpansionSoak$' -v -count=1 -timeout=18m
```

Use `smoke` or `pressure` instead of `full` to select those profiles. Do not run
profiles simultaneously when comparing resource limits. No hosted models or keys
are used, and no new service is introduced. This gate does not establish 5-TB or
50-TB capacity, independent-node scaling, thousands-of-user throughput, general
scheduler fairness or metadata/model accuracy as the catalog grows.
