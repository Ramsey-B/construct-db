> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Shared submission admission

Follow-up: [bounded waiting lanes and backend-capacity qualification](NATIVE_FAIR_ADMISSION.md)
implements opt-in queued admission. Four CPUs/four slots pass; eight CPUs/six slots
improve foreground latency but fail expansion convergence. The original evidence
below is preserved, not a production-scale verdict.

2026-09-29. Isolated native candidate only; not a public API migration or a
production-scale qualification. This follows the failed sixteen-writer headroom
gate in [multi-scope expansion](NATIVE_MULTISCOPE_EXPANSION.md).

## Implemented contract

`Authority.ConfigureSubmissionPool(ctx, pool, slots)` provisions a shared pool
before any namespace records are admitted and before other clients start. Existing
PostgreSQL stores a pool's immutable size, its slot rows and namespace bindings.
All namespaces using one native cluster must bind to the same pool in the same
control database. Conflicting sizes or namespace rebindings are refused. New
clients/recovery processes load the durable binding in `Bootstrap`.
Pool names currently use the isolated candidate's `nativejson_...` naming guard.

A synchronous `Write` acquires a slot **before** JSON/schema processing and
admission, and holds it through exact visibility checking and acknowledgement.
An autonomous recovery attempt acquires the same kind of slot **before** claiming
an intent, so waiting for capacity does not consume its durable recovery lease.
Maintenance's pending-record replay uses the same path. Ordinary expansion-copy
work and reads do not consume write slots; this leaves them separate execution
capacity rather than queueing them behind every offered write.

Slot selection uses an indexed, bounded pool of PostgreSQL rows with `FOR UPDATE
SKIP LOCKED`. A full pool returns retryable `ErrBackpressure`, not success and not
an unbounded in-process payload queue. Synchronous refusals happen before new
admission. Even unchanged writes can be refused under overload and retried. Direct
`Admit` remains the asynchronous, durable, bounded-outbox path; it does not bypass
the native submission limit during replay. Recovery/maintenance workers retry
ordinary backpressure autonomously without reporting it as a permanent failure.

Only slot locks span native I/O; head/outbox transactions remain short. Rollback,
context cancellation, connection loss and process death release slots through
PostgreSQL. No expiry sweeper, Redis or broker was added. Native operations can
outlive lost connections, so this is a cooperative execution limit, **not a hard
cap on orphan native work during partitions**. Immutable intents, exact raw and
revision proof, and token-fenced completion remain the correctness mechanism.

## Deployment limits

- Explicit startup opt-in; older unbound candidate namespaces remain unlimited.
  Do not mix them into a purported cluster-wide bounded deployment.
- Provision before starting clients. This does not implement live policy changes
  or protect against a stale client that was started before provisioning.
- The configured control connection pool must have at least `slots + 2` entries
  (or no driver limit). Budget additional connections for caller concurrency and
  maintenance transactions; this minimum is not general pool-sizing advice.
  The standalone worker defaults to eight; `NATIVE_CONTROL_CONNECTIONS` overrides
  it. A fresh worker refuses a binding its configured pool cannot support.
- Slot count is operator-selected, not learned automatically. Increasing clients
  alone does not increase native capacity. No FIFO/per-tenant fairness or maximum
  retry latency is promised. Clients must retry with bounded concurrency/backoff.
- This limits writes, not general expensive reads, total resident native memory,
  raw-byte throughput, copy scan work or single-hot-collection serial work.

## Verification

`NATIVE_SUBMISSION_TEST=1 go test -race . -run '^TestNativeSubmissionPool$' -count=1`
uses local PostgreSQL to test shared clients/namespaces, conflicting policy refusal,
durable binding, refusal before admission, recovery enforcement, automatic worker
retry, cancellation, killed PostgreSQL sessions and undersized connection pools.
Full module race tests and vet pass.

`TestNativeLiveExpansionControls/submission_budget` additionally leaves an
admitted write pending at a fenced cutover, exhausts the shared pool, runs the
autonomous worker and checks that the old record remains visible and no cutover
occurs. Releasing capacity permits replay and exact cutover completion. Both this
native control and the PostgreSQL controls pass in `native-submission-controls-v1.log`.

The first native smoke run exposed maintenance incorrectly treating backpressure
as a fatal error. Its failed report is retained. After fixing that integration,
`native-submission-smoke-v2.json/.log` passes both growth rounds, exact scalar,
same-element array and compound-join queries, and final raw/revision checks.

The larger comparison uses the unchanged `pressure` profile: four collections,
512 records of 256-KiB payload per collection, sixteen closed-loop writers, two
readers and two autonomous maintenance workers. The foreground deadline remains
300 seconds. Set `NATIVE_SUBMISSION_SLOTS=4` to provision the pool before seeding.
Do not run resource comparisons concurrently. Seeding is separate from the timed
foreground workload. Results are recorded below when completed.

No hosted models are invoked. These are deterministic query/storage oracles,
not evidence of natural-language accuracy across larger catalogs.

## Retained disk-exhaustion run

`native-submission-pressure-4cpu-v1.json/.log` fails at 455.77 seconds total
(240.968 seconds seeding), with PostgreSQL `SQLSTATE 53100`, no space left on
device. At the last sample, 205.5 foreground seconds, all first rounds were
complete and second-round bulk cursors were 309–340 of 512. No checked query/raw
error preceded the disk refusal, but the final full-data oracle did not run.

The VM data filesystem reported 117.8 GiB total, 112.5 GiB used and zero space
available to PostgreSQL. Docker reported 95.69 GB of volumes, 18.38 GB of images,
2.34 GB of containers and 3.589 GB of build cache (these accounting categories
are not all additive filesystem usage). The outbox relation was 94 MB; this is
not evidence that its admission bounds failed. Retained native stores and other
qualification fixtures share the VM. Reports/data were preserved. Disk capacity
must be restored before comparing CPU allocations; this run is not a pass.
The qualification VM disk was expanded from 120 to 200 GiB without deleting data.
The filesystem then reported 75.5 GiB available. The repeated baseline retains
four VM CPUs, a one-CPU FE and all previous memory and backend CPU limits.

## Bounded pressure baseline: pass

`native-submission-pressure-4cpu-v2.json/.log` passes on the restored disk with
four VM CPUs, a one-CPU frontend and four shared submission slots. Initial raw
data is 537,163,668 bytes. Seeding takes 242.951 seconds. All eight expansions
finish 271.304 seconds after foreground traffic begins, inside the unchanged
300-second deadline. Foreground traffic runs 277.818 seconds; total test time is
565.19 seconds, including seed/setup and final verification.

All 1,458 acknowledged foreground writes, 3,107 exact queries, and the final full
raw/revision oracle pass. All dirty markers are reclaimed; 96 live catch-up passes
are observed. Worst sampled fence interval is 2.218 seconds. During copying,
query p95 is 310.984–326.164 ms across the collections (previous unbounded pressure:
1.895–2.177 seconds). This is useful read/maintenance headroom, not a general SLA.

Admission does **not** make every metric better: copying write p95 is
6.066–8.798 seconds, and maximum per-writer acknowledgment gap is 14.411 seconds
(previous unbounded pressure: 7.426–9.148 seconds maximum gaps by collection).
Four slots make the offered writers wait, and opportunistic slot acquisition is
not FIFO. The test's fixed 20-ms retry interval causes 97,328 copying-phase
backpressure retries across the four collections. Fairness and economical retry
behavior remain explicit work, not something this passing gate proves.

The added-compute comparison keeps the four-slot budget, workload, exactness and
deadline fixed. It adds VM CPU capacity and frontend CPU quota, not an independent
storage node. Warm state, retained fixtures and one run per allocation limit causal
and statistical claims.

## Added compute: correctness passes; benefit is limited

`native-submission-pressure-6cpu-v1.json/.log` repeats with six VM CPUs and a
two-CPU FE. Three BEs still each have one CPU; memory limits, four submission
slots, sixteen writers, data, deadline and all oracles are unchanged.

| Measured result | 4 VM CPUs / 1 FE CPU | 6 VM CPUs / 2 FE CPUs |
| --- | ---: | ---: |
| All eight expansions complete | 271.304 s | 271.826 s |
| Foreground interval | 277.818 s | 278.183 s |
| Acknowledged writes | 1,458 | 1,482 |
| Exact scalar/array/join queries | 3,107 | 3,971 |
| Writes per foreground second | 5.25 | 5.33 |
| Exact queries per foreground second | 11.18 | 14.27 |
| Copy-phase query p95, collection range | 311–326 ms | 274–298 ms |
| Copy-phase write p95, collection range | 6.066–8.798 s | 6.470–7.654 s |
| Worst sampled fence interval | 2.218 s | 1.944 s |
| Worst per-writer acknowledgment gap | 14.411 s | 18.990 s |
| Final full raw/revision oracle and dirty reclamation | pass | pass |

The added-compute run seeds in 244.918 seconds, observes 100 live catch-up passes
and takes 563.52 seconds total. Query service improves about 28% by completed
queries per foreground second. Write throughput and expansion completion are
essentially flat; worst acknowledgment gap worsens. **This is not a general
horizontal/linear scaling pass.** It preserves exactness and demonstrates one
read-capacity benefit, not a production SLA or that CPU alone resolves contention.
The admission budget and backend CPU quotas remained fixed, so this experiment
also does not isolate an intrinsic engine ceiling. No deadline was extended.

Resource evidence is in `native-submission-resources-v1.txt`. The requested
six-CPU foreground resource sample was delayed and executed after traffic ended;
it is explicitly an idle/post-run sample, not evidence of active CPU utilization.
No independent host/node was added. These single matched-workload trials include
cold starts, race instrumentation and retained native/background state.

## Next scale gate

Do not call scale solved or merely increase payload counts. The immediate work is
to make write admission fair and cheap under overload, then test increased write
budgets **with backend execution capacity** rather than adding FE CPU alone.
Keep bounded queues/backoff and report refusals, per-writer gaps, admitted byte
rates and per-stage claim/publish/verification/copy costs. The fixed 20-ms retry
storm in this harness is not a recommended production client policy. Investigate
bounded batch submission if stage measurements show per-record publish/commit
overhead; do not sacrifice per-record revision/token proofs or exact acknowledgement.

Require improvement in useful ingestion and expansion completion while preserving
read accuracy, query service and the same deadline. Qualify fair admission across
namespaces/processes, control-connection limits, disk/temporary-copy/retention
headroom and a supported quiescent pool-resize procedure before production use.
Current provisioning refuses pool-size changes and is not a live resize API.
Independent-node capacity, larger/hot-collection copy costs and the separate
metadata/hosted-model accuracy gate still remain.

Reproduction (from `tests/nativejson`, with the appropriate fixture allocation):

```sh
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_EXPANSION_SOAK=1 NATIVE_EXPANSION_SOAK_PROFILE=pressure \
NATIVE_SUBMISSION_SLOTS=4 NATIVE_EXPANSION_SOAK_REPORT=/tmp/submission-pressure.json \
go test -race . -run '^TestNativeMultiScopeExpansionSoak$' -v -count=1 -timeout=18m
```

The 18-minute test timeout includes seeding and full final verification; it does
not replace the unchanged 300-second foreground convergence gate.

Final regression evidence: `native-submission-final.log` passes native record
authority, all nine live controls, live crash recovery, older online/corruption
and frozen expansion, byte-bounded page mutation, the seventeenth busy-prefix job,
routed-query integration and shared-pool controls (125.691 seconds). Separate
`native-submission-final-{live,online,frozen,routed}.json` reports retain those
oracles. The sustained older load sweep is explicitly skipped in that regression
command; the two completed pressure runs are the sustained evidence here. Full
module `go test -race ./...` and `go vet ./...` also pass after the final edits.

Environment handoff: the native fixture is stopped with its data volumes retained;
all seven original application services were restarted and verified healthy.
VM CPU allocation is restored to four and the stopped native FE to one CPU.
The non-destructively expanded 200-GiB VM disk remains; configured memory is
unchanged at 16 GiB. No test-data volumes were removed.
