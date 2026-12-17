> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Fixed-arrival read/write qualification

This checks the native candidate's service under simultaneous writes, exact
queries and partition expansion. It does not qualify arbitrary natural-language
answers, production cutover, or 50-TB scale-out.

## Protocol

`TestNativeMultiScopeExpansionSoak` profile `mixed_rate` uses the existing
128 records per writable scope, four scopes, 256-KiB payloads and three exact
query shapes: scalar aggregate, same-element array-filter aggregate, and
relationship join plus array-filter aggregate. The targets collection has 16
rows. Every acknowledged replacement receives an independent exact readback;
all final raw bytes and revisions are checked, not sampled.

Unlike the earlier `rate` profile, both traffic streams have fixed arrivals:

- `NATIVE_OFFERED_WRITES_PER_SECOND` across sixteen writer lanes.
- `NATIVE_OFFERED_READS_PER_SECOND` across two reader lanes.
- A 180-second arrival window; each lane retains its original deadlines even
  when slow. Unstarted arrivals count as backlog. The virtual queue does not
  allocate payloads or goroutines for waiting arrivals.
- Two maintenance workers. Four foreground/two background admission slots.
  Each of four scopes expands 2→8 buckets after ten seconds, then 8→16 after
  ninety seconds once the first round is active.
- Both streams must complete every offered arrival and all eight expansions
  within the existing additional 120-second drain allowance. Phase coverage,
  exactness and dirty-journal reclamation checks are unchanged.

Schedule version 3 adds exact quarter-window completion/backlog checkpoints
reconstructed from lane-owned completion timestamps after all callers join.
Scheduled-to-completion p95 includes virtual waiting, but its population is
completed work only; missing work is reported separately. Second-half backlog
growth is an endpoint slope, not a steady-state regression. A failed run that
does not reach the full window omits these full-window summaries. The existing
15-second observer samples also include both backlogs.

Correctness passing after draining is **not** sustainable capacity. Report
end-of-window backlog separately from final completion, and do not interpret
a near-zero slope or one three-minute run as long-term stability. The test
includes migration bursts and extra verification reads beyond its explicitly
offered business-query rate.

## Matched comparison

Use fresh, explicitly named native fixture volumes for each arm, pinned engine
image, same VM/resource limits, admission budgets, rates and lease settings.
Only `NATIVE_BATCH_WRITES` changes. Background recovery remains single-record.
Verify actual usable backend disk reports before seeding, not just liveness.
Keep the distributed PostgreSQL control store running; pause unrelated app
containers during measurement and restore afterward. Do not delete old evidence
or app volumes.

The initial pair offers eight writes and eight queries per second: 1,440 of each
per arm. Native resources match the previous comparison: four-CPU/16-GiB VM,
three 1-CPU/3-GiB BEs (2304M native limit), one 1-CPU/2-GiB FE (1024m heap).

Example, from `tests/nativejson`, after the local fixture is ready:

```sh
DORIS_SQL_ADDR=127.0.0.1:19430 \
DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_EXPANSION_SOAK=1 NATIVE_EXPANSION_SOAK_PROFILE=mixed_rate \
NATIVE_OFFERED_WRITES_PER_SECOND=8 NATIVE_OFFERED_READS_PER_SECOND=8 \
NATIVE_BATCH_WRITES=0 \
NATIVE_SUBMISSION_MODE=protected NATIVE_SUBMISSION_SLOTS=4 NATIVE_BACKGROUND_SLOTS=2 \
NATIVE_EXPANSION_SOAK_REPORT=testdata/measurements/<unique-report>.json \
go test -count=1 -v -run '^TestNativeMultiScopeExpansionSoak$' -timeout 8m .
```

No model/API credential changes or hosted model calls are needed.

## Eight writes / eight queries per second

Both fresh-volume runs pass all 1,440 writes (90 per writer), all 1,440 exact
queries, all eight expansions, complete raw/revision verification and dirty-key
cleanup. Both clock samples are valid; containers have no OOMs or restarts.

| Measurement | Single-record | Coalesced |
| --- | ---: | ---: |
| Traffic including catch-up | 180.031 s | 180.156 s |
| Write scheduled-to-ack p95 | 4.611 s | 3.721 s |
| Query scheduled-to-result p95 | 567 ms | 271 ms |
| Write backlog at 45 / 90 / 135 / 180 s | 2 / 0 / 1 / 1 | 4 / 3 / 1 / 2 |
| Query backlog at window end | 0 | 0 |
| Peak sampled write backlog | 38 | 30 |
| Native loads / visibility queries | 1,440 / 2,880 | 921 / 1,842 |
| Last expansion completes | 117.447 s | 106.850 s |

Neither arm shows persistent backlog growth at this offered load over this
window. Migration bursts clear while arrivals continue. Batching reduces native
calls by 36.0% and improves observed latency in this pair, but both are limited
by the offered rate: this is not evidence of a higher maximum throughput.
The earlier 90-second, closed-loop-reader comparison is not directly comparable.

Raw reports/logs and resource inspections are
`tests/nativejson/testdata/measurements/native-mixed-baseline-v1*` and
`native-mixed-coalesced-v1*`. `native-mixed-unit-v1.log` records the default Go
race suite passing (15.827 s); `go vet ./...` passes too. These default tests do
not rerun the previously qualified opt-in batch crash/failure gates.

## Higher offered rate

The follow-up doubles offered writes to sixteen per second (2,880 total) while
holding reads at eight per second (1,440 total). All other workload, resource,
fresh-volume and exactness settings stay fixed. It uses the same harness binary
source; there are no new admission slots, longer deadlines or weaker proofs.

The single-record arm (`native-mixed16-baseline-v1.json/.log`) passes all exactness
and eventual completion checks, but **does not sustain the offered write rate**.
Its write backlogs at 45/90/135/180 seconds are 371/542/829/1,005. Just 1,875 of
2,880 writes finish during arrivals. Second-half backlog growth is 5.14 writes/s;
traffic including drain lasts 251.384 s. Write scheduled-to-ack p95 is 73.023 s.
The query stream ends with two outstanding queries, all eventually exact, and
scheduled-to-result p95 of 653 ms. All eight expansions finish by 115.190 s;
backlog continues growing afterward, so this is not solely a migration burst.

The matched coalesced arm (`native-mixed16-coalesced-v1.json/.log`) also passes
all 2,880 writes, 1,440 exact queries, eight expansions, final raw/revision checks
and dirty cleanup. It **also fails to sustain sixteen writes per second**.

| Measurement | Single-record | Coalesced |
| --- | ---: | ---: |
| Traffic including drain | 251.384 s | 258.929 s |
| Write scheduled-to-ack p95 | 73.023 s | 76.407 s |
| Query scheduled-to-result p95 | 653 ms | 287 ms |
| Writes completed by 180 s | 1,875 | 1,905 |
| Write backlog at 180 s | 1,005 | 975 |
| Second-half write backlog growth | 5.14/s | 5.11/s |
| Query backlog at 180 s | 2 | 0 |
| Native loads / visibility queries | 2,880 / 5,760 | 1,448 / 2,896 |
| Last expansion completes | 115.190 s | 106.074 s |

Native calls decrease 49.7%, but backlog growth is nearly identical and batched
completion is slower. **Fewer native calls are not a write-capacity fix.** All
four runs have valid clocks and no container OOM/restart events. The generated
`native-mixed-comparison-v1.json` checks matching workload fields, exact flags,
leases, raw bytes, per-writer counts, all arrivals and both expansion rounds for
each pair before producing its comparison. These are single matched runs at
each rate, not repeated statistical confidence intervals.

## Remaining bottleneck and next bounded change

Follow-up: [reserved batch admission](NATIVE_BATCH_RESERVATION.md) implements
and qualifies the ownership fix described below. Measured recovery loads are
now zero, but throughput does not improve; the new report supersedes the next
work and environment handoff in this historical report.

The measurements expose an admission-to-claim gap, not just a hypothetical need
for more workers:

- `WriteBatch` durably admits each member in sequence, then claims the group.
  An admitted, unattempted intent is immediately eligible for `RecoverOne`.
  Recovery can therefore legitimately claim early members while later members
  are still being admitted. This does not steal a live token or violate exact
  acknowledgment, but it fragments the intended batch into single-record work.
- The high-rate coalesced run records 370 foreground submission attempts and
  1,448 native loads. The fixture has one load endpoint; each foreground batch
  attempt can issue at most one load. Maintenance copies use their separate
  `copy_insert` metric. Thus **at least 1,078 loads came from single-record
  recovery**. There are also 4,004 admission calls for 2,880 completed records;
  this includes fallback/retry work, not 4,004 distinct accepted writes.
- Stage durations support further isolation: high-rate single-record native
  load/visibility demand totals 474.3/329.6 seconds, versus 129.6/111.0 seconds
  with coalescing. Batched control admission still totals 86.6 seconds, and
  independent post-ack test readback totals 177.9 seconds. These overlap across
  workers; **do not add them as elapsed time or attribute all of them to the
  single foreground publisher**. Current metrics do not separate foreground
  and recovery service demand. Sparse CPU snapshots are clues, not bottleneck
  proof or a demonstrated distributed-engine ceiling.

Keep batching opt-in. Next, reproduce the admission/recovery interleaving with a
deterministic control and separate foreground/recovery publication counters.
Then qualify bounded ownership reservation during foreground admission/claim,
with explicit crash-after-admission, expired-lease, token takeover, partial-group
and cancellation controls. Recovery must remain automatic and must resume after
a crashed foreground process; do not disable it, hold SQL locks during native
I/O, or increase lease/deadline limits to manufacture a pass. Preserve per-record
results, byte/queue bounds and independent exact verification. Re-run the same
16-write/8-query workload before changing publisher concurrency or admission
budgets. This observed fragmentation is a specific optimization target, **not
yet a proven explanation of the entire capacity limit**.

Only after a measured improvement should bounded publisher parallelism and
controlled resource growth be compared. Independent-node scaling, larger and
more varied catalogs, and the full metadata→LLM→validated-query path remain
separate required gates. These fixed queries are not an LLM accuracy evaluation.
All loads enter BE1 in this fixture; the test is not a load-balanced ingest or
independent-node scale-out qualification.

## Environment handoff

All seven original application containers are restored healthy. Native FE and
three BEs are stopped; their current volume prefix is
`json-storage-native-mixed16-coalesced-v1`. This turn also preserves fresh sets
`json-storage-native-mixed-baseline-v1`, `json-storage-native-mixed-coalesced-v1`
and `json-storage-native-mixed16-baseline-v1`, each with `_fe-data`, `_be1-data`,
`_be2-data` and `_be3-data`. No application or fixture volume was deleted.
Final VM disk usage is 141 GiB used / 48 GiB free (75%). No `.env`, hosted model,
VM allocation, public API, production limit or persistent sleep setting changed.
