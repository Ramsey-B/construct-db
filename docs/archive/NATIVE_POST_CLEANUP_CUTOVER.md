> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Cutover immediately after committed catch-up

Follow-up to [stage-cost attribution](NATIVE_STAGE_COSTS.md). No new service,
schema migration, public API or model dependency. Production-scale qualification
and end-to-end LLM accuracy remain open gates.

## Reproduced defect

The previous 64 MiB concurrent diagnostic completed bulk copying but failed its
150-second traffic/convergence deadline. Two or three changed records remained
per collection. Two 256 KiB raw records have more than 1 MiB of serialized wire
data and exceed the existing cutover limit. Catch-up could remove them, but the
worker then yielded for another scheduled turn before trying to fence writes.
New admissions could refill that small budget during the gap.

`TestNativeLivePostCleanupCutover` reproduces the lost opportunity using two large
records: after exact copy and committed conditional cleanup, the old worker
returns in `copying`, not `draining`. The pre-fix failure is retained in
`tests/nativejson/testdata/measurements/native-postcleanup-before-v1.log`.

## Change and safety boundaries

After a successful live catch-up page commits, the worker makes **one** immediate
control-only cutover attempt in a **new transaction**. It does not loop over more
copy pages, borrow foreground capacity or upgrade the cleanup transaction's lock.

1. Reacquire the per-collection advisory ownership lock without waiting.
2. Reread the matching operation, source and target generation, completed-copy
   state and ready time. Refuse changed identity, a busy row, another worker's
   retry delay, or quarantine. A previously read job is not authority to modify
   its successor.
3. Reuse the existing cutover checks before and after a `NOWAIT` exclusive gate
   upgrade. The limits remain eight keys, 1 MiB wire data, four pending intents;
   unpublished heads still require live cleanup.
4. Persist the existing `draining` phase and original two-second drain deadline.
   No native I/O follows the gate upgrade in this transaction. Ordinary workers
   perform replay, exact final copy/proof, replacement and reconciliation.
5. On refusal, yield to the fair scheduler as before. The optional recheck has a
   250 ms context budget, not an extension of the final drain budget. Parent
   cancellation propagates. An optional-attempt timeout is not success; any
   ambiguous control commit is reconciled from the durable phase. Database/network
   cancellation is not a hard end-to-end wall-clock guarantee.

Cleanup still commits before any exclusive-gate attempt: otherwise an admission
holding the shared scope gate while waiting for a deleted dirty row can deadlock
with maintenance. Existing token fencing, raw bytes, native visibility, exact
source/target comparison and revision-conditional dirty deletion are unchanged.

The soak reports fixed-vocabulary cutover counters: key/byte/pending/unpublished
budget refusals, busy gates, post-cleanup attempts, busy ownership, stale/delayed
jobs, optional-attempt timeouts and successfully committed post-cleanup fences.
Counters contain no record IDs, SQL or payloads and are not arbitrary-label logs.
Budget checks may occur twice per attempt and can report multiple refusal reasons;
do not add them up as a count of unique jobs or failed writes.

## Evidence so far

`native-postcleanup-controls-v3.log` passes under the race detector in 72.814 s:
the reproduced defect, eight initial refusal cases, two fairness cases and all
eleven existing live-expansion controls. Cases cover refill before/after the
initial budget check, busy ownership/gates, cancellation, timeout and stale or
mismatched identities. Later tests additionally cover successor delay/quarantine.

Tests that intentionally need to keep a collection writable after cleanup now
hold a real admission-style shared gate through the refused `NOWAIT` upgrade,
then release it before scheduler rescheduling. This preserves their intended
concurrent-write race without disabling the new production path. The original
cleanup/admission lock-overlap, conditional-delete and corruption checks remain.

Development artifacts are preserved: `native-postcleanup-controls-v1.log` is a
test-only missing-import compile failure. `v2` was deliberately interrupted
after a new test held its shared gate too long, blocking rescheduling; that test
synchronization was corrected before `v3`. Neither is a capacity experiment.

The first repaired non-race diagnostic (`native-postcleanup-diagnostic-v1.json`
and `.log`) passes on the same four-CPU/16-GiB VM, one CPU per FE/BE, three BEs,
four foreground slots and two protected background slots. It uses the same
64.035 MiB initial raw data, four writers, two readers, two workers and unchanged
150-second deadline as the previously failing run:

| Result | Previous failed run | Repaired diagnostic |
| --- | ---: | ---: |
| Mixed traffic duration | 150.030 s, deadline failure | 46.270 s, pass |
| Completed expansions | 0 / 8 | 8 / 8 |
| Checked writes | 1,358 | 306 |
| Exact scalar/array/join queries | 2,202 | 503 |
| Live catch-up passes | 674 | 34 |
| Final exact raw/revision and dirty reclamation | Not reached | Both pass |

All eight fences in the repaired run are post-cleanup fences, from 34 attempts;
there are no optional-attempt timeouts. Fewer total writes/queries reflect earlier
successful completion, not a matched-duration throughput comparison. The fixture
retains data/cache/compaction history on one host; this is not a controlled
horizontal-scale speedup. This diagnostic preceded the final retry/quarantine
guard; final-version regression/pressure evidence is recorded separately below.

## Remaining boundary

An immediate recheck captures a safe opportunity; it does not manufacture one
when changed-byte arrivals persistently outrun maintenance. Sustained high-rate
writers, large individual records, hot collections and scarce physical compute
may still keep the cutover budget exceeded. Fixed operation slots are not a
byte-rate service guarantee. The unchanged larger sixteen-writer pressure gate
must be tested before treating this as adequate sustained capacity. Neither this
repair nor scripted exact queries establish arbitrary natural-language accuracy
or 5/50-TB capacity. No timeout or proof limit was relaxed.

## Final-version correctness regression

`native-postcleanup-final-controls-v1.log` passes under the race detector in
109.628 s. It includes authority concurrent writes/no-op/delete/replay, the
post-cleanup reproduction, all ten refusal controls (including successor delay
and quarantine), both fairness cases, protected maintenance, eleven live controls,
the complete live-expansion scenario, both copy-corruption cases, protected frozen
drain and protected admission. The live scenario verifies actual process death at
seven durable/native boundaries, raw/aggregate/array/compound-join exactness,
pending completion races, expired-fence reopening, and cleanup/admission lock
overlap without deadlock. These are scripted correctness checks, not new hosted
LLM planning scores.

`native-postcleanup-unit-v1.log`: default `go test -race ./...` passes in 14.914 s
with optional native gates disabled. `go vet ./...` also passes.

The final-version pressure run retains the existing 512.3 MiB, sixteen-writer,
two-reader/two-worker profile and 300-second traffic/convergence budget. No
changes to VM capacity, slot counts, proof checks or query shapes are made for it.

`native-postcleanup-crash-v1.log` additionally passes in 4.170 s under the race
detector. The child dies immediately after committing the new post-cleanup fence;
the ordinary autonomous worker completes expansion and both large records remain
byte/revision exact.

## Pressure run interrupted by host sleep

The first larger run (`native-postcleanup-pressure-4cpu-v1`) ends on a native RPC
timeout after four expansions, 1,547 acknowledged writes and 1,860 exact queries.
Final raw/reclamation verification is not reached. Audit timestamps span about
23.5 minutes while Go reports 362.56 seconds, with host clamshell/maintenance
sleep events in the interval. Native queries report about 1,002 seconds elapsed
across the gap. No containers restarted or reported an OOM kill.

Keep this a failed, interrupted run—not a clean saturation finding and certainly
not a capacity pass. [Payload-free interruption evidence](../../tests/nativejson/testdata/measurements/native-postcleanup-pressure-v1-interruption.md)
records the correlation. The harness now reports wall and monotonic elapsed time
and fails a discrepancy above one second. A repeat uses a temporary command-scoped
sleep assertion, not permanent host settings, new hardware, or extended deadlines.

## Uninterrupted v2: cutover converges, final raw export fails

`native-postcleanup-pressure-4cpu-v2.json/.log` has a valid clock sample (-4 ms
wall/monotonic discrepancy). All eight expansions converge in **231.018 s**,
within the unchanged 300-second budget, with 1,712 checked writes and 2,064 exact
queries. All eight cutovers use the new post-cleanup path; 127 attempts, zero
optional-attempt timeouts. This is direct larger-load evidence for the cutover
repair, but the **overall test still fails**.

The final verifier issued one raw export of an entire 512-record collection.
Native MySQL-result serialization requested a 256 MiB allocation against the
unchanged 2304 MiB native limit and failed. Streaming `sql.Rows` in Go did not
bound native result-block allocation. The final raw/revision and reclamation
flags are therefore not credited as passed. No timeout, memory limit or oracle
has been relaxed to relabel that artifact.

The verifier now uses the existing byte-bounded key selection (64 keys / 8 MiB
raw maximum), exact-ID raw reads with native `batch_size=8`, and keyset traversal
until the source is exhausted. It compares **every** expected ID, revision and
raw byte sequence, and checks each page's row count and final coverage. It also
continues past the expected count to detect unexpected records. Neither sampling
nor hash-only equality replaces the original full-data oracle. This is a harness
memory-bounding repair, not proof that arbitrary unbounded raw exports are safe.
The product path must likewise enforce result budgets/pagination before rollout.

`TestNativeSoakRawPages` exercises multiple byte-limited pages, a wrong revision
on a later page, correct revision with wrong raw bytes, and extra/missing records.
The full pressure workload is repeated with this final verifier; v2 stays failed.

## Final pressure result: pass

`native-postcleanup-pressure-4cpu-v3.json/.log` passes the complete gate on the
unchanged four-CPU / 16-GiB VM, three one-CPU BEs (3 GiB container / 2304 MiB
native limits), one-CPU FE (2 GiB container / 1 GiB heap), four foreground slots
and two protected background slots. No hosted model calls or added services.

- Initial raw data: 537,163,668 bytes (512.3 MiB), 2,048 source records.
- Sixteen closed-loop writers, two query readers, two maintenance workers.
- Seeding: 95.089 s; mixed traffic: 237.214 s; whole test: 343.21 s.
- All eight expansions complete; second-round completion spans 224.226–230.474 s.
- 1,653 acknowledged writes and 2,070 exact scalar/array/join queries.
- All final IDs, revisions and raw bytes match; dirty-key reclamation passes.
- 127 live catch-up/post-cleanup attempts, eight committed post-cleanup fences,
  one busy-owner refusal and zero optional-attempt timeouts.
- Clock sample valid: wall/monotonic discrepancy 12 ms. No prior failed artifact
  is rewritten or counted as passed.

The regression tests and this end-to-end result support the specific cutover
repair. They do **not** establish a matched resource-to-throughput speedup: there
is one host and retained data/cache/compaction history, not independent-node
scaling. Historical fair-mode pressure passes remain valid earlier evidence;
this result closes the protected-path failure investigated here, not every
production-capacity question.

Latency remains material: copying write p95 is 3.797–3.895 s across collections,
query p95 377–384 ms, maximum per-writer acknowledgment gap 7.294 s, maximum
sampled whole write-fence interval 2.877 s. The two-second drain budget is **not**
a hard bound on the entire fence/replacement/reconciliation interval. Do not
advertise zero-pause resizing or a production latency SLA.

`native-postcleanup-raw-pages-v1.log` passes the new full-oracle page/negative
controls under the race detector in 18.870 s. Source row count and content
requirements are unchanged; native result buffering is now explicitly bounded.

## Next qualification steps

Follow-up: [scheduled-write CPU comparison](NATIVE_SCHEDULED_RATE_CPU.md) completed
the first fresh-fixture offered-rate/CPU-quota pair. Both exactness gates pass and
added BE CPU helps, but neither arm sustains its offered rate during expansion.
The report contains the current next-work and environment handoff (95 GiB free).

1. Scoped fixture cleanup is complete (see environment handoff): VM disk usage
   fell from 183 GiB used / 5.0 GiB available to 73 GiB used / 116 GiB available.
   Recreate a fresh native fixture and use fresh test namespaces for the next
   load comparison; the deleted fixture's namespaces cannot be resumed.
   Keep sleep/clock validity and bounded result pages in future load evidence.
   Use repeatable fixture state; retain both failed and passing result artifacts.
2. Test controlled offered byte rates and backlog slopes, then a matched
   resource-growth comparison with the same budgets, data and query oracles.
   A bounded operation count alone is not a byte-rate or tenant-fairness SLA.
3. If native per-record submission/proof remains the limiting cost, evaluate
   bounded batching while preserving per-record exact acknowledgment and replay.
   Do not increase admission merely to raise accepted-write counts.
4. Before production adoption, require independent-node failure/scale evidence,
   budgeted raw-result paging in the product path, and the complete metadata /
   relationship / LLM planning / exact-query path across larger varied catalogs.

The production/migration verdict remains unqualified. This pass is a concrete
concurrent-write/expansion correctness result, not 5/50-TB or general LLM-accuracy
qualification.

Final default regression after the clock/page changes:
`native-postcleanup-unit-final-v1.log` passes `go test -race ./...` in 14.698 s
(optional native gates off); the final `go vet ./...` passes as well.

## Environment handoff

The replicated native fixture was removed after qualification and scoped cleanup.
Original data services, coordinator and workers remain healthy;
CPU/memory/disk allocations are unchanged.
No persistent power setting, `.env`, model credential or production API was
changed. The temporary sleep assertion ends with its test command.

### Scoped retained-fixture cleanup

Inspected container mounts, stopped state, volume ownership and Docker disk usage
before deletion. Removed only these five stopped containers in Docker context
`colima-json-qualification`:

- `json-storage-native-replicated-fe-1`
- `json-storage-native-replicated-be1-1`
- `json-storage-native-replicated-be2-1`
- `json-storage-native-replicated-be3-1`
- `json-storage-native-replicated-be4-1`

Removed only their five volumes:

- `json-storage-native-growth-20260928-v6_fe-data` (303 MB reported by Docker)
- `json-storage-native-growth-20260928-v6_be1-data` (36.01 GB)
- `json-storage-native-growth-20260928-v6_be2-data` (39.74 GB)
- `json-storage-native-growth-20260928-v6_be3-data` (39.45 GB)
- `json-storage-native-growth-20260928-v6_be4-data` (107.3 MB)

Volume removal permanently discards those generated datasets; there is no backup
of this fixture. Tests can regenerate new datasets, but the old namespaces are
not resumable. PostgreSQL control metadata was left untouched, so its historical
native namespace entries must not be treated as live datasets on a new cluster.

Verification: VM `/var/lib/docker` changed from 98% used (183 GiB used, 5.0 GiB
available) to 39% used (73 GiB used, 116 GiB available), as rounded by `df -h`.
All seven original distributed/architecture application containers stayed healthy.
Their PostgreSQL and MinIO volumes were not removed. The older default-prefix
replicated volumes, single-node native fixture, images and build caches were also
left intact; no global prune was run.

All files under `tests/nativejson/testdata/measurements` have the same combined
SHA-256 before and after cleanup (sorted per-file SHA-256 listing hashed again):
`b68a58f12516b1d0b9d2177dcc9fb1dcd05573d12a853b68982a053d0b36fc7d`.
Passing, failing and interrupted reports remain unchanged.

Before the next qualification, explicitly select a new unused
`DORIS_REPLICATED_VOLUME_PREFIX` with `compose.replicated.yaml`, retaining the
documented resource limits. Do not silently use the default prefix: older fixture
volumes with that prefix still exist. Provision fresh namespaces through the test
harness. No new native cluster or load test was started during this cleanup.
This removes a local test-environment blocker, not a production retention or
scalability qualification.
