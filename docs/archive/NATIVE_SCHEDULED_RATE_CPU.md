> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Scheduled-write CPU comparison

This is a local CPU-quota sensitivity experiment, not independent-node horizontal
scaling, a production capacity claim, or hosted-model accuracy qualification.

## Matched protocol

- Fresh replicated native volumes for each arm; no previous native test datasets.
- Same four-CPU / 16 GiB VM, pinned Doris image and PostgreSQL control store.
- Three backend processes: baseline 0.5 CPU each; comparison 1 CPU each.
  Frontend stays at 1 CPU. Backend memory stays 3 GiB per container / 2304M
  native limit; frontend stays 2 GiB / 1024m heap. Quotas are ceilings, not
  dedicated cores; PostgreSQL and VM work also share the four CPUs.
- Four writable collections, 128 records each with 256 KiB payloads, plus one
  relation-target collection. Initial source raw size is approximately 128 MiB.
- Sixteen writer lanes, two closed-loop query readers, two maintenance workers.
  Protected admission stays four foreground plus two background slots.
- Eight scheduled replacements/second (2 MiB/s payload, excluding JSON overhead)
  for 90 seconds: 720 offered arrivals. Deterministic lane assignment and record
  sequence are identical between arms.
- Both expansion rounds (2 → 8 → 16 buckets), scalar/array/join query oracles,
  immediate exact readback, complete final raw/revision checks, and zero dirty
  keys remain required. Existing convergence allowance stays 120 seconds beyond
  minimum traffic. No production code, proof budget or deadline is loosened.

Other original application services are stopped during measurement, except the
required distributed PostgreSQL. Restore them after the comparison. No `.env`,
credentials, additional service or external model is used.

## Why scheduled arrivals

Closed-loop writers offer fewer requests when service slows, hiding unmet demand.
The `rate` profile instead assigns fixed arrival deadlines. Overdue arrivals remain
in a virtual queue, without allocating a JSON blob or goroutine per waiting item.
They are neither skipped nor rescheduled to the current time. Each lane has at
most one actual write in progress; this measures the whole client/admission/write
path, not unconstrained HTTP ingress. Retries keep the same record/revision.

Reports include offered/acknowledged counts, unacknowledged arrivals, sampled
scheduled backlog, raw bytes acknowledged and scheduled-to-ack p95 latency.
The latter includes client-side waiting but covers completed writes only: always
read it alongside unacknowledged arrivals. The backlog includes not-yet-submitted
work and is distinct from database dirty keys or pending intents.

The observation window can extend while expansion and all offered writes finish;
arrivals stop after 90 seconds regardless. Schedule version 2 requires every
offered write to finish within the unchanged overall deadline before it can pass.
A passing correctness test does **not** establish sustainable offered
capacity. Growing backlog, unfinished demand or long scheduling delay still count
against that claim. Readers are closed-loop and can execute different numbers of
queries; this is not a fully matched open-loop read/write workload.

## Reproduction

Use a fresh explicit `DORIS_REPLICATED_VOLUME_PREFIX` for each arm of
`tests/nativejson/compose.replicated.yaml`, with resource values above. Check actual
container quotas and three healthy backends before running. Run from
`tests/nativejson`, with a distinct report and log name for every attempt:

```sh
DORIS_SQL_ADDR=127.0.0.1:19430 \
DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_EXPANSION_SOAK=1 NATIVE_EXPANSION_SOAK_PROFILE=rate \
NATIVE_OFFERED_WRITES_PER_SECOND=8 \
NATIVE_SUBMISSION_MODE=protected NATIVE_SUBMISSION_SLOTS=4 \
NATIVE_BACKGROUND_SLOTS=2 \
NATIVE_EXPANSION_SOAK_REPORT=testdata/measurements/native-rate-cpu-ARM.json \
go test -count=1 -v -run '^TestNativeMultiScopeExpansionSoak$' -timeout 8m ./...
```

On macOS use a command-scoped sleep assertion; clock discontinuities invalidate
the measurement. No VM memory/CPU resize is involved. Fresh native volumes remove
dataset-history differences but do not reset host caches, shared PostgreSQL
history or all background scheduling effects. Replication remains on one host.

## Results

Initial diagnostic pair (`native-rate-cpu-a1` / `native-rate-cpu-b1`) preserved:
baseline eventually acknowledges all 720 writes in 136.366 s traffic, but the
higher-CPU arm finishes expansion and stops after 91.480 s traffic with only 609
acknowledgments and 111 unsubmitted arrivals. Both pass the stored-data correctness
checks. The latter is **not** a matched-work completion pass; do not compare these
durations as a throughput speedup. Its report exposes the missing demand rather
than silently counting it as served.

This motivated the stricter version-2 completion condition above. Fresh reverse-
order runs (`b2`, then `a2`) use the identical final harness and require all 720
acknowledgments. Both pass.

| Measurement | Baseline `a2`: 0.5 CPU/BE | Higher CPU `b2`: 1 CPU/BE |
| --- | ---: | ---: |
| Initial source raw bytes | 134,290,836 | 134,290,836 |
| Acknowledged replacement raw bytes | 188,846,471 | 188,846,471 |
| Offered / acknowledged writes | 720 / 720 | 720 / 720 |
| Mixed traffic including catch-up | 132.418 s | 102.911 s |
| Scheduled-to-ack p95 | 43.355 s | 20.399 s |
| Peak sampled scheduled backlog | 240 | 117 |
| Last expansion completed at | 104.293 s | 81.857 s |
| Exact scalar/array/join queries | 954 | 952 |
| Copying write p95 excluding scheduled wait, per-scope range | 7.539–7.805 s | 3.584–3.783 s |
| Copying query p95, per-scope range | 482–574 ms | 347–436 ms |
| Source seeding | 35.785 s | 32.234 s |

Both arms complete all eight expansions, every final raw/revision comparison and
dirty-key reclamation. Each writer acknowledges exactly 45 replacements, so the
same full replacement sequence—not just a similar byte count—is exercised. Both
clock samples have 0 ms reported drift. Post-run container inspection shows no OOM
or restarts. Native load runs are non-race; the default race suite is separate.

Artifacts are under `tests/nativejson/testdata/measurements/`:

- `native-rate-cpu-a2.json/.log`, `native-rate-cpu-b2.json/.log`: full evidence.
- `native-rate-cpu-comparison-v2.json`: derived comparison, generated only after
  checking matching workload fields, version 2, complete demand, 45 acknowledgments
  per writer, eight expansions, exact final checks and valid clocks.
- Corresponding `*-resources.log` files verify actual quotas, volumes and post-run
  process state. `*-utilization.log` files are individual samples, not time-series
  CPU saturation proofs.
- `native-rate-unit-v3.log`: default `go test -race ./... -count=1` passes in
  14.795 s (optional native gates off); `go vet ./...` also passes. Schedule tests
  cover fractional per-lane rates, total arrivals, window boundaries and refusal
  to credit partial or overcounted completion. The earlier `native-rate-unit-v2.log`
  retains a sandbox-blocked local HTTP listener attempt, not a code regression.

## Interpretation and next work

Follow-up: [bounded batching implementation and matched comparison](NATIVE_BATCH_PUBLICATION.md).
It reduces native call counts with exactness intact, but does not demonstrate a
write-throughput improvement against its fresh final-code baseline. It remains
opt-in; the follow-up contains the current next-work and environment handoff.

Added backend CPU helps: this matched pair completes mixed work 22.3% sooner
(1.287× completion-rate ratio), with approximately 53% lower scheduled p95. This
is not linear scaling: backend CPU ceilings doubled, but total native CPU ceilings
only rose from 2.5 to 4 CPUs, and the four-CPU VM/control store remained shared.
The closed-loop readers perform slightly different query counts. There is only
one strict final-harness pair, not a statistical scaling curve; the earlier pair
supports the direction but has the explicitly documented completion mismatch.

Neither arm establishes sustainable eight-writes/second service during concurrent
expansion: backlog grows during the offered window and drains after arrivals end.
Exact answers under the tested concurrent activity are established; arbitrary LLM
accuracy, catalog-size independence and 5/50-TB capacity are not.

The stage counters narrow the next candidate: average native load time drops from
409 to 257 ms/call, while native visibility stays near 122 versus 116 ms/call.
Both arms still make 720 native loads and 1,440 visibility calls for 720 writes.
Record preparation is approximately 4.3–4.4 ms/call. These are overlapping summed
operation timings, not additive CPU time or a complete critical-path model.
A higher-CPU utilization sample shows FE near 96% of one CPU; this suggests a
frontend/per-request limit worth testing, not a proven architectural ceiling.

Next capacity work should evaluate bounded publication/visibility batching, with
per-record revision/byte equality, durable acknowledgment, partial batch failure,
replay and concurrent replacement controls. Keep admission and exactness budgets
fixed for the comparison; do not hide queue growth by accepting more pending work.
Use the same scheduled-rate harness before/after, then run a longer fixed-rate
test and isolate frontend capacity with real additional compute. Independent-node
growth/failure and the complete metadata/relationship/LLM path remain separate
required gates before a production or migration verdict.

## Environment handoff

The replicated FE and three BEs are stopped. All seven original application
containers are restored healthy. No original data volume was deleted or modified
by cleanup in this experiment. Four fresh native fixture volume sets are retained,
with prefixes `json-storage-native-rate-20260930-a1`,
`json-storage-native-rate-20260930-b1`, `json-storage-native-rate-20260930-b2`,
and `json-storage-native-rate-20260930-a2`; each has `_fe-data`, `_be1-data`,
`_be2-data`, and `_be3-data` suffixes. The current
stopped containers reference the `a2` volumes and baseline 0.5-CPU BE quotas.
Explicitly set the intended quotas and volume prefix on the next start.

Final VM disk check: 94 GiB used / 95 GiB available, 50% of the 197 GiB filesystem.
No persistent sleep setting, `.env`, hosted model, VM allocation or production API
was changed. All initial and final measurement reports are retained.
