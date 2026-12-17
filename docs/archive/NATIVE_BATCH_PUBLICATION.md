> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded native publication and visibility batching

This is an opt-in extension of the native candidate, not a production API
cutover, additional service, or qualification of arbitrary LLM answers.

## Contract

`Authority.WriteBatch` accepts 1–16 distinct record keys and at most 8 MiB of
encoded wire. Input and duplicate-key bounds are checked before admission. The
normal foreground submission pool is still required; its slot count is unchanged.
Admission, schema inference, dirty tracking and durable capacity accounting remain
per record. The call is **not** an atomic multi-record transaction. Inspect every
`BatchWriteResult`: only `Result.Complete` with no error is an acknowledgment.

New foreground members now receive an independent token in their admission
transaction; see [the reservation fix](NATIVE_BATCH_RESERVATION.md). This closes
the window where recovery could fragment a group before its later claim. Public
asynchronous admission and existing pending leases are unchanged.

Previously admitted ready intents are claimed under independent tokens, inside a short PostgreSQL
transaction. The claim first reads bounded size/key metadata and fetches payloads
only for the prefix fitting the byte cap. No native network I/O occurs while that
transaction holds locks. A live lease is not stolen; ambiguous claim commits are
not submitted and are left for lease-expiry recovery.

Visibility uses one SQL round-trip over bounded key branches. Each returns at
most two rows, detects duplicate identities, checks identity/revision/deletion,
and compares raw bytes, projection, schema tags and coverage with the existing
single-record comparator. Raw output is capped per expected record with an extra
character so a longer value cannot be truncated into a match. Tags and coverage
keep their existing bounds. Small native result blocks avoid an unbounded export.

Missing records share one Stream Load of their original immutable intent bytes.
Receipt row count matches the actual subset. Neither HTTP success nor a matching
label establishes success: exact visibility is checked after every attempt. A
visible member finishes under its own previous-revision/token/digest fence and
is removed from subsequent submissions. Failed members retain durable work and
back off independently. A corrupt neighbor does not prevent healthy completion.

`Authority.RecoverBatch` uses the background submission budget. The existing
automatic `Run` loop opts in through startup-only `SetRecoveryBatchLimit(1..16)`
or worker environment `NATIVE_RECOVERY_BATCH_RECORDS`. Default behavior remains
one record. Each recovery turn still alternates with one maintenance turn; it
does not wait to fill a batch.

## Automatic foreground coalescing

`NewBatchWriter(ctx, authority)` is an optional process-local adapter for ordinary
concurrent `Write` calls. It has one publication worker, up to 32 queued plus
in-flight requests, and a 32 MiB encoded-wire budget. Each native batch remains
bounded by 16 records / 8 MiB, with at most a 10 ms collection window. Overflow
returns backpressure; no unbounded queue, new broker or larger native slot pool
is introduced. Duplicate keys are split into separate batches.

This is not a durable queue: before authority admission, process loss requires
caller retry. Cancellation after enqueue may leave admitted or completed durable
work, just as cancellation during a single write can; it never implies rollback.
Buffered per-request replies prevent abandoned callers from blocking the worker.
`Close` cancels the worker, resolves queued callers, releases queue accounting and
waits for shutdown. Startup configuration must not be mutated concurrently.

The scheduled-rate harness enables it with `NATIVE_BATCH_WRITES=1`. The seed path,
offered arrival times/counts, sixteen caller lanes, two readers, two maintenance
workers, native admission limits, expansion deadlines and exact oracles remain
unchanged. Grouping uses one process-local publication worker rather than sixteen
independent synchronous callers; this is part of the tested batching strategy,
not a claim of identical internal execution concurrency.

## Qualification

Safety evidence in `tests/nativejson/testdata/measurements/`:

- `native-batch-controls-v4.log`: final focused race controls pass in 12.754 s.
  Covers cross-tenant/collection identities, no-ops/replacement/tombstones, exact
  Unicode/raw suffix checks, lost and fabricated receipts, actual partial native
  publication, poison neighbors, byte caps, token takeover/newer revisions,
  coalescing, bounded queues, queued cancellation and shutdown. Actual child
  processes die before submission, after visibility, and after the first finish;
  automatic batch recovery completes all remaining records.
- `native-batch-controls-v3.log`: preceding controls plus the established
  single-record authority crash/lease/sequence regressions pass in 16.399 s.
- `native-batch-unit-final-v1.log`: final default race suite passes in 15.882 s,
  optional native gates off. `go vet ./...` also passes.
- `native-batch-controls-v2.log` retains an initial test failure: an immediate
  recovery call correctly found no ready work during the intentional retry delay.
  The test now makes its own failed fixture intents due before asserting recovery;
  production backoff was not changed.

The first scheduled load attempt, `native-batch-coalesced-v1.json/.log`, is retained
as failed, not a capacity pass. It incorrectly used the observer's 300 ms fixture
lease instead of the foreground clients' established 30-second lease. Recovery
could overlap still-running batch publication, and a duplicate-label recovery
error stopped the test after 131 acknowledged writes. Clock evidence was valid.
The corrected harness binds the coalescer to `clients[0]`, preserving the same
foreground lease/routing/admission configuration, and reports
`publication_lease_ms` for both arms. The production authority lease is unchanged.

`native-batch-coalesced-v2.json/.log` retains a separate provisioning failure:
two BEs were alive but had not yet reported disks to the FE. No seed/write workload
ran. After verifying all three usable disk reports, `v3` uses a fresh namespace
on those otherwise unused qualification volumes. This failed startup is not a
batching capacity result. Future fixture starts must check disk reports, not just
container startup or heartbeat liveness.

### Fresh final-code comparison

Both arms use the same four-CPU / 16 GiB VM, three 1-CPU / 3-GiB BEs (2304M native
limit), 1-CPU / 2-GiB FE (1024m heap), four foreground/two background submission
slots, two maintenance workers, sixteen scheduled writer lanes and two closed-loop
readers. Each offers eight 256-KiB-payload replacements per second for 90 seconds,
then requires all 720 arrivals and all eight expansions to finish within the
unchanged deadline. Initial raw bytes are 134,290,836; replacement raw bytes are
188,846,471 in both. Foreground publication leases are 30 seconds in both.
Background recovery stays single-record in this pair to isolate foreground
coalescing; batched automatic recovery is qualified separately by the controls.

| Measurement | Single-record baseline | Bounded coalescer |
| --- | ---: | ---: |
| Traffic including catch-up | 93.314 s | 95.017 s |
| Scheduled-to-ack p95 | 10.249 s | 9.621 s |
| Peak sampled scheduled backlog | 61 | 63 |
| Native loads | 720 | 253 |
| Native visibility queries | 1,440 | 506 |
| Exact scalar/array/join queries | 948 | 1,224 |
| Last expansion completes at | 72.834 s | 65.874 s |
| Copying write p95 excluding scheduled wait | 3.367–3.666 s | 2.701–3.214 s |
| Copying query p95 | 328–409 ms | 323–424 ms |

All 720 writes (45 per writer), all eight expansions, every final raw/revision
check and dirty-key cleanup pass in both arms. Clock samples are valid with 0 ms
reported drift; post-run inspections show no OOMs or container restarts.
The native load/visibility call reduction is 64.9%, but **this pair does not show
a write-throughput improvement**: total traffic time is slightly worse and peak
backlog is essentially unchanged. Query counts improve under the same closed-loop
reader policy, but the actual read workload is not fixed across arms. The offered
90-second window also imposes a floor on completion time. Do not substitute an
older slower baseline to turn this matched result into a stronger speedup claim.

Evidence: `native-batch-baseline-v1.json/.log`,
`native-batch-coalesced-v3.json/.log`, their `*-resources.log` inspections, and
`native-batch-comparison-v1.json` under the measurement directory. The derived
comparison verifies matching workload fields/leases/bytes, all 720 acknowledgments,
45 per writer, eight expansions, valid clocks and complete exactness flags.
Earlier attempts and controls remain preserved separately.

## Decision and next work

Latest follow-up: [admission reservation](NATIVE_BATCH_RESERVATION.md) fixes and
tests foreground/recovery fragmentation, including process loss after partial
admission. Recovery loads reach zero, but the single publisher still overloads.
That report supplies the current bounded-parallelism next step and environment
handoff; the following paragraphs preserve the earlier decisions.

Follow-up completed: [fixed read/write arrivals](NATIVE_FIXED_MIXED_RATE.md)
uses 180-second windows at eight and sixteen writes/s with eight queries/s.
All exactness gates pass, but both paths overload at sixteen writes/s. It also
identifies single-record recovery claiming members during batch admission, before
the group claims them. The next target is a controlled, crash-safe fix for that
fragmentation, with role-separated attribution, before publisher concurrency
changes. That report supersedes the next-work and environment handoff below.

Keep both foreground coalescing and multi-record background recovery opt-in. The
implementation has real failure/replay and exactness evidence and substantially
fewer native calls, but it is not yet a sustained-capacity fix or a production
default. There is no new public endpoint or change to the running product API.

Next, qualify a longer arrival-rate sweep with a fixed offered **read** workload
as well as writes. Compare single-record and batched paths at the same resource
budget, recording backlog slope and per-tenant latency, not just terminal counts.
The current single publication worker and repeated per-record preparation/control
transactions are candidate residual costs, not diagnosed architectural ceilings.
Measure before increasing batch-worker count; retain the current byte, admission,
token and exactness safeguards. Resource-growth, independent-node failure tests,
larger varied catalogs and the complete LLM query path remain required.

## Environment handoff

All seven original distributed/architecture application containers are restored
healthy. The replicated FE/three BEs are stopped, configured at 1 CPU each with
the same 2-GiB FE / 3-GiB BE limits. Current stopped containers reference prefix
`json-storage-native-batch-baseline-v1`. This turn also retains the fixture volume
sets `json-storage-native-batch-20260930-v1`,
`json-storage-native-batch-coalesced-v1`, and
`json-storage-native-batch-coalesced-v2` (the passing v3 run uses the latter).
Each set has `_fe-data`, `_be1-data`, `_be2-data`, and `_be3-data` volumes.
No fixture volume was deleted; original application data and all measurement
reports remain. Final VM disk check is 107 GiB used / 82 GiB available (57%).
No `.env`, model credential, VM allocation or persistent sleep setting changed.
