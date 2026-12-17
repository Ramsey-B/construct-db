> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Batch ownership reserved at admission

This fixes the admission-to-claim fragmentation identified in
[fixed-arrival testing](NATIVE_FIXED_MIXED_RATE.md). It changes the opt-in native
candidate's `WriteBatch` path, not the public product backend or API.

## Protocol change

Previously, `WriteBatch` admitted its members one at a time as immediately ready
outbox entries, then claimed the group. Automatic single-record recovery could
claim early members while later members were still being admitted. In the
previous high-rate run, at least 1,078 of 1,448 native loads came from recovery.

For a newly admitted batch member, the existing admission transaction now stores
its independent random ownership token, attempted state and existing lease
deadline together with the immutable outbox bytes, capacity reservation and
schema metadata. A publishable intent is returned only after confirmed commit.
The group uses these owned intents directly rather than making a later claim
that races recovery. Each record still commits independently: a group is not an
atomic multi-record transaction.

Public `Admit` retains immediate asynchronous eligibility. Existing pending
records are not re-reserved or given a fresh lease; the existing bounded claim
path may reclaim only ready members. Existing live owners remain protected.
No-op and conflicting members retain their independent outcomes. New and
reclaimed members together remain inside the original 16-record / 8-MiB cap.

There is no transaction held during native I/O and no namespace-wide lock.
Ambiguous commit errors return no publishable ownership. Cancellation can leave
committed work pending; automatic recovery resumes after the original lease
expires. A batch that takes longer than its lease can lose ownership; existing
native sequence checks, exact visibility proof and token-fenced completion still
prevent false acknowledgment. No lease, retry, admission or proof limit increased.

## Verification

`native-reservation-controls-v1.log` passes the real native race controls and
established single-record regressions in 25.550 seconds:

- Reproduce immediate recovery after ordinary public admission, then run both
  single-record and batch recovery after **each** reserved admission. Neither
  takes a live member; eight foreground members use one native load.
- Cancel after the first committed member. No partial group is acknowledged;
  automatic `Run` recovers only the admitted member and releases its capacity.
- Cancel before commit. No owned intent escapes and no outbox entry remains.
- Expire a reservation, recover it and publish a newer revision while the old
  caller is paused. The old caller cannot acknowledge stale data; its neighbor
  still completes and newer native bytes remain exact.
- Kill a real child process after two of four admissions. Automatic recovery
  completes those two; the unadmitted members do not appear. Established process
  death before submit, after visibility and after first completion also pass.
- Retain partial/lost/false receipt, poison-neighbor, raw-byte suffix, byte-cap,
  token-fence, no-op/replacement/deletion and coalescer controls.

`native-reservation-unit-v1.log` records the default race suite passing in
15.765 seconds; `go vet ./...` also passes. All evidence lives under
`tests/nativejson/testdata/measurements/`.

`native-reservation-controls-v2.log` adds a passing mixed group of fresh,
previously ready, live-owned and no-op members: only the live-owned member stays
pending, its lease is not refreshed/stolen, and it remains recoverable on expiry.
`native-reservation-unit-final-v1.log` records the final default race suite passing
in 16.037 seconds; final `go vet ./...` passes too.

The soak now records separate foreground and recovery/maintenance stage metrics
alongside the unchanged aggregate. Child observations feed the aggregate once;
a concurrent unit test checks this accounting. Business-query timing remains in
the existing query metrics. Observer/final-verification and record-preparation
costs remain aggregate-only. Role snapshots are taken after workers join.

## Performance gate

Repeat the existing `mixed_rate` test: sixteen writes plus eight queries per
second for 180 seconds, four 128-record collections, 256-KiB payloads, sixteen
caller lanes, one coalescer, two recovery/maintenance workers, four foreground
and two background slots, and the unchanged additional 120-second drain limit.
Verify all 2,880 writes, 1,440 exact queries, eight expansions and every final
raw/revision check. `batch_admission_reservation` marks the changed path.

Use a fresh volume prefix `json-storage-native-reservation16-v1`, the same
four-CPU/16-GiB VM, three 1-CPU/3-GiB BEs and a 1-CPU/2-GiB FE. Background recovery
remains single-record and enabled. Do not infer successful capacity from fewer
native calls or a correctness pass after the arrival window drains.

### Result

`native-reservation16-v1.json/.log` passes all 2,880 writes, 1,440 exact queries,
eight expansions, complete raw/revision verification and dirty-key reclamation.
Clock evidence is valid; the native containers have no OOMs or restarts. The
unchanged 30-second publication lease and four/two slot budgets remain recorded.

| Measurement | Earlier coalescer | Reserved admission |
| --- | ---: | ---: |
| Native loads | 1,448 | 365 |
| Native visibility queries | 2,896 | 730 |
| Single-record recovery loads | At least 1,078 (inferred) | **0 (measured)** |
| Writes outstanding at 180 s | 975 | 1,084 |
| Traffic including drain | 258.929 s | 275.770 s |
| Write scheduled-to-ack p95 | 76.407 s | 92.183 s |
| Query scheduled-to-result p95 | 287 ms | 291 ms |
| Query backlog at 180 s | 0 | 0 |

**The ownership gap is fixed; the write-capacity problem is not.** Native calls
fall 74.8%, but observed completion time and write latency are worse. Removing
accidental background publication does not create a scalable foreground pipeline.
Do not promote the coalescer to the default based on this result.

`native-reservation-comparison-v1.json` verifies equal workload/rates, bytes,
leases, per-writer acknowledgments, exactness and expansion coverage against
`native-mixed16-coalesced-v1.json`. It also requires measured recovery loads to
be zero and all loads to be attributed to foreground publication. This is a
before/after pair of fresh fixtures, not a repeated statistical comparison or
a same-code randomized A/B test. The earlier report remains unmodified.

The foreground's instrumented publisher stages total 258.357 seconds of the
275.770-second traffic interval: admission 76.853 s, visibility 68.809 s, native
load 60.206 s, intent validation 21.967 s, canonicalization 12.872 s, completion
11.873 s, schema preparation 3.896 s and slot wait 1.881 s. Unlike the previous
mixed-role counters, these stages execute serially in this one publisher. The
independent, concurrent post-ack test readbacks total another 275.048 seconds;
they are **excluded** from that serial sum. Preflight/queue overhead is not fully
instrumented. This is evidence for a serialized publication bottleneck, not an
independent-node engine ceiling or proof that more publisher lanes will help.

## Next bounded capacity change

Implemented follow-up: [bounded key-affine publication](NATIVE_PARALLEL_PUBLICATION.md)
adds and qualifies two/four lanes under these shared limits, with measured mixed
read/write comparisons. It contains the latest verdict and environment handoff.
The proposal below records this change's original next step.

Keep reserved ownership and exact per-record proofs. Next qualify a small,
key-affine publisher pool (start with two lanes), sharing the **existing global**
32-entry/32-MiB queue budget and four foreground native slots. Do not give each
lane a new full queue budget. Same record keys must retain ordering; distinct
keys may proceed independently. Add deterministic ordering, cancellation,
shutdown, partial admission, lease takeover and crash/recovery controls before
repeating the same fixed read/write workload. Require lower end-of-window backlog
and scheduling latency, not just fewer calls. Do not weaken automatic recovery,
add admission slots or extend deadlines to pass. This follow-up is not implemented
in this change. Independent-node resource growth and the complete LLM query path
remain separate production-scale gates.

## Environment handoff

Historical handoff at completion of this reservation change; use the parallel
publication follow-up for later fixture cleanup and the current environment.

All seven original application containers are restored healthy. Native FE and
three BEs are stopped. Their current volume prefix is
`json-storage-native-reservation16-v1`; the separate
`json-storage-native-reservation-controls-v1` safety fixture is also retained.
No application or fixture volumes were deleted. Final VM disk usage is 151 GiB
used / 38 GiB free (81%); check disk headroom before another fresh load fixture.
No credentials, `.env`, VM allocation or persistent sleep settings changed.
