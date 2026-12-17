> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native write/copy cost attribution

Subsequent repair: [post-cleanup cutover](NATIVE_POST_CLEANUP_CUTOVER.md) addresses
the missed cutover opportunity identified here. This document preserves the
pre-repair measurements and failures; its "final implementation" wording below
refers to the stage-instrumentation revision, not the subsequent cutover repair.

Follow-up to [protected background capacity](NATIVE_PROTECTED_MAINTENANCE.md).
The production/migration verdict remains **NO-GO**. A diagnostic is not evidence
that added nodes preserve throughput or LLM answer accuracy at 50 TB.

## Instrumentation

`Authority.SetStageMetrics(*StageMetrics)` is optional and startup-only. A nil
collector skips clocks and recording. One collector may be shared by clients;
snapshots are synchronized. No new service or dependency. Storage is fixed:
14 stages, 32 latency buckets each, with calls, errors, logical bytes, summed
wall nanoseconds and maximum duration. No IDs, payloads, SQL or error text.
Buckets have inclusive upper bounds of `2^index` microseconds; the final bucket
also includes overflow. A bucket is an interval, not an exact percentile.

Stages separate caller fixture construction, foreground admission waiting,
canonical JSON preparation, schema preparation, control admission, claim,
persisted-intent validation, native HTTP load, exact visibility, control finish,
copy-key selection, native copy insertion and exact copy comparison. A separate
stage records the harness's independent read-after-ack oracle, outside `Write`.
Load timing excludes its following visibility check. Copy insertion excludes
its following proof. Preparation occurs outside the timed control transaction.
Control times include connection acquisition, locks and commit/rollback, not
just server execution. Comparison includes native query/streaming and Go proof.
Callbacks used for fault injection can contribute to their enclosing stage.

Completed failures/cancellations are counted, with error counts but no messages.
An HTTP error followed by proven visibility still counts as a load-stage error;
it is not necessarily a failed write. Claim misses count as successful calls
with zero returned bytes. Running calls are recorded only when they finish.

Logical bytes are deliberately stage-specific:

| Stage | Meaning |
| --- | --- |
| Record/canonical/schema preparation | Raw input bytes; fixture record construction includes generating mock raw JSON |
| Admission / intent validation | Serialized wire bytes processed, including retries/no-op admissions |
| Claim | Wire bytes returned by the claim |
| Native load | Attempted HTTP request-body bytes, including failed/retried attempts |
| Visibility / independent read-after-ack oracle | Successfully scanned raw/projection/tag/coverage string lengths |
| Copy selection | Source raw bytes selected from reported lengths, not scanned disk bytes |
| Exact copy comparison | Successfully scanned variable-width columns on both sides, including raw and projected JSON |
| Waiting / finish / copy insert | Zero: these stages do not measure bytes |

Do not add these bytes to estimate unique data or physical I/O. Do not add
concurrent stage durations to infer elapsed workload time. The counters do not
cover every scheduling/control operation or final test oracle; they are not a
complete latency decomposition. They also do not separate native queueing from
native execution. That needs correlated server evidence.

## Bounded diagnostic

The existing soak now records separate seed and traffic/final-verification
snapshots. Collectors are replaced only after seed goroutines join and before
workers/writers start. Failure reports retain the current phase's snapshot.

`NATIVE_EXPANSION_SOAK_PROFILE=diagnostic` uses 64 records per source collection,
four collections, roughly 256 KiB raw per record (64 MiB total), four writers,
two readers and two maintenance workers. It keeps both growth rounds, all exact
scalar/array/join checks, final byte-exact raw/revision checks and dirty-key
reclamation. It uses the existing 30-second minimum traffic plus 120-second
convergence allowance. The unchanged `pressure` profile remains the capacity
gate; the diagnostic has fewer records and writers and cannot replace it.

Run on the provisioned local fixture without reading `.env`:

```sh
cd tests/nativejson
DORIS_SQL_ADDR=127.0.0.1:19430 \
DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_EXPANSION_SOAK=1 NATIVE_EXPANSION_SOAK_PROFILE=diagnostic \
NATIVE_SUBMISSION_MODE=protected NATIVE_SUBMISSION_SLOTS=4 \
NATIVE_BACKGROUND_SLOTS=2 \
NATIVE_EXPANSION_SOAK_REPORT=testdata/measurements/native-stage-diagnostic-v1.json \
go test -count=1 -v -run '^TestNativeMultiScopeExpansionSoak$' -timeout 6m ./...
```

Use a new artifact name on repeats. No hosted model calls. Local native data
volumes are retained, so compaction/cache history is not a controlled clean-state
comparison. The single-host VM does not test independent-node horizontal scale.

## First measurement and bounded optimization

`testdata/measurements/native-stage-diagnostic-v1.json/.log` passes: 64.035 MiB
initial raw data, 18.394 s source seeding, 98.418 s mixed traffic, all eight
expansions, 589 checked writes, 976 exact queries and final raw/revision verification,
and complete dirty-key reclamation. No race detector on this cost run. VM: four
CPUs, 16 GiB; one CPU per FE/BE, FE 2 GiB/1 GiB heap, BEs 3 GiB/2304 MiB native
limit; three BEs. Other local applications stopped except the control PostgreSQL.

The initial counter version combined protocol visibility with the harness's
independent read-after-ack check. Its 1,767 visibility calls are **not** three
checks inside each `Write`: the harness contributes 589 of them. Version 2 records
that oracle separately. Do not compare the visibility totals without this split.

| Mixed-traffic stage (first run) | Calls | Mean per call | Summed logical bytes |
| --- | ---: | ---: | ---: |
| Canonical preparation | 687 | 8.07 ms | 171.84 MiB raw |
| Control admission | 687 | 28.23 ms | 344.62 MiB wire |
| Native load | 589 | 252.40 ms | 295.46 MiB attempted wire |
| Visibility, including independent oracle | 1,767 | 106.86 ms | 443.78 MiB returned strings |
| Copy insert | 257 | 339.01 ms | Not measured |
| Exact copy comparison | 257 | 204.00 ms | 964.97 MiB returned proof columns |

This points to native operation/proof cost and repeated catch-up work as the
larger target. It does not identify how much of that cost is execution, planning,
dispatch, disk, or compaction. Source bytes were copied through two growth rounds
under churn; proof bytes include both raw and projected JSON on both sides.
These figures are not a storage amplification ratio for a static dataset.

Removed one redundant `recordForEncoding` call inside `canonicalAuthorityRecord`:
the record is still reconstructed from untrusted raw input once, then encoded
directly with the same JSON encoder/newline and 8 MiB raw/wire caps. Persisted
intent validation, native visibility, exact copy comparison, token fencing and
dirty-key cleanup are unchanged. General `encodeBatch` still validates inputs.

A frozen copy of the old canonicalization algorithm checks exact wire and record
equivalence for legacy/current projections, duplicate keys, decimals, large
integers, arrays, scalar roots, escaped strings, raw-only data, oversized raw and
wire bodies, forged caller metadata, invalid identities and tombstones. Every
accepted example also passes persisted-intent validation.

`native-canonical-single-bench-v1.log` contains three paired-algorithm microbenchmark
samples for 256 KiB records, without native traffic. Median canonical preparation
falls from 7.423 to 4.362 ms (~41%); allocated bytes fall from about 8.07 MB to
4.36 MB (~46%). This is a **preparation-only** improvement, not a capacity fix or
an end-to-end throughput claim. Preparation was a small part of measured latency.

## Next architectural experiment

The repeat below adds an important constraint: batching alone is not the next
capacity fix. First establish a stable **byte-rate balance and cutover opportunity**
under sustained writes. Operation-slot counts and a closed-loop writer count do
not constrain incoming changed bytes. Use controlled offered byte rates, record
dirty-byte arrival/removal and fence refusal reasons, and test whether the gap
between committed cleanup and the next ready turn replenishes the drain budget.
If so, evaluate a bounded post-commit cutover recheck or scoped byte-aware
backpressure without restoring the dirty-lock/scope-lock deadlock, starving other
collections, weakening proof, or extending the fence/deadline budgets. This is
an open experiment, not an implemented liveness guarantee.

Do not increase concurrency or relax the pressure deadline to disguise these
per-record costs. Once cutover progress is stable, evaluate bounded multi-record
native publication and bounded multi-key exact visibility, using the existing durable
outbox rather than adding a broker or another database.

1. First implement an isolated batch recovery path with fixed record/wire/proof
   byte bounds and short collection delay. Keep immutable admitted bytes,
   per-record lease tokens, revision ordering and exact proof before completion.
   Never infer per-record success from a batch receipt, count or hash alone.
   A failed/ambiguous batch must leave every unproven record recoverable; don't
   require a permanently stored second copy of the payload.
2. Exercise partial visibility, lost HTTP response, death after native commit,
   expired/reclaimed tokens, mixed tombstones/replacements, competing maintenance,
   and byte-limit pages. Verify all successful acknowledgments independently.
   Keep namespace/authorization boundaries explicit; no arbitrary cross-tenant
   query batches. Do not ship a new public batch acknowledgment contract casually.
3. Compare single vs bounded-batch recovery on repeatable fixture state and
   controlled offered byte rates. Record accepted bytes/s, pending/dirty backlog
   slope, native calls per acknowledged byte, proof bytes, query latency, cutover
   time and server commit/rowset/compaction counters. Retain race and non-race gates.
4. Only retain batching if it improves service capacity without delaying queries
   or starving maintenance. Run the unchanged sixteen-writer pressure gate and
   matched resource growth test before any scale claim. Independent-node and
   end-to-end LLM accuracy gates remain separate and mandatory.

The stage instrumentation is implemented; server-side correlation and controlled
arrival-rate qualification are still open. No mutation batching is implemented
by this change, and no existing failed pressure artifact is replaced.

## Repeat: convergence fails despite cheaper preparation

`native-stage-diagnostic-single-v2.json/.log` uses the same diagnostic size,
resources, slots and deadline with the single-pass encoder and separate oracle
counter. It **fails** at 150.030 s traffic (164.12 s total, 11.773 s source seed).
It checks 1,358 acknowledged writes and 2,202 exact scalar/array/join queries, but
finishes **zero of eight expansions**. All four first bulk copies finish; none
can complete cutover under continued traffic. Final full raw/revision and dirty
reclamation oracles are therefore **not reached**. No native result mismatch
was reported before the convergence failure. The final stage snapshot includes
calls cancelled by failure teardown; stage errors are not all proof mismatches.

There are 674 committed live catch-up passes. At the deadline each scope still
has two or three dirty keys, about 1.05–1.58 MB wire bytes. Two such records already
exceed the unchanged 1 MiB live-cutover wire budget, despite representing only
about 512 KiB of raw JSON. This is a bounded-backlog/non-converging-cutover signal,
not evidence that the table is too large to scan or Go cannot hold the dataset.
The precise role of the post-cleanup scheduling gap still needs a targeted test.

Mean preparation drops to 5.07 ms, native load is 169.11 ms, protocol visibility
62.01 ms/call, independent oracle 64.27 ms, copy insert 245.19 ms, exact copy proof
131.90 ms. The failed run returns 1,495.60 MiB of copy-proof string columns.
Native calls also get faster, which cannot be explained by removing one Go parse
alone. Retained-state compaction/cache history, different workload phases and the
shared host prevent attributing the end-to-end change to the encoder optimization.
This comparison proves neither a throughput gain nor a causal regression from it.

The preparation improvement is retained because exact wire compatibility and its
isolated cost reduction are independently tested. **The final implementation does
not pass this larger-record convergence diagnostic**; the initial pass must not
be used to advertise it as capacity-qualified. More completed writes are not a
pass when maintenance fails to finish. No further concurrency sweep was run.

## Regression results

- `native-stage-unit-v1.log`: default `go test -race ./...` passes in 14.533 s,
  including fixed histogram bounds, concurrent snapshots, failed/cancelled load
  accounting, ambiguous-response exact verification and canonical wire equivalence.
  Optional native gates are not enabled by that default run. `go vet ./...` passes.
- `native-stage-race-controls-v2.log`: targeted native suite passes in 89.585 s:
  authority concurrent writers/no-op/delete/replay/crash controls; both catch-up
  fairness cases; protected autonomous maintenance; eleven live-expansion controls;
  both corruption refusal cases; protected frozen drain; protected admission;
  and the existing small-record smoke workload with the metrics enabled.
- `native-stage-race-smoke-v2.json`: 449 checked writes, 656 exact queries, all
  eight expansions, final exact raw/revision checks and dirty-key reclamation.
  Its 4.035 MiB initial raw footprint is not the failed 64 MiB diagnostic or the
  larger pressure gate. Race correctness success does not override those failures.

## Environment handoff

All seven original application containers are restored and verified healthy.
Native FE/BE test containers are stopped; four-CPU/16-GiB VM and one-CPU native
quotas are unchanged. No data or volumes were deleted. Final VM disk check:
147 GiB used, 42 GiB available on the 197 GiB filesystem. Successful and failed
diagnostic fixtures/artifacts remain available. No `.env` or model credentials
were read or changed; no hosted model calls or production API changes occurred.
