> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Repeated-load memory qualification

Later follow-up: the [mixed-maintenance allocator fix](DISTRIBUTED_MIXED_MAINTENANCE.md#native-allocator-fix-and-repeated-qualification)
addresses freed native memory retained by glibc. `MALLOC_ARENA_MAX=2` passes
two five-minute mixed runs and a twice-rate short run on uninterrupted engines,
with coordinator peak stable at 87.0% and the original resource limits. The
historical results below remain unchanged; this is not a massive-scale pass.

Follow-up to the [worker OOM](DISTRIBUTED_COHORT_CAPACITY_QUALIFICATION.md).
This concerns the isolated distributed backend, not the production `/v1` path
or end-to-end LLM accuracy. No additional service or dependency is introduced.

## Diagnosis and controlled change

The surviving worker remained almost at its 1,536-MiB cgroup limit while idle.
For **diagnostics only**, its limit was temporarily raised to 2 GiB so a bounded
`jcmd` process could run without killing it. No load qualification ran at that
larger limit. The next engine recreation restored the original cap on all nodes;
PostgreSQL and object-store volumes were not recreated or deleted.

[Recorded observations](../../testdata/measurements/distributed-worker-memory-diagnosis.json):
768 MiB heap committed, about 429 MiB used, about 341 MiB metaspace committed,
20,447 class loaders and 59,245 classes. An explicit idle diagnostic GC reduced
heap use to about 260 MiB but did not reduce metaspace. This identifies substantial
retained class metadata, **not the sole cause of every remaining native byte**.
Periodic forced GC is not the proposed fix.

The experiment changes `compiler.expression-cache-size` from 10,000 to 256 on
workers and coordinator. Its default and meaning are defined in the
[pinned Trino 483 source](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/sql/planner/CompilerConfig.java).
This is an entry-count bound on that cache, not a byte limit on all engine caches.
It may trade memory for compilation CPU. The first experiment left heap, CPU,
query-memory and container limits unchanged. Do not generalize this small-node
setting to production.

`-XX:NativeMemoryTracking=summary` enables JVM memory attribution after restart.
[JDK 25 documentation](https://docs.oracle.com/en/java/javase/25/vm/native-memory-tracking.html)
warns that tracking adds overhead and excludes third-party native allocations;
its committed-memory totals must not be equated with resident cgroup memory.
Native diagnostic commands run outside timed workload intervals. Neither the
fresh restart nor NMT instrumentation permits a clean speedup comparison with
the earlier long-lived, uninstrumented JVMs.

## Cache-only result and revised budget

The [cache-only run](../../testdata/measurements/distributed-cohort-memory-cache256-1.json)
completed all 705 SQL checks in 207.056 seconds and drained every newly accepted
queue, but **failed the memory gate**. Coordinator lifetime peak was
1,537,822,720 bytes (95.48% of its limit); worker peaks were 1,292,541,952 and
1,395,245,056 bytes. No missing samples were replaced with success.

[Post-run native diagnostics](../../testdata/measurements/distributed-memory-cache256-native.txt)
list coordinator then worker 1. Coordinator NMT reported 1,265 MiB committed,
including 768 MiB heap, 55 MiB Class, 182 MiB Metaspace and 99 MiB Code;
RSS was about 1,447 MiB. Worker 1 had about 202 MiB combined metadata/class-space
commitment, versus about 341 MiB on the old surviving worker. Different lifetimes
and node roles prevent treating that as a controlled same-workload reduction.
NMT and RSS are not additive or directly interchangeable; the remaining gap is
not sufficient evidence to name an allocator leak.

Cache bounding alone did not reserve enough process headroom. The revised
qualification configuration sets `-Xmx640M` and `-XX:MaxMetaspaceSize=256M`,
retaining the 128-MiB code-cache limit and the 256-entry expression-cache limit.
Query memory/headroom settings stay at 256 MiB each, whose sum remains below the
640-MiB heap. The container remains 1,536 MiB and 1 CPU. This reduces the heap
budget rather than adding machine capacity. A metaspace limit can itself cause
an OOM if eviction/collection cannot keep up; repeated exact workloads must pass,
not merely exchange a kernel OOM for a JVM OOM. Other native allocations and
thread stacks are not all covered by these caps, so the cgroup gate remains
necessary. This is not a proof of a universal whole-process bound.

## Three consecutive runs: passed the local gate

Measured 2026-09-17 UTC, with no engine restarts between runs:

| Report | SQL checks | Duration | Coordinator peak MiB | Worker 1 / 2 peak MiB |
| --- | ---: | ---: | ---: | ---: |
| [First](../../testdata/measurements/distributed-cohort-memory-budget-1.json) | 689 | 206.600 s | 1,380.47 | 1,212.28 / 1,275.55 |
| [Second](../../testdata/measurements/distributed-cohort-memory-budget-2.json) | 793 | 162.278 s | 1,395.83 | 1,228.68 / 1,305.80 |
| [Third](../../testdata/measurements/distributed-cohort-memory-budget-3.json) | 767 | 157.465 s | 1,402.80 | 1,236.80 / 1,313.45 |

All **2,249 SQL checks** passed over 526.343 seconds of reported workload time.
All newly accepted requests published and each new queue drained. Process-start
ticks and cgroup identities stayed identical across all samples in all three
reports; kernel limit-hit, OOM and OOM-kill counters stayed zero. The worst
lifetime peak left about 133 MiB / 8.7% headroom under the unchanged container cap.
No restart, explicit GC, or diagnostic JVM was used between these three workloads.

Peaks still increased between runs. This is a successful short repeated-load
regression screen, **not a proven long-term plateau or production capacity pass**.
The first cold run is also not interchangeable with the warmer repeats.

Normal 512-record requests with readers delivered about 162 and 151 input
operations/s in the two warm repeats, with publication-lag p95 of 11.56 and
13.55 seconds. Six and seven of twelve offered requests were refused. These are
not improved-capacity results relative to the earlier partial run; resource
budgeting, cache churn, NMT and sampling change the comparison. Finishing safely
does not satisfy a high-ingestion/low-freshness target by itself. No capacity or
accuracy gate was relaxed to obtain these passes.

[Final idle native diagnostics](../../testdata/measurements/distributed-memory-budget-native.json)
show approximately 233 MiB committed metaspace/class space on the coordinator
and 205 MiB on worker 1, under the 256-MiB cap. The first worker-2 attach attempt
incorrectly assumed PID 7 and failed; the
[corrected diagnostic](../../testdata/measurements/distributed-memory-budget-worker2-native.json)
discovers its PID and also shows about 205 MiB. The load sampler discovers the PID
already, so that diagnostic error did not affect the qualification evidence.
These post-run commands are outside the reported workload timing and peaks.

Full Go tests and vet passed. Targeted distributed/client/CLI race tests passed,
including repeated sampler lifecycle tests for periodic collection, joining before
the final sample, and independent final diagnostics after a workload deadline.

## Automatic memory gate

`-mode cohort-capacity` now captures all three engines before, approximately
every five seconds during, and after the workload, directly into the existing
exclusive-create JSON report. It reads procfs/cgroup files rather than launching
a diagnostic JVM alongside queries. No new monitoring product is needed.

Recorded counters include resident/anonymous JVM memory, thread count, process
start ticks, cgroup identity, current/maximum/lifetime-peak memory and kernel
limit-hit/OOM counters. Samples across nodes are sequential, not synchronized.
The kernel lifetime peak catches transient peaks between samples and deliberately
persists across qualification runs on the same containers.

Even if SQL correctness succeeds, the report fails when:

- memory evidence is missing, malformed or the container limit differs;
- an engine restarts or its cgroup changes during the sampled interval;
- a cgroup has a limit-hit or OOM event;
- lifetime peak memory exceeds 95% of its cap (less than 5% headroom).

This is a conservative **measurement acceptance gate**, not production admission
control, a whole-process memory proof, or a background repair system. It does not
interrupt/replay a write on pressure. Failed SQL still uses the durable journal;
failure evidence is not cleared automatically to make the next test pass.
The CLI's bounded deadline bounds sample retention. Sampling itself adds some
load and is present on all new capacity runs.

## Recovery boundary

The original failed domain `dq_1789601435646708000_cohort6` must remain unchanged:
published sequence 1, four pending requests, request 2 applying, confirmed raw
snapshot and an unresolved array step. Restarting engines is not proof of whether
an uncertain Iceberg commit occurred. No ownership reset, replay, publication
advance or deletion of this domain is part of this memory experiment.

After all three runs, a [read-only pinned-view audit](../../testdata/measurements/distributed-memory-retained-view.sql)
still returned exactly 8,323 tenant-a parents, 253 array elements and decimal sum
316.25, with zero orphan/revision mismatches, deleted records or missing compound
owner/account matches. The [query transcript](../../testdata/measurements/distributed-memory-retained-view.json)
records terminal success. PostgreSQL still showed watermark 1, busy request 2,
four pending requests / 175,640 bytes, confirmed raw and unresolved array steps.
This verifies continued access to the last good view, **not recovery of the four
pending requests**.

The existing exact reader, mutation-order and partial-publication tests still
run. Safe history-independent recovery for the **grouped native compiler** remains
separate work; success of the older receipt compiler must not be credited to it.

## Reproduction and limits

Rebuild the engines once with the documented Compose command, then execute
multiple normal-build `cohort-capacity` runs with distinct report filenames,
**without restarting between them**. The report's `memory` section is automatic.
Retain failures and inspect both memory and queue-drain outcomes.

Repeated local runs are a regression screen, not proof of a days-long plateau,
50-TB capacity, arbitrary schemas, large concurrency or safe maintenance.
Growing metadata/history, old-array rewrite work, publication fixed cost and
native grouped-write recovery remain independent architectural gates.

In particular, literal-heavy generated SQL creates query-compilation work in
addition to processing rows. Bounding retention helps the local process budget;
it does not make that write representation scale cheaply. The architecture plan's
bounded immutable-batch staging experiment remains relevant if fixed publication
and compilation costs cannot satisfy the target ingest rate. No new write plane
or production inference behavior is implied by this memory change.
