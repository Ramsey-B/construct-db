> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Mixed ingestion, readers, and automatic maintenance qualification

Date: 2026-09-22

This combines the file-based writer and bounded partition rebuild in one local
workload. It is a qualification harness, not the production API, durable
dispatcher, physical garbage collector, or LLM query planner.

## Workload and correctness contract

The Go runner submits fixed-arrival requests regardless of previous completion.
Each request contains 128 mutations: new records, a rotating background-record
replacement, and an explicit deletion. Arrays have two elements, with a
32-element burst every fifth request. Keys are opaque hashes. There are 8,192
background records, four compound-key owners, and an unrelated tenant whose
values must not leak into the target tenant's results.

Two readers continually register a published raw/array snapshot pair, execute
exact decimal aggregates and compound owner/account joins, and release that pin
only after successful completion. A separate old pair stays pinned for the
whole run. An independent in-memory oracle tracks the bounded fixture, not
production data. Final checks compare every raw record and the entire projected
array multiset, including duplicates and ordinals, and recheck the old reader.

One writer serializes publication and maintenance **per domain**. After every
two committed groups it automatically rebuilds the capped target partition,
adopts both private candidates atomically, expires unprotected snapshot history,
and retires completed private aliases without purging objects. Arrivals continue
queuing and readers continue querying while maintenance runs. This does not
claim that competing writers can safely mutate the same table pair in parallel.

Reader registration/release can invalidate retention preparation. Only the
explicit, precommit `ErrRetentionProtectionChanged` conflict is eligible for
re-preparation, at most eight attempts. Unknown commit outcomes are not blindly
retried. Failed or uncertain reads retain their pins.

## Fixed limits

- Queue: four pending requests, 1 MiB; no automatic queue expansion.
- Group: four requests, 512 KiB, 2,048 mutations, 16,384 array elements.
- Rebuild: existing eight-file/4-MiB selected-partition limit per table.
- Post-maintenance gate: at most 12 current manifests, six retained snapshots,
  and 16 KiB current metadata JSON per table. The snapshot allowance covers
  concurrent transient readers in addition to the long-lived pin and recent tail.
- PostgreSQL observation: at most 16 connections for the fixture database/user.
- Go runner: two CPUs/3 GiB; Trino coordinator and each of two workers retain
  their existing one-CPU/1.5-GiB limits. Existing engine cgroup gates still apply.
- A refusal, incomplete drain, incorrect query, insufficient reader/maintenance
  coverage, or breached resource gate fails the run. Latencies are reported;
  there is not yet a production latency SLO or statistical capacity estimate.

## Preserved measurements

### September 22 automatic native-heap trimming experiment

The preceding 98.1% failure is retained below. A labeled, idle diagnostic on that
same coordinator used `System.trim_native_heap`, without Java GC or a restart.
RSS fell by about **138 MiB**; cgroup current fell from 1,517,535,232 to
1,372,573,696 bytes. Java heap use stayed at 375,519 KiB and the failed lifetime
peak remained 1,579,753,472 bytes. This establishes reclaimable allocator retention
as one contributor, not the absence of any other growth/leak.
Evidence: `fileplane-native-trim-diagnostic.json`.

The new candidate configuration adds `-XX:TrimNativeHeapInterval=30000` to the
existing JVM settings. This is the JDK's dedicated native-heap trimming mechanism
on Linux/glibc, not a forced-Java-GC loop or extra sidecar; it has an overhead
tradeoff. See the [JDK 25 option](https://docs.oracle.com/en/java/javase/25/docs/specs/man/java.html#advanced-runtime-options-for-java)
and [diagnostic command](https://docs.oracle.com/en/java/javase/25/docs/specs/man/jcmd.html).

Only Trino containers were recreated to apply this **changed profile**, at
2026-09-22 19:28:21 UTC. Data/volumes and baseline reports remain intact. CPU,
1.5-GiB memory limits, query/cache budgets, `MALLOC_ARENA_MAX=2`, and the 95% lifetime
peak gate were unchanged. Coordinator image:
`sha256:5f57858c543c7d4756873a5f7020d7207220651de70f02a5f9ca9d8f0c2c8da2`;
worker image:
`sha256:3d0f4c95df944887a6c8afc123c3af17e7bfed848f8634876e5563a1c97e73a6`.

`fileplane-mixed-native-trim-5m.json` passes the same outer and inner gates:
9,728 mutations, 785 exact concurrent reads, 38 maintenance cycles, zero refused
writes and complete drain. Publication lag p95 is 291 ms; read p95 is 1,277 ms.
Coordinator lifetime peak is **86.31%**, workers 82.59%/84.03%. The process starts
cold here, so this result alone is insufficient to claim stable memory. A
no-restart warmed repeat is required. No image build overlapped this load run.

`fileplane-mixed-native-trim-repeat-5m.json` also passes, without any engine
restart: another 9,728 mutations, 911 exact reads, 37 maintenance cycles, zero
refusals and full drain. Coordinator lifetime peak reaches **87.09%**; worker
peaks remain 82.59%/84.03%. Final coordinator current usage is 1,381,150,720 bytes.
However publication lag p95 is **4,164 ms**, with a 7,697-ms middle-window p95;
read p95 is 1,280 ms. Host-side Go tests/fuzz instrumentation compilation ran
during this measurement (no image build or extra engine query workload). This
confounds latency attribution; the memory/correctness pass is not a latency fix
or a production freshness SLO.

`fileplane-mixed-native-trim-quiet-5m.json` supplies that quiet repeat, on the same
uninterrupted engines with no concurrent host tests, builds or extra engine query
workload. It passes: **9,728 mutations, 1,019 exact reads, 38 maintenance cycles,
zero refusals and full drain**. Publication lag p95 is **241 ms**, read p95
1,176 ms, and maximum submission lateness 2 ms. Coordinator lifetime peak stays
unchanged at **1,402,732,544 bytes (87.09%)**; final current is 1,361,526,784 bytes.
Worker lifetime peaks also stay unchanged. The three runs total 29,184 mutations,
2,715 exact reads and 113 maintenance cycles without restarting between runs.
This is encouraging short-repeat evidence, not a causal latency attribution or
an hour/day-scale memory plateau. Late-window read p95 still rises from 507 to
971 to 1,520 ms as the queried fixture grows.

The post-run read-only `fileplane-native-trim-final-diagnosis.json` confirms the
30,000-ms JVM setting, about 46,183 loaded classes and 345,020 KiB used Java heap
out of 655,360 KiB committed. Diagnostic `jcmd` helper processes run **outside**
load intervals; the final diagnostic observes a higher cgroup lifetime peak of
1,421,467,648 bytes (88.25%). This peak is not reset or hidden from future runs.
Neither the tracked heap/native categories nor these short passes prove all
growth bounded. The hour-long and combined collection/projection workload gates
remain open, along with actual populated-data and concurrent-user scale tests.

### September 22 follow-up: still below the gate, not comfortable headroom

`fileplane-mixed-catalog-era-5m.json` repeats the unchanged five-minute workload
on the same uninterrupted engines. All 76 requests publish: **9,728 mutations,
928 exact concurrent queries, 38 maintenance cycles, zero refusals**, and no
remaining queue after drain. Publication lag p95 is 266 ms and read p95 1,144 ms.
No image build overlapped this run.

The outer memory gate also passes, but coordinator lifetime peak advances from
1,437,294,592 bytes (89.2% of its limit) to **1,502,658,560 bytes (93.3%)**. Its final
current usage is 1,500,315,648 bytes. The 95% gate and 1.5-GiB engine limits were
not raised, and engines were not restarted to erase earlier peaks. Worker lifetime
peaks are 84.1% and 87.2%.

Early/middle/late read p95 is 804/830/1,358 ms, with 355/337/236 observed reads in
those windows. The accepted publication rate is about 32 mutations/second, not
massive ingestion. Growing data makes query work more expensive; passing the
correctness/resource gates does not establish flat query cost or a production SLO.
This run is evidence of continued operation at this offered load, **not** comfortable
headroom, a memory plateau, thousands-user capacity or 50-TB qualification.

This is still the earlier fixed-schema raw/array workload. It does not exercise
collection inference or the new [generic model-query path](COLLECTION_RELATIONAL_QUERY.md)
under sustained load. Their small semantic passes cannot be multiplied by this
workload's throughput to claim combined system capacity.

The deliberate no-restart repeat, `fileplane-mixed-catalog-era-repeat-5m.json`,
**fails the overall headroom gate**: coordinator lifetime peak reaches
1,579,753,472 bytes (**98.1%**). Inner correctness still passes all 9,728 mutations,
1,007 exact queries and 38 maintenance cycles, with zero refused requests and a
fully drained queue. Lag p95 is 289 ms; read p95 is 1,199 ms, increasing from
570 ms in the early window to 1,548 ms late. Do not report this run as passed
because the Go workload assertions passed. No engine restart or image build
overlapped either load run, and no gate was relaxed.

`fileplane-mixed-catalog-era-memory-diagnosis.json` records read-only post-failure
JVM inspection. Heap was 640 MiB committed / about 477 MiB used; NMT reported
1,142,834 KiB committed overall, including 183,681 KiB metaspace and 54,190 KiB
class allocation. It also recorded a 174,354-KiB compiler-arena peak. These are
not simultaneous with the cgroup peak; NMT totals versus RSS cannot identify an
allocator leak by subtraction. This supports separating heap, compiled-class/JIT
growth and native retention in the next experiment, **not** prescribing an
unmeasured heap increase or declaring a database architecture hard limit.

Capacity status is therefore **not qualified** at the existing resource profile.
Next capacity work should isolate repeated-query versus new-snapshot/plan growth,
measure class unloading/native retention and control-plane memory over longer
runs, then test a separately labeled resource profile if sizing changes are
justified. Retain this failure and the original resource limits as the baseline.

### Earlier measurements

The [smoke report](../../testdata/measurements/fileplane-mixed-maintenance-smoke.json)
passed with 16 requests every two seconds: 2,048 mutations, 66 checked concurrent
queries, eight automatic maintenance cycles, zero refusals, and zero pending
requests after drain. Publication-lag p95 was 1,269 ms and read p95 1,376 ms.
The queue peaked at two requests. Post-maintenance tables had two current
manifests and four snapshots; target partitions each had one data file and no
live delete files. The old reader and final full-data checks passed.

The [five-minute report](../../testdata/measurements/fileplane-mixed-maintenance-5m.json)
**failed the overall coordinator memory-headroom gate**, despite passing every
inner workload assertion:

| Observation | Result |
| --- | --- |
| Offered / published requests | 76 / 76, every four seconds |
| Mutations / exact concurrent queries | 9,728 / 954 |
| Automatic maintenance cycles | 38 |
| Refusals / pending after drain | 0 / 0 |
| Publication-lag p95 / read p95 | 266 / 1,156 ms |
| Early / middle / late read p95 | 653 / 868 / 1,323 ms |
| Queue peak / observed SQL connections | 1 / 4 |
| Post-maintenance manifests / snapshots per table | 2 / 4 |
| Final target raw / array file bytes | 609,161 / 378,588 |
| Go runner peak | 127,545,344 bytes |
| Coordinator lifetime peak / limit | 1,556,107,264 / 1,610,612,736 bytes (96.6%) |

The coordinator was **already above the 95% gate in the initial sample** of this
run. Its sampled current memory ranged up to 1,542,492,160 bytes. No cgroup OOM,
kill, or max-limit event was recorded. The lifetime peak includes preceding
work on this uninterrupted engine; this report does not attribute that peak
solely to this workload. It does demonstrate inadequate remaining headroom.
The gate stays unchanged and the report stays failed. A short test-image build
also overlapped this run; its timings are observational, not an isolated
benchmark. Later diagnostic-only code changes preserve workload parameters.

[Post-run read-only JVM diagnostics](../../testdata/measurements/fileplane-mixed-memory-diagnosis.json)
reported 640 MiB committed heap (about 409 MiB used), about 235 MiB combined
Class/Metaspace commitment, 96 MiB Code, and 1,120 MiB total NMT commitment.
No forced GC, restart, or limit change was used. NMT commitment is not resident
cgroup memory; the remaining gap does not establish an allocator/cache leak.
Native/RSS attribution and repeated-lifetime behavior still need investigation.

Root-module tests/vet and nested-module race tests/vet passed. The final
[20-cycle correctness-only regression](../../testdata/measurements/fileplane-mixed-retention-regression.json)
also passed, including the explicit precommit retention-conflict assertion.
That direct test does not run the outer memory gate and is not a capacity pass.

The shorter profile has a higher offered rate. Neither run is a controlled
comparison with the old unpartitioned, maintenance-free soak. Read latency grew
as live data grew; metadata plateau alone does not establish constant query cost.

## Reproduce

Use only the existing isolated `colima-json-qualification` cluster. Preserve
prior reports by choosing unused output names. Apply changed engine startup
configuration before the measured series, with no active qualification jobs;
wait for all three engines to become healthy. Do not recreate engines between
repeated measurements. The `--no-deps` command leaves data services/volumes alone.

```sh
docker --context colima-json-qualification compose -f tests/distributed/compose.yaml up -d --no-deps --scale worker=2 coordinator worker
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-mixed-smoke -disposable -output testdata/measurements/mixed-smoke-new.json
go run ./cmd/distributed-qualify -mode fileplane-mixed-soak -disposable -output testdata/measurements/mixed-5m-new.json
```

## Native allocator fix and repeated qualification

The [idle diagnostic](../../testdata/measurements/fileplane-native-retention-diagnosis.json)
found glibc 2.39 allocator heaps numbered through 31, with about 298 MB in free
`rest` chunks. A single diagnostic `System.trim_native_heap` returned about
180 MiB of RSS without Java GC or restart. The unchanged lifetime peak retained
the failure. This establishes a substantial freed-but-retained native-memory
component, not a leak diagnosis for every remaining byte.

The isolated Compose configuration now sets `MALLOC_ARENA_MAX=2` on coordinator
and workers. The [glibc 2.39 documentation](https://sourceware.org/glibc/manual/2.39/html_node/Memory-Allocation-Tunables.html)
defines this as a per-process arena limit; the default derives from online CPU
count. It is not a total native-memory cap, and reducing arenas can increase
allocator contention. Heap, metaspace, code-cache, expression-cache, query
memory, CPU, container memory, and the 95% acceptance gate are unchanged.

The one-time trim was **diagnosis only**, not a scheduled workaround. Applying
the startup environment required recreating only the three engine containers;
PostgreSQL and object-store volumes were retained. Historical unknown outcomes
were not replayed or declared resolved. Old reports remain unchanged. The new
configuration must pass repeated workloads on an uninterrupted engine lifetime;
a fresh restart by itself is not evidence of a fix. No additional allocator
library, database, or monitoring service was added.

The [first five-minute allocator-limited run](../../testdata/measurements/fileplane-mixed-arena2-1.json)
passed the **outer** memory gate and all inner assertions: 76/76 requests,
9,728 mutations, 777 exact concurrent queries, 38 maintenance cycles, zero
refusals, and an empty queue after drain. Coordinator lifetime peak was
1,401,565,184 bytes (87.0% of its unchanged cap); worker peaks were 82.9% and
84.3%. Publication-lag p95 was 235 ms and read p95 1,329 ms. This first run
includes a cold engine after configuration deployment, so it is not a matched
performance comparison with the earlier long-lived failing engine.

The [second identical run](../../testdata/measurements/fileplane-mixed-arena2-2.json)
also passed on the same engines without restart, forced GC, trim, or diagnostic
JVM between runs. It published all 9,728 mutations with zero refusals, checked
899 concurrent queries, and completed 38 maintenance cycles. Coordinator peak
remained **exactly 1,401,565,184 bytes**, and its final current memory was
1,383,256,064 bytes. Worker peaks were 82.9% and 85.4%. Publication-lag p95 was
253 ms and read p95 1,214 ms. This is a repeated local headroom pass, not proof
of a 27-hour plateau, unrestricted concurrency, or 50-TB capacity.

The [twice-arrival-rate short run](../../testdata/measurements/fileplane-mixed-arena2-burst.json)
then passed on those same engines: 2,048 mutations, 127 exact concurrent queries,
eight maintenance cycles, zero refusals and an empty queue. Publication-lag p95
was 285 ms and read p95 659 ms. Coordinator peak remained unchanged at 87.0%.
This is a short burst test, not sustained qualification at the higher rate.

The [series audit](../../testdata/measurements/fileplane-arena2-series.json) verifies
the same process-start ticks and cgroup identities across all three reports,
unchanged 1,536-MiB limits, zero limit-hit/OOM/kill events, and passing 95% gates.
It totals **21,504 mutations, 1,803 exact concurrent queries and 84 maintenance
cycles** over 663.797 seconds of reported job time. The
[selected runtime fields](../../testdata/measurements/fileplane-arena2-runtime.json)
also confirm one CPU and `MALLOC_ARENA_MAX=2` on each node.

Only after all three workloads, `System.native_heap_info` confirmed exactly two
arenas on every engine. Coordinator free `rest` chunks were 63,968,952 bytes,
versus 298,285,904 in the old long-lived engine; allocator system bytes were
447,066,112 versus 663,433,216. These different engine lifetimes are not a
controlled same-age A/B, but the one-time trim diagnosis, actual arena count,
and repeated headroom passes support retaining this targeted configuration fix.
It does not prove the absence of all future native growth.

Root tests/vet, nested-module race tests, and targeted runner/distributed/client
race tests passed. No rebuild, native diagnostic JVM, forced GC, trim, or restart
occurred between or during these three measured jobs.

## What remains before a scale claim

The observed local memory blocker is mitigated and the repeated mixed-load gate
now passes. Keep the whole-process gate for longer-lived and larger workloads;
two arenas is a tested small-node setting, not a universal production default.
This is a small hot partition, with only two simultaneous readers. Maintenance
rewrites its entire live partition; cost grows with that partition's live data.
The safety cap is not a scale-out solution. Next, integrate bounded physical
partition splitting/routing into this writer and maintenance path, and test
skewed growth across many partitions and concurrent domains without increasing
per-operation work limits. The earlier routing and native-scan demonstrations
must not be treated as already integrated here.

Physical objects and closed SQL ledger rows still accumulate. Finite physical
history, durable admission/recovery, ambiguous-reader reconciliation, larger
metadata-list costs, admission fairness, and multi-domain publication contention
remain open. No 50-TB, thousands-of-users, generic inference, or end-to-end LLM
accuracy qualification follows from this workload. The existing `/v1` backend
is unchanged and no additional service/product was introduced.

Two inspected obsolete test-binary build-cache layers (~312 MB total) were
removed to make room for this run. They are rebuildable; data volumes, retained
objects, and measurement reports were not deleted.
