> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Fix: bounded, reclaimable native segment metadata

2026-09-27. Addresses the recurring local BE memory failure, not a new storage
architecture or a production-capacity declaration. Doris remains pinned to 4.1.3;
CPU, 6-GiB container and **3-GiB backend limit are unchanged**. All fixture data and
previous failures were retained. No model calls or new services.

Latest result: the bounded-column layout plus two compaction workers passes two
consecutive warm Compose workloads (three and four minutes), totaling **107,520
replacements and 14,891 exact concurrent queries**. Automatic compaction drains
in both, with no restart, manual merge, cache flush or dataset deletion between
runs. This fixes the reproduced local failure for this profile; it does not
qualify the old layout, an existing-table migration, or distributed scale.

Follow-up: [versioned bounded-layout integration](NATIVE_BOUNDED_LAYOUT.md) now
connects this layout to authority admission, schema discovery, planning and
restart recovery. The soak uses that shared provisioning function; its new reports
include `native_layout`. Earlier reports below retain their original meaning.

## Cause established rather than inferred from the failing query

The broad-schema workload left the idle backend at **2.78 GiB RSS**, with zero
active task memory and 2.29 GiB classified as untracked. The segment cache reported
only 11.82 MiB while retaining roughly 1,120 segment objects and parsed VARIANT
metadata. Clearing **only that reconstructible cache once** reduced RSS to
**1.77 GiB**, untracked memory to 1.33 GiB, and the retained subcolumn-tree tracker
from 46.31 MiB to zero, without a process restart or data deletion. Its release API
claimed only 12,427,941 accounted bytes. This isolates a substantial retained-cache
contribution and an accounting underestimate; it does not prove every untracked
allocation is a leak. [Captured causal profiles](../../tests/nativejson/testdata/measurements/native-memory-causal-v1.json).

Pinned source explains why the old guard could not recover enough memory:

- [Segment cache](https://github.com/apache/doris/blob/4.1.3/be/src/storage/segment/segment_loader.h)
  takes `enable_segment_cache_prune`, which is false in the observed default configuration.
- [Segment accounting](https://github.com/apache/doris/blob/4.1.3/be/src/storage/segment/segment.cpp)
  estimates readers from top-level column count and a fixed per-reader estimate;
  this is not the full retained object size of parsed, broad JSON schemas.
- [Memory reclamation](https://github.com/apache/doris/blob/4.1.3/be/src/runtime/memory/lru_cache_policy.h)
  cannot automatically shrink a cache with pruning disabled.
- [Initialization](https://github.com/apache/doris/blob/4.1.3/be/src/runtime/exec_env_init.cpp)
  otherwise derives the segment-entry limit from the open-file budget, which is
  not a useful metadata-memory bound on this fixture.

The task whose allocation fails is therefore not necessarily the cause. Previous
tiny queries and replacement loads were canceled after process-wide retention
consumed their headroom.

## Implemented fix

Both base Compose (retired source) and the
allocator profile override (retired source) now specify:

```ini
enable_segment_cache_prune = true
segment_cache_capacity = 256
max_cumu_compaction_threads = 2
```

`DORIS_SEGMENT_CACHE_ENTRIES` overrides the cache count. The first setting restores
automatic reclamation; the count bound supplements inaccurate byte accounting.
256 is a measured local budget, **not a universal production sizing formula**.
These settings do not drop fields, turn off indexes, weaken coverage, change raw
bytes or alter query semantics. Eviction can increase metadata rereads/CPU; it must
be included in latency and capacity measurements. In-use metadata still consumes
memory, so query/ingest concurrency must also remain bounded.

The two-worker compaction setting was added after the retained warm-repeat
failure below (`DORIS_CUMU_COMPACTION_THREADS` overrides it). The native default
`-1` means one cumulative worker per disk in this profile, so one slow merge can
hold up unrelated tablets. See [native compaction concurrency](https://doris.apache.org/docs/4.x/admin-manual/trouble-shooting/compaction/).
Two workers is a bounded local setting, not advice to grow concurrency without a
CPU/memory budget. It was applied live using the configuration endpoint without
a backend restart, then persisted in both Compose files.

Configuration application required one container recreation. The validation
sequence afterward uses the same backend start time; **no restart or manual cache
flush is part of the fix's operation**. The one diagnostic flush above is not
credited as a steady-state result. Tests below use both Compose files, retaining
the previously qualified allocator settings as well as the new cache policy.

## Continuous regression

memory_soak_test.go (retired source) adds an explicit gate:

- 4,096 raw JSON records with 512 cohort-specific field names, nested arrays,
  nulls, unrelated decimal values and changing raw epochs/revisions.
- Automatic compaction stays enabled. No forced merges, cache flushes, retries
  that hide failures, fixture deletion or backend restarts.
- A bounded single writer replaces batches of 256 at a minimum one-second interval.
  Two readers repeatedly check exact scalar sums, array-filtered sums and
  parent-distinct joins with duplicate matching target records. Result and condition
  caches are disabled on both reader connections.
- Every read must equal the full oracle; incomplete/refused/wrong reads fail this
  healthy-data workload. Separate suites retain deliberate coverage-refusal cases.
- Memory, resident segment objects, table versions and segment backlog are sampled;
  reaching 2.85 GiB, excessive backlog or a changed backend start time fails.
- Deletes and reinserts must return exact counts/sums and identical raw bytes.
  Automatic compaction must drain to at most 64 table versions within a minute.

The [first warm four-minute run](../../tests/nativejson/testdata/measurements/native-memory-soak-v1.json)
passes **240 batches / 61,440 replacements** and **6,947 exact concurrent queries**
(2,316 scalar, 2,316 array, 2,315 join), plus six delete/reinsert oracles and raw
identity. Sampled RSS ranges from 2.02 to 2.36 GiB and finishes around 2.30 GiB.
Resident segment objects stay around 192–218. Table versions peak at 209 during
warm-up, then remain around 65–87 and drain to 57. Maximum observed query time is
582 ms; maximum encode-plus-load time is 439 ms. These are bounded local workload
observations, not open-loop throughput or tail-latency SLO qualification.

## Earlier warm repeat: cache fix alone is insufficient

The first passing soak is **not an overall stability pass**. A subsequent
[Compose repeat](../../tests/nativejson/testdata/measurements/native-memory-soak-compose-v2.json)
on the same backend passes 153 exact reads and 44,800 replacements but fails the
automatic-compaction drain gate: 1,560 table versions remain after a minute.
Sampled RSS stays below 2.85 GiB (peak about 2.65 GiB). No memory-limit error or
wrong accepted answer was observed, but latency and compaction recovery are not
acceptable. The [coverage query/control suite passes](../../tests/nativejson/testdata/measurements/native-memory-fixed-query-compose-v2.json)
in this sequence; that does not negate the soak failure.

Engine logs show an old broad-layout merge of 177 segments / about 78 MB taking
116 seconds for one tablet. Other queued work includes internal statistics
tablets. The physical schema has about 1,055 columns across document/type evidence.
This is a real service-rate/backlog problem, not permission to restart until green.

The same sequence also exposed a separate storage-measurement race: background
cumulative compaction replaced versions while manually requested full compaction
was running (`E-504`, missing version `[2-8]`). The storage harness now explicitly
applies the table policy with ALTER, verifies it on every BE tablet, and waits for
actual consolidated output, not merely an idle task flag. It does not retrigger
failed merges. The [corrected warm run](../../tests/nativejson/testdata/measurements/native-memory-fixed-storage-v3.json)
passes all nine layout/phase checks. This harness fix is not a fix for the automatic
compaction service rate.

The new qualification layout bounds `variant_max_subcolumns_count` to 64 for
both document and type-evidence columns. Remaining paths stay in sparse storage;
raw bytes and logical field catalog are not truncated. This is supported by the
[native VARIANT layout](https://doris.apache.org/docs/4.x/sql-manual/basic-element/sql-data-types/semi-structured/VARIANT/),
and its measured mixed-load results follow below. The v2 soak adds a long-tail compiled
predicate, delete/reinsert checks for that predicate, and independent count/sum
oracles for all 512 cohort paths before and after the workload. Existing tables
and pending intents are not migrated by this experiment.

The [first bounded-column attempt](../../tests/nativejson/testdata/measurements/native-memory-soak-bounded-v1.json)
still fails recovery with the original one-worker scheduler: 46,080 replacements,
612 exact compiled scalar/array/join/cold-path reads, and 1,600 versions remaining.
Reducing physical columns alone does not overcome a queue behind old broad tables.
That attempt predates the all-512-path oracle. The next
[Compose attempt](../../tests/nativejson/testdata/measurements/native-memory-soak-bounded-compose-v2.json)
stops before mixed load because the new test oracle omitted the adapter's `root`
envelope; this is a test bug, not evidence of lost JSON fields. The oracle now
uses `doc['root'][path]` and explicitly disables SQL/query/condition caches on its
dedicated connection. Both unsuccessful artifacts are retained.

[Captured merge diagnostics](../../tests/nativejson/testdata/measurements/native-memory-compaction-diagnostics.log)
show about 1,055 physical columns in the old layout versus 143 in the bounded one.
The selected old merge took 135.9 seconds over 177 input segments; the new smaller
merges take about 0.11–0.15 seconds over 12 segments. **These are not matched jobs
and do not establish a speedup ratio.** The meaningful gate is whether the live
backlog remains bounded and exact answers survive replacements and compaction.

## Final no-restart validation

Both tests run the same built qualification image, capped at 0.5 CPU / 384 MiB,
against the unchanged 4-CPU / 6-GiB container and 3-GiB BE budget. Both report
backend start time `2026-09-27 20:36:58`; neither clears the previous failed tables.

| Warm run | Replacements | Exact concurrent reads | Peak sampled BE RSS | Final table versions | Maximum observed query |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Three minutes](../../tests/nativejson/testdata/measurements/native-memory-soak-bounded-compose-v3.json) | 46,080 | 6,509 | 2.29 GiB | 20 | 132 ms |
| [Four-minute repeat](../../tests/nativejson/testdata/measurements/native-memory-soak-bounded-compose-v4.json) | 61,440 | 8,382 | 2.31 GiB | 62 | 163 ms |

Each run also passes all 512 path count/sum oracles before and after, eight
delete/reinsert oracles, exact raw identity, actual BE layout verification and
automatic-compaction recovery. These are paced, closed-loop local tests, not
an offered-QPS, p99 latency or unbounded uptime claim. No assertion was relaxed
to turn the earlier failed workloads into passes.

The [final regression sequence](../../tests/nativejson/testdata/measurements/native-memory-final-regression.log)
also passes native authority/process-death recovery, field projection and array
controls, maintained and paged scripted planning evaluations/challenges, and all
27 raw-query cases. Its mutation control reports 60 exact reads and 56 intentional
coverage refusals during 21 writes. Existing-layout regressions remain separate
from the new bounded-layout soak; the old broad layout is not thereby declared
sustained-load qualified. Adapter `go test -race ./...` and `go vet ./...` pass.
Scripted provider calls are not live-model calls or a new hosted accuracy score.
After collecting evidence, the qualification backend was stopped with all volumes
intact and the six temporarily stopped services were restored; the original
distributed PostgreSQL service remained running throughout. No fixture data was deleted.

The next integration step is now implemented in [the bounded-layout follow-up](NATIVE_BOUNDED_LAYOUT.md):
shared provisioning, explicit layout versioning and integrated correctness/recovery
checks. Existing-table migration is still unimplemented. Next, measure schema/tenant
growth and competing workloads across workers. Retain these warm-run checks as a floor;
do not replace them with restarted single-query tests or broaden accepted query
semantics merely to improve throughput.

## Other retained failures and limits

The first post-fix race-enabled sequence passes the previously failing raw-query
test and all nine storage phase/layout checks but stops the coverage control suite
on one **pending admission**, not a memory-limit error. All 42 measured coverage
queries had already passed. [That unsuccessful sequence is retained](../../tests/nativejson/testdata/measurements/native-memory-fixed-regression-first.log).
The ordinary authority worker subsequently completes the exact pending record;
no pending result was called an acknowledgment, and no lease was enlarged to force
a pass. This isolated claim refusal is not attributed to a proven cause.

Successful warm validation is stronger than a restarted pass, but does not prove
unbounded uptime, arbitrary schema width, thousands of concurrent users or a 50-TB
deployment. Keep measuring retained metadata per worker, compaction service rate,
skew, recovery, admission pressure and exact answers while expanding workload.
Do not disable cache reclamation merely to improve a short latency benchmark.

## Reproduction

Apply the two Compose files to the local fixture once, then run without recreating
the backend between workloads:

```sh
cd tests/nativejson
DORIS_MEMORY_SOAK=1 NATIVE_MEMORY_SECONDS=240 \
  NATIVE_MEMORY_REPORT=/tmp/native-memory-soak-fresh.json \
  go test . -run '^TestNativeMemorySoak$' -count=1 -v -timeout 10m
```

The Compose qualification service exposes both memory-test environment variables.
The test checks the actual cache settings and backend start time. Use fresh report
paths and retain failed attempts. The cache policy changes both YAML files because
the allocator overlay replaces the whole `BE_CONFIG_EXTRA` value.
