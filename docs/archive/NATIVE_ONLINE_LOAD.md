> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Online expansion under concurrent read/write load

2026-09-28. A repeatable load gate now exercises the online candidate with normal
worker loops, concurrent foreground replacements and exact queries. **The tested
answers remain correct; final write fencing grows with the changed-data backlog.**
This is not production qualification or evidence of unlimited horizontal scale.

Follow-up implemented: [live changed-record catch-up](NATIVE_LIVE_CATCHUP.md) adds
a fresh layout with safe unfenced cleanup and final-drain entry budgets. The same
sweep now passes with 0.550–0.728-second final fences on the original resources.
This document retains the earlier baseline and the requirements it established.

## Coverage-scan lifecycle qualification (2026-10-08)

`NATIVE_EXPANSION_COMBINED_COVERAGE=1` selects the combined indexed guard **only
in the expansion test harness**, after normal plan validation. It preserves the
existing execution strategy and raw/reference fallbacks. Production expandable
layouts still select separate guards: the completed comparison below does not
justify promoting the candidate.

The candidate passes the strengthened, race-enabled lifecycle suites:

- [Durable expansion](../../tests/nativejson/testdata/measurements/native-combined-expandable-final.json):
  2 → 8 → 16 buckets, six injected process-death boundaries, immutable replay,
  tombstones, stale-write dominance and exact scalar/array/compound queries.
- [Online expansion](../../tests/nativejson/testdata/measurements/native-combined-online-final.json):
  2 → 8 → 16 buckets, eight process-death boundaries, writes while copy is open,
  behind-cursor insertion, deletion, repeated replacement and two-worker recovery.
- [Live catch-up](../../tests/nativejson/testdata/measurements/native-combined-live-final.json):
  2 → 8 buckets, seven process-death boundaries, changed-key cleanup races,
  pending-write preservation, bounded drain and automatic recovery.

At each eligible query checkpoint, EXPLAIN must select the exact active physical
partition identities for the requested tenant/collections. The check brackets
EXPLAIN with partition inventories to allow an actual generation cutover without
accepting unrelated or temporary partitions. Raw join results are checked for
exact identity membership, same-element filtering, deletion exclusion and original
bytes—not merely the right number of rows. Online/live fixtures now contain
incompatible records in another tenant's identically named collection and an
unrelated collection of the requested tenant.

Two harness issues were corrected during qualification. The first candidate
selector also changed unfiltered raw retrieval's strategy; the
[failed control](../../tests/nativejson/testdata/measurements/native-combined-expandable-harness-failure.json)
is retained, and raw fallbacks now remain untouched. Adding a foreign tenant
then exposed maintenance-oracle lookups scoped by collection alone. That run was
interrupted after diagnosis; the lookups and snapshot oracles now include tenant.
Neither issue is credited as a passing run or described as an engine defect.

The load harness additionally accepts `NATIVE_ONLINE_LOAD_READERS=1..16` (default
one). Readers share the same eight-connection query pool and rotate independently
through scalar, same-element array and compound-join sums. The original writer
and phase gates are unchanged. All runs now reject host clock discontinuities;
`NATIVE_EXPANSION_RESOURCE_CONTAINERS` optionally records and checks comma-separated
container identities, start times and CPU/memory limits before/after the run.
Those inspections never save container environments. `NATIVE_REFRESH_DOCKER_CONTEXT`
selects the existing resource-inspection context (default `colima-json-qualification`).

These remain **closed-loop** coexistence/relative-cost comparisons, not an
open-loop accepted-request-rate limit. Actual LLM calls are zero; this gate isolates
query execution and migration from model interpretation.

### Memory control and reproduction

The initial two-GiB-container / 1.5-GiB-process fixture completed an
[old-shape control](../../tests/nativejson/testdata/measurements/native-expansion-coverage-small-budget-control.json),
then the next run [failed during seeding](../../tests/nativejson/testdata/measurements/native-expansion-coverage-small-budget-seed-failure.json).
The backend reported process RSS of 1.51 GiB against its 1.50 GiB limit while
allocating an expression. Candidate queries had not started. This is a capacity
failure, not evidence about either scan shape, and no retry converts it to a pass.

For the complete repeated comparison, all three backends were recreated with
their existing volumes and identical **3-GiB container / 2.25-GiB process** budgets.
Each retained one CPU; FE retained one CPU, 1280 MiB and a 768-MiB heap; control
PostgreSQL retained half a CPU and 512 MiB. The VM remains four CPUs/about 16 GiB.
Other services stayed running. This changes memory capacity between experiments,
not midway through a measurement. The earlier small-memory control is not mixed
into the higher-memory comparison.

```sh
DORIS_BE_CONTAINER_MEMORY=3g DORIS_BE_MEMORY_LIMIT=2304M \
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.replicated.yaml up -d --wait fe be1 be2 be3

cd tests/nativejson
DORIS_SQL_ADDR=127.0.0.1:19430 \
DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_FE_URL=http://127.0.0.1:18430 \
DORIS_ONLINE_LOAD=1 NATIVE_ONLINE_LOAD_LAYOUT=live \
NATIVE_ONLINE_LOAD_CASES=rows NATIVE_ONLINE_LOAD_READERS=4 \
NATIVE_EXPANSION_COMBINED_COVERAGE=1 \
NATIVE_EXPANSION_RESOURCE_CONTAINERS=json-storage-native-replicated-fe-1,json-storage-native-replicated-be1-1,json-storage-native-replicated-be2-1,json-storage-native-replicated-be3-1,json-storage-distributed-postgres-1 \
NATIVE_ONLINE_LOAD_REPORT=/private/tmp/expansion-combined.json \
go test -race -count=1 -v -run '^TestNativeOnlineExpansionLoad$' .
```

Unset `NATIVE_EXPANSION_COMBINED_COVERAGE` for the old shape. The comparison order
is old → combined → combined → old, with a fresh 1,024-record/4-KiB-payload fixture,
16 duplicate-bearing join targets, four reader loops, one writer and two normal
maintenance workers each time. This is a reverse-order repeat, not randomization
or a statistical confidence interval.

### Completed paired comparison and decision

All four higher-memory runs pass with valid clocks and unchanged container
identities/allocations. Each includes approximately 30 seconds of traffic, plus
26–29 seconds of seeding. Query counts cover exact scalar, array and compound-join
aggregates; writes exclude seeding and each has an acknowledged-revision/raw-byte
check. Final full-record readback and dirty-key reclamation pass in all four runs.

| Order / shape | Exact queries | Acknowledged writes | Copying query p95 | After-growth query p95 | Observed write fence |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1 / separate](../../tests/nativejson/testdata/measurements/native-expansion-coverage-separate_a.json) | 1,020 | 132 | 198.5 ms | 181.1 ms | 778 ms |
| [2 / combined](../../tests/nativejson/testdata/measurements/native-expansion-coverage-combined_a.json) | 1,062 | 145 | 193.9 ms | 195.0 ms | 716 ms |
| [3 / combined](../../tests/nativejson/testdata/measurements/native-expansion-coverage-combined_b.json) | 1,011 | 133 | 224.9 ms | 228.8 ms | 821 ms |
| [4 / separate](../../tests/nativejson/testdata/measurements/native-expansion-coverage-separate_b.json) | 1,099 | 141 | 181.9 ms | 169.1 ms | 840 ms |

Total: **4,192 exact queries and 551 acknowledged replacements**. The separate
runs complete 2,119 queries in 60.304 seconds; combined completes 2,073 in 60.198
seconds (about 35.1 versus 34.4 queries/second). Write totals are 273 versus 278.
Neither difference establishes a repeatable capacity advantage. Combined
post-growth query p95 is higher in both repeats. Expansion completes in
10.8–11.9 seconds; reads remain exact during the final write-admission fence.
Clients still retry explicit maintenance responses: this is not zero-pause writing.

Decision: **keep separate guards for expandable layouts**. Lifecycle correctness
and partition-pruning qualification are complete; further iterations of this
combined-guard experiment are not the next project task. The new selector stays
test-only, and no production compiler policy or public API changes. Full native
race tests and vet pass.

Next qualification should add usable storage/execution capacity beyond the
replication factor, then repeat fixed-offered concurrent reads/writes and actual
model question oracles against growing collections. Measure admission backlog,
query latency and wrong accepted answers together. A three-backend, three-replica
fixture and a closed-loop rate are not substitutes for that comparison. Retain the
raw/array/join and exact-active-generation checks added here when doing it.

## Workload and oracle

`TestNativeOnlineExpansionLoad` creates a fresh namespace for each case, seeds
through the real authority write path, runs a 10-second concurrent baseline, then
requests 2 → 8 bucket expansion while traffic continues. Two `Authority.Run`
workers recover writes and advance expansion without test hooks pausing the copy.
Traffic continues for at least 20 seconds after the request and at least 5 seconds
after cutover. Each measured traffic window is approximately 30–36 seconds, plus
seed time. This is a short coexistence test, not a long-duration soak.

- One or four closed-loop writers replace disjoint record IDs, increasing a JSON
  epoch on every successful update. They retry the *same* immutable request after
  maintenance/pending/backpressure responses and advance only after acknowledgment.
- Every acknowledgment is followed by an exact native raw/revision visibility
  check. A final streaming oracle checks every raw record and latest acknowledged
  revision after workers stop; it does not retain all payloads in Go.
- A concurrent reader repeatedly executes compiled scalar sums, same-element
  array-filter sums and compound-relationship sums with duplicate-bearing join
  targets. The business fields deliberately remain invariant during replacement,
  making their expected counts/sums exact during arbitrary write interleavings.
  Raw/epoch checks separately detect stale replacements. These are compiler/storage
  checks, **not held-out LLM questions or dynamically changing aggregate values**.
- Payloads are deterministic, distinct hexadecimal SHA-derived strings, avoiding
  a fixture made entirely from repeated compressible filler. Payload sizes exclude
  the rest of each JSON document; reports include actual initial raw byte counts.
- Reports include phase-specific query/attempt/end-to-end write latency, retry
  counts, longest per-writer acknowledgment gap, copy pages, sampled dirty-key
  backlog, observed fence duration, exactness and before/after backend metadata.
  Writes are classified by their completion observation and queries/attempts by
  start phase; a write spanning cutover remains visible in end-to-end latency.
  Backlog sampling is every 50 ms and can miss a brief peak.

The workloads are closed-loop: faster service can produce more writes. They do
not establish maximum accepted requests/sec, open-loop overload behavior or
thousands-of-user capacity. Ordinary errors fail the gate; expected retries are
measured rather than counted as successful requests. Prior crash/corruption tests
remain separate; this load gate deliberately injects no failures or deletions.

## Measured sweep: one frontend CPU

All four race-enabled cases passed: no query mismatch or lost acknowledged raw
replacement was observed, and dirty journal entries were reclaimed.
Across the sweep, smoke run and two CPU-control repeats (seven cases), the measured
traffic windows completed **2,124 foreground writes and 3,064 exact scalar/array/
join queries**. Those write counts exclude seeding. Every completed foreground
write also passed its raw/revision freshness check.

| Case | Records | Payload / writers | Initial raw bytes | Expansion | Write fence | Sampled dirty peak |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| small | 256 | 4 KiB / 1 | 1,084,692 | 2.595 s | 0.615 s | 11 |
| rows | 1,024 | 4 KiB / 1 | 4,339,117 | 6.691 s | 0.673 s | 45 |
| bytes | 1,024 | 32 KiB / 1 | 33,699,245 | 12.725 s | 1.585 s | 67 |
| churn | 1,024 | 32 KiB / 4 | 33,699,245 | 21.124 s | 3.752 s | 230 |

For the churn case, query p95 rose from **149 ms** during baseline to **206 ms**
during copying; write p95 rose from **325 ms** to **398 ms**. The longest per-writer
acknowledgment gap was **4.064 s**. Reads continued to return exact results during
the write fence. A pre-admitted write can finish during fencing; that does not
mean new writes were accepted throughout it.

## CPU control and interpretation

The local VM has four CPUs and about 16 GiB RAM. Three BEs have one CPU and a 3-GiB
container limit each, with a 2304-MB engine limit. The FE has a 2-GiB container
limit and 1024-MB Java heap. One previously registered growth BE remains stopped;
historical volumes/tablets are retained. Other application services were paused,
except the control PostgreSQL. This is **one machine**, not independent-node
scale-out. Backend disk figures include historical data and heartbeat reporting
lag; point CPU/memory samples are not measured peaks or per-namespace storage cost.

After a sample showed frontend CPU saturation, the same churn case was repeated
with its CPU quota doubled, without restarting the cluster or changing other
limits. It passed, but the fence remained **3.826 s**, with a sampled peak of 235
dirty keys; total expansion was 20.007 s. Query p95 during copying was 136 ms and
write p95 was 317 ms. This single repeat is not proof of a causal or linear CPU
speedup. In particular, it **did not remove the cutover pause**. A reverse one-CPU
repeat also passed: 21.720-second expansion, a **4.054-second fence**, 244 sampled
dirty keys and a 4.380-second maximum acknowledgment gap. Its copying query p95
was 196 ms and write p95 was 366 ms. The one → two → one CPU sequence supports
treating the fence as backlog-dependent, not fixed by the extra frontend quota;
more repetitions would be needed for a statistical latency comparison.

`DORIS_FE_CPUS` now controls the Compose frontend quota (default remains 1).
The comparison increases a process quota within the same VM; it does not add
physical machines or double total cluster compute. No data was deleted.

## Architectural conclusion and original implementation gate

The test supports continued work on the candidate's exact read/write path. It
does **not** justify deploying the current expansion protocol for huge hot
collections: every distinct record changed during bulk copy remains dirty until
the final fence, so catch-up cost still grows with changed bytes/keys. More
frontend CPU alone did not remove that limit in this workload.

The resulting requirement was to reduce the dirty backlog **before** scope-wide write fencing,
with a correctness proof—not silently accept a larger pause:

1. Add bounded live catch-up passes. A dirty key can be cleared only after the
   copied revision is verified and concurrent admission cannot escape re-marking
   it. Use version-aware compare-and-clear or bounded per-record admission locks;
   deleting by ID while writers continue is unsafe. Pending intents stay dirty.
2. Keep immutable wire bodies, revision ordering, tombstones and generation-name
   fencing unchanged. A stale sender or coordinator must not resurrect data or
   erase a newer dirty mark.
3. Avoid lock-order deadlocks: foreground admission currently takes the shared
   scope gate before its dirty/head rows. A maintenance transaction holding those
   rows must not then wait for an exclusive scope gate held shared by a waiting
   admission. Separate catch-up commits from scope-wide transitions if using locks.
4. Establish explicit **dirty-byte, pending-write and pause budgets** for the
   final transition. A record-count threshold alone is inadequate: the byte case
   already demonstrates that. If live catch-up cannot outrun ingestion, leave
   normal reads/writes available and report insufficient maintenance headroom;
   never acknowledge unapplied writes or quietly start an unbounded pause.
5. Qualify writes racing dirty cleanup, pending/late dispatch, crashes before and
   after cleanup commit, competing workers, corruption and admission lock loss.
   Then rerun this exact load sweep and compare foreground latency and fence time.

Still outstanding: much larger byte volumes, longer soak tests, real added-node
capacity, per-scope temporary disk/compaction cost and held-out model navigation as
catalogs grow. The maximum fixture here is about **32.1 MiB**, not TB-scale data.

## Evidence and reproduction

Files under `tests/nativejson/testdata/measurements/`:

- `native-online-load-smoke-v1.json/.log`
- `native-online-load-sweep-v1.json/.log`
- `native-online-load-fe2-v1.json/.log`
- `native-online-load-fe1-repeat-v1.json/.log`
- `native-online-load-context-v1.json` and `native-online-load-resources-v1.txt`

From `tests/nativejson`, with the provisioned replicated fixture running:

```sh
DORIS_ONLINE_LOAD=1 \
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
NATIVE_ONLINE_LOAD_REPORT=/tmp/native-online-load.json \
go test -race . -run '^TestNativeOnlineExpansionLoad$' -v -count=1 -timeout=35m
```

Optional `NATIVE_ONLINE_LOAD_CASES=small,rows,bytes,churn` selects a subset. Every
case uses a fresh namespace; test data and volumes are retained. No hosted models
or API keys are used. Full module race tests and vet pass; Compose validates with
the frontend CPU override.
