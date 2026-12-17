> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Snapshot-correct selective array access paths

Date: 2026-09-10. This follows [capacity diagnosis](SCALE_CAPACITY.md).
This implements and tests a physical access mechanism in the existing Go/DuckLake/
PostgreSQL/MinIO qualification stack. No service, vector database or dependency was
added. It is **not integrated into `/v1`**, and is not a 50-TB qualification.

Follow-up: [batched maintenance under concurrent queries](SELECTIVE_MIXED_LOAD.md)
adds bounded multi-record maintenance and measures write latency, query accuracy,
admission rejections and file growth during repeated replacements/deletes. The
linked evidence retains a failed integrity-check attempt as well as completed runs.

[Snapshot-routing follow-up](SELECTIVE_ROUTING.md) combines epoch and coverage
validation in an experimental statement and compares it with the old route under
equal achieved write targets. The candidate did not establish a benefit and is
not the default. Coverage remains transaction-local; there is no validity
cache. The follow-up also corrects the scope of prior raw/typed integrity evidence.

## What changed

An element index stores only selected root fields and array-child fields, plus
tenant, parent ID and element ordinal. Each row represents ONE array element.
It is a reusable field index, not a cached answer or an index for one literal.
The fixture indexes all values of its selected fields (20,000 distinct labels),
while queries request particular labels. Definitions use inferred field paths and
explicitly approved relationship keys, with no vendor-specific code in the index
builder or compiler.

Rows are partitioned by tenant and the first hexadecimal digit of SHA-256 of a
selected string field, and sorted within the build by that field. A string equality
produces a deterministic bucket predicate as well as the exact value predicate.
Hash collisions cannot become matches because the value comparison is retained.
There are at most 16 non-null buckets per tenant, plus a null bucket. DuckLake
supports partitioned writes via its [partitioning mechanism](https://ducklake.select/docs/stable/duckdb/advanced_features/partitioning).

The typed parent layout and raw JSON remain authoritative. The logical plan
language and model prompt are unchanged; the model does not select physical tables
or assert coverage. This slice indexes one array per definition, up to eight root
and eight string-child fields. It is not an unrestricted JSON index.

## Correctness rules

- Conditions within one existential clause filter the SAME element row. Independent
  clauses use separate parent-ID semi-joins, allowing different elements.
- Parent counts use distinct parent IDs; repeated matching elements do not inflate
  counts. Approved compound joins preserve every key and count target records.
- Tenant predicates apply to every index group and the relationship target.
- Queries without an array predicate, without the selected equality field in every
  array clause, with uncovered root/child fields, or with another array use the
  existing typed scan. The index cannot omit parents with empty/missing/null arrays
  from an unfiltered parent count because that query never uses the element index.
- Source IDs must be unique and non-null within a tenant. Backfill verifies this;
  delta maintenance refuses duplicate parent IDs. All comparisons remain exact
  string equalities under the existing constrained compiler.

Coverage is `(index ID, tenant, source revision, definition fingerprint, complete)`.
The fingerprint binds the physical source table, selected field paths/types/array
structure, and index definition. Sample counts and value statistics are excluded.
A query transaction reads the source epoch and coverage, chooses its route, and
executes within that SAME transaction. A pinned reader therefore continues seeing
the old data AND old index after a writer commits.

Missing, stale, incomplete, wrong-definition or duplicate coverage rows trigger
typed fallback, never an approximate answer. Missing/ambiguous source epochs are
errors for an otherwise eligible index, not evidence of an empty dataset. Uncovered
query shapes bypass index metadata entirely. SQL/metadata errors are not swallowed.

Backfill replaces the tenant's index rows and publishes complete coverage in one
transaction. One-record replacements/deletes remove that parent's old element rows,
insert its current elements, and advance index/source revisions with raw and typed
data in the writer transaction. Rollback publishes none of them. If coverage was
already stale, applying a later delta advances the source epoch but does NOT mark
the index complete; queries keep falling back until a complete rebuild succeeds.

Every writer must follow this publication protocol. The qualification harness does;
the production API has not yet been connected to it. A forged completeness flag or
a writer bypassing revision advancement is outside this correctness guarantee.

## What the tests exercise

The generator ingests 100,000 then 1,000,000 synthetic source records, with 100,000
compound-key relationship targets. It includes duplicate elements, different-element
traps, empty/null arrays, high-cardinality labels, and roughly 1 KiB of unrelated
opaque payload per source record. Structure is inferred from batches and changes
are rejected; arbitrary type/schema evolution is not qualified here.

Independent Go oracles check four query forms: same-element parent count, related
record count, account-scoped compound join, and independent-element parent count.
Additional tests cover replacement, explicit deletion, rollback, a pinned old reader,
stale coverage, an actually emptied incomplete index, wrong fingerprints, duplicate
coverage rows, array-free/uncovered-query fallback, and colliding tenant identities.
Two reader engines also compare indexed and typed answers in the same transaction
80 times while ten record replacements maintain the index.

All native tests are opt-in and host-watchdog bounded: four CPUs, 2 GiB, 256 PIDs;
each engine has a 256 MB managed-memory limit. The SQL engine's managed-memory limit
is not an RSS limit. PostgreSQL/MinIO are outside the probe container. Data and all
reports are retained; only each probe's own labeled container is removed.

## Initial measured evidence

The [initial report](../../testdata/measurements/scale-selective-initial.json) passed the
16 indexed/typed oracle comparisons and the initial mutation/snapshot regressions.
At one million sources, the parent count read one element-index file instead of
50 parent files, returning exactly 34 in 67.4 ms versus 209.7 ms. It was NOT uniformly
faster: at 100,000 records the first indexed count took 63.2 ms versus 46.8 ms, and
the large independent-element case took 39.8 ms versus a warmed typed scan's 32.3 ms.
These are individual observations, not latency guarantees.

The [expanded 50-QPS report](../../testdata/measurements/scale-selective-final.json) passed
both 500-request load intervals with no rejection or answer failure. Typed p95 was
49.4 ms; indexed p95 was 33.9 ms. Probe CPU time was 31.30 CPU-seconds versus 12.36
over each roughly ten-second interval (about 60% less for the index). Readers were
warmed first. There was no concurrent writer during these load intervals; concurrent
mutation correctness is tested separately. This is a different, selective workload
from the earlier broad-query capacity test and does not erase its saturation result.

At one million records the logical raw payload was 1,112,127,980 bytes. Active
registered element-index files totaled 5,013,157 bytes across 16 files, containing
833,335 element rows. The selected `item-42` bucket contained 55,484 rows (about 6.7%
of index rows), and the query read one file. Raw and parent-typed files occupied
1,066,155,532 and 1,034,454,242 bytes respectively. These exclude catalog/WAL/backup,
obsolete snapshots, delete files, temporary files and orphans. The fixture's low
array fan-out and compression make its storage ratio non-generalizable.

Engine-reported row-scan counters include metadata estimates/history and should
NOT be interpreted as exact decoded rows: they can report nearly the full index
even when `Total Files Read` is one. We retain them and separately report logical
bucket row counts and file pruning. Engine bytes are not independent S3 network
instrumentation. Fresh engines do not flush MinIO/OS caches; index/typed sequences
are not fully cold or randomized trials.

## Final 50/100-QPS qualification

The [50/100-QPS report](../../testdata/measurements/scale-selective-qualification.json)
passed its correctness gate in 93.8 seconds with peak probe memory 1,306,554,368
bytes. It used image `sha256:9123e7fa351e80cf40c665157da3cb0fd014d071d8065f506eb51c257c00319f`
and retained namespace `selective_1789081988922767341`. At one million sources and
100,000 relationship targets, two warmed readers produced:

| Offered QPS | Route | Completed / offered | Rejected | p95 including queue | Probe CPU-seconds |
| --- | --- | --- | --- | --- | --- |
| 50 | Typed scan | 500 / 500 | 0 | 53.2 ms | 31.26 |
| 50 | Element index | 500 / 500 | 0 | 35.9 ms | 12.85 |
| 100 | Typed scan | 520 / 1,000 | 480 | 211.3 ms | 33.16 |
| 100 | Element index | 667 / 1,000 | 333 | 163.7 ms | 18.13 |

All 2,187 completed load requests matched independent Go oracles. Both routes
sustained the ten-second 50-QPS offer; neither sustained 100 QPS. At the higher
offer the index completed about 28% more requests, not twice as many; its lower CPU
consumption does not establish the remaining bottleneck. Draining took at most
167 ms beyond each ten-second offer. These are short, warm, fixed-order intervals
with two readers and eight queue slots, not sustained production capacity.

All 16 indexed/typed profile comparisons, mutation/fallback checks, and 80
concurrent snapshot comparisons also passed. The final active index occupied
5,011,125 bytes in 16 files; building and counting its 833,335 element rows took
2,531 ms. Storage and cache qualifications above still apply. Unit tests, race-enabled
tests and `go vet` passed for the runner and architecture packages. The full
`go test ./...` regression suite also passed. Opt-in native checks are represented
by this separate Docker report, not by default Go test runs.

## Reproduce

With the existing qualification Compose dependencies running:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-selective -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-selective-new.json
```

Each run creates a fresh namespace. The current profile compares 50 and 100 offered
QPS, ten seconds per rate and route, with two readers and an eight-request queue.
Completeness/answer failures fail the gate; capacity rejections are retained and
must be assessed separately from a `passed` correctness result.

## What is still missing before production scale

The definition is currently selected by the test, not learned by an autonomous
optimizer. Routing checks eligibility and coverage, not estimated benefit. A cost
model must learn which field indexes justify build/storage/write costs, avoid broad
low-selectivity indexes, and prefer scans when they are cheaper. No new model
accuracy or natural-language generalization result is claimed here.

Backfill is currently a bounded whole-source transaction, not a resumable 50-TB
background build. Delta deletion filters by parent ID across index partitions;
high-rate ingestion, larger arrays, skewed popular values, many indexes and many
tenants need measurement. Tiny delta files require compaction/retention policies.
Sixteen hash buckets alone do not make lookup cost independent of data size; sorted
row-group pruning and adaptive sizing need evidence beyond VM cache.

Next integration gates are durable publication/coverage in the production reader
and writer, budgeted workload-based selection/building, sustained mixed reads/writes,
schema drift, exact returned record sets/follow-ups, and recovery/retention. This
slice demonstrates a selective, snapshot-correct mechanism—not a production cutover
or proof of scale at 50 TB.
