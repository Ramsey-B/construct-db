> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Fixed-key read/write amplification qualification

Date: 2026-09-16. This is a small, local architecture diagnostic, not a production
port, a scale qualification, or an LLM evaluation. Existing `/v1` is unchanged.

## Experiment contract

The [Go runner](../../tests/distributed/pruning.go) holds two changed parent keys fixed
while increasing unrelated parents/array elements through 4,096, 16,384 and
65,536. All background records belong to the same tenant. Their deterministic
key permutation overlaps both changed keys' ranges at every size; it is not the
earlier favorable `zpad-*` layout. Each raw table is seeded in one mixed write.
Array members are derived into a separate table.

Compared profiles:

- `bucket4`: original four-bucket layout and compiler.
- `bucket64`: 64 buckets, unchanged compiler.
- `sorted4`: four buckets with per-file tenant/ID sorting, unchanged compiler.
- `scoped4` / `scoped64`: corresponding bucket layouts with an explicit, finite
  target-key predicate in the restricted MERGE compiler.

Each fresh case performs two replacement/delete rounds, compacts the array table,
then performs a third round. A full outer join on parent/ordinal preserves duplicate
array members and removes obsolete children. Every stage checks changed parents,
an independently generated full raw oracle, and a full raw-to-array multiset oracle.
The original pinned raw and array snapshots must remain readable after compaction.
No snapshot expiry, deletion of retained fixtures, or automatic write replay occurs.

For each stage, the report records exact query IDs, elapsed time, engine scan/CPU
counters, current data/delete file counts and bytes, manifest count, and retained
snapshot count. Raw reads, array reads and the combined delta check are separate.
The full oracles remain outside measured delta checks. File counts/bytes describe
the current snapshot, **not all retained physical storage**. Physical data record
counts include internal receipts and rows masked by position deletes.

This is serial, progressively warmed execution on the existing two-worker profile;
profile order is not randomized. Do not interpret latency ratios as a controlled
speedup or a p95/concurrency result. Engine processed rows/bytes are not unique
result records or an object-store billing/request trace. The combined comparison
can read each input more than once. Mutation times exclude snapshot attribution,
durable journaling and view activation. The generic report's publication timing
is not measured in this mode; `scale_qualified` stays false.

## Initial findings and retained failure

The [initial report](../../testdata/measurements/distributed-pruning-layouts-initial.json)
retains the completed cases **and** its failure. Before that failure:

| Unrelated elements | Four-bucket delta rows | 64-bucket delta rows |
| ---: | ---: | ---: |
| 4,096 | 4,170 | 530 |
| 16,384 | 16,306 | 2,042 |
| 65,536 | 65,614 | 8,310 |

These are first-round, fixed-two-parent checks. More buckets reduce the constant
but do not flatten the growth curve. Compaction removed delete files, but left
these processed-row counts unchanged. The sorted cases completed before failure
also did not reduce delta rows. These small files do not qualify sorted-file/page
behavior at larger sizes.

At 65,536 unrelated elements, the original array MERGE processed 98,350 rows
with four buckets and 69,698 with 64 buckets. That includes source work; the
coordinator scan log also showed an unrestricted target-table scan (`filter true`).
At 4,096 elements, first-round array data-file counts were 6 versus 66, respectively.
Increasing bucket count indiscriminately exchanges scan work for more small files.

The initial run stopped in a **read-only full oracle** in the sorted 16,384 case:
query `20260916_150210_00407_puvau`, `GENERIC_INTERNAL_ERROR`, with
`java.lang.OutOfMemoryError: unable to create native thread`. The coordinator's
cgroup recorded eight PID-limit events and zero memory-limit/OOM events. Its
limit is 512 PIDs. No wrong successful answer was observed, but this is a failed
run, not a successful qualification with an inconvenient sample removed.

The isolated coordinator now explicitly sets `query.executor-pool-size=32`
instead of the pinned upstream default of 1,000, keeping CPU, RAM and PID caps
unchanged. Only the coordinator image/container was rebuilt; data and reports
were preserved. This is a qualification-profile correction, not a production
concurrency sizing claim. [Pinned configuration source](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/execution/QueryManagerConfig.java).

## Compiler change under test

`ReceiptPlan.target_pruning` adds a compiler-generated predicate to the MERGE
target: changed `(tenant,id)` data keys **or** the exact internal receipt key.
The original target/source identity and ordinal equalities remain. This gives
the optimizer explicit target scan bounds without depending on inference through
the projection's outer join/UNION source. User strings remain quoted values;
aliases and columns remain compiler-owned.

The option is part of the immutable plan hash and therefore both receipts. It
defaults off for old plans, preserving their compilation/hash binding. Unit
tests verify both tenant/key branches, receipt inclusion, raw and projection
placement, and rejection of a plan whose pruning option differs from prepared SQL.
The experiment tests both variants against the same independent full-data oracles.
It does not weaken changed-parent validation or skip absence/deletion checks.

The [complete target-scope run](../../testdata/measurements/distributed-pruning-target-scope.json)
passed **767 checks across 60 measurement stages** in 169 seconds. After that run,
the revised coordinator reported 315 PIDs and zero PID-limit events. The retained
initial failure remains separate; it is not relabeled as passing.

At 65,536 unrelated elements, first-round projection MERGE counters were:

| Profile | Processed rows | Processed bytes | Current array data files |
| --- | ---: | ---: | ---: |
| Four buckets, original compiler | 98,350 | 4,928,021 | 6 |
| Four buckets, explicit target scope | 65,343 | 437,737 | 6 |
| 64 buckets, original compiler | 69,698 | 9,208,689 | 66 |
| 64 buckets, explicit target scope | 7,300 | 73,875 | 66 |

This is a useful compiler improvement, **not a bounded-work solution**. The
projection delta checks remained 65,614 rows with four buckets and 8,310 rows with
64 buckets. Sorted files and compaction also did not reduce those counts in the
completed run. No layout is promoted as a production default on this evidence.

That first complete run used domain-derived receipt tokens, so the extra receipt
key could map to different buckets between profiles. The current harness uses
the same deterministic receipt key per round across fresh independent tables.
Domains and input hashes still distinguish jobs. Real recovery fixtures retain
random tokens. Use the fixed-key repeat for the cleaner compiler comparison;
do not attribute every difference in the earlier raw-write counters to the SQL
change alone.

The [fixed-receipt-key repeat](../../testdata/measurements/distributed-pruning-fixed-receipt-keys.json)
also passed all 767 checks / 60 stages, in 126 seconds. At 65,536 unrelated
elements with 64 buckets, the projection MERGE processed **69,698 → 7,246 rows**
and **9,208,351 → 73,868 reported bytes** with the explicit predicate. Its raw
MERGE processed the same 3,087 rows in both variants, consistent with that simpler
VALUES source already exposing its key domain. The array delta validation remained
8,310 rows; the write optimization did not silently replace or weaken it.

These are about 9.6× fewer processed rows for that projection mutation, **not**
9.6× faster queries or proof of constant work. Its measured elapsed times were
389 versus 356 ms in this warm, serial run. The scoped projection mutation still
grew from 481 to 1,806 to 7,246 processed rows across the three sizes. Four buckets
still processed 65,343 rows at the largest size even with explicit scope. The
remaining physical-routing problem is therefore demonstrated, not hypothetical.

The [target-pruned receipt recovery run](../../testdata/measurements/distributed-pruning-receipt-recovery.json)
passed all 129 checks, including seven raw-receipt and six projection/publication
checks. Both writes lost all responses and were recovered after separate full
engine restarts, without replay. This confirms the new compiler option preserves
the tested history-loss and partial-publication protections. Old plan hashes
remain compatible; the unit suite checks their exact legacy serialization hash.

That run's **original, unjournaled three-table baseline** measured 776 ms and
passed its single-sample one-second diagnostic. Earlier baseline misses remain
retained. This is not the end-to-end receipt path, a repeated freshness acceptance
test, or evidence that the 65,536-row growth workload met the production gate.

Verification: `go test ./...`, `go vet ./...`, and targeted race tests for the
Trino client, distributed qualification package and qualification command passed.

Trino compacts qualifying files within partitions; sorted-table ordering applies
within each output file, not globally across the dataset. Neither alone is an
indexed point-lookup guarantee. [Pinned connector documentation](https://trino.io/docs/current/connector/iceberg.html#optimize).

## Run

Use the existing [isolated Compose stack](../../tests/distributed/README.md). Rebuild
the coordinator to pick up its bounded executor setting. Do not run competing
probes on the same stack during measurement.

```sh
go run ./cmd/distributed-qualify -disposable -mode pruning \
  -output testdata/measurements/distributed-pruning-local.json
```

The runner requires an unused output path, verifies the isolated container
identities/resource caps, and has a twelve-minute overall deadline with bounded
per-query deadlines. It retains partial evidence on failure. This mode neither
restarts engines nor changes existing fixture tables; compaction is restricted
to newly created experiment tables.

## Architectural decision boundary

Implemented follow-up: [bounded routing and split qualification](DISTRIBUTED_ROUTING_QUALIFICATION.md)
now demonstrates stable selective work while unrelated physical data and directory
entries grow, plus atomic raw/array view activation through a split. Its bounded
copy-on-write tradeoff, retained-history costs and unresolved broad-query planning
interface are reported separately; the static-bucket results here remain unchanged.

Do not treat a larger static bucket count as the massive-scale fix. The next
physical access design must bound a selective lookup/update's **candidate data
and metadata**, not just its SQL key list. Exercise the planned versioned routing
directory/physical splits with one large tenant, including skew, array fan-out,
overlapping ranges, retained updates and file/manifest growth. A split must preserve
the complete raw/projection view and the accepted atomic-batch contract.

Analytical joins/aggregates remain distributed queries across the required data;
the model still uses semantic metadata and the typed query compiler. Routing is
an internal physical access choice, not a user schema requirement or a reason to
embed the dataset. No additional database, index service or queue is introduced
by this experiment. General massive-scale feasibility and the journaled freshness
gate remain open until measured, not inferred from a small correctness pass.
