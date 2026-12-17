> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native partition scans: bounded SQL, exact execution

Measured 2026-09-16. The new qualification removes **per-slice UNION/stage
expansion** from its workload. It does not establish production capacity, 50-TB
readiness, generic schema inference, or LLM accuracy. Production `/v1` is
unchanged. No service, connector plugin, or Go dependency was added.

## Boundary decision

Prefer **directory-routed identity partitions inside logical Iceberg tables**
over one SQL table per physical slice for the next candidate. A slice can acquire
child partition IDs when split; it is not a fixed-count hash bucket that must
grow forever. Broad queries name logical tables and pinned snapshots, not every
directory leaf.

The [Go qualification](../../tests/distributed/native_scan.go) uses the existing
Trino/Iceberg connector. Its native split source delivers batches through
`getNextBatch`; Go does not combine local joins/aggregates. Batched delivery does
**not** prove bounded memory throughout upstream scan planning.
[Trino 483 split source](https://raw.githubusercontent.com/trinodb/trino/483/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergSplitSource.java)

This revises the table-per-leaf boundary, rather than silently combining its
guarantees with another implementation. The published descriptor needs a routing
root plus a **coherent logical-table snapshot vector**. Leaves select partition
IDs; they must not pin arbitrary snapshots of one shared table and assume one
broad scan represents that mixture. The fixture represents one split by a bit
in the same PostgreSQL snapshot vector. Full routing-tree integration is pending.

## Results

- [Final account/array regression](../../testdata/measurements/distributed-native-scan-final.json):
  **85 checks passed in 62 seconds**, including the wrong-account relationship
  trap, explicit missing/null/empty-array cases and all earlier scan/split checks.
- [Direct-document run](../../testdata/measurements/distributed-native-scan-direct-document.json):
  82 SQL checks passed in 62 seconds.
- [First instrumented repeat](../../testdata/measurements/distributed-native-scan-qualified.json):
  83 checks passed in 42 seconds, including signed/exponent decimal regressions
  and required scan-file/manifest evidence. No restart between these two earlier
  successful runs.
- [Recovery regression](../../testdata/measurements/distributed-receipts-direct-json.json):
  129 checks passed in 99 seconds after the shared projection fix; includes
  engine restarts/history loss.
  These restarts occurred after the 82/83-check runs and before the final
  85-check regression.

The fixture grows two logical tables, not the table count. Each added partition
contains 2,048 parents and their projected arrays. One additional record supplies
a cross-tenant ID-collision trap.

| Native partitions per table | Raw parents | Raw data files | Point rows processed | Point data files read | Point manifests read / skipped |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2,049 | 1 | 2,049 | 1 | 1 / 0 |
| 16 | 32,769 | 16 | 2,049 | 1 | 1 / 1 |
| 128 | 262,145 | 128 | 2,049 | 1 | 1 / 5 |

Both raw and array point queries show this behavior. Broad queries cover the
complete required dataset:

| Workload | Execution stages at 1 / 16 / 128 partitions | SQL bytes across successful runs |
| --- | --- | --- |
| Exact decimal aggregate, element count and distinct parents | 3 / 3 / 3 | 187–189 |
| Tenant + owner-ID + account relationship join with grouping | 5 / 5 / 5 | 366 |
| Correlated raw-to-array existence join | 4 / 4 / 4 | 311–313 |

SQL byte differences are snapshot-ID digit lengths, not extra table references.
At 128 partitions, the aggregate reads 128 files and six manifests; the two-sided
owner join reads 256 file instances and 12 manifest instances. Processed-row
counters may include repeated/exchange work, not just unique records. Broad
exact scans remain proportional to relevant data.

This is highly compressible synthetic data: raw plus array data files at the
largest growth sample occupy under 1 MiB. It tests real partition/file/plan
growth, **not** large byte volume, diverse physical encodings, network saturation,
ingestion throughput or thousands of concurrent queries. The 2,048-row slice
size is diagnostic, not a production sizing recommendation.

### Mutation and split semantics

At the largest sample, a scoped replacement/delete processes 2,049 raw rows.
Array removal/derivation is explicitly partition scoped. A new raw snapshot with
old arrays is refused; readers keep the old published pair. The complete pair
activates through a PostgreSQL compare-and-swap.

A physical split moves the hot slice into two child partition IDs using the
framed tenant/ID hash. Raw and array changes remain private until their full
multiset oracle agrees. The routing bit and snapshots publish in one registry
transaction. Split statements process 2,048 raw and 2,045 array rows. Post-split
checks cover the routed replacement, deleted record, retained pre-mutation
snapshot, exact joined aggregate and duplicate-publication refusal.

This is one controlled partition move, not automatic admission, recursive split
supervision, crash recovery or concurrent writer safety. Whole-fixture coverage
checks are **test oracles**, not the proposed production publisher. The two-step
array refresh needs durable intent/recovery before becoming a write API; uncertain
statements are never automatically replayed.

## Accuracy bug found and corrected

The [initial run](../../testdata/measurements/distributed-native-scan-initial.json) and
[intermediate-array attempt](../../testdata/measurements/distributed-native-scan-token-projection.json)
failed on an independent exact-money expectation. Two values of
`9007199254740993.01` summed incorrectly to `18014398509481988.00`, rather than
`18014398509481986.02`.

Extracting an intermediate JSON array reserialized floating tokens before the
decimal cast. Scalar extraction from that already-converted array could not
restore the digits. Trino's subtree extractor copies parser structure into a
new generator; direct scalar extraction reads token text instead.
[Pinned extraction implementation](https://raw.githubusercontent.com/trinodb/trino/483/core/trino-main/src/main/java/io/trino/operator/scalar/JsonExtract.java)

The qualified projection parses the **original document directly** into a typed
row containing its decimal array, avoiding that intermediate subtree. The older
capability fixture's decimal projection received the same correction. Regressions
check large positive/negative values, exponent notation and trailing zeros, plus
exact sums, duplicates, correlation and tenant isolation. Failed reports remain
untouched.

A subsequent [account/array regression](../../testdata/measurements/distributed-native-scan-account-array-regression.json)
exposed a fixture-oracle mistake, not an engine error. Making hot record 2 belong
to another account invalidates its references from every partition, so exactly
one source per partition fails the compound join. The initial expectation
subtracted only one row overall. The corrected expectation is independently
checked by a Go reference join; the failed report is retained.

This fixture has a known `DECIMAL(30,2)` domain. The generic compiler still must
validate type and exact representability and reject unsupported precision/scale
rather than round. It cannot infer numeric equivalence from string/boolean
coercion. A decimal cast alone is not this validation: conversion permits scale
rounding.
[Pinned decimal conversion](https://raw.githubusercontent.com/trinodb/trino/483/core/trino-main/src/main/java/io/trino/util/JsonUtil.java)

## Measurement safeguards

The client requests unpruned diagnostics for the exact finished query ID.
Pruned responses omit child stages and undercount the plan graph. Missing/pruned
profiles or missing file/manifest counters fail qualification instead of becoming
zero-cost measurements. The 2-MiB response cap remains; profiles do not retain
query text or session secrets. Ordinary recovery/status requests remain pruned.

Reports retain planning duration, stages, task/driver counts, memory reservation
and connector scan metrics. These are not latency SLOs or total coordinator heap
peaks. Full Go tests, vet and targeted race tests pass.

## Next architecture gates

The [cohort publication follow-up](DISTRIBUTED_COHORT_PUBLICATION_QUALIFICATION.md)
implements the first gate's serialized test path, including concurrent producers,
pinned readers and overload refusal. Correctness passed on the small fixture;
commit throughput/freshness remain limiting. The subsequent
[bounded cross-request group commit](DISTRIBUTED_GROUP_COMMIT_QUALIFICATION.md)
improves the local comparison but remains capacity-limited; it is not a general
parallel-writer approval.

1. **Shared-table publication and commit throughput.** Do not give independent
   publishers unrestricted writes into shared tables: a snapshot can incorporate
   another publisher's not-yet-ready changes. Qualify serialized, batched cohort
   publication first; measure throughput/conflicts, then prove any parallel-writer
   protocol. Per-slice ownership alone is insufficient. Include one large tenant.
2. **Larger metadata and mixed-load experiments.** Partition summaries prune
   manifest contents, but the snapshot's manifest list still grows. Here it grew
   from one to six entries, not hundreds of thousands of files. Measure larger
   lists, skew, maintenance, coordinator heap and sustained concurrent load.
   [Iceberg scan planning](https://iceberg.apache.org/spec/#scan-planning)
3. **Recovery and finite history.** Native split/array refresh needs durable
   recovery, source-bound changed-partition proofs, reader protection and safe
   reclamation. Retaining every fixture is evidence retention, not production
   policy. Account for shared object references before any deletion.
4. **Generic semantics and LLM port.** Inferred type unions, nested/independent
   arrays, relationship evidence, exact numeric admission and model question
   suites remain explicit gates. Manually compiled fixture queries prove backend
   semantics, not model interpretation accuracy.

## Reproduce

Use the existing isolated Compose stack and resource limits. This mode requires
no engine restart, creates fresh fixtures and never overwrites reports.

```sh
go run ./cmd/distributed-qualify -disposable -mode native-scan \
  -output testdata/measurements/distributed-native-scan-local.json
```

Do not run competing qualifications on the tiny stack. Failed writes can have
unknown outcomes; use a fresh fixture instead of blindly resubmitting them.
