> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Automatic bounded packing during physical migration

Implemented in `tests/fileplane`, the distributed qualification candidate—not the
production HTTP writer. The migration worker now automatically packs its private
destinations before small copy batches exhaust the existing read budget. No new
service/model is involved and no scan or memory limit was raised.

## Operation and correctness

Before binding a new target write, the worker examines only affected routes for
at most 64 records / 16 slices. Logical-only changes do not trigger packing.
At six existing files, or more than 2 MiB of existing input, it schedules one
bounded slice rewrite. Inputs still must fit the existing eight-file / 4-MiB
partition budget; an already over-budget partition is not silently scanned.

The checkpoint stores the exact namespace, slice, operation, raw/items bases and
writer epoch. It is created with a target snapshot/route pin under the domain
publication lock. A foreign-key protection row prevents ordinary pin release.
The migration's source-batch pin remains held too. No copy operation/base is bound
until packing finishes, so packing cannot rebase an uncertain record write.

Packing reuses the existing native partition rewrite: on a private alias, delete
the selected partition and restore it from its exact original snapshot, using
`SELECT *` for raw and selected-column tables. The guarded tables retain their
published pair until both candidates pass metadata lineage, schema, content hash
and native query-ID checks. Atomic adoption checks the migration worker token as
well as the writer epoch and exact bases. Logical heads, revisions, projection
coverage and raw JSON bytes are unchanged; catalogs are invalidated/reprofiled.

Candidate outputs must leave headroom (fewer than six files and at most 2 MiB per
stage), otherwise packing refuses rather than looping indefinitely. A fully
packed oversized slice needs subdivision, not repeated rewriting. After the next
record write's durable stage receipts, actual candidate file/byte inventories are
checked again **before logical-head/pair publication**. This last check uses real
files, not a guessed JSON-to-Parquet compression ratio. Refusal can leave staged
files and an unresolved admission; the source remains authoritative and its pin
is retained, rather than activating unreadable data.

## Recovery

Each native statement is durably marked before submission, with a unique exact
statement and query ID when observed. Recovery never submits that statement a
second time. It requires a known finished query (or previously recorded result),
then validates the resulting alias metadata against the original lineage.
Missing IDs can be discovered by exact statement; absent/expired history,
nonterminal queries and failed queries refuse and retain protection.

Completed raw or items candidates are reused. A lost atomic-publication response
is reconciled through the exact existing maintenance receipt, without an engine
request. Only then are private aliases closed, transient statement rows removed,
the checkpoint acknowledged and the packing pin released. Historical query pins
are not deleted, and no objects are physically reclaimed by this change.

A successful empty restore whose zero-row result was lost cannot currently be
proved just from an unchanged alias pointer; it deliberately remains blocked.
Automatic restart with a fresh operation after terminal failure, abandoned-job
cleanup and unknown-outcome resolution remain separate work.

The worker explicitly unlocks its advisory lock before discarding the connection.
This prevents a fast next step from contending with a prior session whose socket
close has not yet been processed; real competing workers still receive `busy`.

## Evidence and bounds

The [protected growth run](../../testdata/measurements/fileplane-migration-packing-protected.json)
passes the original 512-record boundary and continues through 4,096 records:

| Records | Raw JSON bytes | Copy batches | Automatic packs | Final raw files, child A / B |
| ---: | ---: | ---: | ---: | --- |
| 128 | 8,484 | 2 | 0 | 4 / 2 |
| 256 | 17,188 | 4 | 0 | 6 / 4 |
| 512 | 34,596 | 8 | 2 | 3 / 5 |
| 1,024 | 69,460 | 16 | 4 | 7 / 5 |
| 2,048 | 141,140 | 32 | 10 | 5 / 3 |
| 4,096 | 284,500 | 64 | 20 | 7 / 5 |

All rungs use real source writes, the normal copy worker and no fixture packing.
Counts are independently checked and exact sample raw bodies are read from both
children. The 512-record rung kills a real process after raw restore commits but
before its result/candidate checkpoint; recovery adopts the same raw metadata.
It also tests unknown-query refusal, a lost adoption response, protected pins,
historical raw bytes and removal of transient query state.

[The activation regression](../../testdata/measurements/fileplane-packing-activation-regression.json)
passes 17 live checks with an automatic pack, concurrent source mutations,
deletions/tombstones, logical revisions, two cutovers, exact cross-child joins and
counts, and old pinned answers. Its source still uses one explicit fixture
rebuild; ordinary source ingestion maintenance is not automated by this change.

The [native rewrite regression](../../testdata/measurements/fileplane-packing-rebuild-regression.json)
passes four live check groups, including interrupted/empty rewrites, historical
receipts and bounded partition pruning. The
[selected-column regression](../../testdata/measurements/fileplane-packing-projected-regression.json)
passes 13 groups covering same-element arrays, exact joins, pinned mutations,
raw hydration after rewrites/splits, projection coverage and bounded catalogs.
Root Go tests/vet and nested file-plane race tests/vet also pass. The successful
live reports retain the same engine lifetime memory peak (91.706%, below the 95%
gate); no engine restart or limit increase was used. Only rebuildable runner
images/cache were removed; stored data and measurement reports were retained.

These are small local correctness/capacity regressions, not a 50-TB or sustained
throughput benchmark. The largest raw dataset is only 284,500 bytes. The 4,096-row
copy took about 33 seconds in this run; do not extrapolate that into production
capacity. Rewrite amplification and retained metadata/object growth still need
measurement under sustained writes. The original failed and intermediate reports
remain retained; the first packing run exposed advisory-release contention.

## Remaining scale gates and next work

Packing controls live files; it did **not** by itself make a large single slice
fully profileable. Its original follow-up run hit the then-existing per-job
profile limit of 1,024 records / 4 MiB. The subsequent
[incremental snapshot profiler](INCREMENTAL_PROFILE_STREAMS.md) replaces that
total-stream cutoff with bounded, checkpointed page/evidence processing. The
historical refusal evidence below remains preserved.

The [final catalog-aware run](../../testdata/measurements/fileplane-migration-packing-catalog-final.json)
passes ten check groups and explicitly measures this distinction: the 1,024-record
source produces two complete 512-record catalogs. At 4,096 source records, both
children remain readable (three raw files each after 21 automatic packs), but
their 2,126 / 1,970-record single slices refuse profiling with `profile total row
or byte budget`. Activation is verified to refuse those incomplete catalogs, and
the fixture leaves no reader/packing/profile pins behind. This identified the
next query-readiness blocker at the time; it was not a successful query-readiness
qualification of that one-slice layout.

The intermediate
[catalog run](../../testdata/measurements/fileplane-migration-packing-final.json) ran out
of local VM disk space while adding the largest rung. Its report is retained.
After reclaiming only inspected rebuildable compilation cache, the full run above
passed; engines and stored test data were not reset.

1. **Incremental snapshot profiling implemented:** bounded pages now merge into
   complete evidence, passing activation and exact cross-child joins/counts at
   4,096 records. Automatic physical subdivision and efficient re-profiling under
   sustained writes remain necessary; see the linked follow-up and its evidence.
2. Extend file-headroom control to ongoing authoritative ingestion. This worker
   packs private migration targets only, not arbitrary active/retired domains.
3. Measure native metadata/history growth, large-byte slices, many routes,
   sustained copy/catch-up versus ingestion, and crash recovery at additional
   boundaries. Integrate safe retention/reclamation without dropping old pins.
4. Automatic placement/provisioning, the 64-domain ownership-map cap, generic
   projection rollout, and durable broad-query execution remain unfinished.

## Run

Packing is part of `DomainMigrationStep` and both existing background migration
loops; there is no new manual packing command or separate service to start.

```sh
go run ./cmd/distributed-qualify -mode fileplane-migration-growth -disposable \
  -output testdata/measurements/new-packed-growth.json
```

Use a new report filename. Keep the isolated Docker context and engine resource
limits unchanged. `FILEPLANE_MIGRATION_ACTIVATE=1` still opts into automatic child
profiling and verified activation; copy-only workers also pack automatically.
