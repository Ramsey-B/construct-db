# Automatic reclamation under writes, December 14

**Reject a warehouse-wide storage ceiling.** The baseline finished 72 bursts
and kept all 296 records live. All 360 mutations, 73 current sums and 72
previous-snapshot replays succeeded. The independent oracle checked result
counts, completeness and sums. Replays also checked the original sources.
The test used the structured three-collection query and the ordinary HTTP
writer, without hosted models or separate load generators.

## Baseline

The [verified build](baseline/build-receipt.txt) ran with [two Spark workers](baseline/worker-builds.sha256)
on a fresh versioned MinIO prefix. Each burst replaced three records, added
one and deleted one. The client scheduled a burst every 15 seconds and
waited for receipt visibility, reads, five queues and inventory before
continuing. This allowed catch-up and did not guarantee constant arrivals.
Five-operation acknowledgement took at most 109 ms. The slowest burst took
43.717 seconds through drain at burst 31. The next start was 29.510 seconds
late. Total time including seed was 1,115.25 seconds.

| Burst | Visible objects | Visible bytes | Noncurrent bytes | Raw snapshots | Raw files at current heads |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1,501 | 6,184,034 | 26 | 43 | 23 |
| 24 | 3,642 | 16,364,307 | 207,252 | 123 | 15 |
| 40 | 6,321 | 29,472,680 | 1,207,624 | 202 | 25 |
| 56 | 8,447 | 41,370,317 | 1,207,624 | 281 | 17 |
| 72 | 11,247 | 57,270,095 | 1,207,624 | 361 | 15 |

[MinIO inventory and answers](baseline/churn.log) and [Iceberg observations](baseline/catalog.json)
were sampled separately. The latter read the catalog after every eighth
sample, counted the snapshots in each table's metadata and took
`total-data-files` from the current snapshot summary. Raw totals combine
the three `c_` tables. These are observations across tables and pages,
without a cross-system transaction. The [shared count scratch samples](baseline/scratch-kib.log)
peaked at 1,188 KiB and ended at 924 KiB. They exclude private directories
and peaks between samples.

The [field worker](baseline/maintenance.log) completed 39 expiration calls.
The test checked acknowledged deletions against listings of exact versions.
The largest observed remainder on expired jobs was 16 versions (41,171
bytes) at burst 65 and the final sample showed zero. This excludes
snapshots that had no completed reachability proof. The baseline collector
looked for an incorrect `_o` suffix on occurrence tables. [Replaying the
samples](baseline/replay.log) with the actual bare name and its `_p`
sibling independently verified all 73 logged aggregates. No pair had two
observed nonempty settled generations on both tables. Jobs can be replaced
between samples. Empty settlements and generation numbers alone do not
demonstrate physical deletion.

At the end, visible Avro manifests and manifest lists occupied 24,847,035
bytes, other Iceberg metadata 9,165,740 bytes. The raw maintenance selector
requests rewrites. It does not start the durable snapshot expiration walk.
The control database had zero raw cleanup jobs at burst 63. The other
90 statistics files outside the three latest references totalled 234,867
bytes. Neither that observation nor object age authorizes deletion.

## Prepared files

The baseline retained 66 hidden versions costing 1,207,598 bytes. Idle
cursors captured before publication also blocked retirement of unrelated
roots. The correction binds newly saved cursors to the physical snapshot
and removes the visible generation of a retired immutable projection key
by version. Older hidden objects were left alone.

[PostgreSQL tests](pg.log) exercised cursor creation, unrelated retirement,
a reused child, invalid evidence and an active read past expiration.
[Maintenance tests](module.log) covered unversioned and versioned removal,
failed verification and a lost response. A separate [local MinIO check](version.log)
created two scalar and two typed objects in a new prefix and ran the
maintenance command twice per key. After each attempt the version list
contained exactly the untouched objects, with no delete markers.

## Patched HTTP regression

The [rebuilt API and maintenance binary](patched/build-receipt.txt) ran
with [matching workers](patched/worker-builds.sha256) on a new prefix.
[All 60 writes and 25 checks passed](patched/churn.log) in 166.68 seconds.
The 13 counts and sums matched the first 13 baseline observations. The
test observed previously listed versions disappearing in all 12 bursts,
116 versions totalling 1,248,760 bytes. No noncurrent projection versions
or projection markers appeared. The unrelated metadata marker and 26-byte
version were present from the seed. The [shared scratch samples](patched/scratch-kib.log)
peaked at 924 KiB.

| After 12 bursts | Earlier build | Patched build |
| --- | ---: | ---: |
| Visible projection files | 137 | 20 |
| Projection bytes | 1,488,601 | 154,709 |
| Visible warehouse bytes | 8,687,570 | 7,120,473 |

This shorter regression ran back-to-back with queue drain instead of the
15-second schedule. Fresh warehouse IDs, scheduling and compaction can
change the counts. The direct evidence is physical removal alongside exact
pin replay. The run did not revisit the field-table threshold or establish
a long-run storage bound. The physical-version assertion applies only to
new files. This run did not purge any prior warehouse.

[Run instructions](../../README.md#fixed-population-storage-diagnostic).
