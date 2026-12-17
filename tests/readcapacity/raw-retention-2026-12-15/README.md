# Raw Iceberg retention under writes, December 15

**The local writer met all 72 scheduled answer deadlines during cleanup.**
The paired runs below separate answer latency from background drain.
The [earlier serial tests](#count-and-membership-retention) measure
retention, including physical file removal, on the same logical workload.

## Scheduled writes during cleanup

The same one-CPU, 2 GiB writer, versioned MinIO and two Spark workers
ran with 296 live records. [Run instructions](../README.md#fixed-population-storage-diagnostic)
use `READ_RETENTION=sustained` and fresh warehouses under matching
shards 0, 5 and 15. Each timer issues five writes without waiting for
the earlier reader, bucket inventory or queue drain. The deadline
covers admission, schema lookup, the current joined sum, both previous
snapshot queries and closing the prior pin. The checks use structured
queries with independent expected results.

### Matched first 44 bursts

| Measurement | [Before](scheduled-before/results.json) | [After](sustained/results.json) |
| --- | ---: | ---: |
| Acknowledge five writes, median / p95 | 34 / 640 ms | 36 / 635 ms |
| Slowest write batch | 959 ms | 1,422 ms |
| Receipt-bound schema and fields ready, p95 | 8.437 s | 7.228 s |
| Current sum verified, p95 | 10.844 s | 9.034 s |
| All answers, median / p95 | 6.752 / 12.231 s | 5.745 / 10.134 s |
| Slowest set of answers | 14.359 s | 10.438 s |
| Intervals with a queue still busy at the last sample | 18 | 13 |
| Of those, count or membership still busy | 15 | 11 |

Each prefix completed 220 writes, 133 exact query checks including
the initial capture, and 5,541 original JSON comparisons. Counts, sums
and pinned result sizes matched round by round. Percentiles use nearest
rank. Queue observations measure outstanding work rows every half
second. A busy last sample can precede completion within the interval.

The [baseline](scheduled-before/churn.log) stopped during the inventory
at burst 45. A statistics key from the earlier checkpoint was absent.
The [stopped audit](scheduled-before/ownership.log) verified all three
current statistics versions and matched outstanding deletions. This is
consistent with a checkpoint change during listing. The old observer
did not read the ending checkpoint, so the cause cannot be established
from the failed listing alone. The new observer checks the exact active
key and version set on both sides of the scan. Only a changed set permits
a repeat, up to four listings total. An absent active version under a
stable checkpoint fails immediately. This adds a control read per
inventory. Both builds use the same query and receipt checks.

The [old publisher log](scheduled-before/maintenance.log) shows 53
conflicts including setup through the interruption. Publication started
while other fields were still being derived. The joint publisher now
combines outstanding changes for up to four seconds and proceeds sooner
when the last field finishes. Continuous notifications cannot extend
the deadline. Already recorded recovery work bypasses this delay.

### Full scheduled run

The [candidate build](sustained/build-receipt.txt) and [two matching
workers](sustained/worker-builds.sha256) passed [all 72 bursts](sustained/churn.log)
with 360 receipts, 217 exact query checks and 9,097 original JSON
comparisons. All 73 tuples of round, count, sum and prior record count
match the earlier [serial run](ranges/churn.log). The [publisher](sustained/maintenance.log)
reported 20 conflicts across setup and the full run. Inventory repeated
once at burst 31 after a change to the active statistics versions.

| [Time in milliseconds](sustained/results.json) | Median | p95 | Maximum |
| --- | ---: | ---: | ---: |
| Start delay | 1 | 2 | 6 |
| Five write acknowledgments | 38 | 828 | 1,422 |
| Through all schema and field lookups | 4,040 | 7,926 | 9,721 |
| Through the current sum | 5,129 | 9,433 | 10,620 |
| Pinned sum alone | 377 | 1,207 | 1,692 |
| Pinned records alone | 307 | 808 | 1,595 |
| Through both replays and close | 5,812 | 10,536 | 12,232 |

All 72 sets of answers finished inside their scheduled intervals.
Background work remained at the last pre-boundary sample in 25 intervals.
The five queues were observed empty in the other 47. Counts and
membership were each busy in 21, typed preparation in 11, field work in
seven and schema in zero. The last burst took another 4.734 seconds
after answers to drain all five queues, finishing 4.046 seconds before
the end of the 18-minute window. No processing catch-up was required
after that window. Raw and field version deletion runs independently.

| Bursts | Mean warehouse B | Peak warehouse B | Peak pending deletion B | Samples with no pending deletion |
| --- | ---: | ---: | ---: | ---: |
| 1–24 | 6,355,063 | 10,596,235 | 200,889 | 21 |
| 25–48 | 10,245,641 | 13,798,974 | 3,622,936 | 6 |
| 49–72 | 10,343,036 | 12,761,977 | 4,492,227 | 10 |

[Shared scratch](sustained/scratch-kib.log) peaked at 1,220 KiB.
The last inventory included 621 field versions awaiting deletion
(2,962,602 B). The [stopped audit](sustained/ownership.log) found
589 still present, all covered by pending receipts. It verified all
45 active digest payloads and three statistics files. A [separate restart](sustained/recovery-replay.log)
without writes finished deletion and checked the pinned sum and all
128 original records in 48.82 seconds excluding startup. The
[final audit](sustained/after-recovery.log) found no unmatched receipts,
pending versions or hidden Parquet files. [PostgreSQL scheduling checks](sustained/pg22-isolated.log),
[root tests](sustained/go23.log) and [maintenance tests](sustained/module23.log)
passed.

This qualifies the tested arrival rate with structured queries on a
fixed live population. The older serial measurement included queue
drain for every burst. Comparing its 17 overruns to the new answer
deadline would conflate those different measurements. The paired
comparison above uses only the first 44 complete scheduled intervals.

## Count and membership retention

The [API and maintenance child](ranges/build-receipt.txt) and both
[workers](ranges/worker-builds.sha256) ran on a fresh warehouse.
The [timed run](ranges/churn.log) passed in 1,130.24 seconds including
seed. All 360 writes, 73 current sums, 72 pinned sums and 72 pinned record
queries passed. All 73 tuples of round, count, sum and pinned record
count matched the [previous run](rotation/churn.log). The checks covered
9,097 original record appearances. This workload uses a fixed query plan.

| Measurement | Previous rotation | Joint retirement |
| --- | ---: | ---: |
| Longest acknowledgment of five writes | 239 ms | 319 ms |
| Longest burst through drain | 21.771 s | 25.478 s |
| Maximum start delay | 20.091 s | 15.860 s |
| Timed warehouse at burst 72 including older versions | 17,723,468 B | 4,664,060 B |
| Count and membership tables at burst 72 | 10,100,559 B | 1,233,413 B |
| Count and membership history after restart | 9,769,425 B | 968,745 B |
| Peak field deletion backlog | 7,563,611 B | 3,589,831 B |
| Field deletion backlog at burst 72 | 3,722,065 B | 0 B |
| Shared scratch peak | 1,220 KiB | 1,212 KiB |

Use [file families](ranges/families.json) for the three-table comparison.
Their combined bytes at bursts 8, 40 and 64 were 764,577, 763,582 and
744,708. The previous values were 1,212,090, 5,126,314 and 8,742,902.
The [catalog samples](ranges/catalog.json) end with 13, 10 and 14
snapshots for those tables. The new warehouse placed the collections
on two field shard pairs versus three before. Placement and the amount
of queued work affect the warehouse comparison. Only three private
statistics files remained at each sampled boundary.

| Bursts | Peak warehouse | Mean warehouse | Peak raw + field pending bytes | Peak pending versions | Bursts over 15 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1–24 | 7,834,958 | 4,916,778 | 2,588,913 | 645 | 2 |
| 25–48 | 8,459,359 | 6,307,714 | 3,589,831 | 904 | 7 |
| 49–72 | 8,282,371 | 6,078,839 | 3,089,904 | 819 | 8 |

These are descriptive equal windows of the unchanged workload. Sum
`Bytes` and all `Noncurrent` bytes for each timed sample. The two
later windows each cover multiple cleanup cycles. The last window
had lower mean and peak storage and lower peak deletion debt. After
building up, raw and field debt returned to zero at bursts 18, 21,
39, 51, 54 and 70. [Shared scratch](ranges/scratch-kib.log) repeatedly
returned to 924 KiB throughout. The client waits for the previous burst
and inventory before issuing the next. The last burst finished 8.735 s
past its scheduled window. The slowest burst was 31. The 15-second
cadence remains a latency issue even with stable storage.

Count settled generations once per table before burst 72 using `Raw`,
`Shards` and `Between`. With `Bound == Deleted > Avro + MetadataJSON`,
items, groups and owners settled 9, 8 and 8 payload generations.
Occurrence and posting tables settled 4 and 5 on shard 4, and 2 each on
shard 9. Including metadata-only settlements, the observed removals
covered 285 raw and 507 field metadata JSON versions.

The [stopped inventory](ranges/ownership.log) matched all 45 current
digest payloads and three statistics files. It found no hidden payloads,
unmatched receipts or extra manifests. PostgreSQL had [zero outstanding
range operations](ranges/operations.log). One older 26-byte metadata
version appears in the timed inventory. There were 21 projection queue
entries with zero roots. Shared entries alone do not establish eligibility.

The [same-build restart](ranges/recovery-build-receipt.txt) needed no
deletion drain. It [verified the sum and 128 originals](ranges/recovery-replay.log)
in 0.66 s of test time, excluding container startup. The [second inventory](ranges/after-recovery.log)
found 528,280 B of additional retained Avro, 321,430 B of additional
retained Parquet and 119,035 B of older count and membership metadata,
all listed by their tables. No statistics remained outside current
receipts. [Visible warehouse size](ranges/families-after.json) was
4,676,668 B. Detached files from earlier workloads remain outside the
automatic cleanup contract.

### Independent publication checks

The [lifecycle test](ranges/oracle-lifecycle.log) compared all count and
membership rows with direct SQL grouping of protected occurrences. It
held reads open while 18 replacements retired unpinned snapshots from
all three tables. Returning to the first input recreated both value and
membership files under the same keys with new version IDs. A separate
interruption after only the value table committed left the partial
result hidden. A fresh publisher reconciled all three heads. The earlier
pinned answer and the new answer both matched direct scans. This
interruption used context cancellation between commits. The
[PostgreSQL tests](ranges/pg20-isolated.log) separately simulated lost
acknowledgments at each table, lease handoff and interrupted version
deletion.

The [typed projection test](ranges/oracle-typed.log) ran concurrently.
The [driver events](ranges/oracle-batches.log) show overlapping work and
exactly four full reductions, including split recovery. Run the
[Linux test binary](ranges/oracle-test.sha256) with the
[matching workers](ranges/oracle-worker-builds.sha256) using
`--lifecycle` per the [test instructions](../README.md).
Both [root](ranges/go20.log) and [maintenance](ranges/module20.log)
Go suites passed.

## Rotating historical metadata JSON

The [API and maintenance child](rotation/build-receipt.txt) and
[matching workers](rotation/worker-builds.sha256) ran on a fresh warehouse
with the same 15-second schedule. The [timed run](rotation/churn.log)
took 1,127.74 seconds including seed. All 360 writes, 73 current sums,
72 prior sums and 72 pinned record reads passed. The record checks covered
9,097 appearances. Both runs had empty queues at burst 48. The final
comparison includes all queued versions.

| Measurement | [Graph](graph/churn.log) | [Rotation](rotation/churn.log) |
| --- | ---: | ---: |
| Longest acknowledgment of five writes | 313 ms | 239 ms |
| Longest burst through drain | 23.967 s | 21.771 s |
| Maximum start delay | 20.751 s | 20.091 s |
| Warehouse at burst 48 | 13,440,220 B | 11,059,149 B |
| Warehouse at burst 72 including noncurrent versions | 20,062,307 B | 17,723,468 B |
| Visible Avro at burst 72 | 7,815,657 B | 9,098,607 B |
| Other visible metadata at burst 72 | 6,968,060 B | 3,420,165 B |
| Peak field deletion backlog | 4,728,912 B | 7,563,611 B |
| Field deletion backlog at burst 72 | 1,482,891 B | 3,722,065 B |
| Shared scratch peak | 1,208 KiB | 1,220 KiB |

Use distinct settled table and generation pairs from `Raw`, `Shards`
and `Between` before round 72. Summing `MetadataJSON` gives 281 raw
and 482 field versions whose absence was verified. For the payload gate,
require `Bound == Deleted > Avro + MetadataJSON`. Each raw collection
had eight such generations. Both members of field pairs `s0001` and
`s0009` had two. The occurrence member of `s0004` had one and its
posting member had two. The [catalog](rotation/catalog.json) ended with
5–11 previous locations per raw table and 9–15 per field shard.
[File families](rotation/families.json) are sampled separately from the
timed listing. [Scratch](rotation/scratch-kib.log) covers the shared
Spark count directory.

### Stopped audit and restart

The [stopped audit](rotation/ownership.log) matched all 770 pending
versions to receipts. These included 169 Parquet, 588 Avro and 13 JSON
objects. Sixteen versions left the queue between the timed endpoint and
shutdown. Raw and field older metadata totaled 311,911 bytes, down from
3,840,219 in the [graph audit](graph/ownership.log). This includes the
43,968 bytes of JSON still queued. No pending metadata belonged to a
current catalog log.

A [separate restart](rotation/recovery-replay.log) on the same
[build](rotation/recovery-build-receipt.txt) without new writes drained
the queue and checked a pinned sum and 128 original records in 36.83 s.
The [second audit](rotation/after-recovery.log) matched all 49 digest
payloads and three statistics receipts and found no remaining receipts,
extra Avro or Parquet files or hidden Parquet versions. All 188,472
older raw and field metadata bytes were still listed by the catalog.
[Visible warehouse bytes](rotation/families-after.json) fell from
17,115,801 to 13,367,219 across the two recovery runs.

| Count and membership storage beyond the current heads | Bytes |
| --- | ---: |
| Older table metadata, including 228,435 B outside the log | 3,012,264 |
| Additional retained Avro | 4,004,251 |
| Additional retained Parquet | 2,519,428 |
| Statistics outside current receipts | 233,482 |
| Total | 9,769,425 |

These measurements alone do not authorize deletion. The
[range writer](../../../internal/lakerecords/digest_fragments.go)
can publish a previously used key when the content returns. This test
does not retire count or membership versions. See also the [Go suite](rotation/go19.log),
[maintenance suite](rotation/module19.log), [PostgreSQL pin and restart checks](rotation/pg19-isolated.log)
and [catalog replay tests](rotation/replay19.log).

## Expiring exclusive manifest lists and manifests

The [API and maintenance child](graph/build-receipt.txt) and
[matching workers](graph/worker-builds.sha256) ran on a fresh warehouse.
The [timed test](graph/churn.log) passed in 1,125.65 seconds including
seed. It issued 360 writes, checked 73 current sums and 72 prior sums,
and compared 9,097 original records across 72 pinned queries. Compare
rounds by `Round`, `Count`, `Sum` and `PinnedRecords` in the two logs.

| Same offered schedule | [Previous run](batched/churn.log) | [Graph run](graph/churn.log) |
| --- | ---: | ---: |
| Maximum acknowledgment time for five writes | 279 ms | 313 ms |
| Longest burst through drain | 28.694 s | 23.967 s |
| Maximum start delay | 38.354 s | 20.751 s |
| Visible Avro at burst 72 | 24,795,949 B | 7,815,657 B |
| Other visible metadata | 7,004,853 B | 6,968,060 B |
| Total bytes including noncurrent versions | 36,739,550 B | 20,062,307 B |
| Field versions pending at burst 72 | 0 | 273 |

Count each table and generation once across `Raw`, `Shards` and
`Between` before round 72. Require settled and `Bound == Deleted > Avro`.
The observer reads completed field bindings every 500 ms. Their exact
versions must be absent from the following MinIO inventory. The seven
additional payload generations caught between bursts include both
posting generations on shard `s000a` (12 and 13). No pair passed using
boundary observations alone. The observer can still miss short-lived
jobs, so these counts are lower bounds.

| Table | Distinct verified payload generations |
| --- | ---: |
| Items, groups, owners | 8 each |
| Occurrences and postings on s000a | 3 and 2 |
| Occurrences and postings on s000c | 2 and 2 |
| Occurrences and postings on s000f | 2 and 2 |

The [catalog](graph/catalog.json) ended at 28 raw snapshots.
[Shared scratch](graph/scratch-kib.log) peaked at 1,208 KiB. The
[field and raw inventories](graph/families.json) are separate samples
and can race publication. Use the timed log for burst comparisons.
Total bytes grew from 11,818,542 at burst 40 to 20,062,307 at burst 72.
Field deletion backlog peaked at 4,728,912 bytes. Both queues cleared
at burst 43. At burst 72, 1,482,891 field bytes remained pending.

The [stopped audit](graph/ownership.log) matched all 257 remaining
versions to pending receipts, including 249 Avro files (1,376,964 bytes)
and eight Parquet files (13,718 bytes). Sixteen versions left the queue
between the last sample and shutdown. The audit opens every retained
list and manifest before counting missing Avro references in older JSON.
All 47 active digest payloads and three statistics receipts matched.

### Separate restart without new writes

The [same build](graph/recovery-build-receipt.txt) resumed cleanup,
including another generation, and [replayed the sum and 128 records](graph/recovery-replay.log)
in 32.84 seconds. The [second audit](graph/after-recovery.log) found no
extra Avro or Parquet files, hidden Parquet versions or pending receipts.
[Visible bytes after recovery](graph/families-after.json) totaled
17,115,801. Keep this idle result separate from the timed endpoint.

| Ownership after recovery | Bytes |
| --- | ---: |
| Avro used by current snapshots | 907,312 |
| Additional retained snapshot Avro | 4,515,897 |
| Avro exclusive to history or detached | 0 |
| Current table metadata JSON | 97,324 |
| Prior files in metadata logs | 6,592,889 |
| Other table metadata outside those logs | 287,663 |
| Statistics outside current digest receipts | 233,511 |

Count and membership tables alone accounted for 4,034,460 additional
retained Avro bytes and 2,615,530 additional retained Parquet bytes.
These files still have references. Nothing in this audit authorizes
removing them. The [root tests](graph/go18.log), [maintenance tests](graph/module18.log)
and [isolated PostgreSQL checks](graph/pg18-isolated.log) also passed.

## Previous run with batching under writes

The [API and maintenance child](batched/build-receipt.txt) ran with
[matching workers](batched/worker-builds.sha256) on a fresh warehouse.
The [timed log](batched/churn.log) shows 360 mutations, 73 current sums,
72 prior sums and 72 prior record queries with 9,097 matching records.
Each raw collection had at least six distinct nonempty settlements
before the last replay. Field versions awaiting deletion peaked at
1,818,693 bytes. The two backlogs returned to zero at bursts 39 and 71.
The [shared scratch sample](batched/scratch-kib.log) peaked at 1,220 KiB.

| Measurement | First run | Scheduler only | Scheduler and batches |
| --- | ---: | ---: | ---: |
| Maximum acknowledgment time for five writes | 279 ms | 234 ms | 279 ms |
| Maximum burst time through drain | 22.831 s | 24.648 s | 28.694 s |
| Maximum delay starting a burst | 33.547 s | 33.159 s | 38.354 s |
| Pending field versions at last sample | 83 | 597 | 0 |
| Raw snapshots at last catalog poll | 29 | 18 | 36 |
| Visible plus noncurrent bytes | 43,761,070 | 41,003,549 | 36,739,550 |
| Avro and other visible metadata bytes | 31,729,855 | 31,249,559 | 31,800,802 |

The run took 1,153.36 seconds including seed. The harness sampled
completed jobs at burst boundaries. It saw three distinct nonempty
settlements on occurrence shard `s000d` but only one on its posting
sibling. Independent [two-second control samples](batched/field-samples.log)
show the short-lived settlements. Columns are epoch seconds, table,
shard state, compaction counter, cleanup counter, compaction due,
job generation, job state and deleted count. Deduplicating rows with
job state `settled` and positive deleted count by table and generation
gives the following lower bounds before burst 72.

| Shard | Occurrence generation (versions) | Posting generation (versions) |
| --- | --- | --- |
| s0008 | 7 (189), 16 (204) | 7 (199), 18 (239) |
| s0009 | 6 (63), 13 (65) | 6 (69), 15 (81) |
| s000d | 8 (264), 11 (100), 18 (243), 21 (93) | 10 (362), 12 (201), 24 (104) |

These samples account for 2,476 acknowledged versions across 15 jobs.
They lack the individual version IDs required by the timed assertion.
Keep its failure. The [stopped audit](batched/ownership.log) independently
verified all 76 raw and 1,024 derived files, with no extra or hidden
Parquet versions. It matched all 45 digest files and three statistics
receipts. The [catalog](batched/catalog.json) and [file samples](batched/families.json)
show that total storage still increased from 19.96 MB at burst 40 to
36.74 MB at burst 72.

| Metadata ownership at shutdown | Bytes |
| --- | ---: |
| Current snapshot Avro | 891,333 |
| Additional retained snapshot Avro | 4,685,147 |
| Avro reached only through prior metadata | 19,146,700 |
| Detached lists and their remaining manifests | 72,769 |
| Current metadata JSON | 99,701 |
| Other metadata | 6,889,740 |

Among the 19,146,700 bytes reached through prior metadata, 7,273,847
were lists and 11,872,853 were manifests. Separate statistics files
outside current receipts used 219,226 bytes. None of these counts
authorizes deletion.

## 72-burst comparison

The [first 72-burst run](paired/churn.log) used the [new compaction permit](paired/build-receipt.txt)
and [matching Spark workers](paired/worker-builds.sha256). It kept 296
records live. All 360 mutations, 73 current sums, 72 prior sums and 72
prior record queries passed. The last group checked 9,097 matching records
including repeat appearances. The test uses structured HTTP queries.
It ran for 1,152.24 seconds including the seed. The five writes took at
most 279 ms to acknowledge. Burst 27 took 22.831 seconds through drain
and burst 66 started 33.547 seconds late. Inventory follows drain and
can also delay the next start.

Before the final replay each raw collection had eight distinct sampled
nonempty settlements. Occurrence shard `s0006` had three and its posting
sibling had two. Each settlement required all bound versions to be
acknowledged and absent. Jobs can be replaced between samples. The
[catalog](paired/catalog.json) ended at 29 raw snapshots versus 361 in the
[December 14 baseline](../storage-churn-2026-12-14/retention/README.md).
[Shared scratch](paired/scratch-kib.log) peaked at 1,208 KiB.

At the final burst, 83 field versions (194,575 bytes) remained in jobs
after metadata expiration. One more deletion completed before shutdown.
The [stopped audit](paired/ownership.log) matched every one of the 82
remaining files (191,361 bytes) by path and version to a pending job.
It verified 79 retained raw files and 3,513 derived files. All 45 current
digest files matched the PostgreSQL receipts and all three Iceberg heads.
Three statistics files totalled 7,213 bytes. A further 214,794 statistics
bytes were outside those receipts.

The [field counters](paired/field-samples.log) sampled every two seconds
from around burst 16 show a scheduling issue. After the first compactions,
the workers reset their counters even with 20–32 snapshots retained.
The next large cleanup began around burst 59. The 32-commit threshold
was used both to begin a cycle and to decide whether to continue it. A
single pre-compaction snapshot can still keep every replaced file live.
The next build schedules cleanup after a rewrite and continues in turns
of up to 16 snapshots until only the head, named refs and protected cuts
remain. It uses the same exact file checks and deletion limits.

**Reject the [second timed run](scheduled/churn.log) for repeated field
cleanup.** The [new scheduler](scheduled/build-receipt.txt) used the same
72 bursts, 15-second schedule and [worker limits](scheduled/worker1-cgroup.txt).
All 360 writes and 217 query checks passed again. Shared scratch peaked
at 1,228 KiB. The slowest burst through drain took 24.648 seconds. The
five writes took at most 234 ms to acknowledge and the greatest start
delay was 33.159 seconds. Elapsed time including seed was 1,147.06 seconds.
This is a single comparison with different shard assignments. It cannot
isolate the effect of the scheduling change on latency.

| Burst | First run, total MB | Second run, total MB | Second run, Avro and metadata MB | Second run, raw snapshots |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 5.31 | 4.92 | 2.23 | 24 |
| 24 | 12.87 | 12.34 | 7.51 | 22 |
| 32 | 19.49 | 19.42 | 13.11 | 24 |
| 48 | 27.50 | 25.85 | 18.49 | 18 |
| 56 | 31.88 | 29.87 | 21.84 | 26 |
| 64 | 39.68 | 36.92 | 28.02 | 16 |
| 72 | 43.76 | 41.00 | 31.25 | 18 |

Total bytes include noncurrent versions. The [catalog](scheduled/catalog.json)
and [family samples](scheduled/families.json) are independent polls. The
last family listing was repeated after shutdown following a local clock
skew error. The timed version listing succeeded. The scheduling change
made files eligible earlier. By burst 34 all six tables were deleting
versions and 1,111 field versions remained. The [worker samples](scheduled/field-samples.log)
show why progress lagged. Each turn used a new child process to delete and
verify just one version. At burst 72 the field jobs still had 597 listed
versions and the raw jobs had six. No pair met the two-settlement rule.
By shutdown the [independent inventory](scheduled/ownership.log) matched
all 598 extra files (1,402,884 bytes) to pending exact versions.

| Unique metadata bytes after shutdown | First run | Second run |
| --- | ---: | ---: |
| Current snapshot Avro | 965,593 | 999,310 |
| Additional retained snapshot Avro | 11,748,964 | 10,830,862 |
| Additional Avro reached through prior metadata | 10,761,472 | 12,056,898 |
| Detached lists and their remaining manifests | 191,825 | 72,726 |
| Current metadata JSON | 116,920 | 122,695 |
| Other metadata | 7,929,631 | 7,151,633 |

The second run's current lists used 52,426 bytes and current manifests
946,884 bytes. Retained history added 2,885,963 bytes of lists and
7,944,899 bytes of manifests. Prior metadata added 5,350,071 bytes of
lists and 6,706,827 bytes of manifests. The three digest tables matched
45 current payloads and three statistics receipts. A further 215,957 bytes
of statistics sat outside those receipts. Reference tiers are attribution,
and confer no deletion authority.

## Recovery from the second run

The [batch worker](recovery/build-receipt.txt) resumed on that same
warehouse with the ordinary one-CPU, 2 GiB writer and local preparation.
No new writes were issued. It submitted up to 16 consecutive bound field
versions to one child at a time. Each delete still required an independent
absence check. The cursor advanced after the entire range succeeded.
The [database regression](recovery/pg17-isolated.log) resumed a legacy
single-version position, interrupted the first range and retried it.
[Go](recovery/go17.log) and [maintenance](recovery/module17.log) tests
passed, including failure halfway through version verification.

All six shards were idle after [92.942 seconds of polling](recovery/replay.log).
The pinned sum and 128 matching records passed. The [stopped inventory](recovery/ownership.log)
found zero pending, extra or hidden raw and derived Parquet versions.
Between the stopped inventories [before](scheduled/families.json) and
[after recovery](recovery/families.json),
field Parquet fell from 2,290 objects (6,204,430 bytes) to 391 objects
(1,183,472 bytes). Additional snapshots expired during recovery. The
worker therefore removed more than the initially pending versions.
Visible warehouse bytes fell from 40,907,944 to 36,036,141. Avro and
other metadata increased from 31,249,559 to 31,403,213 bytes.

## Unpublished outputs

The [expanded short audit](paired/short-ownership.log) found the 74,534-byte
Parquet file marked as added in a detached manifest. It never appeared
in any available historical snapshot. That is consistent with an
unpublished rewrite. The original reason for interruption is unknown.
The object remains untouched. The [34-burst audit](paired/extended-ownership.log)
found no outside Parquet files.

The [local MinIO refusal test](paired/rollback.log) forced a refusal after
one Parquet and four Avro files were staged. All 2,766 original versions
and markers were identical before and after the attempt. The [permit
tests](paired/permit15.log) cover the parent process and database.
Only a definitive refusal before preparation authorizes rollback. Lost
responses, replay and uncertain outcomes still leave files in place.

The [root](paired/go16.log) and [maintenance](paired/module16.log) suites
passed. The first [database regression](paired/pg16.log) hit a deadlock
initializing the shared control database. The [isolated rerun](paired/pg16-isolated.log)
passed all selected cases, including the final unprotected snapshot,
named refs, a late pin and interrupted preparation. This leaves concurrent
schema initialization on the shared database unverified.

## Earlier raw expiration tests

The 34-burst writer kept the same 296
records live and completed 170 writes. All 35 current aggregates, 34 pinned
aggregates and 34 pinned record reads matched. The record reads checked
4,329 original records, including repeat appearances across snapshots.

### Extended run

The [20-burst run](short/churn.log) ended too early for two smaller
collections. The [34-burst run](extended/churn.log) allowed four eight-batch
intervals and replay after cleanup. Both used the [same binaries](extended/build-receipt.txt)
and the same pacing. The second added original-record checks. By burst 24
each collection had two observed nonempty settlements. Each reached three
by the end. Samples of settled jobs accounted for at least 120 expired
snapshots and 170 verified version deletions. Items generation 4 was
already replaced when the next sample was collected. Pending versions
peaked at 19 (19,665 bytes) and returned to zero by the next sample on
all four occasions.

| Burst | Baseline snapshots | Raw snapshots | Raw Parquet bytes | Warehouse Avro and metadata bytes | Warehouse bytes including older versions |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 43 | 28 | 527,489 | 2,319,713 | 5,246,669 |
| 16 | 83 | 32 | 520,851 | 4,764,365 | 8,775,589 |
| 24 | 123 | 36 | 650,337 | 7,677,214 | 12,930,725 |
| 32 | 163 | 29 | 449,192 | 13,307,097 | 19,918,407 |
| 34 | — | 40 | 602,026 | 14,010,448 | 21,158,820 |

[Previous catalog](../storage-churn-2026-12-14/retention/baseline/catalog.json),
[new catalog](extended/catalog.json) and [file families](extended/families.json).
The baseline predates the projection cleanup repair as well. File layouts
and preparation timing can vary. The snapshot comparison is descriptive.

The [stopped inventory](extended/audit.log) found 68 live raw files across
all 40 retained snapshots and no extra or hidden raw Parquet versions.
It found 366 Avro objects (1,388,231 bytes) outside that graph on the raw
tables alone. Across the warehouse, Avro consumed 11,566,202 bytes and
other metadata 2,444,246 visible bytes. Field-table Avro alone accounted
for 7,601,024 bytes. Of 46 statistics files, 43 (113,086 bytes) were outside
the three current statistics references. Only 26 noncurrent bytes remained.
The [shared scratch samples](extended/scratch-kib.log) peaked at 1,228 KiB.
This excludes private scratch and peaks between samples.

The five writes took at most 220 ms to acknowledge. Burst 27 took 24.268 s
through visibility, both prior-cut checks, the new sum and queue drain.
Burst 33 started 20.211 s late. The run completed in 570.56 s including
seed. This synchronous client fell behind schedule. These measurements
do not demonstrate sustained fixed-rate arrival capacity.

## Workload and checks

The [runner](../README.md) seeds 256 items, 32 owners and eight groups
over HTTP on a new versioned MinIO warehouse. Each burst replaces three
records, inserts one and deletes one. The client schedules every 15 seconds
and waits for each burst to finish before the next. Delays show up in
`StartMS`. The writer has one CPU and 2 GiB. Two Spark workers prepare
the derived data. Queries run through the DuckDB profile. The API and
both Spark workers have the same application binary hash in both runs.

The independent in-memory fixture evaluates the compound array join and
group filter. Every burst checks the new sum, previous sum and pinned
source identities. The longer test also checks the ID and original JSON
of every matching item on the previous cut. This exercises structured
execution. No model, AWS deployment or user data was involved.

The runner inventories current and hidden versions after five work queues
drain. It checks exact identities against the persisted deletion cursor
read before listing. `RawEligible` counts versions still present on
observed released raw jobs. Empty jobs, duplicate samples and incomplete
deletions cannot satisfy the repeat requirement. Publication and cleanup
can continue during listing. A replaced slot can hide completed jobs,
so totals from the samples are lower bounds.

The separate catalog polls sum snapshots in the three `c_` tables and
read current file counts from their snapshot summaries. File-family
samples assign visible objects to the longest matching catalog location
and separate projection and statistics keys. They can differ slightly
from the version listings. The stopped-writer [inventory check](../../../internal/lakemaintenance/raw_inventory_test.go)
uses Iceberg Go to decode all retained manifest lists and manifests. It
checks every referenced data or delete file against the visible listing
and declared byte length. An outside file can have other owners.

### Short run

[The first run](short/churn.log) failed the repeat requirement. All
100 writes and 41 aggregate responses succeeded. The first expiration
on owners and groups removed four snapshots each with all files still
shared. Each showed only one nonempty settlement before the final replay.
At burst 20, [the catalog](short/catalog.json) had 34 raw snapshots.
The sample caught 17 pending versions in the third items job.

### Recovery checks

[PostgreSQL tests](pg.log) exercised a late active reader with an expired
pin, a stale batch, a changed catalog head, an oversized request, failed
version binding, lost expiration and delete replies and interruption
immediately before release after cancellation and expiration. They use
a fresh admission object over durable rows and a fault-injecting executor.
The selection test uses shuffled sequence numbers, a named tag, a pin
and a non-latest current head. The [Go suite](go.log) ran separately.

The first writer was removed with a deletion in progress. The [first
inventory](short/inventory.log) found 17 outside files after the worker
had checkpointed 13 of 29. A fresh unexposed writer with the same API
binary and warehouse, using local preparation without Spark, resumed
automatically. The [poll](short/recover.log) observed 28 of 29 then
generation 4 settled. It returned failure because it looked only for
generation 3 settled. Replacement requires settlement or cancellation,
and a deleting job cannot be cancelled. The [independent recheck](short/audit.log)
found all 57 retained files and 16 fewer outside files. The one remaining
74,534-byte file had no reference in the table's 38 available prior
metadata entries, including 50 additional lists and 72 additional
manifests. See [unpublished outputs](#unpublished-outputs) for the
subsequent detached-manifest check.
