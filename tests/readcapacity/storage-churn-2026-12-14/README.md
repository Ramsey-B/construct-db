# Fixed population storage diagnostic, December 14

**All snapshot checks passed. Long-duration retention remains open.**
The [test](../storage_churn_test.go) ran for 166.86 seconds on a fresh
local MinIO warehouse with the [verified reader build](build-receipt.txt)
and [two Spark workers](worker-builds.sha256). The HTTP writer also served
the reads. No independent heavy scans or hosted model ran.

The test held 256 items, 32 owners and eight groups live. Each burst
replaced three records, inserted one item and explicitly deleted another.
After each burst the test obtained a new snapshot using the write receipts,
verified the new aggregate, checked the prior pin against its own expected
aggregate and closed the old pin. The oracle traversed the independent
JSON maps. All 13 current and 12 prior checks passed. All five queues
drained before each inventory. [Every measurement](churn.log).

| Completed bursts | Visible objects | Bytes | Auxiliary statistics outside the current checkpoint |
| ---: | ---: | ---: | ---: |
| 0 | 366 | 1,526,805 | 1 |
| 4 | 911 | 3,706,387 | 9 |
| 8 | 1,439 | 5,950,563 | 14 |
| 12 | 1,990 | 8,631,006 | 18 |

The [final inventory](files.json) reconciles exactly to the final sample.
Grouping keys under metadata by JSON and Avro suffix gives 3,744,974 bytes
(43.4%). Field-value partitions under data/bulk/field_values_ or data/bucket_
account for 2,075,102 bytes. All three statistics objects referenced by the
current checkpoint existed at every sample. The 18 other statistics objects
totaled 47,403 bytes. A file outside the latest checkpoint can still have
an owner. This run did not delete objects or establish safe deletion sets.

The [159 scratch samples](scratch-kib.log) peaked at 1,256 KiB and ended
at 924 KiB. They cover the shared count directory at roughly one-second
intervals, excluding private executor directories and transient peaks
between samples. The scratch volume was removed at teardown.

The 5.65× byte growth measures this small write history, including fixed
metadata costs. The inventory counts currently listed keys, excluding
noncurrent object versions. It cannot predict the steady-state storage
multiplier. The [longer run](retention/README.md) tracks versioned objects and
automatic expiration across 72 bursts. [Run instructions](../README.md#fixed-population-storage-diagnostic).
