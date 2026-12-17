> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded partition rebuild: removing the dangling-delete growth path

The cycle-34 failure in the [lifecycle probe](DISTRIBUTED_FILEPLANE_LIFECYCLE.md)
is addressed in the isolated file-plane candidate without another service,
language runtime, table format, or library fork. Go still handles admission and
coordination; the existing Trino/Iceberg engine rewrites a capped partition.
Production `/v1`, generic schema inference and LLM planning are unchanged.

## Cause

The retained failing array table had two current data files and eight current
equality-delete files. Those deletes were all in the target partition. Ordinary
scan-task inspection did not reveal them because they no longer matched any
current data file: an empty array followed by re-creation can produce a delete
for a key whose previous array rows are already gone.

In the pinned implementation, native `optimize` removes delete files associated
with scanned data files; it does not enumerate all dangling delete files in a
partition. This is visible in [Trino 483's `finishOptimize`](https://github.com/trinodb/trino/blob/483/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java).
Merging manifests alone would conceal, not resolve, the growing current-delete
backlog. Physical orphan-file deletion is also the wrong fix: these files are
still referenced by current metadata and may be needed by pinned old snapshots.

## Implemented repair

[partition_rebuild.go](../../tests/fileplane/partition_rebuild.go) adds:

1. A bounded inventory of **all current files** in the selected partition,
   including deletes not attached to scan tasks. It uses manifest partition
   bounds, not data-column statistics, to prune unrelated manifests. Unknown
   bounds are conservatively read. Support is deliberately limited to one
   identity-string `tenant` partition spec and v2 data/equality-delete files.
2. A separate operation digest and durable two-step staging ledger. Both table
   stages are inventoried before engine writes. Each has an isolated catalog
   alias at its exact original metadata location.
3. `DELETE FROM private_alias WHERE tenant = ...` followed by
   `INSERT INTO private_alias SELECT ... FROM private_alias FOR VERSION AS OF
   <original snapshot> WHERE tenant = ...`. The first removes partition-scoped
   data and delete references; the second restores the exact logical rows from
   the immutable original snapshot, including applied deletes. No row literals
   travel through SQL. Iceberg's maintained row-filter deletion applies to both
   data and delete manifests; see [Iceberg 1.11.0's merging snapshot producer](https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/core/src/main/java/org/apache/iceberg/MergingSnapshotProducer.java).
4. Separate persisted query IDs, intermediate/final metadata hashes, lineage,
   table-definition and original-base validation. The intermediate empty
   partition is never published. Interrupted/ambiguous staging is neither
   retried nor declared closed automatically.
5. Atomic adoption of the raw/array pair through the existing owner/base/intent
   fence. Receipts allow operation-bound recovery after later publications.
   Alias retirement stays non-purging. Old snapshots and their files remain
   available to pinned readers.

An empty result needs special handling: Trino can finish the restore INSERT
with zero rows and no new snapshot. The client now preserves an exact optional
`updateCount`; staging accepts this case only after terminal success with an
explicit zero and an unchanged cleared metadata pointer. Missing evidence is
not converted to zero. The durable empty-restore marker and clear metadata hash
are checked again at adoption.

The lifecycle test automatically invokes this repair when its post-compaction
inventory still contains delete references. This is an adaptive **test loop**,
not a production autonomous scheduler or unknown-outcome reconciler.

## Measured evidence

The [initial repaired lifecycle run](../../testdata/measurements/fileplane-partition-rebuild-initial.json)
completed 40 cycles in 47.88 seconds. Nine capped rebuilds removed the accumulating
delete references. Current manifests remained between two and five per table,
snapshot history stayed at four, current metadata JSON stayed below 6,040 bytes,
and 98 completed private table-alias rows were retired. Current and pinned
raw/array results remained exact. The previous 12-manifest limit was not raised.

The [final 100-cycle run](../../testdata/measurements/fileplane-partition-rebuild-100-final.json)
also passed (72.48 seconds inside the runner): 24 bounded rebuilds, at most five
current manifests and four retained snapshots per table, at most 6,040 bytes of
current metadata JSON, three database connections at every sampled boundary,
and 248 retired alias table rows. Go runner peak memory was 206,532,608 bytes
under the unchanged 3-GiB limit; engine resource gates passed too. Exact current,
pinned-reader, unresolved-root and reader-release checks passed. This is a small
sequential 100-cycle test, not an hour-long mixed-arrival or concurrent-user soak.

The [fresh-cache growth repeat](../../testdata/measurements/fileplane-partition-rebuild-growth-repeat.json)
passed in 17.10 seconds, including exact whole-fixture and pinned-snapshot checks:

| Unrelated partitions | Metadata GET/HEAD, raw / arrays | Selected Parquet reads, raw / arrays | Unrelated manifest-entry reads |
| --- | --- | --- | --- |
| 1 | 23 / 21 | 2 / 1 | 0 |
| 16 | 23 / 21 | 2 / 1 | 0 |
| 128 | 23 / 21 | 2 / 1 | 0 |

The trace covers Go preparation plus both native staging statements, excluding
later adoption/exactness queries. All data reads were from the inventoried
partition. After each rebuild, each target table had one data file and zero
current delete references. Cases use fresh tables with no prior Trino reads;
fault tests run after the measured work to avoid warming only the smallest case.

Metadata **bytes are not constant**: raw traffic rose from 73,661 to 678,132 bytes,
and array traffic from 65,183 to 671,584 bytes. These fixtures retain growing
snapshot history and manifest lists. All cases passed the existing 32-request /
1-MiB observed per-table metadata gate. This does not prove flat header/list
cost at arbitrary partition counts. List/history lifecycle and larger-domain
qualification remain necessary.

The growth suite also checks:

- A failure after private partition clearing leaves authoritative data intact;
  adoption, blind replay and premature retirement are rejected.
- Wrong-owner and changed-scope adoption fail.
- Entirely deleted partitions stay empty; no old JSON or arrays reappear.
- Old operation receipts remain stable after later publication.
- A partition exceeding the input budget is rejected before candidate/engine
  work begins, with exact authoritative results unchanged.

The [first growth attempt](../../testdata/measurements/fileplane-partition-rebuild-growth.json)
is retained as failed evidence: it exposed the empty-restore no-snapshot case.
The [corrected run](../../testdata/measurements/fileplane-partition-rebuild-growth-empty-fixed.json)
passed; the subsequent repeat additionally balances cache state and exercises
over-budget rejection. Root tests/static checks, targeted root race checks and
nested file-plane race/static checks are separate from the non-race Compose jobs.

Two longer attempts ([first](../../testdata/measurements/fileplane-partition-rebuild-100-cycles.json),
[repeat](../../testdata/measurements/fileplane-partition-rebuild-100-repeat.json))
stopped at cycle 49 during ingestion, with 48 exact cycles completed and manifests
still at most five. The repeat identified PostgreSQL `SQLSTATE 53300`: the test
helper retained each operation-bound writer pool until test teardown. Repeated
workloads now close those pools immediately after commit; explicit fault tests
retain their separate ownership where needed. The lifecycle test now samples
database connections each cycle and rejects more than 16. PostgreSQL's existing
100-connection server setting was not raised. The failures remain in evidence;
they are not counted as successful 100-cycle runs.

The [connection-fixed run](../../testdata/measurements/fileplane-partition-rebuild-100-connections-fixed.json)
completed 72 cycles at three database connections and at most five manifests,
then a pinned read failed with `ABANDONED_QUERY`. Coordinator diagnostics for
`20260918_144921_02105_6g3gd` reported last access at `16:00:04.836Z` and current
time `16:16:49.785Z`, despite a query elapsed time of 25.41 ms and total test
runtime of 54.46 seconds. This records a wall-clock discontinuity, not evidence
of a 17-minute capacity stall. That failed run is preserved; neither the existing
30-second client timeout nor resource caps was changed for the fresh rerun.
The final 100-cycle result above uses that unchanged configuration and the
connection ownership fix. The [native-adoption regression](../../testdata/measurements/fileplane-maintenance-adoption-rebuild-regression.json)
also passed the existing stale-owner/base, rollback, late-private-write and
committed-child recovery checks against the shared native-step validator.

## Bounds and remaining work

- Input admission remains eight selected data/delete files totaling at most
  4 MiB per table. Inventory IO allows at most 32 metadata opens / 1 MiB of
  opened object sizes; metadata JSON is separately capped at 1 MiB. Manifest
  headers and streamed entries each have a 4,096 limit. Unsupported specs or
  delete types fail closed. These are qualification settings, not a production
  capacity recommendation or a bound on decompressed-memory amplification.
- This rewrites an entire **bounded physical partition**, not an arbitrarily
  large tenant. Large/hot partitions need qualified smaller maintenance units,
  splitting/rotation, or another bounded primitive. Do not simply increase the
  cap until whole-tenant rewriting becomes unbounded. Rewrite amplification and
  concurrent freshness must be measured at realistic partition sizes.
- Physical data/manifest/metadata objects are not deleted. Safe reclamation still
  needs cross-snapshot/alias/reader/intent reachability and terminal-writer proof.
  Closed receipts/candidates/publications also still accumulate in PostgreSQL.
- Retrying or reconciling interrupted two-step attempts safely, production
  scheduling, and sustained overlapping ingestion plus exact joins/aggregates
  remain unqualified. These small exact-data tests are not new LLM accuracy or
  50-TB/thousands-of-users evidence. `scale_qualified` remains false.

## Reproduce

Use the existing isolated distributed cluster; no model credentials are needed.

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-partition-rebuild -disposable -output testdata/measurements/rebuild-growth-new.json
FILEPLANE_LIFECYCLE_REBUILD=1 FILEPLANE_LIFECYCLE_CYCLES=100 go run ./cmd/distributed-qualify -mode fileplane-lifecycle -disposable -output testdata/measurements/rebuild-cycles-new.json
```

The repair is opt-in for qualification; leaving `FILEPLANE_LIFECYCLE_REBUILD`
unset preserves the earlier failing baseline. Runs create fresh namespaces and
reports, never overwrite old evidence, and preserve deliberately interrupted
attempts for diagnosis. Five inspected obsolete binary build-cache entries
were removed to reclaim about 780 MB; they are rebuildable. No existing volumes,
data files or reports were deleted.
