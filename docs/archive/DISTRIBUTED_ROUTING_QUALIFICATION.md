> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded physical routing and split qualification

Measured 2026-09-16. The new qualification path removes the demonstrated dependence
of a fixed-key operation on all unrelated tenant data. It does **not** establish
production readiness, 50-TB capacity, general failover, or scalable broad-query
planning. Production `/v1` is unchanged. No service or dependency was added.

Follow-up: [native partition scan qualification](DISTRIBUTED_NATIVE_SCAN_QUALIFICATION.md)
now tests a revised table boundary: partitions within logical tables avoid this
fixture's UNION growth. It retains exact broad queries through 128 partitions;
shared-table publication and metadata scaling introduce separate gates. Do not
assume the table-per-leaf directory and that new snapshot model are integrated.

**Heap regression:** a later repeat exhausted the coordinator's Java heap.
After reducing finished-query retention, three fresh routing runs passed on one
uninterrupted coordinator (966 SQL checks). This is a short regression result,
not a sustainable-load qualification or proof of the original failure's root
cause. The failure report remains retained; see the mitigation evidence below.

## Implemented boundary

[The directory](../../tests/distributed/routing_directory.go) stores immutable binary
tree nodes in PostgreSQL and publishes a single `(root, epoch)` per ownership
domain. A leaf identifies a physical raw table and its complete, source-bound
array snapshot. Readers pin a root once; old nodes and snapshots remain immutable.

Record routing uses SHA-256 of byte-length-framed `(tenant, id)` strings, not
integration-specific IDs, concatenation delimiters, or the first byte alone.
Branches use successive bits of the full 256-bit hash. The hash only selects
storage: exact tenant/ID equality still determines record identity. Go and Trino
hash framing are checked against a Unicode/delimiter fixture.

A point lookup follows its tree path using indexed `(domain, node_id)` probes in
a recursive PostgreSQL query. It does not list physical tables or traverse
unrelated branches. The lookup transaction sets `enable_seqscan=off` locally;
the runner retains actual `EXPLAIN ANALYZE, BUFFERS` plans and refuses a sequential
scan. This setting is not applied globally. Tree traversal is depth-dependent,
with a 256-bit stopping boundary; underlying B-tree page cost is not constant
with arbitrary catalog size.

[The candidate builder](../../tests/distributed/routing_probe.go) uses **bounded
copy-on-write**, rather than mutating an ever-growing global table:

1. Resolve an admitted, pinned physical leaf.
2. Copy its raw records into a private candidate table, apply the restricted
   replacement/delete compiler, and derive its complete array table.
3. Check a full multiset raw-to-array oracle **inside that bounded leaf**, its
   hash-range membership, and its data/metadata budgets.
4. Build new immutable directory nodes only along changed paths. Activate all
   participating raw/array views through one PostgreSQL root/epoch transaction.

The whole-leaf copy and derivation are measured costs. This approach bounds work;
it does not make a two-record update cost two rows or establish optimal write
amplification. The small fixture budgets below are diagnostic thresholds, not
recommended production table sizes.

| Per-leaf admission budget | Fixture limit |
| --- | ---: |
| Raw parents | 2,048 |
| Array elements | 4,096 |
| Current bytes, per raw/array table | 8 MiB |
| Data plus delete files, per table | 32 |
| Current manifests, per table | 32 |
| Retained snapshots, per table | 32 |

Incomplete/source-mismatched leaves and over-budget candidates are rejected.
Current file bytes do not bound all retired storage or the uncompressed size of
arbitrary documents. General large-document/fan-out admission still needs its
production contract; a single unsplittable oversized record must not be silently
accepted, dropped, or split into semantically incorrect rows.

## Atomic updates and splitting

The qualification reserves one cooperative writer slot using the expected root
and epoch, and persists a prepared intent before the two-leaf publication/split
work. A stale root/epoch or an occupied domain cannot reserve another attempt.
Prepared candidates also retain their immutable source node identity; a stale
candidate cannot overwrite a newer leaf merely because it acquired a newer root.

The two-leaf test prepares replacements on the hot leaf and a separate cold leaf.
Missing projection and wrong-source descriptors are refused. The old root remains
active until both candidates are complete. Activation updates the job state, root,
epoch and immutable publication history in one PostgreSQL transaction. Duplicate
activation and old-route reservations are rejected.

The split test adds three records to the now-2,047-parent hot leaf. The resulting
2,050-parent candidate is refused by normal admission. The runner reacts to that
budget result by building two hash-range children, verifies each child's complete
raw/array state and budgets, and compares their unions against the complete
parent candidate with `EXCEPT ALL`. Only then does one root swap publish both
children. No partial routing map is visible. Old-root reads remain valid.

This is an **automatic budget-triggered split in the qualification workflow**, not
a deployed background supervisor. Only this successful one-level split is live-
qualified. Repeated/skewed splits, unsplittable records, crash recovery during
copy/activation, reader leases and reclamation remain to be implemented/qualified.
An uncertain attempt stays blocked; the new directory is not a backend credential
fence or proof that an old remote statement stopped. The earlier atomic-receipt
recovery result is not automatically a recovery proof for this new copy/split path.

## Growth experiment and evidence

The hot leaf and its input records stay identical as unrelated physical shards
are added. Almost all data belongs to one tenant; a colliding ID in a second
tenant supplies an isolation trap. Background records all have array members.
The split/atomic-batch checks run after the growth measurements.

- [Initial run](../../testdata/measurements/distributed-routing-initial.json): 319 SQL
  checks passed, 79 seconds. Establishes the physical growth curve and split.
- [Directory-growth run](../../testdata/measurements/distributed-routing-metadata-growth.json):
  319 SQL checks passed, 65 seconds. Adds synthetic directory-index growth and an
  explicit owner-ID relationship joining records in different physical shards.
- [Final repeat](../../testdata/measurements/distributed-routing-final-repeat.json):
  failed after 181 seconds and 166 recorded SQL checks. The coordinator exited
  during a private raw copy; the last recorded statement outcome is unknown.
- After history tuning, three fresh runs passed **322 checks each**, including
  additional old-answer checks during partial publication and a deleted-key
  check after splitting: [run 1](../../testdata/measurements/distributed-routing-history-bounded-1.json)
  (81 seconds), [run 2](../../testdata/measurements/distributed-routing-history-bounded-2.json)
  (56 seconds), [run 3](../../testdata/measurements/distributed-routing-history-bounded-3.json)
  (53 seconds). No coordinator restart occurred between these runs.

| Physical shards | Raw parents | Extra directory entries | Point raw rows | Point array rows | Directory nodes visited |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2,048 | 0 | 2,048 | 2,050 | 2 |
| 4 | 8,192 | 10,000 | 2,048 | 2,050 | 2 |
| 16 | 32,768 | 100,000 | 2,048 | 2,050 | 2 |

The 100,000 additional entries are unrelated PostgreSQL directory rows, **not**
100,000 physical Iceberg tables or active shards. The measured hot path stays
shallow by construction; deeper cold paths and the post-split route are exercised
for correctness, not claimed to have the same visit count.

Across these stages, candidate preparation processed 2,048 rows for the raw copy,
2,048 for its MERGE, and 2,047 for array derivation. The runner asserts unchanged
processed-row counts for each operation as unrelated shards increase. Read
latency and byte counts can still vary; no claim of constant latency is made.

In the directory-growth run, the indexed PostgreSQL traversal took
0.066/0.061/0.064 ms of server execution time, with 4/6/8 shared-buffer hits.
Those timings exclude client round trips and are not production latency SLOs.
The buffer count demonstrates why constant node visits do not mean literally
constant metadata I/O at arbitrary catalog size.

The split produced children with **1,048 and 1,002 parents**. Their array counts
were 1,049 and 1,002; duplicates and tenant identity were preserved. Cross-shard
tests correctly returned three matching array members, 32,769 tenant-A parents
and one tenant-B parent after the updates/split, and one owner-ID relationship
whose endpoints occupy different shards. These are actual Trino joins/aggregates,
not joins computed in Go.

## Repeated-run heap failure and mitigation status

After successive qualifications on the same coordinator, the final repeat failed
with an EOF while polling `route_raw_copy`, query
`20260916_154538_00826_x4rh5`. Inspection found coordinator exit code 3,
`OOMKilled=false`, and the JVM log message
`Terminating due to java.lang.OutOfMemoryError: Java heap space`.
This was a JVM heap failure, not evidence that the container memory limit killed
the process. The configured heap was 768 MiB inside the same 1,536-MiB container
limit used by the successful runs. No failed write was replayed and no fixture,
prepared intent, or measurement report was deleted.

The coordinator configuration now uses `query.max-history=50` and
`query.min-expire-age=30s`. This reduces finished-query retention; it does not
bound active-query memory or prove history caused the exhaustion. Trino 483
[query expiration](https://raw.githubusercontent.com/trinodb/trino/483/core/trino-main/src/main/java/io/trino/execution/QueryTracker.java)
requires both exceeding the history target and reaching the minimum age, so 50
is not an absolute count cap. No heap profile was captured; attribution remains
open. Durable correctness must rely on published views/receipts, not retention
of a coordinator's diagnostic query history. Shorter retention also narrows the
older history-dependent recovery path's window; absent evidence must still block.

**Deployed and short-repeat tested:** initial rebuild attempts were blocked by
temporary automatic-approval service capacity errors. A subsequent approved
rebuild replaced only the coordinator, retaining PostgreSQL/object storage and
the workers. CPU, JVM heap and container memory limits were unchanged.

The [heap follow-up evidence](../../testdata/measurements/distributed-routing-heap-followup.json)
records three consecutive successful routing runs, query sequence 00000–00965 on
the same coordinator, zero intervening restarts, and selected runtime samples.
This exceeds the earlier failing coordinator's query sequence 00826. Retained
query counts were 171 and 90 in selected active-run samples, settling to 50 with
no active queries after the third run. All final-source negative checks passed.

Heap pressure is still significant: selected samples were approximately 471,
497 and 695 MiB used out of a 768-MiB heap; final container usage was 1.357 GiB
out of 1.5 GiB. These are instantaneous usage readings, not post-GC live-set
measurements or exact peaks. The mitigation prevented recurrence during these
three runs, but a long soak and concurrent workload remain required. No extra
memory was used to obtain the passes. Do not resume the failed fixture by
resubmitting its uncertain statement.

The separate [receipt-recovery regression](../../testdata/measurements/distributed-receipts-bounded-history.json)
also passed with the new settings: 129 SQL checks in 98 seconds. It exercises
known-query recovery, exact lost-ID discovery while history exists, and raw/array
receipt recovery after engine restarts erase history. No mutation replay was
needed; incomplete/wrong-source/stale views stayed refused. Those restarts happened
**after**, not between, the three routing runs. This does not extend receipt
coverage to general routing-copy/split crash recovery.

Go verification for the final code passed `go test ./...`, `go vet ./...`, and
targeted race tests for the Trino client, distributed fixtures and runner. A later
redundant full rerun after documentation/configuration updates was blocked by an
automatic-approval service capacity error; there were no Go changes in between.

## Important remaining architecture gates

1. **Coordinator steady state:** extend the three-run heap regression above to
   long-running/concurrent operation before claiming sustainable capacity.
2. **Broad-query planning:** the fixture expands a pinned root into a small UNION
   of physical tables to prove semantics. This SQL expansion is **not** a scalable
   production scan interface. SQL length, stage count and coordinator planning
   would impose another limit at large shard counts. Before a production port,
   qualify bounded-size logical SQL with paged/native scan planning over the
   physical fragments, or revise this table boundary. Do not replace the old
   data-scan limit with an unbounded UNION/catalog-listing limit.
   The native-partition follow-up linked above now demonstrates a bounded SQL/
   stage description through 128 partitions; larger metadata and shared-table
   publication tests remain necessary for that revised boundary.
3. **Finite storage/catalog lifecycle:** this fixture retains every candidate,
   table and root as evidence. Copy-on-write without reader-protected reclamation
   would accumulate history forever. Add durable recovery, safe retirement and
   measured maintenance/copy amplification before production use. A table per
   2,048 records is not the proposed production sizing policy.
4. **Concurrency/freshness:** only a serial cooperative ownership domain is
   qualified here. Multiple domains, parallel writers, split recovery and the
   actual journaled end-to-end freshness gate still need tests. The test does not
   change the accepted atomic-batch contract into independent shard commits.
5. **Generality:** the array definition is still fixture-owned. Inferred type
   unions, nested/independent arrays, relationship definitions and the LLM compiler
   remain separate feature-port gates. No LLM accuracy claim follows from this
   physical access test.

This is a demonstrated fix for the measured **selective data-growth dependence**
in the new qualified path, not completion of the entire architecture. Broad
queries that genuinely touch all data remain proportional to that data unless
an exact maintained summary applies.

## Run

Use the existing [isolated Compose stack](../../tests/distributed/README.md), with its
bounded coordinator executor. No engine restart or deletion is performed by
this mode. It creates new private fixtures and retains reports with exclusive
file creation.

```sh
go run ./cmd/distributed-qualify -disposable -mode routing \
  -output testdata/measurements/distributed-routing-local.json
```

The command checks the exact isolated container identities/resource caps before
SQL, uses a twelve-minute overall deadline, and preserves partial reports on
failure. Do not run competing qualifications on the same tiny stack.
