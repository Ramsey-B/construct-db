> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Locator-backed selective publication

Status (2026-09-15): implemented and qualified in the selective architecture
harness. This connects record location to raw/typed replacement and array-index
maintenance. It is **not** a production `/v1` port, a multi-owner publisher, or a
50-TB capacity qualification. No service, dependency, embedding or model was added.

The next [common-value/compaction qualification](SKEW_COMPACTION_QUALIFICATION.md)
now tests frequent values, integer placement identity, bounded automatic merge
work and fixed-arrival query/write load. It preserves overload and connection
failures rather than treating the earlier rare-value result as a capacity pass.

## Bucket-routing follow-up

### Within-bucket range-layout experiment

**Decision: do not adopt location-range partitions as the default.** The comparison
found the expected selective-query penalty. Instead, the qualification publisher
now retains the search-friendly layout and carries the **exact old indexed values**
alongside the old bucket proof. DELETE can use the anchor column's file statistics
as well as bucket and placement predicates. The values come from old data in the
same transaction, never from the replacement or the model.

This value predicate is optional physical pruning, not a correctness shortcut.
NULL anchors receive an explicit `IS NULL` branch. If distinct non-null values
exceed 1,024 or their combined payload exceeds 256 KiB, the proof discards the value
list and uses its complete bucket route. It never deletes with a truncated value
list. Tests cover both budget fallbacks. Common values spread across many files,
overlapping unsorted files, very large arrays, and genuinely scattered mutations
still cost more; no constant bound for arbitrary data is claimed.

An **opt-in qualification candidate**, `elementIndex.PlacementSpan`, partitions
elements by `(tenant, bucket, placement_range)`, with range `(parent_location-1)
divided by the configured span using integer arithmetic. Zero retains the prior
layout. The span is fingerprinted with the definition; it cannot be changed while
claiming the existing coverage is current. The model-facing query compiler and
array/relationship semantics are unchanged.

Deletion combines old-value buckets, ranges derived from the verified old
placement keys, and the exact placement predicates. It still uses DuckLake's
snapshot/delete semantics, not direct Parquet reads. Empty-array and stale-proof
rules remain in force. Range and bucket lists can form a cross-product for a
scattered batch; exact placement predicates remain necessary. This is a bound on
which ranges are eligible, **not a constant file/byte bound**: a large array or
repeated small writes can create many files in the same range. The qualification
publisher assigns fresh locations to replacement versions.

The new `scale-index-ranges` watchdog mode compares the layouts at 125,000,
500,000 and 1,000,000 parents. It deliberately uses a 128-KB target and 2,048-row
groups for the index to expose multi-file buckets locally; those are not proposed
production defaults. **The pinned writer did not enforce that target in this
partitioned rebuild:** the initial million-parent baseline still had only 16
files, its largest 542,566 bytes. A test assertion refused to call that a within-
bucket growth qualification. The revised control fixture explicitly writes
62,500-element, anchor-sorted stripes in separate commits, with coverage false
until construction finishes. It is a physical stress fixture, not an online
production rebuild protocol or an equal-output-file-size comparison. The candidate
span is 62,500 placements. Each stage measures
active files/bytes/largest file, rebuild time, ABBA query and DELETE profiles,
exact counts against the independent Go oracle, and deletion-set cardinality.
Queries cover correlated array conditions, independent array conditions, and
compound relationships. A separate reader engine avoids the writer's DuckDB
cache but does not flush object-store or OS caches. Reported profile bytes are
engine counters, not measured S3 network traffic.

DELETE comparisons use bucket-only, value-aware, and range-plus-value routes in
ABCCBA order. Query comparisons remain ABBA. The value-aware route does not change
query SQL or introduce extra files/partitions.

The mode also runs the existing 2,048-change mixed publication/recovery test with
range partitioning enabled. No fixed-rate, paid-model, production API, automatic
compaction, or 50-TB acceptance is implied. The candidate stays opt-in until its
query fan-out and maintenance tradeoffs are acceptable; current results reject it
as the default.

Two earlier reports, `scale-index-ranges-initial.json` and
`scale-index-ranges-bounded.json`, failed rebuilding the first bucket-only stage
under the 256-MB engine cap. Smaller source batches/row groups did not resolve the
76.5-MiB allocation failure. The candidate now sets `s3_uploader_max_filesize=50GB`,
`s3_uploader_thread_limit=2`, and `partitioned_write_max_open_files=8` for this mode
only, and sorts range partitions together. The
[uploader settings](https://duckdb.org/docs/current/core_extensions/httpfs/s3api)
control multipart-buffer sizing and concurrency; the default 800-GB maximum
implies roughly 80-MB parts, excessive for these tiny files. The subsequent
`scale-index-ranges-writer-bounded.json` reached all growth stages without raising
memory limits, but failed the multi-file-fixture assertion described above.
That report already showed a selective query growing from 1 file in the bucket-
only layout to 16 in the range layout at one million parents, with active index
storage growing from 8,207,345 to 11,962,205 bytes. Its query answers were exact,
but its file layout does not qualify deletion scalability. These reports remain
as evidence, not passing capacity results.

DuckLake documents target size and row-group controls in its
[metadata options](https://ducklake.select/docs/stable/specification/tables/ducklake_metadata)
and bounded merge controls in
[merge-adjacent-files](https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files).
The executable test, not current documentation alone, determines behavior for our
pinned engine/extension bundle. Partition-local compaction, byte-aware range sizing,
query metadata fan-out, and background maintenance throughput remain gates.

#### Multi-file result

`testdata/measurements/scale-index-values-multifile.json` passed in 96.4 seconds,
image `sha256:940e6b33ae7c8df2bcecb4773f2f85f9680d6774326f7ae9d80de51fdf6661e7`.
This run exercised actual multi-file buckets, not only an aspirational file target:

| Parent records | Bucket-only DELETE | Same layout + old values | Range layout + old values |
| --- | ---: | ---: | ---: |
| 125,000 | 2 files | 1 file | 1 file |
| 500,000 | 7 files | 1 file | 1 file |
| 1,000,000 | 14 files | 1 file | 1 file |

The target is two parents with three array elements and the same anchor. Every
DELETE was rolled back; both repeated passes produced these file counts. All 48
query comparisons matched the Go oracle, and all 18 DELETE comparisons removed
the expected three elements without changing the total count of other elements.
The two over-budget value-list cases used complete bucket fallback and removed
all target elements. Empty arrays, NULL anchors, malformed proof, and stale
coverage passed in the integrated regression.

At one million parents the anchor-striped layout had 224 files / 8,369,364 bytes;
the range layout had 258 files / 11,960,102 bytes (about 43% more). A selective
parent count read 1 versus 16 files. The range layout's full mixed run remained
exact across 2,048 changes and 408 concurrent-phase reads, with complete changed-
record payloads and all 4,352 expected elements checked; peak probe memory was
1,038,897,152 bytes. The broad original mutation still touched 260 range-index
files. These observations support retaining value clustering, not enabling more
partitions by default. The layout fixture is `index_ranges_1789495413707486965`.
The range-layout lake/locator pair `located_mixed_1789495432233877101` /
`locator_mixed_1789495458306320938` was subsequently retired for disk headroom;
see the [skew follow-up](SKEW_COMPACTION_QUALIFICATION.md). Its report remains.

Delete timings are deliberately not sold as a blanket latency improvement. At
the largest stage, the first control/value passes took 76.1/23.1 ms, but the warm
reverse passes took 18.2/20.7 ms. The earlier control warms data used by the value
pass; profile bytes (240,364 versus 778 on the first passes, then zero) are not
independent cold-I/O comparisons. The reliable result is less eligible file work
with unchanged search SQL and no added index storage. Route-construction cost,
common-value frequency, caching and metadata overhead still determine latency.

The separately run **default bucket layout**, with the new old-value predicate
but without range partitions or the experimental uploader settings, also passed:
`testdata/measurements/scale-index-values-mixed.json`, 77.9 seconds, same image.
It applied 2,048 changes over 512 IDs and completed 899 exact concurrent-phase
reads. Complete raw/typed payloads for 384 live changed records and the full set
of 4,352 indexed elements matched; commit-boundary and lost-ack recovery, invalid
proof refusal and stale-index fallback passed. Peak probe memory was 961,847,296
bytes. The original broad batch still read 49 source files to derive its route and
16 index files to delete: it really spans those buckets. This is not a broad-
workload speedup or a fixed-rate capacity result. Retained lake/locator bindings:
`located_mixed_1789495531248242944` / `locator_mixed_1789495561749070638`.

`go test ./...`, targeted `go vet`, and targeted race-enabled predicate/compiler/
definition tests passed. No model request or paid API call was made for this
physical-access-path change. The remaining production gate is to preserve value
clustering under bounded compaction/churn and measure hot/common values and
metadata growth under a fixed offered load, alongside the independent model
accuracy suite. Neither this test-only stripe builder nor the opt-in range layout
is a production online-rebuild implementation.

Reproduce after building the pinned probe and starting its local dependencies:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-index-ranges -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/scale-index-ranges-new.json
```

For disk headroom, obsolete fixtures `locator_1789484312897123586`,
`locator_1789484474192766637`, `selective_1789081170920723328`, and
`selective_1789081541193551613` were removed along with their exact object prefixes
and companion schemas `locator_index_1789484329590903448` and
`locator_index_1789484491129011674`. About 6 GiB of object data and 510 MiB of
locator relations were regenerable test copies, not production data. Their reports,
the latest bucket-routing fixture and the latest bounded-locator fixture remain.
Removed copies can be regenerated, not undeleted.

### Bucket-routing mechanism

The deletion path now derives the distinct anchor buckets from the **old typed
parents before replacement**, in the same publication transaction. Deletion uses
tenant, those buckets and the exact old placement keys together. This avoids
unrelated partitions without inferring old index contents from the new document.
No persistent reverse-index service or additional stored metadata is introduced.

The route is bound to its SQL transaction, tenant, source revision, index-definition
fingerprint and exact parent-ID/placement set. Missing, stale or mismatched routing
cannot be treated as an empty set: a currently covered index refuses that
publication. An already-stale index remains stale and its queries use the existing
typed fallback. Proven empty/null arrays skip the index DELETE entirely. Null
anchor values route to the existing `_` bucket.

This reduces unnecessary bucket reads, not the number of buckets a genuinely
scattered request touches. It also does not yet bound the number of files *inside*
one bucket at 50 TB. Computing the route reads the selected old parents' arrays;
route-computation cost must be included in publication measurements, not hidden
behind faster DELETE-only timings. The baseline results below precede this fix.

### Qualified result

`testdata/measurements/scale-index-delete-routing-qualified.json` passed in 78.1
seconds, image
`sha256:6360b8557854907286c83e5eccf6b7d62826b33819b45dfda375d9ae9e3f02a9`.
Each deletion comparison uses ABBA order, with every deletion rolled back:

| Old parent contents | Without bucket route | With bucket route | Removed elements |
| --- | ---: | ---: | ---: |
| Two parents in one anchor bucket | 16 files | 1 file | 3 |
| Empty/null arrays | 16 files | 0; DELETE skipped | 0 |
| Null child anchor | 1 file | 1 file | 1 |
| Original scattered 64-parent batch | 16 files | 16 files | 55 |

The last row corrects the earlier diagnosis: that particular batch actually spans
all 16 non-null buckets. Its 16 reads were not evidence that 15 could be eliminated.
The fix removes **unrelated** bucket reads and unnecessary deletes, not required
fan-out. One file per bucket is this fixture's layout, not a bound for bigger data.
For skipped DELETEs, zero is a control-flow result, not a profiler byte counter.

The single-bucket DELETE took 15.1/17.0 ms in the routed passes versus 17.5/22.7 ms
without routing. These short, warm observations exclude route construction and
do not establish overall publication speedup. In the separately profiled scattered
publication, discovering old buckets read 49 relevant source files and took about
92.8 ms. All profile byte counters in that cached pass were zero; that is not
proof of zero object-store work in a cold run.

The full follow-up retained all 2,048 changes over 512 scattered IDs and completed
906 exact reads during the concurrent phase. The 384 live changed raw/typed
records and 4,352 indexed elements matched their complete expected sets. Pending
publication and lost-ack recovery still passed. Six malformed route cases
(incomplete, wrong epoch, definition, tenant, transaction and parent set) were
refused without advancing the source revision. An intentionally stale index
retained typed fallback rather than being marked current.

Peak probe memory was 974,684,160 bytes under the unchanged limits. Timed writes
ranged from 231.6 to 1,220.7 ms, median 263.0 ms and mean 399.4 ms. Additional
comparison queries also warm the fixture before load. Neither the 906-vs-788 read
count nor these publication timings establish a throughput improvement over the
earlier run; this remains a closed-loop correctness/work-reduction qualification.

All repository tests, targeted race-enabled tests and static checks passed. The
native regression is `scale_index_delete_routing_test.go`, invoked by the existing
`scale-locator-mixed` qualification mode before the full mixed test.

Two unsuccessful reports remain: `scale-index-delete-routing.json` stopped on a
full local disk during backfill; `scale-index-delete-routing-retry.json` caught an
incorrect expected label in the new test (the fixture wraps labels modulo 10,000).
The expectation was corrected from `item-5001` to `item-1`; routing code was not
changed to satisfy that assertion. The final run passed all comparisons.

To fit regeneration, the prior integrated lake/locator pair
`located_mixed_1789486384807892894` / `locator_mixed_1789486415185885329`, and failed
pairs `located_mixed_1789487514557627898` / `locator_mixed_1789487545415647091` and
`located_mixed_1789487620712635580` / `locator_mixed_1789487651289993358`, were removed
with their exact object prefixes. Those copies can be regenerated, not undeleted.
Their reports were retained. Rebuildable Docker cache was also reclaimed (5.18 GB).
The final qualified fixture is retained.

## What changed

The optional placement-enabled element index stores `parent_location` alongside
parent ID and element ordinal. This physical choice is included in its definition
fingerprint; existing non-placement definitions still use their existing path.
The logical query language, same-element filters, independent array predicates,
parent counts and compound relationships are unchanged.

The integrated qualification publisher now:

1. Reconciles any durable pending locator update before accepting another write.
2. Pins the source revision, resolves the requested opaque IDs, and verifies the
   returned IDs/keys against both raw and typed source tables. Missing or mismatched
   located rows are errors, not permission to insert another copy.
3. Allocates fresh placement keys from a lake high-water row. Its advancement is
   part of the data transaction, so a rolled-back write does not consume committed
   placement state. The range is bounded and checked for integer overflow.
4. Deletes old raw/typed versions through their placement predicates, inserts full
   replacements, removes old index rows by `parent_location`, and extracts the new
   array elements through the new placement keys. Deleted records have no new key.
5. Commits data, index changes, source/index coverage revision, placement allocation,
   and a pending locator delta together in DuckLake.
6. Advances PostgreSQL's locator generation and then clears the pending delta.

Between steps 5 and 6, the element index is already consistent with its source
snapshot. Point resolution for that new revision refuses until its locator marker
exists. A later publication attempt automatically reconciles the durable delta.
If PostgreSQL committed but acknowledgment was lost, reconciliation checks the
exact generation's mappings before clearing the journal; it does not repeat the
record replacements or allocate another placement range.

The pending journal is bounded to one publication in this fixture; batches are
limited to 1,024 IDs and 8 MiB of JSON. There is one serialized writer and one
populated tenant. Reconciliation is automatic on the next publication attempt,
**not a separately scheduled recovery service when no writes arrive**. The test
reconstructs its publisher object and injects failures at commit boundaries; it
does not kill an OS process or reboot PostgreSQL/MinIO.

Source and locator publication are still two commits, not a distributed transaction.
Production integration must connect this protocol to the existing fenced ownership,
publication supervisor, deadlines, error classification and maintenance gate. This
qualification does not replace those controls with an unfenced production writer.

## Evidence

Initial run: `testdata/measurements/scale-locator-mixed-initial.json`, passed.
It applied 1,024 changes to a 64-ID scattered set and completed 78 exact reads in
the concurrent phase. This preliminary run checked aggregate queries, not the
later full-record/element-set assertions.

Expanded run: `testdata/measurements/scale-locator-mixed-scattered.json`, passed
in 74.2 seconds, image
`sha256:c3b26a36c5b424ff06ce6c775262be99631f9e61586d7afea7f2a65a72067a52`.

- One million roughly 1-KiB source records, raw and typed copies, and 100,000
  compound-relationship targets.
- Thirty-two batches of 64 changes: 2,048 total changes across eight scattered
  sets, 512 distinct IDs, revisited through replacement, empty arrays, deletion
  and recreation. Matching replacements contain 32 duplicate array elements.
- 788 exact indexed reads in the concurrent phase. Each reader selects its oracle
  using the source revision from the **same** transaction as the query. The four
  query variants cover same-element filtering, independent existential groups,
  parent counts and compound target counts. Final typed queries also match.
- Full post-write identity and payload checks for all 384 remaining live changed
  records in raw and typed storage; no stale or duplicate changed source versions.
- Exact comparison of all 4,352 expected changed-parent array elements, including
  ordinals, bucket, root/child values and placement key; no stale or duplicate
  index entries hidden by a correct aggregate count.
- Both injected publication-gap and lost-acknowledgment cases recover through the
  normal next write; the pending journal is empty at completion.

The log field `overlapping_exact_reads` counts reads in the concurrent phase. It
does not mean every one overlapped an active write transaction. The 28 timed writes
target one batch/second with a closed-loop writer; there is no fixed-rate read
arrival generator or rejection gate in this experiment. `phase_ms` (29,450 ms)
also includes final verification, not just the offer window. Do not turn those
counts into a sustained QPS claim.

Timed publication latency was 233.8–1,204.2 ms, median 259.0 ms, mean 377.0 ms.
The first four timed visits to previously unchanged scattered sets took roughly
0.95–1.20 seconds each. Later revisits mostly took 0.23–0.33 seconds. Warm revisits
are not a substitute for cold, dispersed updates beyond cache; there is no
same-workload legacy-vs-locator speedup comparison in this run.

Peak probe cgroup memory: 967,192,576 bytes. Limits remained four CPUs, 2 GiB for
the probe, and two threads/256-MB managed memory per engine. Managed memory is not
RSS; PostgreSQL and MinIO are outside the probe's memory limit.

## Actual work and remaining scale constraint

The first publication was profiled separately from timed mixed load:

| Stage | Files reported read |
| --- | ---: |
| Verify old raw parents | 49 |
| Verify old typed parents | 49 |
| Delete old array-index entries | 16 |
| Insert new array-index entries | 1 |

Those 64 parents are intentionally spread across 49 source files. Reading the
relevant 49 files is not an unexpected full-source scan, but still has a real
per-request cost. This is different from the prior 64-nearby-ID experiment that
reduced source reads from 32 files to one. Profile byte counters can be zero when
the engine reuses cached data; they are not independent object-store I/O telemetry.

In this baseline, old index-entry deletion read all 16 initial index files. Placement-column
statistics alone do not prove bounded index maintenance when files are organized
by anchor values. **This is the next access-path constraint**, along with metadata
and per-request file fan-out. Do not claim all publication work is now independent
of total indexed data.

A read-only catalog check after completion found 58 active raw files, 58 typed
files and 32 element-index files (8,033,891 index bytes). Active files are not total
historical storage: old snapshots, delete files and locator versions still require
lease-aware retention/GC. No compaction ran in this mixed experiment.

Bucket routing is implemented in the follow-up above. Next work should bound
within-bucket file work, measure
fresh scattered IDs rather than only revisits, and run sustained fixed-arrival
mixed load with compaction/recovery. Production multi-tenant ownership and general
LLM accuracy remain separate gates. No live model calls were made here.

## Code, tests and reproduction

Implementation: `tests/architecture/scale_located_publication_test.go`, the optional
placement projection in `scale_index_test.go`, and `scale_locator_mixed_test.go`.
The persistent locator remains `internal/authority/locator.go`; this follow-up
does not migrate its schema or change the existing production publisher.

`go test ./...`, `go vet` and targeted race-enabled tests passed. Native tests are
opt-in and separately evidenced by the reports above. With local dependencies
already running:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-locator-mixed -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-locator-mixed-new.json
```

Allow several GB of free VM disk for the raw/typed fixture, locator and WAL. The
watchdog retains test data; repeated successful tests therefore consume space.
To make room for this run, these exact regenerable historical fixtures were
retired after their sizes/identities were checked:

- `locator_1789483894152233360`, `locator_1789484031604672159`, and
  `locator_1789484720919594485`: their lake schemas and corresponding bucket prefixes.
- Initial integrated fixture `located_mixed_1789486146726597372` and its locator
  schema `locator_mixed_1789486177815791985`, replaced by the expanded fixture.

Their reports remain. These data copies are deleted, not in a recycle bin; they
can be regenerated by the fixture code. The previous successful bounded-locator
fixture and this expanded integrated fixture are retained. No user ingestion data,
credentials, or unrelated containers/volumes were removed.
