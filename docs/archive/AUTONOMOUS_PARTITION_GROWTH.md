> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Evidence-preserving compaction and automatic partition growth

Follow-up to [native profiling and maintenance](NATIVE_PROFILE_MAINTENANCE.md).
This is implemented in the Go distributed candidate, not the production HTTP
backend. It introduces no service, database product, embedding index or model.

Subsequent work: [catalog freshness scheduling](CATALOG_FRESHNESS_SCHEDULING.md)
removes blocked dependency polling and an extra terminal profiling turn, and fixes
a maintenance/admission lock-wait race exposed by the faster worker. Measurements
below remain the historical baseline for that follow-up.

## Changes

### Preserve evidence through content-preserving compaction

The ingestion controller reserves its source before packing. One bounded
maintenance step and the ordinary profile/catalog worker can progress concurrently
inside the existing process, so remote rewrite latency need not stop profiling.
Maintenance does not wait for inference. A ready, complete,
checksummed profile may then be rebound to the validated replacement snapshot.
Publication compares the original profile generation/content under the same
transaction that adopts both tables. Losing the transaction loses the evidence
transfer too; acknowledgment loss recovers the immutable operation receipt.

This is restricted to the controller-generated `SELECT *` from the pinned
original source. It is not permission to assert that arbitrary snapshots have
equivalent contents. The existing statement journal, metadata hashes, lineage,
source base, owner epoch and recovery token still fence adoption. Profiles that
are refused, incomplete or corrupt are not reused. Refused profiling does not
block a physical rewrite that can restore admission.

When the replacement is one data file with no applicable deletes and its row
count equals complete source coverage, the same evidence also seeds that new
file's cache key. Multiple output files retain the whole-slice profile, but their
individual contributions cannot be inferred from an aggregate. Splits never
divide the parent's sketches: child profiles are built from their actual data.

Compaction now preserves schema facts rather than making every ready catalog
wait for another raw scan. A subsequent logical replacement or deletion still
invalidates affected file evidence. This does not make updates constant-cost.
Transfer is opportunistic when the source profile completes in time; otherwise
the source is safely reprofiled. The initial attempt to wait for complete evidence
caused a measured write-latency regression and was removed. Per-file inference is
not allowed to block physical headroom recovery.

### Automatically subdivide growing partitions

The existing durable maintenance queue selects a 16-way hash-prefix split at
8,192 physical raw rows or more than 2 MiB of selected partition files. Otherwise
six files still selects packing. Row pressure catches highly compressible data;
physical counts can conservatively include deleted rows. These are proactive
thresholds, not larger scan allowances.

Repeated packing also triggers earlier subdivision: after four successful packs,
a raw partition with at least 1,024 physical rows becomes a split candidate. The
counter belongs to the current profile/route row, increments exactly once with
maintenance completion, and disappears when that parent is retired; new children
start at zero. This reacts to rewrite work, not a model's guess about relationships
or a correctness assumption. It is not a time-windowed hotness estimator. The row
floor prevents unbounded subdivision of a small frequently updated partition;
these policy thresholds still need tuning against broader workloads.

The split plan persists tenant, prefix, routing version, immutable source pair
and owner epoch. Source-address checks run before private writes. Every mutating
statement uses the same durable outcome journal as packing, including recovery
after process death. Candidate child inventories must pass the original eight-file
/ 4-MiB per-slice admission before publication. The source pair and all 16 new
routes become visible in one transaction. Historical pins retain old routes.
New child profiles and maintenance checks are queued automatically.

Writers receive backpressure while a reservation is active or headroom is low;
they retry against the current base after recovery. No manual split trigger is
needed. A single oversized staged write, irreducible hot record, exhausted hash
prefix or already inadmissible source still refuses. Placement across independent
physical domains and lifecycle reclamation remain separate work.

### Execute additive counts in bounded work units

The first growth test reached 12,288 records but exposed another bound: a broad
count selected more than 32 files across the newly populated routes. The failed
[initial report](../../testdata/measurements/fileplane-ingest-growth-initial.json) is
preserved. Storage growth alone does not establish query capacity.

For selected-column `left_count` only, the planner now groups disjoint pinned
routes into up to four sequential statements, each covering at most four slices
and therefore at most 32 admitted files. The original 16-route scope and **8 MiB
total input** limits remain. Manifest planning/pruning is shared, not repeated
per batch. Each record and its array elements belong to exactly one route, so
these record counts are additive. All statements use the same durable snapshot
pin and projection-coverage proof. A failed/malformed partial result or integer
overflow returns an error, never a partial count marked complete.

Join-distinct counts, result records, arbitrary aggregates and cross-domain
queries are not summed this way. They retain their existing semantics and limits.
This is bounded synchronous execution, not a durable unbounded query coordinator.

## Qualification

```sh
go run ./cmd/distributed-qualify -mode fileplane-profile-units -disposable \
  -output testdata/measurements/new-carry-units.json
go run ./cmd/distributed-qualify -mode fileplane-ingest-growth -disposable \
  -output testdata/measurements/new-ingest-growth.json
go run ./cmd/distributed-qualify -mode fileplane-profile-load -disposable \
  -output testdata/measurements/new-carry-load.json
```

Use a new output filename and the isolated `colima-json-qualification` context.
Engine resource limits remain unchanged. Qualification includes actual process
death after a remote split statement and after atomic publication, continued
ordinary ingestion, current/pinned counts, selected joins, raw-byte history,
replacement/deletion and pin cleanup. No LLM calls are involved.

## Measured growth and recovery

The [non-blocking growth report](../../testdata/measurements/fileplane-ingest-growth-concurrent.json)
passes seven correctness/recovery groups. Starting from 8,192 records in one
route, the controller publishes 16 child routes and ordinary writes continue to
12,288 records. Subsequent deletion leaves 12,287. The fixture uses generic
objects/owners, not integration-specific logic.

| Measurement | Result |
| --- | --- |
| Automatic splits / compactions | 1 / 33 |
| Compactions preserving complete profile evidence | 33 / 33 |
| Largest final child inventory | 5 files; 53,018 bytes |
| Largest final child raw physical row count | 825 |
| Last broad count plan | 77 files; 797,892 bytes; 4 sequential work units |
| Exact count before / after deletion | 6,144 / 6,143 |
| Continued ingestion of 4,096 records, including maintenance/convergence | 111,448 ms |

The old pinned count still returns 6,144 after current replacement/deletion.
A selective cross-collection join returns the exact owner JSON; historical raw
reads retain original bytes. No reader pins remain. Profiling during continued
growth scans 18,247 data-file rows and 508 delete rows, including convergence;
compaction itself does not require rediscovering its unchanged source facts.

The [first compaction-transfer report](../../testdata/measurements/fileplane-carry-units-initial.json)
also passes a forced reprofile after packing: **zero data rows and zero raw-object
bytes read**, proving that the rewritten file cache is usable, not merely that
a `ready` flag survived. Whole-source metadata and private evidence still have
to be read, validated and persisted. Profile-scan checkpoint counters do not
include evidence copied by the adoption transaction; cluster-wide WAL includes
that activity but is not an attribution of profiling cost alone.

The growth retry following batching initially failed during fixture setup due
to local VM disk exhaustion; [that report](../../testdata/measurements/fileplane-ingest-growth-batched.json)
is retained separately. Only inspected rebuildable runner caches were removed.
No database/bucket data was deleted and no engine was restarted or enlarged.
The [earlier completed growth run](../../testdata/measurements/fileplane-ingest-growth-batched-retry.json)
used runner image
`sha256:a326e8f483b1de09fae44697a5c66440b3fc213c2f65e02ad780561dd5aa4b19`.

The [wide-record/recovery run](../../testdata/measurements/fileplane-carry-units-concurrent.json)
passes nine groups with the non-blocking scheduler. Its byte-pressure fixture has
288 records and 2,827,251 source-file bytes, well below the row trigger but above
the proactive byte threshold. It automatically splits once, recovers complete
profiles, and retrieves exact original large-record bytes. Profiling reads the
parent and children (576 data rows total); split evidence is rebuilt rather than
incorrectly divided from a parent sketch.

The [initial mixed-load transfer run](../../testdata/measurements/fileplane-carry-load.json)
preserves evidence for all 20 compactions, but waiting for source inference before
packing causes a regression: only 53 writes complete in the one-second-cadence
phase, with six missed slots and 2,083-ms p95 write latency. It is retained as
negative performance evidence despite exact-query correctness passing. The
implementation now overlaps bounded profiling and maintenance and never makes
headroom recovery wait for inference.

The [non-blocking comparison](../../testdata/measurements/fileplane-carry-load-concurrent.json)
restores 60 writes with no missed slots, but still scans 274,550 data rows in the
one-second-cadence phase. Only 13/22 packs have complete evidence available to
transfer. This confirms that preserving compaction evidence alone does not solve
the cost of repeatedly replacing records in large units. Rewrite-pressure splitting
was added in response; it reduces the size of that unit instead of waiting longer
for its profile. This intermediate report is not presented as a scan-cost win.

The non-blocking growth and wide-record runs used
`sha256:1ad377bfc798a86c250236c7c92accbfdb52652f7a958a70ee32de90a4ead464`.

### Rewrite-pressure splitting under mixed load

The [pressure-split run](../../testdata/measurements/fileplane-pressure-split-load.json)
automatically subdivides the hot partition once and preserves evidence through
21 of 22 compactions across the two load phases. No fixture maintenance is used.
At one attempted replacement per second:

| Measurement | Before pressure splitting | With pressure splitting |
| --- | --- | --- |
| Completed writes / missed cadence slots | 60 / 0 | 59 / 1 |
| Native data rows read during load | 274,550 | 36,937 |
| Native object bytes read during load | 10,415,425 | 2,215,589 |
| Fresh exact queries / explicit refusals | 68 / 1 | 64 / 1 |
| Exact historical queries | 69 | 65 |
| Write p95 | 1,191 ms | 1,396 ms |
| Fresh-query p95 | 375 ms | 480 ms |
| Ready-catalog observations / samples | 0 / 265 | 2 / 203 |

The row-read reduction is about **86%**, including after normalization by completed
writes. That is a useful profiling-cost improvement, not a general latency win.
The split still consumes writer headroom and one scheduled write slot was missed.
The inferred catalog was almost always pending under churn; selected queries
remain exact using their independent current projection-coverage proof. This does
not establish timely discovery of new fields or relationship inference under load.
The complete current catalog converged after writes stopped, with 4,096 records
and exact current/historical raw revisions. No wrong admitted answers were seen.

The [repeat](../../testdata/measurements/fileplane-pressure-split-load-repeat.json)
also passes: one automatic split, 19/22 profiles carried, all 60 scheduled writes
and no missed slots. During the one-second phase it reads 41,034 data rows and
2,363,790 object bytes (41,279 rows including final drain). Thus the two runs
reduce data-row reads by roughly **85–86%** versus the non-splitting comparison.
The repeat returns 63 exact fresh answers with two explicit refusals and 65 exact
historical answers. Write p95 is 1,477 ms and fresh-query p95 is 442 ms. Its catalog
is ready in just 5/195 observations and drains in 194 ms after writes stop. The
repeat confirms the cost reduction, not sustained catalog readiness or a latency
improvement. Sample readiness and closed-loop query counts are not production SLOs.

The pressure-split runner is
`sha256:d7d072ac30e735c96235830f6c5396fb49eb1c733ddadc21c47f5a8189a43e0f`.
These are small local correctness/capacity experiments, not production throughput
promises. No model was called.

The [final native-unit run](../../testdata/measurements/fileplane-pressure-split-units-final.json)
passes all nine recovery/correctness groups on that same runner, including zero-read
compaction evidence reuse and the 288-record byte-triggered split. Root Go tests
and vet pass, as do the nested file-plane race tests and vet. The non-blocking
scheduler also passed the live [profiler](../../testdata/measurements/fileplane-growth-profiler-regression.json),
[relational](../../testdata/measurements/fileplane-growth-relational-regression.json),
[split](../../testdata/measurements/fileplane-growth-split-regression.json) and
[adoption](../../testdata/measurements/fileplane-growth-adoption-regression.json)
regressions before the final repeated-compaction policy was added.

## Remaining scale gates

Automatic splits remove the fixed active-partition growth dead end inside an
admitted physical domain. They do not remove table-wide metadata budgets, the
domain-wide writer reservation, or the need to place growth across domains.
The measured 4,096-record growth interval above is not a satisfactory production
ingest benchmark; packing many touched routes serially remains expensive.

For queries, the 16-route and 8-MiB synchronous scope remains, and broad related
counts/joins still require a durable coordinator with correct cross-partition
join/distinct/aggregate state. No general aggregate or LLM accuracy claim follows
from additive count batching. Logical updates still replace affected profiling
units, so large-file/hot-key profiling cost must be measured independently of the
now-avoidable compaction rescan. Long-duration retention/reclamation, skew,
schema-width growth and independent-domain concurrency also remain unqualified.

No production, 50-TB or unlimited-growth qualification is implied.
