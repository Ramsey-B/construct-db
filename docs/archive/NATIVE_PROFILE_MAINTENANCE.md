> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native profiling, current-query proofs, and autonomous ingestion maintenance

Implementation follow-up to [the measured profiling bottleneck](PROFILE_LOAD_MEASUREMENTS.md).
This changes the Go distributed candidate in `tests/fileplane`, not the existing
production HTTP backend. No new service, dependency, model, or embedding index is
introduced. Massive-scale and general natural-language accuracy are not qualified.

**Successor:** [evidence-preserving compaction and automatic partition growth](AUTONOMOUS_PARTITION_GROWTH.md)
now implement the two next steps identified by these measurements. This document
retains the pre-transfer/pre-split results for comparison; consult the successor
for the current implementation, qualification and remaining boundaries.

## Implemented contracts

### Single-pass immutable file work

New automatic profile attempts use Iceberg's pinned file planning and native Go
reader rather than one ordered SQL query per 64 records. A worker processes one
bounded data file and its applicable equality deletes, persists its evidence,
then yields to catalog/maintenance work. Completion requires every data file in
the admitted inventory, not a sampled prefix. A process crash replays at most an
unfinished file; committed units survive restart. Existing SQL checkpoints and
unknown submitted-query outcomes retain their prior recovery contracts.

Units are identified by namespace, tenant, slice, routing prefix, data-file
identity and the applicable delete-file identities/keys. Sequence applicability
comes from the pinned Iceberg plan. Required-string equality-key bounds may
exclude a delete only when conservative intervals are disjoint. Unknown,
malformed or contradictory bounds retain it. This is not business-field pruning
of delete files and not a heuristic overlap decision.

Compressed input is read once per unit into bounded immutable buffers; reader
seeks/reopens do not refetch it from object storage. Arrow batching is explicitly
one record to avoid materializing its default huge batch of JSON strings before
enforcing the record-size check. Profiling still merges at most 64 records /
128 KiB per in-memory page; pages are not separate engine queries or checkpoints.

Existing eight-file / 4-MiB physical-slice admission remains. Additional native
admission is 65,536 physical rows per data file, 4,096 applicable equality-delete
rows per unit, and 16 MiB total Parquet column uncompressed sizes per unit before
column decoding. These are bounded work-unit limits, not claims that larger files
or all compressed-data expansion patterns are qualified. Row-group subdivision
and broader pathological-memory tests remain necessary before enlarging units.

### Replace affected evidence, not whole catalogs

The private per-slice cache holds at most the admitted current file units. A unit
is reused only with the same data/delete identity; checksummed evidence is bound
to that identity. Obsolete unit entries are removed through indexed per-slice
replacement, and removing the slice cascades its cache. No infinite per-record
profile history is introduced.

The complete source is reconstructed from a bounded disjoint union of current
units. Replacement/deletion rebuild affected units, so old fields, ranges and
sketch contributions disappear naturally. Unchanged units remain reusable even
when a whole-slice generation is superseded. There is no subtraction from
cardinality sketches or extrema. Compaction changes file identities and rebuilds
their evidence; coverage-preserving compaction reuse is not yet implemented.

This relies on the existing immutable-object contract. Checksums detect evidence
corruption; they do not protect against an authorized administrator overwriting
source objects or forging metadata.

### Current execution proof versus inferred schema

The inferred catalog continues to require complete profiling and remains useful
for navigation. When it is pending/refused, the current selected-string query
path can instead use exact publication-maintained projection coverage and
immutable projection definitions. The context is explicitly labeled a
`current-projection-contract`, with no observed counts/cardinality/range claims.
Zero type counters describe contract types, not inferred observations.

Preparing a query checks authority/coverage generation, tenant/collection,
definition fingerprints, complete projection outcomes, relation binding and
current routing under the same publication lock as its snapshot pin. A newer
write between planning and preparation rejects the old view. Required projection
type drift or incomplete coverage refuses the fallback. Unknown/unprojected
fields are not invented. Only server-declared relationships are executable.

This fallback bypasses stale catalog membership/ranges entirely and conservatively
admits all current routes within the existing 16-route synchronous bound. File
pruning still uses the pinned current file metadata. It therefore does not yet
preserve the rich catalog directory's pruning efficiency across large scopes.
Current proofs cover the existing selected-string/single-array query subset,
not arbitrary SQL, new aggregate kinds or automatically discovered join keys.

### Autonomous active-ingestion maintenance

`EnableIngestionMaintenance` enrolls a domain policy once. Collection publication
then queues affected slices transactionally. The existing profiler service drains
this queue automatically; Compose defaults `FILEPLANE_INGEST_MAINTENANCE=1` for
its profiler service. There is no per-write/manual compaction trigger.

At six files or over 2 MiB, the controller reserves the idle domain, pins its
source pair, and uses the existing guarded private-alias rewrite. It persists
the exact plan, owner epoch, query statements/IDs and recovery token. Unknown
remote outcomes retain the reservation and pin instead of authorizing a retry.
Successful recovered statements still undergo lineage/hash validation. Adoption
accepts the matching durable reservation only with a token check in the atomic
publication transaction. Recovery after adoption closes the same lifecycle
operation and releases its pin exactly once.

Ordinary `WriteCollection` calls receive explicit backpressure before headroom
is exhausted; clients retry against a fresh publication base. Exact candidate
file/byte admission also runs before publication, since compressed output size
cannot safely be predicted from input JSON. A candidate outside that limit needs
reconciliation; it is not silently published or endlessly retried by the worker.
Already over-budget historical slices and packed slices needing subdivision are
not repaired by relaxing their scan limits. Reservation is domain-wide and still
serializes its writers during compaction.

### Work-conserving scheduling

The worker attempts bounded maintenance, one profile unit/page, and bounded
catalog merges per turn. It immediately continues when work completed, polling
only while idle or after errors. Five seconds is now an idle poll interval, not
an added delay on each page. Separate physical-domain assignment and larger-scale
fairness/concurrency qualification remain necessary.

## Qualification

`fileplane-profile-units` exercises real process death after an evidence commit,
file reuse across replacement, late-field discovery/removal, exact projected
queries while inference is pending, projection type-drift refusal, and maintenance
recovery after a terminal statement and after adoption. Maintenance fault hooks
simulate loss of local control flow; the native profile checkpoint case kills
an actual child process.

`fileplane-profile-load` repeats the previous 256/1,024/4,096 ladder and two
one-minute write/query phases, now without fixture rebuild calls. It reports
native data/delete rows and object bytes separately from Trino engine counters;
zero profiling SQL does not mean zero storage work. Catalog readiness samples
now read actual profile/catalog status independently of fresh-query admission.
Fixed-cadence write counts, missed slots, exact answer oracles, backpressure-inclusive
write latency and post-load convergence remain part of the report.

```sh
go run ./cmd/distributed-qualify -mode fileplane-profile-units -disposable \
  -output testdata/measurements/new-native-units.json
go run ./cmd/distributed-qualify -mode fileplane-profile-load -disposable \
  -output testdata/measurements/new-native-load.json
```

Use new report filenames and the isolated `colima-json-qualification` context.
The ordinary Compose Dockerfile remains supported. For this local VM's limited
disk, Linux/arm64 binaries were cross-compiled with `CGO_ENABLED=0` on host disk
and copied into the same pinned Go base image; no engine resources or data-volume
contents were changed. Only inspected rebuildable image/build caches were removed.

## Measured results — September 23, 2026

The [native-unit correctness report](../../testdata/measurements/fileplane-native-units-fenced.json)
passes all seven groups, including interrupted profile recovery, unchanged-file
reuse, deletion, current-query admission, type-drift refusal and interrupted
maintenance recovery. Replacing one record in a 4,096-record fixture scans 2,049
data-file rows instead of all 4,096; untouched file evidence survives. This is
file-level reuse, not constant-cost per-record profiling.

The [mixed-load report](../../testdata/measurements/fileplane-native-load-initial.json)
passes exact-answer and accounting checks with the same engine resource limits.
The 4,096-record fixture is still only 435,051 raw JSON bytes.

| Unchanged-source measurement | Previous SQL profiler | Native profiler |
| --- | --- | --- |
| Data rows processed, 4,096-record fixture | 264,192 | 4,096 |
| Data-row scan amplification | 64.5× | 1× |
| Catalog ready | 7,625 ms | 440 ms |
| Checkpoint payload written | 773,947 bytes | 19,989 bytes |

Native data-row amplification is also 1× at 256 and 1,024 records; readiness is
234 and 196 ms respectively. The 4,096-record profile additionally reads 2,048
applicable equality-delete rows and 160,112 compressed object bytes. These rows
are not hidden in the data-row ratio. Native object bytes are not directly
comparable to engine `processedBytes`. Profiling submits no Trino statements,
but still incurs object reads, decoding, metadata planning and database writes.

| Each 60-second mixed phase | One replacement / 10 seconds | One replacement / second |
| --- | --- | --- |
| Writes / missed schedule slots | 6 / 0 | 60 / 0 |
| Fresh exact-query successes / refusals | 72 / 0 | 70 / 1 |
| Correct historical pinned queries | 72 | 71 |
| Inferred catalog ready observations | 487 / 536 | 1 / 307 |
| Completed profile EOF passes during load | 6 | 24 |
| Native data-file rows scanned during load | 24,585 | 237,649 |
| Fresh successful-query latency p50 / p95 | 260 / 398 ms | 258 / 435 ms |
| Write latency p50 / p95, including backpressure | 427 / 529 ms | 402 / 932 ms |
| Drain after stopping writes and queries | 4 ms | 474 ms |

The controller performs 22 automatic rebuilds across both phases, with **zero
fixture rebuilds**. The negative control remains unenrolled: it reaches nine
files after four replacements and refuses, demonstrating that these bounds were
not relaxed. Every returned answer matches its exact oracle; the final raw body,
revision, record count and release of reader pins are checked. The single fresh
refusal is retained in the report, not retried into an apparent success.

Query loops are closed-loop with a 500-ms pause, not a concurrency or offered-QPS
benchmark. Catalog readiness is sampled, not time-weighted. The worker uses a
25-ms idle poll for this experiment; the standalone worker's default idle poll
remains five seconds. Both continue immediately after completed work. Engine
lifetime memory peaks remain below the unchanged 95% gate, with no engine
restart or resource increase. The runner image used is
`sha256:f919676ff1ba1eca889203551045e04fb3fbb75f5728b8332abdb5d40a8a423e`.

Failed development reports are preserved: `fileplane-native-units-initial.json`
identified an incorrect test assumption about applicable seed deletes;
`fileplane-native-units-retry.json` exposed the adoption reservation fence that
was subsequently fixed. They are not passing qualification evidence.

The existing live regression suites also pass against the same runner:

- [Profiler recovery](../../testdata/measurements/fileplane-native-profiler-regression.json):
  14 groups, including legacy checkpoints, actual worker death, replacements,
  deletes, splits and incomplete-source refusal.
- [Projected relational queries](../../testdata/measurements/fileplane-native-relational-regression.json):
  13 groups covering generic IT/commerce arrays, counts, related raw records,
  tenant isolation, stale-plan fencing and selected-route pruning.
- [Migration growth](../../testdata/measurements/fileplane-native-migration-regression.json):
  10 groups through 4,096 records, including automatic packing, recovery,
  activation and exact cross-child count/join queries.
- [Maintenance adoption](../../testdata/measurements/fileplane-native-adoption-regression.json):
  11 groups covering stale owners/bases, atomic publication, acknowledgment loss
  and preservation of pinned historical reads.

Local checks pass: root `go test ./...`, root and file-plane `go vet ./...`,
`go test -race ./internal/jsonprofile`, and file-plane `go test -race ./...`.

## What this does not solve yet

1. **Compaction invalidates reusable evidence.** At one write per second, the
   profiler still scans 237,649 data-file rows during the minute: about 58 full
   passes over this small live dataset. The inferred catalog is ready in only
   1/307 observations despite completing 24 profiles. Next work should preserve
   evidence through a proven content-preserving compaction or use stable logical
   profiling units. Do not merely increase the polling rate or unit limits.
2. **Current-query availability is narrower than schema discovery.** Fresh
   projected queries now succeed while inference lags; this does not mean an LLM
   can discover new fields or relationships immediately. The fallback uses
   previously declared projections and relationships, not stale inferred facts.
   No model calls, held-out NL questions or arbitrary aggregates are tested here.
3. **Compaction is not partition growth.** Eight files / 4 MiB per admitted slice,
   native row/delete/decoded-byte limits, and 16 synchronous query routes remain
   hard bounds. Packed slices need automatic subdivision/placement; current
   domain-wide maintenance reservation also limits write concurrency. Broader
   queries need durable execution beyond synchronous route fanout.
4. **Retention and larger-load qualification remain.** The unit cache is bounded
   to current files, but that does not prove bounded bucket history under sustained
   ingestion. Measure reclamation, schema-width growth, large documents, multiple
   hot domains, concurrent readers/writers and long-duration memory use next.

The result removes a measured repeated-scan access pattern and the dependency of
selected current queries on a fully rebuilt inferred catalog. It is a meaningful
candidate improvement, **not production, 50-TB or unlimited-scale qualification**.
