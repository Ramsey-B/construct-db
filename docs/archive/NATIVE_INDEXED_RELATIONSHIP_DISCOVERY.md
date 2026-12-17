> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Automatic indexed relationship discovery

The opt-in native summary worker now connects **automatic field discovery →
candidate publication → trusted approval → exact query execution**. Callers no
longer supply field pairs or manually invoke the bounded selector inside enrolled
collection pairs. No new service or hosted dependency is added. This remains the
native qualification adapter, not a production HTTP/backend cutover or a general
scale/LLM-accuracy qualification.

## Operation

The existing `NATIVE_RELATIONSHIP_SKETCH_REFRESH=1` and
`NATIVE_RELATIONSHIP_SCOPES` now select paged summaries **and** indexed discovery.
The same refresh interval applies. Recovery continues alongside discovery.
Namespace tracking and schema-catalog markers are required before enrollment;
failed untracked enrollment does not disable an existing legacy publisher.

Indexes are shared **per collection**, not duplicated for each enrolled pair.
Another pair using an indexed collection preserves its job/index. Collection and
pair jobs are durable PostgreSQL rows using the existing protected background
submission budget. Root summary work runs every loop turn; indexed work gets a
turn every fourth busy summary turn and when summary maintenance is idle. Each
indexed turn attempts one collection step and one pair step so wide collection
work cannot monopolize ready pair work.

Unenrolled scopes retain the legacy prefix-sampled publisher. After indexed
enrollment, the old refresh method refuses that pair instead of overwriting V2
evidence. V1 evidence is not advertised as current while the first indexed build
is pending. There is no silent downgrade or implemented unenrollment/migration
UI; do not run incompatible worker versions against the same scope.

## Durable work

- **Collection indexing:** incremental root comparisons and a deduplicated changed-
  field queue replace whole-collection rebuilds. See the
  [delta-maintenance follow-up](NATIVE_RELATIONSHIP_INDEX_DELTAS.md). Only changed
  merged fields replace their postings. Unsupported fields remain quarantined;
  fewer than eight retained distinct hashes do not create postings. Index membership
  now comes from complete current root fields, not the historical schema catalog.
  Deleted paths are removed rather than counted as missing historical catalog
  paths; `MissingFields` is zero in the incremental path. Catalog gaps remain
  explicit. Private maintenance can advance while another root has pending writes;
  publication still requires complete current manifest coverage.
- **Pair probing:** [incremental pair maintenance](NATIVE_INCREMENTAL_RELATIONSHIP_PAIRS.md)
  retains source results across content changes. Bounded journals and dirty-source
  queues propagate additions/deletions to both positive and negative sources. Each
  turn processes at most one initial-scan source and one queued source. Each retained hash performs
  an indexed target lookup fetching at most nine field IDs. At most eight distinct
  targets receive overlap/uniqueness evaluation. Extra matches set
  `CrowdedValues=true`; they do not silently establish exhaustive recall. Source
  cursor, consumer watermarks, cached matches and counters commit together. No global
  field-pair Cartesian comparison or raw-record scan is introduced. Ordinary content
  changes no longer restart the pair walk.
- **Publication:** after the source walk, at most 64 staged candidates and completed
  progress publish atomically through the existing tables. More qualifying pairs
  set `CandidateLimit=true`. Evidence version 2 includes both collection manifest
  versions, coverage counters and sample semantics. Existing candidate IDs and
  trusted approval API are preserved. Common-cutoff occurrence counts are not
  labeled as full-population cardinalities.
- **Restart:** a database job-row lock serializes workers for that job; ingestion
  never takes it. PostgreSQL rollback releases it and rolls back field/postings/
  cursor or candidate/cursor/publication together. Replacement workers resume
  durable progress without an in-memory cursor. Tests cover cancellation rollback
  and restart, not new process-kill tests at every boundary.
- **Cleanup:** a one-time migration from the old index uses at most 16 retired
  fields per step, with indexed cascading deletion of their bounded postings.
  Ordinary writes keep the index run. Root baseline/target pins protect resumable
  diffs from GC; superseded unpinned summaries retain bounded page reclamation.
  Pair retirement removes at most 16 source-cache rows and 64 queued IDs per turn,
  plus its at-most 64 staged candidates. Only the current
  published candidate set is retained; approved declarations are not silently
  deleted or reinterpreted.

Work limits include a 15-second indexed-turn deadline, one changed field merge or
16-path root-diff page per collection transaction, 256 postings per eligible field, at most 2,304 posting IDs
per source probe before shortlisting eight targets, and 64 published candidates.
These bound work/output, **not final acceptable recall or total fields**.

## Freshness and approval

Index/pair work uses repeatable-read snapshots. A write after a job's snapshot
can make a just-published artifact stale. Rather than locking collection writes,
V2 candidate listing and approval both read current complete manifests in their
own snapshot and reject mismatched, dirty or pending evidence. A test injects a
write-generation change between publication's snapshot and commit and verifies
that neither listing nor approval accepts that artifact.

Approval is valid **as of its snapshot**, not a promise that no write can finish
before the response. Approved relationships retain their user-supplied meaning
while data changes; refresh does not automatically approve, revoke, or change it.
The query compiler executes the approved mapping against native data, not against
a sketch/cached answer. Existing revocation/answer guards remain in place.

Thresholds remain hypotheses: common-cutoff support, at least 80% source
containment and 95% target uniqueness. Repeated source values are allowed. Hashes
stay private metadata, not anonymized exports. Missing shared hashes, schema
gaps, crowded routing and candidate truncation are not proof of no relationship.

## Evidence

The initial native end-to-end race run passed in **105.524 seconds** including
test-process overhead. It inferred plain-string and nested-integer relationships
without injected field pairs, required trusted approval, and passed 18 primary
exact-query checks plus field-choice, array/reverse-output and revocation
controls. Replacement/deletion refreshed evidence; old approval was refused
before replacement evidence became available. The test accelerated idle polling
to 20 ms but used production work functions. Its query provider was scripted:
this does **not** close the earlier actual-model wrong-answer incident.

The PostgreSQL synthetic-metadata test passes durable resume, rollback,
stale-publication rejection, retirement and explicit routing/candidate limits.
At **1,001 fields on each side**, it sent **one pair** for overlap evaluation
rather than all 1,002,001 possible combinations. The fixture has 16 distinct
values per field and one root per collection: this tests field width/routing,
not raw ingestion, saturated-sketch cost or TB scale.

The expanded run measured 33,784 ms to build/discover with race instrumentation.
Indexes stored 4,266,262 field-payload bytes and 32,032 postings. Summed
`pg_column_size` was 7,879,872 posting-row bytes **excluding indexes and page
overhead**. These are extra metadata costs, not a raw-data compression ratio.
The retained probe uses the postings primary key (index-only scan); its cached
EXPLAIN execution was 0.210 ms, excluding total build and client/runtime costs.

The first combined regression run **failed** in 343.865 seconds: during concurrent
replacements, a root summary correctly lost its generation fence, but the newly
wired loop reported `ErrCatalogChanged` as a discovery error instead of treating
it as normal retryable maintenance contention. No stale summary was accepted.
The failed [milestone report](../../tests/nativejson/testdata/measurements/native-indexed-milestone-retry-failure.json)
is retained (16 of the 18 primary queries completed before the test stopped).

The loop now retries that specific fence result without reporting normal writes
as a discovery failure. Direct refresh methods still return the fence error,
and other errors are not suppressed. A deterministic native test writes a new
revision of every source/target record between summary construction and commit,
then requires automatic recovery and candidate publication without that spurious
failure. It passed in 7.48 seconds; the full indexed milestone then passed again
in 103.41 seconds (112.258 seconds combined including process overhead).
Malformed-progress and untracked-enrollment controls also pass. These tests do
not erase the separate, older actual-model wrong-answer incident.

## Remaining work toward production scale

1. **Continuous change:** incremental collection indexes no longer reset on every
   manifest change. However, root-summary construction remains generation-fenced,
   and current candidate
   publication/approval still requires complete fresh collection manifests.
   These availability limits, plus sustained-load qualification, remain open;
   do not mistake private incremental progress for continuous candidate availability.
2. **Recall/ambiguity:** tiny-source/large-target skew can remove every shared
   sample hash. Crowded-value and 64-candidate limits explicitly lose coverage.
   Add paged/adaptive refinement and measure recall/availability, not just unsafe
   evidence rejection or larger arbitrary limits.
3. **Metadata/control-plane scale:** postings and persisted collection summaries
   add storage/maintenance cost. Qualify saturated sketches, compact encoding,
   vacuum/retention, scheduler physical plans, tenant fairness and added capacity.
   PostgreSQL remains a single control plane here; distributed metadata scaling
   is not established.
4. **Collection discovery:** enrollment remains at most 16 directed collection
   pairs per worker. Global pair discovery across thousands of collections,
   arrays/transformed/compound inference and large-record limits remain separate
   requirements. This enrollment ceiling does not meet the final mission.
5. **Accuracy and deployment:** run held-out actual-model questions through this
   discovery/approval path during sustained writes and resource growth. The
   prior unexplained wrong accepted answer, production endpoints/backend cutover
   and 50-TB qualification remain open. No hosted model calls were made here.

## Final regression results and reproduction

The final native `go test -race ./... -count=1` run passed in **388.307 seconds**
with these local gates enabled:

- `NATIVE_INDEXED_RELATIONSHIPS=1` and `DORIS_INDEXED_RELATIONSHIPS=1`.
- `NATIVE_RELATIONSHIP_COLLECTION=1` and `DORIS_RELATIONSHIP_COLLECTION=1`.
- `DORIS_RELATIONSHIP_FIELD_PAGES=1` and `DORIS_RELATIONSHIP_SKETCHES=1`.
- `DORIS_AUTHORITY=1` and `DORIS_RELATIONSHIPS=1`.

It includes the forced-invalidation retry test, both indexed and legacy exact
query milestones, cached/uncached evidence, field growth, durable discovery,
approval freshness and write/recovery regressions. Both query milestones report
18 primary exact queries plus their additional field-choice/array/output controls.
Core sketch race tests passed in 4.873 seconds; native vet and formatting checks
passed. Replicated-cluster and hosted-model gates were not enabled in this run.

The final wide-index run again routed one pair from 1,001 fields per side; initial
build/discovery took 40,748 ms with race instrumentation. This variability from
the earlier 33,784-ms run is retained, not presented as a stable throughput figure.

Retained evidence:

- [Wide-index, rollback/restart, shared index, freshness, cleanup and limits](../../tests/nativejson/testdata/measurements/native-indexed-discovery-verified.json).
- [Indexed discovery → approval → exact-query milestone](../../tests/nativejson/testdata/measurements/native-indexed-milestone-verified.json).
- [Legacy discovery/query regression](../../tests/nativejson/testdata/measurements/native-indexed-legacy-verified.json).
- [Focused milestone after the retry fix](../../tests/nativejson/testdata/measurements/native-indexed-milestone-retry-fixed.json).
- [Initial indexed milestone](../../tests/nativejson/testdata/measurements/native-indexed-milestone-initial.json),
  [first wide-index/physical-plan measurement](../../tests/nativejson/testdata/measurements/native-indexed-discovery-control-final.json),
  and the [retained retry-reporting failure](../../tests/nativejson/testdata/measurements/native-indexed-milestone-retry-failure.json).

Set `NATIVE_INDEXED_DISCOVERY_REPORT` and `NATIVE_INDEXED_RELATIONSHIP_REPORT`
to retain new reports. Tests accelerate idle polling, not work limits. The
PostgreSQL synthetic test cleans its namespace rows; native test control metadata
remains available for inspection. The disposable Doris container, network and two
native test-data volumes were removed after verification. Volume data can be
regenerated from tests, not recovered as persisted native data. Existing
application containers and retained reports were preserved.
