> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Incremental relationship-pair discovery

Subsequent change: [observed relationship publication](NATIVE_OBSERVED_RELATIONSHIP_PUBLICATION.md)
adds a separate asynchronous publication/approval contract without weakening V2.
The freshness section below records the barrier at this incremental-pair stage;
hot-root summary liveness still remains open.

The opt-in native worker now preserves its pair run and completed source probes
across ordinary index-content changes. It no longer clears all candidates and
restarts the initial source walk for each write. No new service or hosted model
dependency is introduced. This is still the native qualification adapter, not a
production API cutover or a proof of arbitrary-scale answer accuracy.

## Change propagation

Each actual index-field mutation writes a journal event in the same transaction
as the field, postings, index sequence and content token. The event includes:

- the changed field ID;
- the union of old/new eligible typed routing hashes (at most 512);
- before/after content fingerprints, linking the event stream to the index.

Source changes enqueue that source directly, including deletions and fields that
previously had no match. Target changes page through the existing source-posting
index for **all** matching old/new hashes. This covers new matches, removed
matches, count/uniqueness changes with identical retained hashes, and changes in
the eight-target shortlist. It does not inspect only existing positive candidates.
Source changes arriving behind a target-fanout cursor are independently covered
by source events. No global field-pair Cartesian comparison is introduced.

Pair turns use a repeatable-read snapshot and the existing per-pair job lock.
Each turn processes at most one source event, one target-event fanout page, one
initial-scan source, and one queued source. Source and target event priority
alternates so a nearly full queue cannot indefinitely favor one side. Initial
scan and dirty-source processing both receive work; neither resets the other.

Each source retains bounded probe counters, including negative results, plus at
most eight qualifying matches. Reprobing atomically replaces that source's rows,
updates aggregate coverage counters, and acknowledges its dirty queue entry.
Unrelated source rows remain untouched. These caches add metadata proportional to
enrolled pair/source-field counts, not raw document count; their aggregate cost
still needs qualification.

## Candidate limits and deletion correctness

The worker retains qualifying matches beyond the global publication cap, bounded
to eight per source. An indexed `(source ID, candidate ID)` walk selects at most
65 rows, publishing 64 and explicitly reporting overflow. Deleting an early
candidate can therefore refill the cap from unaffected cached sources without
reprobing the whole pair. Per-source deletion cascades at most eight match rows.

Crowded routing and total candidate counts are maintained from current cached
source results, not sticky historical flags. Unsupported or deleted fields lose
their old matches. Approval remains separate: maintenance does not silently
approve or revoke semantic mappings.

The underlying routing policy still fetches at most nine target IDs per retained
hash and evaluates at most eight targets per source. This work preserves that
policy's explicit recall limitations; it does not fix skew, crowded-value recall,
compound/transformed relationships, or array inference.

## Bounded retention and backpressure

| State/work | Bound |
| --- | --- |
| Index journal | 1,024 outstanding events per collection/index run, each <=64 KiB |
| Journal reclamation | At most 64 acknowledged events per index turn |
| Dirty source queue | 4,096 distinct source IDs per pair |
| Target-event fanout | At most 64 source IDs queued per page; up to 512 indexed hash seeks |
| Fanout intermediate keys | At most 512 × 65 before bounded deduplication/selection |
| Source probe | At most eight evaluated target fields |
| Publication | At most 64 candidates |
| Pair retirement | At most 16 source-cache rows and 64 queued IDs per turn |

Each pair has two durable consumer watermarks. The earliest watermark is found
with an indexed minimum lookup, not a scan of all pair jobs. New consumers briefly
take shared locks on the two collection jobs in sorted order while registering;
journal GC takes the same collection job exclusively. This prevents a stale
enrollment snapshot from registering behind already-reclaimed events.

An event is acknowledged only when its invalidation is durably queued (and, for
target fanout, every page is completed). Queue insertion, fanout cursor, consumer
watermarks, source probes and pair job progress commit together. Missing events,
broken content chains and mismatched final index fingerprints fail closed.

A full journal pauses **metadata index maintenance**, not the raw-write admission
protocol. A full source queue pauses further event acknowledgment while probes
drain it. Events are not silently dropped. This deliberately trades metadata lag
for bounded storage. A stopped enrolled consumer can eventually hold up a shared
collection's metadata index; consumer health/lag reporting and safe unenrollment
are still required. Automatic retention expiry without rebaselining is unsafe
and is not implemented.

## Freshness boundary

Pair maintenance can read private, incomplete collection indexes and make useful
progress while a different root has pending writes. These are not answers or
current published relationship evidence.

Publication requires the initial scan complete, no queued sources, both event
watermarks caught up, matching content fingerprints, expected source counts, and
both indexes certified against complete current collection manifests in the same
snapshot. Existing candidate listing and approval recheck those manifests. A
write racing publication can make its output stale; readers/approvers still refuse
that output. Exact queries continue to execute approved mappings against native
data, not cached sketch matches.

**Continuous fresh-publication availability is still unresolved.** Root summary
construction can lose generation fences, and constantly dirty roots can prevent
a fully current manifest. This change removes pair-restart amplification and
allows private progress; it does not weaken that freshness contract or claim that
continuous ingestion always yields an immediately approvable candidate.

## Upgrade and operating scope

Old pair jobs retire their prior state in bounded pages, then perform one initial
scan to populate the new cache. Ordinary field changes preserve that run. A true
collection-index run replacement still requires a new pair baseline. Existing
collection indexes can be adopted at their current sequence/content snapshot.

Upgrade workers together. Older index writers do not journal mutations, and
older collectors do not honor the root pins introduced in the preceding change.
Content-chain checks add refusal protection; mixed-version operation is not a
supported migration strategy. There are no new public endpoints or services.

## Verification scope

`TestRelationshipPairDeltas` uses synthetic published root summaries and the real
index/pair workers: 120 source fields, 12 initially overlapping target fields,
80 sources sharing values, explicit crowded routing and a 64-candidate overflow.
Seven mutation checkpoints compare incremental output/counters with a fresh full
source walk over the same current indexes. This is an incremental-equivalence
oracle using the existing comparison/routing implementation, not an independent
proof of its sketch mathematics or semantic relationship quality.

Checks include previously negative sources becoming matches, target deletion and
shortlist refill, repeated-value uniqueness changes, unsupported fields, source
deletion and candidate-cap refill, new sources after the initial scan, changes
during paged target fanout, cancellation and replacement-Authority resume. The
pair run/initial cursor and an unrelated source's tuple version remain unchanged.
Private work advances behind a dirty manifest while listing/approval refuses it.

`TestRelationshipPairBackpressure` exercises the 1,024-event limit, slowest-consumer
retention, 64-row reclamation, the 4,096-source queue, alternating producer priority,
missing-event refusal and a broken content chain. Pure tests validate event and
job state. The tests use `NATIVE_INDEXED_RELATIONSHIPS=1`; set
`NATIVE_PAIR_DELTA_REPORT` to retain equivalence results and lookup plans.

The native discovery/write/query milestone remains separate and uses
`DORIS_INDEXED_RELATIONSHIPS=1`. Its first focused attempt in this turn failed
during concurrent test schema bootstrapping with PostgreSQL DDL deadlocks, before
discovery/query checks. Running it without another schema-bootstrap test passed
in 122.484 s: forced write invalidation 9.01 s, indexed milestone 112.12 s with 18
primary exact queries plus field-choice, array/reverse-output and revocation
controls. No model API was called; concurrent schema bootstrap is not qualified.

The final combined local race suite (`go test -race . -count=1 -v`) **passed in
403.848 s**, with `NATIVE_INDEXED_RELATIONSHIPS`, `DORIS_INDEXED_RELATIONSHIPS`,
`NATIVE_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_COLLECTION`,
`DORIS_RELATIONSHIP_FIELD_PAGES`, `DORIS_RELATIONSHIP_SKETCHES`,
`DORIS_AUTHORITY`, and `DORIS_RELATIONSHIPS` enabled. The indexed milestone passed
in 108.39 s; legacy queries in 76.02 s; incremental pair equivalence in 27.67 s;
backpressure/integrity controls in 0.19 s. Retained reports:

- [Pair mutation equivalence and plans](../../tests/nativejson/testdata/measurements/native-pair-delta-final.json)
- [Wide index/discovery](../../tests/nativejson/testdata/measurements/native-pair-wide-final.json)
- [Root-index delta controls](../../tests/nativejson/testdata/measurements/native-pair-index-final.json)
- [Native indexed query milestone](../../tests/nativejson/testdata/measurements/native-pair-milestone-final.json)
- [Legacy query milestone](../../tests/nativejson/testdata/measurements/native-pair-legacy-final.json)

The new fanout lookup uses `relationship_index_postings_pkey` with per-hash limits;
the top-match lookup uses `relationship_pair_matches_pkey` under `LIMIT`. Retained
cached EXPLAIN execution times were 0.178 ms and 0.179 ms respectively—not total
refresh costs or saturated-load throughput. Core sketch race tests passed in
4.750 s and native-module `go vet ./...` passed. Replicated-cluster, large-capacity
and actual-model gates were not enabled. These results do not erase the earlier
wrong accepted model answer.

A subsequent [mid-initial-scan mutation regression](../../tests/nativejson/testdata/measurements/native-pair-delta-midscan.json)
also passed: a target content change during the unfinished initial source walk
preserves its run and advances its cursor, with final output still matching full
recomputation. The expanded focused race run passed in 30.639 s, including backlog
and integrity controls. This was a test-only addition after the combined run.

## Remaining mission work

1. Fresh candidate availability under sustained raw ingestion, without pretending
   stale or partial metadata is current.
2. Measure lag, queue drain rates, cached metadata/storage, hot-value fanout,
   consumer fairness and throughput as resources and collection counts grow.
   A widely shared value legitimately affects many sources: bounded pages do not
   imply constant total work. The single PostgreSQL control plane remains unqualified
   for massive deployments.
3. Improve skew/crowding recall and global collection navigation beyond the current
   16 directed scopes per worker. Preserve exact join/filter/array semantics.
4. Resolve the earlier actual-model wrong-answer incident and run held-out model
   questions under concurrent load. Neither these deterministic tests nor the
   local native milestone certify 50 TB, production readiness, or general LLM accuracy.
