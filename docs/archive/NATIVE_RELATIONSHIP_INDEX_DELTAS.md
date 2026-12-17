> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Incremental relationship-index maintenance

## What changed

The opt-in native discovery worker no longer discards a collection's entire field
index when its manifest changes. It keeps the index run, compares only changed
root builds, and recomputes only queued field paths. No service, embedding pass,
raw write payload, public endpoint, or executable relationship authority is added.

This fixes collection-index reconstruction waste. It does **not** close the
overall continuous-write availability or scale/accuracy qualification.

Subsequent change: [incremental pair maintenance](NATIVE_INCREMENTAL_RELATIONSHIP_PAIRS.md)
now handles actual index-content changes without restarting pair walks. The
pair-restart limitations described below record this earlier implementation;
the complete-current-manifest publication limitation remains open.

## Durable protocol

1. Retain one baseline header per occupied identity root (at most 256) and at most
   one in-progress target header per collection. These reference existing immutable
   field pages; they do not copy those pages into another store.
2. Choose a changed, ready root with a round-robin cursor. A dirty/pending root
   does not stop work on other ready roots. Pin a target under a short root lock
   shared with publication/GC; no collection write lock or raw I/O is involved.
3. Merge two ordered page streams, processing at most 16 paths per transaction
   (up to 17 entries fetched per side). Compare canonical field evidence, queue
   changed/added/removed paths with `ON CONFLICT DO NOTHING`, and commit the cursor
   atomically. Validate both header field counts before promoting the target.
4. Finish the pinned target even if newer roots appear. A later pass selects the
   newest ready generation, coalescing intermediate generations rather than
   restarting the current comparison. A replacement worker resumes the same cursor.
5. Coalesce up to 16 completed root comparisons, then drain one changed path per
   transaction (also drain when no changed ready root is available). This avoids
   remerging every common field after every root during initial indexing, without
   waiting for all roots to stop changing. Merge across
   pinned baselines, replace the field and at most 256 postings only if its merged
   evidence changed, and acknowledge the queue atomically. Removed fields lose
   their postings; unsupported fields retain quarantine but no postings. Unchanged
   rows are not rewritten. The content token changes only on a real index mutation.
6. Certify the index as current only with an empty queue, no unfinished target,
   and every baseline matching the complete current manifest in one repeatable-
   read snapshot. Partial/historical baseline combinations remain private work,
   never published current relationship evidence.

The collection job row serializes its maintenance, not ingestion. Transactions
roll back queue/index/postings/cursor together. A root pin racing a write can lose
PostgreSQL's repeatable-read serialization check; the background loop retries
that specific failure, without suppressing integrity errors.

Candidate pair walks bind both index runs and their content tokens. If only the
manifest changes, a partially completed walk continues, or a completed walk
republishes its at-most 64 candidates with updated evidence fingerprints. It does
not repeat all field routing. If either index content token changes, the existing
conservative pair cleanup/reprobe still applies, including negative results and
capped shortlists. No assumption that unchanged candidate fields imply unchanged
candidate coverage is made.

Candidate listing and approval retain their current-manifest fences. A publication
can become stale immediately after its snapshot; a subsequent listing/approval
refuses it. Approved mappings still execute exact queries against native data,
not against these summaries.

## Storage, reclamation, and compatibility

- `relationship_index_roots`: bounded root headers and diff cursor/counts.
- `relationship_index_pending`: one row per distinct pending path, not per write.
- Existing index field/posting tables: stable run, changed rows replaced in place.
- At most one baseline per root plus one target per collection is pinned in
  addition to current summary/work builds. A stopped worker can retain these
  baselines indefinitely, but does not pin every subsequent generation.
- GC skips pinned builds and rechecks pins after acquiring the same root lock as
  pin creation/publication. It removes at most 64 entries per turn. Root lock
  ordering precedes the garbage-row lock to match publication ordering.
- Old index-format jobs migrate through the existing bounded cleanup once, then
  initialize incremental checkpoints. Do not mix old and new worker binaries:
  older collectors do not honor the new pins.
- Current root paths replace historical catalog paths as index membership.
  `MissingFields` is zero for this path; catalog `SchemaGaps` remains explicit.
  Arrays and unsupported kinds are not newly promoted to inferred scalar joins.

Index refresh avoids the whole-manifest keyed in-memory field cache. The separate
point-comparison API still uses that conservative cache and can miss after an
unrelated root change; this work does not claim to have made that cache incremental.

## Verification

Local PostgreSQL tests use synthetic published summaries (not TB-sized raw data):

- 1,001 fields per side still route one candidate pair. A generation-only change
  preserves 1,001 source fields, 16,016 postings and the completed pair run. Tuple
  transaction IDs verify an unchanged field was not rewritten. New fingerprints
  and old-evidence refusal still apply.
- A 65-field root changes while a different root remains pending. Additions,
  deletion, unsupported type changes, four superseding target generations,
  cancellation and new-Authority resume are covered. The pinned cursor advances,
  private indexing catches up, and unrelated indexed rows remain untouched.
- GC cannot remove either pinned build; after catch-up it reclaims retired
  generations. Queue rows drain. A deliberately missing immutable field entry
  must fail the root field-count check instead of becoming current evidence.

Tests are gated by `NATIVE_INDEXED_RELATIONSHIPS=1`. Native engine write/query
regressions use `DORIS_INDEXED_RELATIONSHIPS=1` and the existing Compose fixture.
These are deterministic implementation tests, not hosted-model evaluations.

Retained local evidence:

- [Wide-index regression](../../tests/nativejson/testdata/measurements/native-delta-discovery-verified.json):
  focused race suite passed in 64.649 s including the churn test; wide build and
  discovery took 47,108 ms while the native suite was also running. This is not an
  isolated throughput comparison with the earlier implementation.
- [Churn/delta regression](../../tests/nativejson/testdata/measurements/native-index-delta-churn-verified.json):
  latest focused race run passed in 9.618 s including state-validation tests.
  Of 66 original source fields, 63 remained physically untouched, two changed,
  one was removed, and one new field was added. The retained diff-page EXPLAIN
  uses `relationship_field_entries_pkey` under `LIMIT`; its cached execution was
  0.073 ms, not end-to-end refresh time.
- The first churn-test run failed because its helper repeatedly made both
  collection jobs ready and did not guarantee it exercised the intended job.
  Restricting the helper's scope to the target collection fixed the test. Production
  scheduling was not changed or bypassed in the worker implementation.

The first full native race suite **failed in 424.959 s**. Its indexed milestone
timed out at initial candidate publication (136.61 s total, **zero exact queries**),
while source collection indexes were still advancing. The
[failure report](../../tests/nativejson/testdata/measurements/native-delta-milestone-unbatched-failure.json)
is retained. The first implementation drained common field paths after every
individual root, repeatedly merging growing cross-root populations. The worker
now coalesces at most 16 root diffs before draining the queue and fast-paths an
already-certified unchanged manifest. The existing 120-second publication test
deadline is unchanged; passing synthetic one-root tests was insufficient evidence
for the original implementation.

After batching, the native forced-invalidation test passed in 6.27 s and the
[indexed milestone](../../tests/nativejson/testdata/measurements/native-delta-milestone-batched.json)
passed in 105.37 s (113.016 s combined including process overhead). It completed
18 primary exact-query checks plus field-choice, array/reverse-output, freshness
and revocation controls. No model API was called.

The [expanded continuous-generation test](../../tests/nativejson/testdata/measurements/native-index-delta-churn-final.json)
passed in 11.410 s including state-validation tests. It repeatedly published a
new ready root before the index could catch up, through generation 21, while a
different root stayed pending. The 16-root batch cap forced private field refresh
without a quiet window; 63 original rows still remained untouched. Its cached
diff-page EXPLAIN used the same primary-key index (0.140 ms). This verifies bounded
progress under injected metadata changes, not continuous raw-ingestion throughput
or uninterrupted current-candidate availability.

Final combined `go test -race ./... -count=1 -v` **passed in 373.233 s** with
`NATIVE_INDEXED_RELATIONSHIPS`, `DORIS_INDEXED_RELATIONSHIPS`,
`NATIVE_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_COLLECTION`,
`DORIS_RELATIONSHIP_FIELD_PAGES`, `DORIS_RELATIONSHIP_SKETCHES`,
`DORIS_AUTHORITY`, and `DORIS_RELATIONSHIPS` enabled. The indexed native milestone
passed in 106.01 s; the legacy milestone passed in 75.77 s. Final reports:
[wide index](../../tests/nativejson/testdata/measurements/native-delta-discovery-final.json),
[continuous deltas](../../tests/nativejson/testdata/measurements/native-index-delta-full-verified.json),
[indexed queries](../../tests/nativejson/testdata/measurements/native-delta-milestone-final.json),
[legacy queries](../../tests/nativejson/testdata/measurements/native-delta-legacy-final.json).
The core sketch race tests passed separately in 4.807 s; both Go modules passed
`go vet`. Replicated-cluster, large-capacity and hosted-model gates were not run.

## Still required for the mission

1. **Continuous publication:** root summary construction can still lose generation
   fences, and globally current manifests can be unavailable under sustained
   ingestion. The index now makes private progress, but current candidates can
   still remain unavailable. Do not silently loosen freshness to hide this.
2. **Incremental pair routing:** real evidence changes still restart pair walks.
   Correct invalidation must account for both endpoints, removed matches, negative
   results, crowded hashes and candidate caps—not just existing positive pairs.
3. **Cost qualification:** root comparison reads all fields in a changed root,
   although only changed fields are remerged/reindexed. Hot wide roots can remain
   expensive. Initial indexing may merge a path once per bounded root batch.
   Pinning retains extra root builds; PostgreSQL metadata storage, GC scheduling,
   per-collection serialization and distributed control capacity need measurement.
4. **Recall and actual-model correctness:** skew/crowding limits, broad collection
   navigation, the earlier wrong accepted model answer, production cutover, and
   resource-growth testing remain open. Nothing here certifies 50 TB or arbitrary
   scale with unchanged answer accuracy.
