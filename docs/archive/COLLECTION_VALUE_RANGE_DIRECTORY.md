> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Value-range pruning before query admission

Implemented in the local distributed candidate, not a production API or a
massive-scale capacity claim. This extends the existing
[snapshot-bound collection directory](COLLECTION_QUERY_DIRECTORY.md) without a
new service, dependency, per-record index or background worker.

## What changed

A selective query no longer has to enumerate at most 16 collection-member
slices **before** considering values. The existing 16-way catalog tree carries
private, exact string extrema; a left-side equality predicate can exclude a
whole branch before its descendants count against source admission.

The LLM still receives the same bounded structural schema. Range literals and
private sketches are not model context. Query compilation, same-element array
evaluation, tenant isolation, projection completeness, snapshot pinning and raw
hydration retain their existing contracts.

## Evidence and safety

- Each field retains exact UTF-8 string minimum/maximum and string occurrence
  count, independently of the approximate cardinality sketch. Each bound is at
  most 64 bytes. Encountering a longer string makes this field's ranges unknown,
  not truncated. Null and absent values do not satisfy string equality.
- Ranges live in the private evidence codec, not `Summary`. Old canonical
  checkpoints without this optional evidence remain readable and mean unknown.
  Merging a legacy/unknown field into a newer field stays unknown. Resuming a
  checkpoint preserves ranges without aliasing the original evidence.
- Parent extrema merge from the same exact child evidence as structural cards.
  Incomplete profiles export no ranges. Missing fields/range entries retain the
  branch; they are not used as absence evidence.
- Catalog completion publishes a bounded `string_ranges JSONB` projection in the
  same fenced transaction as public/private evidence. Mutation invalidation
  clears it with the affected leaf and ancestors. Existing ready legacy nodes
  have no ranges until a normal rebuild; this patch adds no forced backfill.
- Preparation validates query semantics before using ranges. It reads only
  predicate field IDs from the selected nodes under the publication lock. Root
  counts still reconcile with transactional projection coverage. Unpruned
  internal nodes still reconcile all 16 children. A proven-disjoint parent need
  not enumerate descendants.
- Only left-side equality predicates prune this directory. The right join
  collection remains fully represented. Independent array-field extrema cannot
  establish tuple correlation; the engine still enforces same-element AND.
- The bounded selected union and traversal counters are saved in the existing
  durable pin. Subsequent writes and routing changes cannot alter its source.
  All selected-slice data and applicable equality-delete files remain admitted.

Missing bounds retain work; malformed serialized bounds refuse. Neither sampled
values, inferred relationships nor cardinality estimates can prove absence.

Budgets remain 256 catalog-key probes, 16 admitted slices, 32 files / 8 MiB combined
query input, per-slice 8 files / 4 MiB, and 32 opens / 1 MiB manifest planning.
Additional range limits are 64 KiB serialized per catalog node and 256 KiB fetched
per directory walk. Private string storage is separately bounded by two 64-byte
values per field and the existing field/encoded-evidence caps. PostgreSQL may
still decompress JSONB; fetched range bytes are not database block-read costs.

## Measured qualification

`testdata/measurements/fileplane-directory-ranges-initial.json` passes 13 live
check groups with no engine restart and no model calls. It includes the earlier
array, tenant, historical-read, split, incomplete-projection and delete controls.
The new fixture puts records from the **queried** collection in all 31 routes:
35 live devices and two users, not merely unrelated records or empty routes.

| Query | Directory keys / nodes | Pruned nodes | Candidate slices | Admitted item files / bytes |
| --- | ---: | ---: | ---: | ---: |
| Exact software count (1) | 66 / 37 | 28 | 5 | 10 / 36,269 |
| Related users, no match | 66 / 37 | 28 | 5 | 20 / 71,817 |
| Related user with exact raw body (1) | 50 / 21 | 15 | 3 | 15 / 53,633 |

The positive raw join's hydration is an additional separately admitted phase.
All three plans read eight manifest objects totaling 63,499 bytes. This remaining
global metadata cost is **not** eliminated by directory pruning. The broad query
control still refuses before execution at the unchanged 16-slice ceiling.

A component test represents 256 nonempty left member leaves: a selective query
needs 34 keys and admits one left leaf plus the right source; unknown bounds
refuse over budget. This is not a 256-route engine benchmark. Property tests check
that observed strings and matching member leaves are never excluded, including
Unicode, empty strings and missing bounds. Private-range fuzzing completed
40,546 executions in ten seconds (plus final shutdown time).
Directory traversal fuzzing completed another 19,870 executions with no missing
matching leaf in any admitted plan. Budget refusals are allowed by both oracles.

Root and nested-module race tests and vet pass. Live regression reports pass:

- `fileplane-directory-ranges-raw-regression.json`: five check groups.
- `fileplane-directory-ranges-catalog-final.json`: 17 groups, including temporary
  index probes with 100,000 unrelated collections and 100,000 selected-scope nodes.
- `fileplane-directory-ranges-profile-regression.json`: 13 groups, including
  process death/resume over 546 wide records and identical full private evidence.

The unrestarted engines' lifetime memory peak remains 91.71%, below the unchanged
95% gate. No LLM accuracy claim follows from these deterministic query tests.
The first catalog regression report is retained
with its disk-full failure in a temporary metadata benchmark after 15 checks;
the retry uses the unchanged binary after reclaiming only disposable compiler
cache. Do not treat the failed report as a passing capacity measurement.

## Remaining architectural work — not fixed by this optimization

1. **Bound native metadata per physical execution domain.** A side directory does
   not prevent Trino from planning a global Iceberg manifest list. The next gate
   must measure actual native planning as files/manifests grow, then implement
   snapshot-bound selected-file lookup or bounded physical table domains that
   the execution path truly honors. Merely skipping more catalog leaves or
   raising metadata caps is not a solution.
2. **Execute beyond one admitted batch/domain.** The subsequent
   [physical query-space executor](PHYSICAL_QUERY_SPACES.md) implements the first
   cross-domain unit, including global semi-joins and origin-bound raw retrieval.
   Larger jobs and automatic physical-domain splitting remain unfinished. Pin source ownership and snapshot
   vectors, schedule bounded engine tasks, and combine exact results with an
   explicit completeness/freshness contract. Counts can sum only over disjoint
   record ownership. Cross-domain semi-joins require global key exchange and
   record-identity deduplication; distinct counts cannot just sum local counts.
   Intermediate data belongs in engines/storage, never model context.
3. **Prove useful pruning under realistic distributions.** Hash routing spreads
   common values across leaves. Overlapping extrema, long strings, absent field
   evidence and large right-hand collections retain work and can still refuse.
   Value-directed clustering/derived access paths and broad distributed execution
   are complementary requirements, not guarantees supplied by min/max metadata.
4. **Qualify ingestion and concurrent freshness.** Measure publication-lock time,
   actual PostgreSQL blocks, profiling lag, manifest work and reader/ingest
   throughput independently. These tiny correctness fixtures do not establish
   50-TB capacity or thousands of concurrent users.
