> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Coordinated relationship evidence: bounded core

2026-10-01. Implements part of item 2 in [the product milestone](PRODUCT_MILESTONE.md).
**The core remains unqualified for production.** A subsequent
[durable checkpoint worker](NATIVE_RELATIONSHIP_CHECKPOINTS.md) now maintains
partition summaries through actual writes/recovery in an opt-in mode. It does
not yet aggregate/publish replacement candidates; default candidate discovery
still uses the old ID-prefix sampler. No production default, API, engine or model changed. The earlier
unexplained live-model wrong answer remains open; this is independent local work
while the hosted replay awaits explicit approval.

## Implemented

[Go component](../../internal/relationshipsketch/sketch.go), standard library only:

- Stream all current scalar occurrences of one field/partition through a bounded
  value summary. No embedding and no retained raw records/values.
- Hash equal typed values consistently across fields within a tenant. Field
  identity binds merges, while comparisons permit different collection/path
  identities. Cross-tenant/type comparisons refuse. Integers never equal strings.
- Retain at most `k` hashes plus multiplicities, with a strict hash cutoff.
  Comparisons use the smaller cutoff on BOTH sides before measuring directional
  overlap. Retained counts are not reported as full-population cardinalities.
- Separate sample support from confidence or semantic authority. Empty sample
  denominators produce unknown ratios, not a fabricated zero containment.
  Low-cardinality `active` values do not meet the minimum support floor.

The cutoff rule follows [Apache DataSketches' theta set-operation rules](https://datasketches.apache.org/docs/Theta/ThetaSketchSetOpsAccuracy.html).
This is not a DataSketches-compatible serialization or an adoption of its library.
Our multiplicity and mutable-partition implementation needs its own qualification.

[Partition tree](../../internal/relationshipsketch/tree.go):

- Rebuild a changed partition from its current records, then replace its summary;
  never subtract an evicted value from a truncated sketch. An empty replacement
  removes old observations. Unaffected partition summaries remain reusable.
- Recompute only its leaf-to-root path. A binary tree needs `1 + ceil(log2(P))`
  rebuilt nodes, each holding at most `k` entries; merges cost `O(k log k)`.
  Reading/rebuilding the changed native partition is additional work, not measured
  by this node count. There is no per-query full-collection rebuild in this design.
- Monotonic generation fences reject old builds and duplicate publication.
  Invalidating a partition suppresses snapshots until its required generation is
  published. Missing partitions, including unreported empty partitions, refuse.
- Publish the summary and its generation manifest under one lock, return copies,
  and leave the prior state unchanged on overflow or failed validation.

The tree itself is in-memory and caller-driven. The follow-up adapter adds durable
leaf checkpoints, write invalidation and automatic rebuilds; durable aggregation
and complete candidate-publication manifests are still required before rollout.

## Evidence and limits

Retained [growth/skew measurements](../../tests/nativejson/testdata/measurements/relationship-sketch-core-final.json):

| Distinct values per side | Old prefix matches | Retained hashes per side | Coordinated sample matches |
| --- | ---: | ---: | ---: |
| 1,000 | 0 | 256 | 256 |
| 10,000 | 0 | 256 | 256 |
| 100,000 | 0 | 256 | 256 |

Both sides contain identical populations but their record orders have disjoint
prefixes. The new core fixes that counterexample without growing the retained
sample. It still consumes every input occurrence when initially building a
partition. The native test's original prefix counterexample also exercises this
core, without pretending the worker has switched to it.

Other passing checks cover opposite ingest orders, partitioned vs single-pass
builds, duplicate-value multiplicities, unequal sample capacities, directional
containment, 300 deterministic randomized replacements compared with complete
rebuilds, empty-partition deletion/refill, stale generation fencing, atomic
overflow rejection, snapshot ownership and concurrent replacement/read races.
Measured replacement paths rebuild 3/7/9 nodes at 4/64/256 partitions. These are
algorithmic work counts, NOT disk I/O, throughput or multi-node scaling results.

Current component limits: `k=16..8192`, at most 4,096 partitions per in-memory
tree, caller entry budget up to 1,048,576. Worst-case resident entry slots are
`(2*nextPowerOfTwo(P)-1)*k`, plus transient replacement workspace. Entry counts
are not RSS guarantees. These are prototype budgets, not acceptable final
collection ceilings; durable paged/hierarchical nodes and working-set limits
must qualify before supporting larger partition manifests. No all-fields
Cartesian discovery index is implemented here.

`Exact` means untruncated hash evidence, not a proof of input coverage, absence
of hash collisions, target-key uniqueness or semantic meaning. The support floor
is not a confidence interval. No candidate from this package authorizes a join.
Hashes are not anonymization; do not expose them to models or treat them as safe
exports merely because they are digests.

## Important skew finding: sketches alone are insufficient

A 16-value source that is entirely contained in a 100,000-value target yielded
zero source hashes below the target's cutoff at `k=256`. The core correctly
reports insufficient support, but it has not discovered that genuine join.
This is a measured limitation, not a successful recall result. Fixed-size
summaries alone cannot promise unchanged discovery availability at arbitrary
population-size ratios. Intersection error also depends on population skew,
as explained by [Apache DataSketches](https://datasketches.apache.org/docs/Theta/ThetaAccuracyPlots.html).

Qualification must therefore include resource-bounded adaptive refinement:
larger summaries where justified, and/or targeted native membership and duplicate
checks for sampled source keys on candidate target fields. Evaluate value-bucket
refinement where whole-field samples lose support. A shared-sample posting index
alone must not hide skewed joins with zero shared retained hashes. Field/context
candidate routes and explicit user declarations remain necessary alternatives.
Exhausted evidence is a visible unresolved relationship, never proof of absence.
Supported-query availability must be measured separately from answer exactness.

## Next integration work — do not repeat isolated core tuning

Follow-up status: [durable checkpoints](NATIVE_RELATIONSHIP_CHECKPOINTS.md) and
[adaptive range aggregation](NATIVE_ADAPTIVE_RELATIONSHIP_RANGES.md) implement
write-bound generations, autonomous rebuilds and durable range topology within
each root. Items 1–2 below are no longer wholly unimplemented; remaining work is
field partitioning and complete collection-level manifests, not another isolated
in-memory tree. Candidate indexing/refinement and integrated accuracy/scale
qualification in items 3–4 remain open.

1. Bind partition summaries to native visibility generations and complete bounded
   partition/field reads. Persist versioned summaries and a fixed-layout manifest
   in the existing metadata plane. Reject incomplete/type-conflicted coverage;
   define type changes and repartitioning as explicit generation transitions.
2. Use the existing background worker to rebuild dirty partitions automatically.
   Fence concurrent mutations, coalesce repeated changes, handle restart/retry,
   and publish only complete generation-consistent evidence. Do not mark stale
   old summaries fresh on a failed rebuild. Bound field working sets, read bytes,
   queued work and native execution time; do not retain every JSON scalar in PG.
3. Add indexed candidate proposals and skew refinement without all-field pair
   enumeration. Calibrate uncertainty/precision/recall on independently defined
   relationships, negative fields, unequal populations and schema drift. Keep
   approval and query contracts unchanged; summaries rank evidence, not meaning.
4. Exercise that path through `AskDiscovered`, exact query oracles, simultaneous
   writes/reads and added capacity before replacing the prefix sampler. Include
   worker death, generation drift, replacement and explicit deletion.

Verification: race-enabled `internal/relationshipsketch` and `internal/jsonprofile`
tests pass; the native module's relationship-evidence and prefix-counterexample
tests pass under the race detector; `go vet` passes for both core packages.
No hosted calls or Docker changes were needed. Native database integration gates
were NOT rerun or credited in this component-only follow-up.
