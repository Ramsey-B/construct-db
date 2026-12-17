> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Freshness-checked evidence reuse and bounded candidate selection

Follow-up to [collection-wide field evidence](NATIVE_COLLECTION_RELATIONSHIP_EVIDENCE.md).
The existing comparison method now reuses merged field summaries after checking
current collection manifests. A new bounded selector uses shared value hashes
to propose field pairs, including differently named fields. No new service,
dependency, database table, write lock, or worker flag is introduced.

At this stage, reuse/selection did not replace the autonomous prefix-sampled
publisher. The subsequent [indexed-discovery implementation](NATIVE_INDEXED_RELATIONSHIP_DISCOVERY.md)
now provides shared durable collection indexes and autonomous publication for
enrolled scopes. The contracts and measurements below describe the reuse layer.

## Reuse contract

Each constructed `Authority` owns an in-process LRU pool capped at 128 entries
and 8 MiB of accounted payload/key/overhead bytes. Authority copies share the
same pool pointer; no mutex is copied. Independent processes/authorities have
independent pools. This is an accounted retention limit, not measured RSS.

Keys bind namespace, tenant, collection, canonical path and **complete manifest
version**, including absent roots. Every comparison still reads both manifests
inside one short repeatable-read transaction before consulting the pool. Dirty,
pending, untracked or changed roots refuse/recompute as before. No TTL,
remembered generation, or successful previous query substitutes for this check.

Only successfully merged, validated immutable fields enter the pool. Partial
reads, timeouts, absent-field lookups and budget failures do not. Unsupported
fields may be cached as explicit quarantine evidence. Inserts/returns copy the
encoded sketch so caller mutation cannot poison a later result. No pool lock is
held during database work. Old generations can coexist until ordinary eviction;
they cannot satisfy a newer manifest key.

The result remains snapshot-consistent, not necessarily newest at return time.
An old-snapshot reader may populate an old-version entry after a write; a new
reader will not use it. Previously validated immutable summaries may outlive
retired root rows safely. Out-of-band mutation of an immutable build without
advancing its manifest violates the storage protocol: this cache is **not** an
auditor of arbitrary database corruption. Cold decoding retains its integrity
checks; cold-corruption tests use a separate authority.

`EntryBytes` and `RootsRead` now report actual cold field-entry work;
`HeaderBytes` still reports fresh manifest reads, and `CacheHits` reports reused
fields. Semantic fingerprints exclude those cost counters and use a versioned
envelope, so warming the cache cannot change evidence identity. These private
fingerprints are not production API/authentication tokens.

## Bounded candidate selection

`SelectCollectionRelationshipCandidates(scope, leftPaths, rightPaths, expected)`
accepts one supplied schema/exploration batch of one to eight distinct paths on
each side. It sorts paths, checks both manifests in the same snapshot, and loads
each field once using the shared pool. Missing requested fields refuse the batch;
they are not silently dropped. Its limits are a 15-second deadline and 32 MiB of
decoded cold field-entry bytes. A budget failure returns no partial candidate
list; successfully completed fields may remain cached for later work. Driver
buffering/network prefetch are not included in that decoded-byte limit.

A private inverted index maps each retained typed value hash to the bounded
right-field set: at most 8 × 256 postings. Left hashes nominate pairs sharing
evidence, instead of calculating overlap for every field pair. Names do not need
to match. Boolean/array/type-conflicted fields remain quarantined, and integer
values are not treated as strings.

Routed pairs use the same directional hypothesis thresholds as the earlier
prototype: sufficient common-cutoff support, at least 80% left containment and
at least 95% target uniqueness. Repeated source values are allowed for
many-to-one relationships. These thresholds are **heuristics, not calibrated
confidence or semantic join authority**. Counts/ratios remain explicitly
sample-based when truncated. The result contains hypotheses and their evidence;
it does not auto-approve, persist to the existing candidate catalog, or execute
a join.

`UnroutedPairs` includes incompatible, quarantined and no-shared-hash pairs.
It does **not** mean disproven relationships. In particular, the known
tiny-source/large-target recall gap remains. The selection fingerprint binds the
entire supplied batch as well as manifests/results; a narrow batch cannot be
represented as an exhaustive collection search.

Do not scale this primitive by walking a Cartesian product of all field batches.
The eight-path bound is a work-unit bound, not a final collection field ceiling.

## Measured progress

Initial targeted race checks passed. For the same saturated 256-roots-per-side
fixture used previously, cold comparison read **15,219,200 field-entry bytes**;
the repeated comparison read **zero field-entry bytes** and still read 124,160
bytes of current headers. The measured cold/warm comparison times were 4,184 ms
and 62 ms with race instrumentation. Those are single local runs, not latency
percentiles or a concurrent production capacity claim.

The separately authored candidate oracle supplies eight paths per side with
renamed keys, source repetition, duplicate target values, disjoint values, low
overlap, integer/string differences, a common status and unsupported fields.
It routes **5 of 64 possible pairs** and returns exactly the two expected
hypotheses. Cold entry reads were 26,399 bytes; warm reads were zero with 16
field hits and 458 header bytes. Input reordering and cache warmth preserve the
same selection fingerprint. A write into an absent root during selection keeps
the old snapshot coherent, then makes subsequent dirty-state reads refuse.

The native test additionally exercises automatic root maintenance, candidate
selection, and real replacement/deletion refresh. Unit checks cover LRU eviction,
entry/byte limits, tenant/scope/generation separation, alias protection and
concurrent access. Core routing checks cover coordination, tenant separation,
bounded hash count and immutable returned slices. Existing raw-query and
approval contracts are unchanged; no hosted-model evaluation is enabled.

## Remaining work toward the mission

1. **Durable automatic routing/publication.** Build resumable field work over the
   existing schema catalog. Maintain version-bound shared-hash postings and
   explicit coverage/freshness state so an indexed lookup proposes field pairs
   without a global field Cartesian product. Bound frequent-value fanout and
   report incompleteness, not false absence. Feed selected current evidence
   through the trusted approval/navigation/query path. The background worker
   must discover/refresh this work automatically; no user-provided join pairs or
   manual trigger should be necessary for ordinary scalar inference.
2. **Cold/change-heavy cost.** Reuse does not reduce cold aggregation or summary
   storage size. Any root change currently changes the entire collection token,
   even for unrelated fields. Persistent/compact summaries and finer-grained
   invalidation need protocol and cost tests before claiming efficient sustained
   ingestion. Pool eviction, restart and independent replicas cause cold misses.
   Simultaneous cold misses are not coalesced; multi-tenant fairness and global
   background admission are not qualified by this local pool.
3. **Availability and recall.** A dirty root still blocks the collection's current
   comparison. Skewed populations need targeted membership/refinement; insufficient
   evidence is safer than a wrong answer but is not sufficient product coverage.
   Arrays, large records and transformed/compound keys retain their prior limits.
4. **Integrated scale and actual-model accuracy.** Run discovery → approval →
   query with held-out oracles during sustained reads/writes and added capacity.
   The previously unexplained wrong accepted model answer remains unresolved.
   These component tests do not qualify 50 TB, thousands of concurrent users,
   or general answer accuracy.

## Final verification

The full native `go test -race ./... -count=1` run passed in **194.863 seconds**
with `NATIVE_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_COLLECTION`,
`DORIS_RELATIONSHIP_FIELD_PAGES`, `DORIS_AUTHORITY`, and `DORIS_RELATIONSHIPS`
enabled. This covers new cache/selection tests and existing write/recovery,
wide-field growth, paged-summary and scripted answer regressions. Replicated
cluster gates and hosted-model gates were not enabled in this run. Core sketch
race tests passed in 4.902 seconds; core/native vet and formatting checks passed.

The final saturated race comparison measured 3,927 ms cold and 58 ms warm, with
the same 15,219,200-to-zero field-entry byte reduction and 124,160 header bytes
on both paths. Eight simultaneous warm readers also returned identical semantic
fingerprints, two field hits each and zero field-entry reads. Cancellation still
refuses even when the evidence is cached. These eight readers are a correctness
check, not a sustained concurrency or capacity benchmark.

A separate non-race run passed both PostgreSQL tests in 2.623 seconds; its cold
and warm saturated comparisons took **263 ms and 7 ms**. These remain single
warm-local measurements, not a production latency promise.

Retained reports:

- [Final saturated reuse and physical query plan](../../tests/nativejson/testdata/measurements/native-reused-evidence-final.json).
- [Independent candidate-selection oracle](../../tests/nativejson/testdata/measurements/native-candidate-selection-final.json).
- [Native writes, selection and invalidation](../../tests/nativejson/testdata/measurements/native-reused-evidence-native-final.json).
- [Non-race cold/warm check](../../tests/nativejson/testdata/measurements/native-reused-evidence-nonrace.json).

Synthetic PostgreSQL contract-test rows were cleaned by the tests. The disposable
Doris fixture and two test-data volumes were removed; their contents are
regenerable from Compose/tests, not retained native data. Existing application
containers and reports were preserved.
