> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded, mergeable collection metadata

Date: 2026-09-19

This extends [automatic slice profiling](AUTOMATIC_COLLECTION_PROFILING.md).
Implemented: an immutable Go merge-state codec, a bounded 16-child aggregation
operator, and automatic persistence/invalidation of private leaf evidence in the
distributed candidate. No new product, service, model dependency or raw-data
embedding is added. The subsequent [durable catalog](DURABLE_COLLECTION_CATALOG.md)
now adds automatic parent scheduling and bounded collection-scoped retrieval.
The generic end-to-end LLM query is still not implemented in this candidate.

## Why this matters to the product

An LLM should retrieve a bounded set of collection/field cards, not all underlying
slice profiles. Small parent summaries let metadata be combined hierarchically.
Adding per-slice distinct estimates would be incorrect when slices share values.
Instead, parents union compatible KMV sketches and recompute approximate distinct
estimates. Exact query answers still come from execution, not these sketches.

The merge preserves collection-scoped field IDs, structural paths, every array
ancestor, document/occurrence counts, observed type unions, format counts and
coverage. For example, `items[].name` and `items[].version` retain their common
array ancestor; metadata aggregation does not flatten away same-element semantics.
This does not itself implement correlated-array query compilation.

## Implemented contracts

`internal/jsonprofile/aggregate.go` provides:

- `Profiler.Evidence(prefix)`: an independent immutable checkpoint for a complete
  or explicitly incomplete supplied live stream at a routing prefix.
- `Evidence.EncodePrivate` / `DecodeEvidence`: versioned, canonical, bounded
  persistence with checksummed payload, exact 64-bit hash encoding and validation
  of scope, counts, fields, array ancestry, sketch capacity and sampling state.
- `Aggregate(source, prefix, children)`: replacement of one parent from exactly
  16 immediate hexadecimal child prefixes. Input order does not matter. Duplicate,
  missing, ancestor/descendant, cross-tenant/collection or incompatible-limit
  children are refused. Counter overflow is refused.
- `Evidence.Summary`: public structural evidence only. Implicit JSON serialization
  of `Evidence` fails; private hashes require explicit private encoding.

Each parent records 16 child content fingerprints, not a growing list of all leaf
sources. Field/sketch/metadata limits are inherited from the children. There is an
8 MiB hard cap on one encoded evidence object; the worker uses smaller limits.
The version binds the hashing, numeric canonicalization and sketch semantics.
The checksum detects corruption; it is not authentication against database writers.
Do not expose private hashes as anonymized samples or send them to a model.

The [value-range directory](COLLECTION_VALUE_RANGE_DIRECTORY.md) adds optional
exact string extrema to this private codec. Bounds are limited to 64 bytes each;
long values and legacy evidence disable pruning rather than being truncated.
Trusted private persistence now contains these bounded literal values; the
model-facing `Summary` remains value-free. Parent aggregation and resumed leaf
checkpoints preserve this separate evidence without using cardinality samples
to prove absence. Existing encoded-evidence caps remain enforced.

Incomplete children propagate incomplete coverage. A union exceeding field or
metadata budgets returns a refusal and no partial parent; it is never advertised
as complete. Scalar-value coverage remains separate from structural coverage.
Large/dynamic schemas will need bounded field pages and retrieval indexes, not
an ever-increasing all-fields root or silent truncation.

Replacement/deletion rebuilds the affected leaf and its ancestors from their
current children. It does not subtract from KMV or keep unioning old versions.
Old immutable nodes remain unchanged for an existing caller holding them.

## Distributed leaf persistence

The automatic worker now stores a private `merge_state BYTEA` alongside each
public slice summary. Both are bound to the same generation/snapshot/routing
version and committed in the existing result transaction. The private envelope
binds the public summary digest and each collection's evidence. The routing prefix
is resolved at the attempt's pinned route version through the existing unique
`(namespace, slice)` index, including a parent retired by a concurrent split.

Writes clear both representations in the publication transaction; splits remove
the old parent job; refused jobs have neither summary nor private state. Stale
worker results cannot replace the newer generation. Replacement does not add
private-state history rows. Raw documents are not copied into this state.

The original leaf limit was 1,024 live rows;
[incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) now replaces that
total-stream cutoff with bounded pages. Limits remain 32 collections per job,
64 fields and 128 sketch
hashes per field, 32 KiB charged metadata per collection. Public serialized output
is capped at 1 MiB and private output at 4 MiB per slice job. Exceeding either is
an explicit refusal. These are admission bounds, not measured capacity ceilings.

`ReadSliceEvidence` is internal background-worker access, not an HTTP/model route.
It reads the public/private pair in one SQL statement. Old public-only summaries
are refused for aggregation. An assigned worker automatically rebuilds one such
legacy job at a time when its pending queue is empty, using a partial index; it
does not scan all domains or require a user-triggered rewrite. A continuously
nonempty pending queue can delay this low-priority upgrade.

## Coverage and freshness responsibilities

A prefix is a storage assertion, not something inferred from arbitrary JSON. The
storage owner must provide each live record exactly once in its correct partition.
The merge operator cannot independently verify that assertion.

Empty children must be explicit evidence from a complete scan or authoritative
empty-subtree proof. A missing job, missing checkpoint, pending/refused child or
incomplete scan is **not** an empty child. Registration alone is not absence proof.

Different unchanged leaves can originate in different table snapshots. A parent
source identifies a catalog node/version; it must not relabel all those leaves as
one newly scanned table snapshot. Before publishing a durable parent, its owner
must atomically validate the selected child generations and topology. Before
using metadata for execution, the planner must validate freshness/coverage against
its admitted query view. Checksums and stable field IDs do not establish freshness.

These transactions are implemented and race-tested by the subsequent
[durable catalog](DURABLE_COLLECTION_CATALOG.md). The component fixture below
alone does not claim a current durable root under concurrent writes.

## Evidence

`go test ./internal/jsonprofile` covers codec round trips/corruption, private/public
separation, exact large numeric hashes, low-cardinality overlap, nested arrays,
incomplete children, scope/topology/limit mismatches, overflow and replacement.
Merged field evidence matches a single-pass profile of the same records.

The deterministic hierarchy component fixture has 4,096 leaf partitions:

- A leaf deletion rebuilds three ancestors from 48 child nodes, rather than
  rereading the other 4,095 leaf profiles.
- The root retains three fields and 17 hashes; its encoded private size is
  3,508 bytes after the deletion. Root counts change from 4,096 to 4,095.
- This is an in-memory fixture with a map simulating node storage, not a durable
  catalog benchmark, production throughput result or constant total storage claim.

The Docker `fileplane-profile-jobs` suite also checks private-state persistence,
invalidation, worker restart, split fencing, automatic old-summary rebuilding and
merging 16 persisted split children for 32 actual raw records. It verifies overlap
cardinality and array ancestry without rescanning raw data for the parent.
The aggregation portion runs with writers stopped; concurrent durable parent
publication is not credited by that fixture.

Saved reports in `testdata/measurements`:

- `fileplane-profile-merge-initial.json`: nine persistence/recovery check groups
  pass in 8.48 s.
- `fileplane-profile-merge-final.json`: eleven groups pass in 8.63 s, adding the
  persisted-child merge and automatic legacy upgrade. The two-collection leaf
  checkpoint is 3,404 bytes; the 32-record aggregate checkpoint is 5,033 bytes.
- `fileplane-profile-merge-admission-regression.json`: nine revision, deduplication,
  recovery and metadata-index check groups pass in 2.15 s.
- `fileplane-profile-merge-collections-regression.json`: five arbitrary-JSON,
  collection-scope, historical-read and split check groups pass in 2.49 s.

Root and nested-module tests, race checks and vet pass. A short codec fuzz smoke
test also passes; this is not a comprehensive fuzz campaign. Existing engine
memory limits and gates are unchanged. No model calls, 50-TB load or distributed
natural-language accuracy result is credited to this work.

## Follow-up implementation

[Checkpointed leaf profiling](BOUNDED_PROFILE_PAGING.md) now resumes validated
leaf evidence after byte-bounded raw reads. It does not append to aggregate
nodes or merge overlapping page sketches. Source-bound cursor and leaf state
advance together; a complete parent still requires complete current children.
The original wide-document shape passes process-death/replay comparisons against
an uninterrupted full-stream profile. Broader scan efficiency remains open.

Items 1 and the bounded selected-collection retrieval portion of item 2 below are
now implemented in [the durable catalog](DURABLE_COLLECTION_CATALOG.md). Broad
ranked discovery and field-sharded aggregation remain open.

1. Persist collection-scoped parent nodes and coalescing dirty work; rebuild only
   bounded immediate-child sets. Fence completion by child generations/topology,
   invalidate ancestors on writes/splits, and prove restart/concurrent-write safety.
   Do not hold the publication lock while merging large private states.
2. Handle collection fanout and field growth independently: indexed membership,
   bounded field pages, lexical retrieval and explicit coverage/freshness cards.
   A root that lists every collection is not an acceptable scale shortcut.
3. Connect those cards to the first generic validated relational query: declared
   or evidenced equality join, same-element filters, exact aggregate and raw JSON
   results, using both IT and commerce fixtures. Keep model input/token budgets
   separate from database scan/shuffle costs.

Measure metadata amplification, backlog/freshness under continuous mutation and
per-update ancestor work. Parent storage, placement/sharding and reclamation need
qualification alongside the existing file-plane and authority scale gates.
