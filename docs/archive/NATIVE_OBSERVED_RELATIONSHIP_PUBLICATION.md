> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Relationship discovery during ongoing writes

Subsequent implementation: [pinned parent cuts](NATIVE_PINNED_PARENT_CUTS.md)
let a captured parent summary finish across writes and supply a completed
historical root to observed discovery. The later
[observed range-input protocol](NATIVE_OBSERVED_RANGE_INPUTS.md) also acquires
leaf observations during writes and merges historical children without a
current-child barrier. v4 roots are never reported current, even with matching
counters. Sustained-load freshness and cost remain unqualified.

## Contract and architectural decision

Relationship discovery is asynchronous metadata, not a transactionally current
constraint on the raw database. Requiring all collection roots to be clean at
once made useful discovery inaccessible under writes. The indexed native worker
now publishes a **separate observed-evidence product** without that requirement.
The existing V2 current-evidence contract is unchanged.

An observation identifies the immutable root builds and generations actually
used, the two index runs, sequences and content fingerprints, coverage, and at
most 64 candidates. Different roots can represent different times. This is a
generation-vector observation of disjoint record populations, **not a single-time
database snapshot**. Overlap and uniqueness ratios describe the common retained
hash sample, not current population guarantees or semantic proof.

This distinction fits the product: metadata helps find plausible join paths;
approved mappings direct exact native queries over data. Cached matches are
never substituted for query rows or aggregate results. Inference alone does not
authorize execution. The new API does not put root vectors into LLM prompts.

## Automatic publication

The existing worker publishes observations automatically, with no extra service,
manual refresh step, or model call. Before publication, in the same short
repeatable-read transaction it requires:

1. The pair's initial source walk is complete, its dirty-source queue is empty,
   both event watermarks match their indexes, and content fingerprints agree.
2. Each collection has at least one observed root, no pinned target being diffed,
   and no queued field merges. All indexed fields therefore refer to the stated
   baseline vector; partially transitioned field populations are not published.
3. Source counts match and the bounded candidate cache is read consistently with
   those indexes. Schema-gap coverage is checked again, not inferred from an old
   current-manifest certification.

Raw partitions may still be pending, changed, or not yet observed. They do not
prevent this publication. Index journals, queue caps, root pins and integrity
checks remain in force. A root/header-only change can update provenance without
reprobing unchanged fields.

The control database retains one observation per enrolled directed collection
pair, capped at 1 MiB: at most 256 headers per side and 64 candidate cards. It does
not retain raw-history snapshots. Each observation is self-contained; publishing
one does not pin another generation of field entries. Old observations are
replaced, not accumulated. Identical fingerprints do not update `PublishedAt`.
Observation publication and pair progress commit together under the pair job
lock. No collection-global raw-write lock or long-lived MVCC snapshot is added.

## Explicit APIs in the native qualification adapter

| Go operation | Guarantee |
| --- | --- |
| `RelationshipCandidates(ctx, scope)` | Existing V2: refuses incomplete or changed current manifests. |
| `ApproveRelationship(ctx, tenant, id, fingerprint, description, expected)` | Existing trusted current-evidence approval; unchanged freshness fences. |
| `ObservedRelationshipCandidates(ctx, scope)` | Returns the latest observation and status computed against current root generations in the read transaction. |
| `ApproveObservedRelationship(ctx, scope, id, fingerprint, description, expected)` | Explicit trusted attestation of semantic meaning despite asynchronous evidence. Requires the latest observation fingerprint and matching candidate/scope; not an attestation of current overlap or uniqueness. |

Observation status includes `PublishedAt`, `CurrentAtRead`, `ChangedRoots`, and
`UnobservedRoots`. `CurrentAtRead` means the observed generations match all known
roots with no pending writes in that read snapshot. It is not a promise of
currentness at response delivery, semantic correctness, or perfect sketch recall.
Publication age is **not** the age of the oldest represented data. New roots are
reported as unobserved, never treated as empty. Even an empty candidate list is
not proof that no relationship exists.

Observed approval has a distinct method rather than silently weakening the old
method. It uses the same revision/epoch mechanism, trusted description,
revocation handling and executable declaration format as strict approval.
Superseded fingerprints conflict; publication is locked against approval within
its transaction. A raw write does not revoke a semantic mapping automatically.
The subsequent query uses native execution, not the observation's cached values.
No automatic approval or production HTTP endpoint migration is included.

## What remains blocked or unqualified

This removes the globally clean-manifest requirement for **observed discovery
publication and explicit semantic approval**. Strict current-evidence access
continues to refuse stale/incomplete data by design.

It does not solve perpetually hot-root summary construction: a root whose
generation fences are continually lost may remain old or unobserved. Nor does
it guarantee a pair catches up if incoming metadata changes permanently exceed
maintenance capacity. The next liveness work needs a bounded stable input cut or
durable change replay for hot-root summaries, with delete/replacement handling,
retention/backpressure, restart tests, and measured lag under actual concurrent
raw writes. Do not call this a fresh-at-all-times snapshot solution.

Large-scale throughput, worker/resource growth, skew/crowded-value recall,
array/compound/transformed inference, production backend integration, and the
earlier unexplained actual-model wrong answer remain separate qualification
gates. No 50-TB or arbitrary-scale accuracy claim is justified by these tests.

## Regression coverage

`TestRelationshipPairDeltas` now exercises observation publication while roots
remain dirty, superseded fingerprint refusal, unchanged publication timestamps,
explicit approval/revocation, and no automatic executable mapping. Three further
rounds add/delete/re-add a relationship-bearing field while **both** collections
retain an unobserved pending root throughout. Each round compares the observation
with a full recomputation over the same indexes, and asserts strict V2 access
still refuses. These are synthetic root publications, not a saturated raw-write
benchmark or an independent semantic oracle.

`TestRelationshipObservationBinding` checks provenance validation, scope,
generation/sequence fingerprint binding and non-mutating fingerprint calculation.
The indexed native milestone uses strict approval for one fixture and explicit
observed approval for the other, then runs the same native exact-query and
revocation controls. It remains a scripted-provider test, not a hosted-model eval.

Verification on 2026-10-07:

- Combined native-module race suite passed in **463.323 s**, with
  `NATIVE_INDEXED_RELATIONSHIPS`, `DORIS_INDEXED_RELATIONSHIPS`,
  `NATIVE_RELATIONSHIP_COLLECTION`, `DORIS_RELATIONSHIP_COLLECTION`,
  `DORIS_RELATIONSHIP_FIELD_PAGES`, `DORIS_RELATIONSHIP_SKETCHES`,
  `DORIS_AUTHORITY`, and `DORIS_RELATIONSHIPS` enabled.
- Pair mutation/observation checks passed in 41.06 s, including all three
  permanently-incomplete-manifest rounds and full-index equivalence checks.
  [Retained report](../../tests/nativejson/testdata/measurements/native-observed-pairs-final.json).
- Indexed native milestone passed in 131.56 s: **18 primary exact queries**,
  plus field-selection, reverse-output/array and revocation controls. One fixture
  was authorized through explicit observed approval, the other through strict
  approval. [Retained report](../../tests/nativejson/testdata/measurements/native-observed-milestone-final.json).
- The same run passed legacy discovery/query checks (75.96 s), 1,001-field indexed
  discovery (71.68 s), root-index deltas (8.62 s), field-page growth (37.68 s),
  field-page fencing (35.54 s), journal/queue backpressure (0.18 s), and forced
  publication invalidation (6.36 s).
- Core sketch race tests passed in 4.713 s; native-module `go vet ./...` passed;
  edited Go files are formatted. No hosted model call was made.

Replicated-cluster, large-capacity, and actual-model gates were not enabled.
These results demonstrate the stated local metadata/query contracts, not a
throughput improvement, a continuously fresh database snapshot, or TB-scale
answer accuracy.
