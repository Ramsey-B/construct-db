> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Indexed collection discovery

Follow-up: [published schema views and discovery-to-query planning](PUBLISHED_DISCOVERY_PLANNING.md)
now keep metadata discovery available during pending profiling, with explicit
freshness/version checks and guarded execution. The strict live-search contract
below remains available. The revised four-call live run passed IT through exact
execution but failed commerce discovery (one of two cases); broad reliability is
not established.
The same follow-up now adds index-grounded component feedback after failed
compound hints. Local commerce replays and a 100,000-entry metadata-work ladder
pass. The subsequent 2026-09-25 live run passed both development cases in five
calls and exercised commerce grounding; it does not qualify general or
large-catalog live accuracy.

2026-09-24. Internal Go boundary in the isolated collection candidate, not a new
HTTP endpoint or completed natural-language planner. No new service, dependency,
embedding pipeline or hosted model call is required.

## Purpose and contract

[Scope-first retrieval](SCHEMA_PRESSURE_ACCURACY.md) fixes field crowding once the
right scope is supplied. The new `Plane.SearchCatalogCollections` finds candidate
collections using structural-field terms, without reading the whole catalog.
For example, `software` AND `version` can locate candidates; the existing
`ReadCatalog` method can then supply detailed field cards for those collections.
Lexical overlap never proves a relationship or authorizes a join.

Requests contain a trusted tenant and one to eight distinct lowercase terms of
at most 64 UTF-8 bytes each. Terms match anywhere in the same collection schema,
not necessarily in the same field or array. This is a discovery probe, **not a
record predicate or a natural-language question parser**.

The caller must already have whole-tenant authorization in that namespace. The
model cannot grant itself tenant access. Collection-restricted principals and
cross-domain discovery are not supported by this internal boundary.

Responses contain at most 16 candidate identities with root generations and
incarnations, a digest, a multiple-candidate signal and logical work counters.
Encoded responses are capped at 32 KiB. No raw records, field summaries, scalar
samples or private sketches are fetched by search.

`lexical_complete` means all exact lexical matches among tracked, covered roots
at the read snapshot—not all relevant collections for a natural-language question,
all registered-but-unprofiled collections, or all physical domains. Zero matches
cannot establish a zero data count. A unique match is not semantic certainty.
The digest is not an execution pin; downstream admission must revalidate schema
evidence and data consistency.

## Lookup bounds

1. In a read-only repeatable-read transaction, check enrollment and indexed
   coverage/split gaps for the tenant. Refuse incomplete discovery.
2. Probe `(namespace, tenant, term, collection)` postings, at most 65 keys per
   term. An exhausted list of at most 64 keys can anchor the AND search. A common
   term is never counted or fully loaded.
3. Check remaining terms through exact indexed membership for those anchor keys.
   Never intersect truncated common-term lists: that could lose the real match
   beyond their prefixes.
4. Fetch at most 16 identity cards. More results or no sufficiently narrow anchor
   returns `ErrCatalogSearchBroad`, not an incomplete top-k answer.

Maximum logical work: eight probes / 520 returned posting keys, plus seven rounds
of at most 64 membership checks. Two-second statement timeouts and a five-second
operation deadline provide additional guards, not latency guarantees. B-tree
depth, dead tuples, cache misses, network work and index maintenance still cost
resources. Actual SQL plans must be inspected; `LIMIT` alone is insufficient.

There is no BM25 ranking, synonym expansion, question-to-term selection,
description search, raw-value search or relationship inference in this slice.
Broad/common-only searches need refinement, bounded paging or explicit
multi-collection planning rather than a larger prompt.

## Automatic lifecycle

- The existing profiler/catalog worker publishes term changes in the same
  generation/incarnation-fenced transaction as each complete collection root.
  JSON path keys are decoded, split at punctuation/camel case and lowercased.
  Raw values and opaque collection IDs are never tokenized. There is no
  vendor-specific vocabulary.
- At most 256 unique terms are retained per collection. Overlong terms, term
  overflow and incomplete structural evidence refuse discovery; they do not
  reject raw writes or pretend truncated evidence is complete.
- Publication removes obsolete terms and adds missing ones. Unchanged postings
  survive value-only replacements, avoiding full index rewrites for an unchanged
  schema. The owner expression index supports bounded term replacement without
  competing with the term-seek index's collection ordering.
- Existing catalog invalidation atomically marks discovery pending. Completed
  empty roots remove their terms. Stale root publishers cannot resurrect fields.
- Existing ready roots are automatically backfilled one per idle catalog step.
  Generation/incarnation checks fence concurrent changes. Refused roots leave
  the backfill queue until new evidence arrives. Fairness under continuous
  pending catalog work remains unqualified.
- Splits and any pending/refused root currently block whole-tenant discovery in
  that namespace. This conservative coverage barrier is an **availability
  limitation**, especially under continuous ingestion—not a final scalable
  freshness strategy. Versioned published discovery views and their execution
  consistency contract remain required.

This is a metadata index, not a new storage engine. The
[native engine decision](NATIVE_JSON_ENGINE_DECISION.md) remains unchanged. The
adapter attaches to the existing experimental catalog publisher; production API,
authorization and chosen-backend integration remain open. Existing domain-wide
publication locks and wide-schema profile limits are not removed by this index.

## Tests and reproduction

Unit tests cover decoded paths, Unicode/camel case, malformed inputs and budgets.
The PostgreSQL qualification tests tenant isolation, ambiguous meanings, absence
of raw-value/opaque-ID indexing, pending/split/refused coverage, deleted fields,
stale publication, automatic backfill, mutation during backfill and atomic rollback.
It checks PostgreSQL tuple versions to ensure unchanged terms are not rewritten.

A metadata-only ladder adds 0 / 1,000 / 10,000 / 100,000 unrelated collections.
Actual plans are inspected for term probes, exact membership, coverage gaps and
selected cards. The full existing catalog qualification separately checks that
ordinary background profiling makes IT and commerce schemas discoverable without
a manual trigger. No model accuracy or populated-data capacity is inferred from
these component tests.

```sh
cd tests/fileplane
go test -race ./...
go vet ./...
```

From the repository root, with the existing local qualification services running:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_CATALOG_SEARCH=1 qualification \
  /fileplane.test -test.v -test.run '^TestComposeCatalogSearch$' -test.timeout=4m
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_CATALOG=1 qualification \
  /fileplane.test -test.v -test.run '^TestComposeCatalog$' -test.timeout=10m
```

Fresh test namespaces and failure evidence are retained. The growth fixture
inserts synthetic metadata, not 100,000 populated raw collections.

## Evidence

The [initial run](../../testdata/measurements/catalog-search-initial.log) returned exact
candidates and passed its initial checks, but plan inspection exposed a weak
gate: PostgreSQL used the owner index with namespace-only bounds, filtering
tenant/term afterward. It removed 64 unrelated entries to return 65 common-term
postings. A rare term could require much more work. That run is **not** accepted
as bounded-access-path evidence despite its test exit status.

The owner index was changed to an expression lookup, and the gate now requires
namespace, tenant and term in the posting index condition, with no unrelated
rows filtered. The [corrected run](../../testdata/measurements/catalog-search-index-fix.json)
passes all discovery checks:

| Additional collection entries | Posting keys read | Exact membership checks | Identity cards read | Response bytes |
| --- | --- | --- | --- | --- |
| 0 | 1 | 1 | 1 | 426 |
| 1,000 | 66 | 1 | 1 | 427 |
| 10,000 | 66 | 1 | 1 | 427 |
| 100,000 | 66 | 1 | 1 | 427 |

At the largest rung, the common and rare probes both use the exact primary-key
prefix; neither filters unrelated rows. Their EXPLAIN executions touched 11 and
six shared PostgreSQL blocks respectively. Exact membership touched six blocks,
the coverage check three and selected-card reads eight. These are single local
plan observations, not fleet-wide latency/cost guarantees. The ladder's elapsed
time includes broad-query refusal checks, so it is not per-query latency.

The nested file-plane module's race tests and static checks pass. No hosted-model
tests were run, and the earlier strict live-model score remains 10/12.

The [full worker regression](../../testdata/measurements/catalog-search-worker-regression.json)
passes all 19 check groups in 37.76 seconds. It verifies automatic searchable
publication for both IT and commerce data alongside the existing mutation,
crash-recovery, split, coverage and catalog-index checks. This small real-write
test is separate from the synthetic 100,000-entry search ladder.

## Next gates

1. Replace the live-tenant coverage barrier with explicit, versioned published
   discovery views, without hiding missing evidence. Measure freshness, recovery,
   reclamation and availability under combined ingestion/query load.
2. Add bounded model-driven probes and field-card retrieval, with authorization
   applied before candidates and limits. Evaluate independently authored
   questions, synonyms, common-only terms, ambiguous scopes and wrong same-typed
   fields. Keep discovery recall separate from answer scores.
3. Discover evidenced relationships separately, including namespace/cardinality
   checks, common-value false links and compound declarations. Qualify exact
   joins/aggregates on the chosen executor; lexical matches never authorize joins.
