> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Scoped descriptions in native discovery

This connects optional descriptions to the native candidate's indexed collection
discovery, bounded field selection, independent intent checks and native queries.
It does not add a service, embeddings, raw-data search, or a production API cutover.

## Implemented contract

- `Authority.ReplaceDescription(ctx, tenant, card, expectedRevision, deleted)`
  creates/replaces/deletes a collection- or field-scoped note. A card contains
  collection, optional canonical bracket path, and text. Expected revision zero
  creates; later writes require the current revision. Deleted notes retain their
  revision. The collection/field must already exist in this tenant's catalog.
- Text is bounded to 2,048 UTF-8 bytes and 128 distinct words. Search uses Unicode
  words lowercased in Go, not embeddings, stemming or inferred equivalence.
- `AskDiscovered` accepts the model's `description` hint alongside exact `field`
  and `collection` hints. A description hint contains at most eight words; all
  must occur in the **same note**, not separate notes on the same collection.
- The existing PostgreSQL control store maintains scoped notes, word postings and
  per-word revision counters in one transaction. Description writes lock sorted
  word keys; ordinary JSON ingestion does not touch these tables or counters.
- Each posting list reads at most 17 entries. More than 16 matches, missing terms,
  ambiguity, incomplete schema or more than 8 KiB of selected description context
  refuses. Common words can refuse even if their intersection would be narrow;
  this deliberately bounds work instead of silently truncating candidates.
- One description hint matching multiple collections requires clarification even
  if a declared relationship connects them. A join declaration is not permission
  to choose one population from ambiguous documentation. Separate unambiguous
  hints can still identify the two sides of a declared relationship.
- Only matching notes reach field selection and both intent interpretations,
  labeled as untrusted data. The whole provider input remains capped at 32 KiB.
  A note cannot authorize a field, relation, tenant, SQL fragment or filter.
- Scope and selected note revisions are checked again after execution, before
  returning data. Per-word counters detect even a temporary new candidate that
  was added and deleted during planning. Comparing final search hits alone would
  miss that case. Failure clears the query result.

The provider wrapper is request-local: parallel questions do not overwrite each
other's description context. Existing explicit-scope `Ask` and no-description
`AskDiscovered` requests retain their original planning path.

## Qualification

The existing `DORIS_COLLECTION_DISCOVERY=1` gate now also checks an opaque collection
and an opaque numeric field described as “laptops” and “charge.” It exercises sum,
count and byte-exact raw output with 100→1,000 active annotations, then 20 concurrent
replacement/read pairs. Numeric
values remain constant while epochs change; raw answers must match an entire
before/after record. This is a concurrency correctness check, not a sustained
offered-load capacity result or a changing-aggregate snapshot proof.

Controls include stale revision rejection, tenant/observed-field binding,
same-note conjunction, broad/ambiguous description refusal, edits during planning,
and adding/deleting a temporary matching candidate. The original 100/1,000-collection
scalar/array/compound-join and raw-output tests remain in the same run.

Providers are scripted. Unit tests check that command-like note text remains
labeled untrusted input, but do not prove prompt-injection resistance of a real
model. Hosted held-out paraphrases and wrong-accepted-answer checks are still needed.

The first attempt (`native-description-discovery-v1`) fails in the scripted
provider's decoding of names-only field-discovery input, before a described answer
is accepted. The provider was corrected; no query guard was relaxed.

The second attempt (`-v2`) passes the six described queries at 100/1,000 annotations
but **fails physical index qualification**. PostgreSQL uses the owner-update index
to scan the tenant's postings and filters 3,998 irrelevant rows to return two.
Limiting the returned rows did not bound physical work. The repair replaces that
owner index with an injectively length-framed owner-key expression index. Updates
still locate one note's postings; searches can no longer choose a collection-ordered
prefix from that index. Execution-plan checks require the term-prefixed primary
key index, no filter-discarded postings, and at most 17 rows. Failed attempts remain
saved; never substitute a post-hoc statistics refresh or forced optimizer setting
for this measured repair.

## Final evidence

`native-description-discovery-v3.json/.log` passes after the repair. The final
`-v4` repeats with the race detector and stronger parsed-plan assertions and
passes in 59.09 s (60.414 s package time). Both preserve all twelve original
scalar/array/compound-join/raw cases and pass 26 additional described queries,
including 20 concurrent replacement/read pairs. Revision, binding, ambiguity,
same-note phrase, mutation and transient-candidate controls pass.

At both 100 and 1,000 notes, complete provider input sizes are 869 bytes for sum,
772 for count and 761 for raw output. Each described query uses four scripted
provider calls. Raw profiling bytes and hosted-model calls are zero. The native
statement—not the provider—produces every accepted answer.

Final PostgreSQL plans use `description_terms_pkey` with no filter-discarded
postings: the narrow word reads two rows/five shared-buffer hits; the broad word
stops at 17 rows/six hits. These are warm-cache observations, not constant physical
I/O or sustained-capacity guarantees. Unlike v2, the read query no longer scans
the tenant's unrelated note postings. The term limits were not raised.

The final default race suite passes in 21.152 s
(`native-description-discovery-unit-final.log`); `go vet ./...` and formatting
checks pass. Resource inspection records no fixture OOM or restart. All earlier
failed attempts remain in `tests/nativejson/testdata/measurements/`.

Cleanup removed only this turn's disposable native container, two native volumes
and project network. Saved evidence and synthetic control metadata remain; native
test records can be regenerated. All seven original application containers are
healthy, the VM allocation was not changed, and about 29 GiB disk is available.

## Remaining limitations and next gates

This is description-assisted lexical discovery, not unrestricted semantic search.
Optional documentation is not a complete catalog of every real-world entity;
a unique documentation match does not prove complete semantic population coverage.
Incorrect notes or model interpretation can still be wrong. Independent intent
agreement is an admission check, not a mathematical proof of understanding.

Only collection and field scopes are connected in this native slice. The older
application's tenant-wide/subset description APIs remain untouched; their migration,
automatic agent proposals, conflict resolution, and a production native endpoint
are not implemented here. There is one note per collection/path, and caller-supplied
relationship declarations still authorize joins.

Tombstones/word epochs retain metadata history to prevent ABA. Their long-term
garbage collection requires an explicit watermark protocol; do not erase them to
reclaim space while requests may be in flight. Bootstrap DDL is qualification
setup, not an online production migration strategy.

Next qualify real-model paraphrase/refusal accuracy and sustained offered-rate
reads/writes with this complete discovery path and its metadata costs. Do not
combine the earlier storage-only capacity pass and these correctness checks into
a production or 50-TB qualification claim.
