> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded, resumable collection profiling

Implemented in the isolated Go file-plane candidate. This fixes the observed
wide-response failure; it does not remove the query-slice ceiling or qualify
50-TB capacity. No new service or dependency is required.

## Cause and implemented change

The previous worker requested up to 1,025 whole documents in one query. A row
limit did not bound an HTTP response page. Replaying the preserved failed slice
through the unchanged Go client produced two `Trino response byte budget`
failures and one success for the same 546 records. See
`testdata/measurements/fileplane-profile-response-diagnostic.json`. Response
grouping, not a changed answer, accounted for this observed intermittency.

The worker now reads ordered `(collection, id)` windows from its **pinned raw
snapshot**, with no OFFSET pagination. SQL selects at most 64 candidates and
returns a prefix whose combined UTF-8 collection, ID and body bytes fit 128 KiB.
This leaves room for worst-case JSON escaping and framing under the existing
2-MiB protocol-page budget. Cursor strings are quoted by the trusted compiler;
the LLM does not construct this SQL.

A short byte-packed page is not necessarily EOF. The query also returns the
bounded candidate count; completion requires exhausting a short candidate window
or a subsequent empty query. An oversized first record returns a null-body
sentinel and causes explicit refusal. It is never filtered out of a complete
profile. Raw JSON acceptance/retrieval is unchanged. This adds a conservative
**128-KiB body-plus-identity profiling limit per record**; chunked profiling for
larger individual records is not implemented.

This first implementation retained the 1,024-record/4-MiB decoded-response total
job limits. [Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) now
replaces those total limits with bounded page/evidence unions. The 32-collection
fanout, field/sketch limits, selected-file admission and eight-pin domain limit
remain. Paging is not permission to scan an unlimited physical slice.

## Recovery and correctness

One private checkpoint is attached to the existing durable attempt, not one row
per document. It contains the cursor, total rows/bytes, partial public summary
and private bounded sketches, with canonical encoding and a checksum. It is
bound to the attempt's namespace, tenant, slice, generation, raw snapshot and
routing version. The historical route prefix is validated before resumption.
Checkpoint encoding is capped at 6 MiB; its constituent public/private evidence
retains the existing 1-MiB/4-MiB limits. Hashes and cursors are not model context.

Each successful terminal page atomically advances cursor and evidence in one
token-fenced UPDATE. A crash before that update replays the same page from the
old checkpoint; after it, the next worker continues after the committed cursor.
The current worker restores validated immutable leaf evidence and merges each
new page into an independent union; routing-tree aggregates cannot be resumed as
record streams.

Pending checkpoints are not published catalog summaries. Completion uses the
existing publication/generation fence: concurrent replacement invalidates the
old result, and split retirement cannot publish old parent coverage. Unknown
query submissions still retain their pins and are not assumed terminal. Only
terminally reconciled reads may retry. Completion/refusal deletes the attempt
and checkpoint with the existing pin cleanup transaction.

## Qualification

Run the existing `fileplane-profile-jobs` mode; no manual action is needed in
normal worker operation. `fileplane-profile-pages.json` passes 13 check groups
and the unchanged memory gate. Its wide fixture contains **546 actual records /
3,414,684 raw body bytes**, keeping both copies of each 3-KiB selected/unselected
string from the failing shape. It does not use the narrowed growth fixture.

The first checkpoint contains 20 records and occupies 7,379 bytes. After real
process death at that checkpoint, the worker resumes automatically. Final public
summaries and encoded private sketches exactly match a separate uninterrupted
profile of the original input. No attempt or reader pin remains afterward.
The suite also covers an oversized-record sentinel, publication rollback,
replacement, deletion, unknown submissions, split fencing and worker startup.
`fileplane-profile-pages-final.json` additionally passes loss of a terminal page
before checkpointing it, checking replay against the same independent full-stream
reference. Both the committed first page and replayed next page are counted once.

`fileplane-profile-pages-catalog.json` passes all 17 catalog check groups with
the paged worker. These include stale parent rejection, nested splits, explicit
incomplete coverage, deletion/recreation and bounded selected-catalog retrieval.
The engine lifetime memory peak remains 91.71% against the existing 95% gate,
without restarting engines. Root tests/vet and nested race tests/vet pass.
`fileplane-profile-pages-relational.json` also passes all nine projected
relational check groups: counts, joins, same-element arrays, historical raw
hydration, split/rebuild compatibility and incomplete-coverage refusal.
No LLM calls or new natural-language accuracy result are claimed.

## Remaining scale work, in order

1. **Profile scan efficiency and wider individual records.** Keyset result paging
   bounds transport and retained state, but may rescan/sort admitted files on
   every page. Measure engine input, page count, checkpoint/WAL bytes and backlog
   under concurrent writes. Prefer immutable-file/row-group work units with
   bounded resumable traversal before increasing per-job budgets. Preserve
   delete application, exact source coverage and the same failure tests.
2. **Replace all-slice query enumeration with a source-bound pruning directory.**
   The first directory and conservative string ranges are now implemented
   (see follow-up below); admission still limits execution to 16 retained slices
   and bounded manifests. Reusing sampled cardinality sketches to prove absence
   would be incorrect. Extend range/coverage qualification with bounded parent
   fanout, tied to publication generations and immutable reader roots. Stale,
   absent or incomplete nodes mean unknown, never absent. An update introducing
   a new match must invalidate every applicable exclusion before publication;
   deletes may leave loose bounds until safe rebuilding. Historical readers must
   retain their old directory. Measure nodes/files opened while total leaf count
   grows and selected work stays fixed. Do not just increase `LIMIT 17`.
3. **Bounded multi-domain planning and distributed execution.** Pin a source
   vector with explicit freshness semantics and ownership generation. Do not
   call independently captured domain snapshots one globally atomic snapshot.
   Selective queries should traverse bounded directory branches; broad queries
   need costed asynchronous execution with bounded scheduling and engine-side
   joins/aggregation. Do not sum per-domain distinct counts or concatenate
   locally joined answers when keys can cross domains. Keep IDs and intermediate
   results out of model context; preserve scoped identity and raw hydration.

The subsequent [collection-membership directory](COLLECTION_QUERY_DIRECTORY.md)
implements the first part of item 2 using existing exact catalog nodes. It admits
a sparse selected scope beyond 16 total tenant routes without increasing the
16 selected-member cap. [Private value ranges](COLLECTION_VALUE_RANGE_DIRECTORY.md)
now prune before that cap, passing selective queries with the queried collection
in all 31 routes. [Physical query spaces](PHYSICAL_QUERY_SPACES.md) now implement
the first bounded unit of item 3. Automatic hot-domain growth and broad multi-wave
execution remain **unimplemented**.
Gate further scale claims on populated 16/256/4,096-
slice fixtures, cross-boundary joins, overlapping-range negative controls,
concurrent moves/updates, pinned historical results and explicit work budgets.
