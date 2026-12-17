# Change detection for standing queries

**Status:** proposal only. Not on the roadmap, not implemented, and no measurements
exist yet. Cost and effort figures below are estimates for discussion.

## Goal

Let a user register any query, including joins, arrays and aggregates, and receive
exactly the rows that were added, updated or deleted in its result since they last
looked. Delivery can be pushed (webhooks) or pulled (delta cursor). Consumers should
be able to keep a copy of their data in sync without repeatedly re-running queries
against the API.

## Requirements

- Any query the system can answer can be subscribed to, with the same exactness and
  visibility rules as a normal query.
- Push (webhooks) and pull (delta cursor) are both supported, from one source of truth.
- Cursors do not expire. A consumer can come back after any gap and get a correct delta.
- Ingestion and foreground query performance must not degrade because subscriptions
  exist. Subscription work may lag under load; it may never be wrong.
- Cost should follow how much data actually changes, not how often consumers poll or
  how large the collections are.
- Durable bulk state lives in MinIO/S3 as Iceberg/Parquet. PostgreSQL holds only small
  coordination state. Works on both the DuckDB and Aurora profiles.

## Non-goals

- Millisecond latency. Delivery is bounded by commit cadence plus processing time;
  expect seconds.
- Exactly-once delivery. Delivery is at-least-once with stable event IDs.
- Adopting an external streaming database. See "Alternatives considered".

## What already exists

- Every write goes through admission with a record ID, revision, deleted flag and
  content digest. Deletes are explicit tombstone rows.
- Each commit is an Iceberg snapshot, and the data table carries ID, revision and
  digest columns.
- Re-writing a record with byte-identical content and the same deleted state is
  already treated as unchanged and does not create a new revision
  (`internal/lakerecords/publication.go`).
- The schema worker already identifies changed files between snapshots from Iceberg
  manifests and delete files, and reads only those.
- Queries run against pinned snapshots that cleanup cannot remove.
- Query plans are typed objects (filters, `join_tree_v1`, aggregates, array scopes),
  not free text, so they can be stored and re-evaluated safely.
- The durable background runner provides coalescing, leases, fencing and per-tenant
  budgets.

## Design

### 1. Source change stream (per collection)

The changes in a commit are the data files added between two snapshots, plus the
applicable delete files. Because the data table already carries ID, revision and
deleted columns, no extra write is required on the ingest path. If reading changed
files proves too slow, the fallback is a small per-commit Parquet file of
`(commit_seq, record_id, op, old_revision, new_revision)`, written in the same commit
as the data so it can never disagree with it.

Each commit's changes are read once per collection, only for the columns that active
subscriptions reference, and shared by every subscription on that collection.

### 2. Subscription = compiled plan + result state

- **Registration.** The query is validated and stored as a typed plan. A natural
  language question is planned once; the subscription binds to the resulting plan,
  not to the prose.
- **Initial load.** The plan runs once at a consistent snapshot. The result goes out
  as paged `add` events, and the subscription stores its result state: one row per
  result key with a hash of the row content.
- **Result keys.** A single-collection row is keyed by record ID (plus array element
  path when array elements are the result). A joined row is keyed by the tuple of
  participating record IDs. An aggregate row is keyed by its group key.
- **Updates.** A separate worker pool consumes the source change stream and updates
  the state, emitting row-level deltas.

### 3. Evaluation strategies

Each plan is assigned the cheapest strategy its operators support. All strategies
produce the same output contract, so a subscription can move to a better strategy
without consumers noticing.

- **Filters (incremental).** No old record version is needed. For each changed
  record: if it is in the saved state and the new version still matches, emit
  `update` when the hash changed; if it is in the state and no longer matches or was
  deleted, emit `delete`; if it is not in the state and now matches, emit `add`.
- **Joins (incremental).** Standard delta rules:
  `Δ(A ⋈ B) = ΔA ⋈ B + A ⋈ ΔB + ΔA ⋈ ΔB`, with updates treated as retract-then-insert.
  Lookups use a shared join-key index per `(collection, key path)`, stored as
  Parquet on the bucket and cached on worker local disk. One index serves every
  subscription using that join path. This is the derived path/value layout already
  under discussion for relationship discovery.
- **Aggregates (incremental).** Count and sum update directly. Min, max and distinct
  keep per-group state.
- **Arrays (incremental).** A changed record retracts its old elements and inserts its
  new ones, using the same correlated-array rules as query execution.
- **Re-run and diff (fallback).** For any operator without an incremental rule yet:
  re-run the plan on the new snapshot and diff against the saved state. Triggered
  only when a referenced collection changes, and rate-limited per subscription.

### 4. Skipping irrelevant changes

- Subscriptions are indexed by collection, referenced fields and predicate values
  (for example `status = 'open'` maps to the subscriptions using that value).
- A change is skipped for a subscription when a hash of only its referenced fields is
  unchanged.
- Most commits should touch a small number of subscriptions even with thousands
  registered.

### 5. Output log (per subscription)

- Each processed batch appends `add`, `update` and `delete` events, labeled with the
  consistent multi-collection snapshot they reflect. Joined results are never
  half-updated.
- The log is compacted by result key, so it is bounded by result size rather than
  write volume.
- Delete events are retained until every registered consumer cursor has passed them.
  Because subscriptions are registered, the server always knows the slowest cursor.
  No TTL is needed.
- Bulk log data is Parquet on the bucket. Recent output may be buffered in PostgreSQL
  and rolled into Parquet in batches to avoid one small object per commit.

### 6. Delivery

Push and pull are two consumers of the same output log.

- **Pull.** `GET .../changes?cursor=...` returns precomputed events and a new cursor.
  This is a log read, not a query.
- **Long-poll.** The same call can wait up to a bound for new events, so consumers do
  not need to poll aggressively.
- **Webhooks.** A delivery worker reads the log with its own per-endpoint cursor.
  Payloads are signed, retries use backoff, ordering is preserved per subscription.
  An unavailable endpoint simply holds its cursor; nothing is lost, and the consumer
  can switch to pull at any time.
- Every event has a stable ID so receivers can discard duplicates.

### 7. Changes that do not come from data

Results can change without any record changing:

- relationship approval or revocation
- a new schema generation
- tenant visibility or permission changes

These are fed into the same pipeline as control events. The subscription re-binds,
recomputes, and diffs against its saved state, so consumers receive a correct delta
rather than a "resync required" error.

If the plan no longer validates (a referenced field was removed or changed type, or a
relationship it depends on was revoked), consumers receive an explicit
`subscription_invalid` event and the subscription pauses. It never goes silent and
never emits results the normal query path would refuse.

### 8. Performance isolation

- The ingest path writes nothing extra in the preferred design, or one small file per
  commit in the fallback design.
- Subscription work runs in its own worker pool on the background runner, with
  per-tenant budgets. Ingestion and foreground queries keep reserved capacity.
- When processing falls behind, delivery latency grows. Ingestion and queries are
  unaffected. The source change stream is the buffer.
- **Lazy subscriptions.** A subscription nobody has read recently stops being updated
  eagerly and catches up from the change stream on its next read. This avoids TTLs
  without spending compute on abandoned subscriptions.
- Expensive re-run subscriptions are batched over more commits under load. They get
  slower, never wrong.

## API sketch

```text
POST   /v1/subscriptions
       { "plan": {...} | "question": "...",
         "delivery": { "webhook": { "url": "...", "secret_ref": "..." } } }
    -> { "id": "sub_...", "cursor": "c_...", "status": "initializing" }

GET    /v1/subscriptions/{id}/changes?cursor=c_...&wait=30s&limit=1000
    -> { "events": [
           { "id": "...", "op": "add|update|delete", "key": {...},
             "row": {...}, "snapshot": "..." },
           { "id": "...", "op": "subscription_invalid", "reason": "..." }
         ],
         "next_cursor": "c_...", "more": false }

GET    /v1/subscriptions/{id}          -> status, lag, strategy, last error
DELETE /v1/subscriptions/{id}          -> releases state, logs and indexes it alone used
```

The initial load is delivered through the same `changes` endpoint as `add` events,
so consumers use one code path for both bootstrap and ongoing sync.

## Cost model (estimates, not measured)

Example workload: 10 million records, 1 million changes per day, 1,000 subscriptions
averaging 100,000 result rows.

- **Ingest overhead:** about zero, or under 1% of written bytes with the fallback
  change file.
- **Reading changes:** about 4 GB per day, read once per collection; roughly a minute
  of CPU per day.
- **Filter evaluation:** a few million microsecond checks per day after the
  predicate index; seconds of CPU.
- **Joins:** one index lookup per changed record. The real cost is output fan-out
  (one changed device joined to 500 software rows emits 500 rows), which any change
  feed must emit.
- **Re-run fallback:** the expensive case. A 2-second query on a collection that
  commits every 10 seconds costs about 20% of a core per subscription. This is why
  the fallback is rate-limited and why incremental operators matter.
- **Storage:** subscription state about 50–100 bytes per result row (about 10 GB for
  the example); join indexes about 80 bytes per record per join path; output logs
  bounded by result size; PostgreSQL in kilobytes to megabytes.
- **Infrastructure:** one or two small worker instances for the example. Output
  batching must be designed in from the start to avoid excessive S3 PUTs.

For comparison, 1,000 consumers each re-running a 2-second query every minute keep
about 33 cores busy permanently. With a change feed, a poll is a log read.

## Scale considerations

- Cost follows change volume and output fan-out, not total data size.
- Byte-identical re-writes are already no-ops. Upstream API responses that include
  volatile fields (retrieval timestamps, request IDs) will look changed on every
  pull unless those fields are excluded or normalized at ingest.
- Hot join keys can produce very large deltas from a single change.
- Collections that commit at very different rates make consistent multi-collection
  cuts harder; the processor must pick cuts that every joined collection has reached.

## Phases

Phases 1 and 2 establish the external contract, and that contract does not change
afterwards. Later phases only make evaluation cheaper.

1. **Core contract.** Subscription registry, source change stream from snapshot
   diffs, saved result state, re-run-and-diff evaluation, output log, pull cursors
   and long-poll. Estimated 3–5 weeks.
2. **Webhooks.** Signing, retries, per-endpoint cursors, failed-delivery handling.
   Estimated 1–2 weeks.
3. **Incremental filters and the predicate index.** Estimated 2–3 weeks.
4. **Incremental joins.** Shared join-key indexes, consistent cuts, retractions and
   fan-out. Estimated 4–6 weeks; the hardest phase.
5. **Aggregates, arrays and control-event re-binding.** Estimated 3–4 weeks.

Qualification work is added to every phase.

## Acceptance tests (proposed)

- **Exactness.** For randomized write sequences, applying a subscription's emitted
  deltas to its initial result equals a fresh full query at the same snapshot, for
  filters, joins, arrays and aggregates.
- **Isolation.** Write throughput and foreground query latency with N active
  subscriptions stay within a fixed bound of the no-subscription baseline.
- **Durability.** Worker crashes and restarts during processing produce no lost or
  wrong events; duplicates carry the same event ID.
- **Delivery.** A webhook endpoint that is down for an extended period receives every
  event in order after it recovers, and can switch to pull without loss.
- **Long gaps.** A cursor left unread across many commits and compactions still
  receives a correct delta.
- **Control events.** Relationship revocation, schema change and permission change
  each produce a correct delta or an explicit `subscription_invalid`, never stale
  results.
- **Cost.** CPU per commit, S3 PUT/GET counts and storage growth are recorded for a
  frozen workload.

## Alternatives considered

- **Re-run on every poll.** Simple, but cost scales with poll frequency and query
  size; this is the load the feature is meant to remove.
- **Delta tokens that pin old snapshots.** Simpler than a full design, but every
  outstanding token blocks cleanup and needs a TTL.
- **External streaming database (Materialize, RisingWave, Feldera).** Requires a
  second stateful copy of the data streamed into another service, and does not know
  this system's relationship authority, array correlation or visibility rules.
  Because the plan vocabulary is bounded, incremental evaluation over our own typed
  plans is more tractable.
- **Iceberg v3 row lineage.** Could provide row-level change identity natively, but
  the current contract is Iceberg v2. Worth revisiting if the contract moves to v3.

## Open questions

- Should a subscription's rows carry the full raw record, selected fields, or only
  keys with a separate fetch?
- Per-tenant limits on subscription count, result size and re-run budget.
- Whether subscriptions to natural-language questions should re-plan when the
  catalog changes, or stay bound to their original plan until invalid.
- Where the join-key index lives relative to the existing field-value derived tables,
  and whether they can be the same structure.
- Webhook security model: secret storage, endpoint verification, egress controls.
