# ConstructDB

Engineer briefing. This is the same explanation as `ConstructDB.pptx`: what happens
when JSON arrives, where it goes, how a question is answered, and why the system
is shaped this way.

[northstar.md](northstar.md) is the product intention. [ARCHITECTURE.md](ARCHITECTURE.md)
maps the components. [STATUS.md](STATUS.md) records what is proven.
[ROADMAP.md](ROADMAP.md) is the core product work queue;
[UI_ROADMAP.md](UI_ROADMAP.md) is the separate UI-host/frontend queue. This file
is not another plan.

## The promise

Callers write JSON into collections and supply the record IDs. Devices, users,
and software are the motivating examples: an Intune devices collection, an Okta
users collection, an Intune software collection. The original document stays
retrievable. ConstructDB builds a queryable structure beside those bytes, plans
each question from metadata, and executes it on a snapshot.

The result is the original records, an exact aggregate, or a refusal.

Four moves carry that promise:

1. Keep the bytes. Original JSON is the record.
2. Construct columns. Typed fields exist for execution.
3. Plan from metadata. Language comes in. The corpus stays put.
4. Execute on a snapshot. The engine returns the answer.

## The problem

JSON is easy to store and hard to answer exactly.

A document store accepts any shape. Exact questions then depend on indexes
declared ahead of time, or on scanning every document. Nested arrays and
drifting keys make joins and counts brittle.

Flattening on the way in wants a schema before the JSON is known. Key case,
number spelling, and array grouping get normalized away. The row you query is a
different object from the upload.

Asking a model to read the corpus can sound sure. A model cannot pin a snapshot,
keep every field, or stand behind a count. Cost grows with the data, and a
missed row looks like a real zero. Embedding terabytes to answer a question is
the same trap.

ConstructDB splits those jobs. Storage keeps the bytes. Constructed columns
serve the engine. The model only plans.

## What happens when JSON arrives

Each call replaces the whole record or deletes it. Callers identify a record so
the same device, user, or software item can be deduplicated and updated. The
write has five steps.

1. **Admit.** Tenant, collection, and record identify the write. The exact bytes
   wait in a durable queue with a new revision. The batch is durable here. It is
   not queryable yet.
2. **Profile.** Paths, types, nulls, and arrays are recorded. The evidence is
   bounded. The stored JSON stays as uploaded.
3. **Project.** A small set of typed columns is added to that same row. SQL names
   come from a stable registry, so a caller key is never pasted into a column name.
4. **Publish.** Parquet files are written to the bucket. One Iceberg commit makes
   the whole batch visible together.
5. **Receipt.** Another read compares the stored bytes. A match acknowledges the
   write. A retry of the same operation resolves to the same receipt. Different
   bytes under that operation conflict.

Acknowledgement means the new snapshot was read back and the bytes matched.
Until that check passes, the batch is durable and invisible to queries. A failed
or conflicting batch publishes no rows.

## Where it goes

Three homes, one corpus.

**Object storage** is the corpus. MinIO on premises, S3 on AWS. Parquet files
hold the rows. Each row stores the original JSON bytes and the typed columns.
Files are immutable. A new write adds a snapshot. Buckets are the durable copy
because the collections are expected to get large, and query-node disks are
cache and spill.

**The Iceberg catalog** holds pointers: the current snapshot, the schema, and
the file list. A commit is atomic. Readers see the previous complete batch or
the next one. The catalog database keeps those pointers.

**The control database** is PostgreSQL bookkeeping: the queue, revisions,
receipts, maintenance jobs, and read pins. Pending bytes stay only until the
snapshot is verified. After that, this database holds receipts, jobs, and pins.

DuckDB on premises, and Aurora on AWS, open the catalog and read that snapshot
from the bucket. The control database coordinates the work. Answers are read
from the files. Aurora is a reader profile. Ingestion and maintenance stay in
the Go layer on either deployment.

## One row

Each collection is its own Iceberg table. Identity, the original JSON, and the
constructed columns commit together.

| Piece | Role |
| --- | --- |
| `tenant_id`, `collection_id`, `record_id`, `revision` | Caller identity. Revision order survives deletion. |
| `raw_bytes` | Exact UTF-8 JSON, including whitespace, key case, and number spelling. |
| Typed columns | A constructed value when coverage for this snapshot says the field is exact. |
| Correlated arrays | Fields on one element stay together. Sibling arrays are not crossed. |
| Coverage | Per field: exact, null, missing, mismatched, or still required from the raw JSON. |

Typed values and raw bytes land in one snapshot, so each column matches the
document it was built from. Record results read `raw_bytes` and check a digest,
so the caller gets the uploaded document. Unselected paths and mixed types stay
on the JSON. A column missing from an older file still has to be read from those
bytes. Numbers are not coerced to floats.

Projection is a bounded optimization, on the order of the fields execution can
use directly. It is not a claim that every key has become a column.

## Schema and relationships

The profile is the start of the schema, not the whole product. For each
collection the intended metadata is closer to an OpenAPI description of the
observed JSON: which fields exist, their types, array ancestry, a bounded sample
of values, and recognized formats such as an ISO date or a UUID inside a string.
Cardinality matters. A field that is almost unique behaves differently from a
field with a handful of repeated values.

That schema describes one collection. Relationships come from comparing fields.

When two fields in different columns share values, that overlap is evidence of a
relationship. The strength depends on how much of each field overlaps and on the
cardinality. High overlap on high-cardinality values, such as the same user id
appearing on Intune devices and Okta users, is a strong candidate. High overlap
on a low-cardinality value, such as a status flag, is weak. Shared values are
evidence. They are not, by themselves, the business meaning of a join.

Some relationships cannot be found that way. Devices and software may join only
after a CPE is built from several fields. A caller can declare that relationship
and the fields it uses. A background exploration pass may also look at the schema
and a bounded sample, propose the same kind of note, and attach context to
fields. Callers can add that context themselves. Generated notes and caller
statements stay distinct. A proposal becomes an executable relationship only
after it is approved as explicit typed operators. Free text is context for the
planner. It is not SQL.

The model then reasons over schemas, cardinality, descriptions, and relationship
evidence. It does not reason over the terabytes.

## What happens when someone asks

The question is natural language. SQL is produced only inside the server.

1. **Pin.** Capture the published snapshot of each collection in the question.
   That cut stays fixed for the answer.
2. **Select.** Load schema, coverage, descriptions, and relationship evidence.
   The documents stay in the bucket.
3. **Validate.** Take an intent only from the server allowlist. Check joins,
   array ancestry, types, and bounds.
4. **Execute.** DuckDB or Aurora runs the plan on the pinned cut. Covered fields
   use columns. Other fields use the raw JSON.
5. **Return.** Original records come back after a digest check. Aggregates come
   back as numbers. Gaps come back as refusals.

The pinned snapshot is the whole world for that question. Covered fields run as
typed columns. Any gap uses the original bytes, or the question is refused. An
empty list means the plan ran and matched nothing.

A count of parent records uses distinct parents. Unnesting an array does not
inflate the count.

## One question, two collections

A caller has uploaded Okta users and Intune devices, with caller-supplied IDs so
each user and device upserts in place.

The device document still contains its original bytes, including whatever
spelling and nesting the source system used. A later read returns those bytes.

The question: which devices belong to this user?

Metadata in the prompt:

- `okta_users.id` is a string with high cardinality.
- `intune_devices.userId` is a string with high cardinality.
- Overlap evidence says the two fields share many values.
- Any caller note about what those ids mean is included as context.

The plan the server can run is an equality join on those fields, filtered to the
requested user, returning the original device records. The count of devices is a
count of device records.

If the used field is covered on that snapshot, execution uses the typed column.
If it is missing or mixed, the same predicate reads `raw_bytes`, or the question
is refused. A missing column is an uncovered field.

A software question that depends on a CPE does not invent that join from overlap.
The planner can use it when a caller, or an approved exploration proposal, has
declared the transformation. Until that declaration exists, the honest result is
that the relationship is not available.

## The model plans. The database answers.

The prompt is metadata: schema, field coverage, cardinality, descriptions, and
relationship evidence. The documents stay in the bucket. The bound is
intentional.

The server owns authority. The model may propose an intent inside the allowlist.
It cannot supply SQL, file paths, snapshot ids, or a relationship the server did
not record.

A short prompt can still scan. Token limits do not make a join or an aggregate
free. A small plan can read a large snapshot. Execution cost is counted on its
own.

Incomplete means refusal. Ambiguity, mixed types, uncovered fields, and
unsupported shapes return an explicit refusal. An empty list is reserved for a
plan that ran and matched nothing.

No vector index sits on the answer path. Exactness comes from execution.

## Writers publish. Readers hold a cut.

Reads and writes proceed together. The snapshot and the receipt carry correctness.

**Writers.** One batch is in flight for a collection. If the commit response is
lost, recovery reads the catalog and finishes that same batch. A retry resolves
to the original receipt. Different bytes under the same operation conflict.

**Readers.** The question captures the published snapshots and keeps them. A
later write leaves that answer unchanged. Writers keep publishing. Collections
in one question share a compatible cut. Each collection still commits on its own.

**Cleanup.** Compaction writes new files and a new snapshot. A snapshot a reader
still holds is kept. Physical deletion names one obsolete object version, then
checks that the version is gone. Files for a pinned cut stay.

## Why the system is shaped this way

| Choice | Why |
| --- | --- |
| Files in a bucket | Query nodes can be replaced. The durable copy lives in the bucket. Node disks are cache and spill. |
| Iceberg snapshots | Readers hold a stable cut while the next batch commits. Writers publish without a table-wide lock. |
| Original bytes in the row | The document returned is the document uploaded, including key case and number spelling. |
| Typed columns beside them | Filters, joins, and aggregates use real types when that snapshot covers the fields. |
| Derived schema and overlap evidence | The model can see structure, formats, cardinality, and candidate relationships without the corpus. |
| Caller and explorer context | Constructed relationships, such as a CPE, can be declared when shared values are not enough. |
| One Go semantic layer | Identity, inference, validation, receipts, and results stay in one place across engines. |
| DuckDB here, Aurora on AWS | Both read the same files. Ingestion and maintenance stay in Go on either deployment. |

## Where this stands

The lake path is tested on MinIO, Iceberg, and DuckDB: exact bytes, replacement
and delete, snapshot queries, joins, correlated arrays, aggregates, and recovery
after a lost commit.

Still ahead: the public API on this path, the model planner wired to it, the
full schema and relationship catalog, caller-declared transformations, background
exploration, and the same contract run on Aurora.

Those gaps are tracked in [ROADMAP.md](ROADMAP.md). Schema, overlap evidence,
declarations, and natural-language results are P3. Optional exploration is P7.
