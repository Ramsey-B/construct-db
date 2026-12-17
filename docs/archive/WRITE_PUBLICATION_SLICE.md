> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Isolated durable write / publication slice

Date: 2026-09-09

Status: implemented in `internal/authority` for architecture qualification. Not
wired into `/v1`, not a replacement deployment, and not completion of the production
architecture gates. The existing application remains unchanged.

## What is implemented

The Go PostgreSQL driver is pinned to `github.com/jackc/pgx/v5 v5.7.6`, compatible
with the existing Go toolchain. DuckDB and extension versions remain those used by
the isolated architecture image. No message broker or additional database product
was added beyond the already selected PostgreSQL/DuckLake/MinIO candidate.

One explicitly created PostgreSQL namespace and one matching DuckLake catalog form
an ownership domain. The binding is checked on reopen/activation; missing state
is not silently re-created. Migration and normal opening are separate operations.

| Operation | Implemented behavior |
| --- | --- |
| `Store.Write` | Canonicalized JSON, complete replacement, explicit delete/tombstone, resurrection, optional expected revision, tenant-local atomic batches and stable retry receipts. |
| `Store.Next` | Reads only the next unacknowledged committed batch; validates its hash and sequence. |
| `Publisher.Acquire` | Allocates a durable epoch and activates a transactionally conflicting fence in the lake. |
| `Publisher.Publish` | Publishes at most one entire batch, checks replay evidence, commits current records/progress/marker/fence together, then acknowledges PostgreSQL. |
| `Publisher.PublishWindow` | Bounded multi-batch publication and atomic acknowledgment, with original hashes/markers retained. Now used by the supervisor; see [capacity qualification](CAPACITY_QUALIFICATION.md). |
| `Publisher.Run` | Automatically drains a configured tenant with bounded operation contexts; waits when idle and returns errors to its supervisor. |
| `Supervisor.Run` | Subsequent extension: automatically discovers pending tenants, dispatches fairly, persists retries, and coordinates standby candidates. See [supervision](PUBLICATION_SUPERVISION.md). |
| `Store.WaitPublished` | Waits for a write token's published prefix or returns the caller's deadline/cancellation error; never returns an older successful result. |
| `Read` | Returns pending canonical JSON immediately, or matches the authoritative revision/hash against a separate current lake reader with bounded retry on concurrent replacement. |

These are internal Go interfaces, **not new HTTP endpoints**. Receipt tokens are
tenant/domain-local sequence numbers, not lake snapshots and not a finalized wire
contract. Authentication and the versioned HTTP integration are still required.
`Status.Snapshot` and `Head.Snapshot` are last-publication diagnostics, not reader
leases. `WaitPublished` proves the minimum write prefix is published; a future
query endpoint must additionally select and protect a usable analytical snapshot.
It must not hand an expired historical diagnostic snapshot to the executor.

## Three commits, explicit recovery boundaries

```text
PostgreSQL transaction      DuckLake transaction           PostgreSQL transaction
head + retry + outbox  -->  fence + records + marker  -->  published prefix + eviction
       durable ACK            committed snapshot             delete outbox entry
```

There is no cross-database transaction. Writes lock a tenant's short coordination
row to order accepted commits and conserve its pending quota. They do not acquire
the publisher's mutex or a DuckDB connection. Different tenants use different
coordination rows; hot-tenant and domain capacity remain benchmark questions.

The first commit atomically updates heads, the original retry response, and the
encoded outbox event. Unchanged content and metadata reuse the revision and write
token. Equivalent exact decimal spellings canonicalize identically. Metadata
changes cause replacement; array order/duplicates, missing/null, and exact numeric
tokens are preserved using the existing canonicalizer. Observation-only changes
are authoritative PostgreSQL fields, not new content revisions.

The lake commit contains the batch marker and every changed record, including
tombstones, plus the published sequence for that tenant. A replay compares the
committed marker's content hash and does not reapply record changes. Duplicate or
mismatched evidence fails closed; the pending payload stays in PostgreSQL.

Publication now performs one set-based delete and insert per atomic input batch,
not one insert per record. The [mixed-load gate](ARCHITECTURE_QUERY_QUALIFICATION.md)
exposed per-record Parquet creation in the original implementation. The replacement
decodes the event envelope while leaving canonical payload/metadata JSON as text;
it does not cast their numeric values. Fence, progress, and marker remain in the
same lake transaction. A dedicated 64-record regression checks bounded file creation,
lossless numbers/escaping/metadata, replacements, and tombstones. Combining multiple
API batches into larger publication groups remains separate future work.

Only a successful lake commit permits acknowledgment. Acknowledgment verifies the
epoch and pending event again, advances exactly one prefix position, deletes that
outbox entry, and clears matching head payloads in one PostgreSQL transaction. A
newer head revision is never evicted while acknowledging an older revision.

The stored publication snapshot is chosen after lake commit; it may include other
committed work. Before acknowledgment, a successor can only replay that batch for
the same tenant, not publish a later sequence. A changed owner makes the old
acknowledgment fail. This is a minimum-included write-token barrier, not a claim
that the snapshot is a globally exact cut at the original write's commit time.

Write, epoch allocation, and acknowledgment explicitly request synchronous
PostgreSQL commit. This assumes PostgreSQL's normal durable server/storage settings;
it does not override a disabled `fsync` or establish replicated host-loss durability.
Commit errors can have unknown outcomes; callers retry with the same request key
or consult publication evidence instead of assuming rollback.

## Storage-enforced publisher exclusion

A lease/advisory lock in PostgreSQL alone cannot fence another database's in-flight
transaction. This slice instead makes each publisher transaction update the same
single-row `write_fence` in its lake catalog. The row stores the binding, epoch,
and a mutation serial; row cardinality and binding are checked before use.

1. PostgreSQL mints a strictly increasing epoch under durable transaction commit.
2. Activation updates the lake fence in its own transaction. The publisher is not
   active until this commits; a failed activation leaves that instance inactive.
3. Every publication checks the epoch and updates that fence in the **same** lake
   transaction as records, progress, and replay evidence.
4. An old transaction already holding a previous snapshot conflicts with takeover
   because both mutate the fence row. An old transaction starting afterward sees
   an epoch mismatch. A later PostgreSQL acknowledgment also checks ownership.

This relies on the deployed DuckLake implementation's transaction conflict
behavior and is tested against the pinned image's actual extension, not inferred
from the product name. Requalify this invariant on upgrades. Direct writers that
bypass the publication protocol are not allowed. Maintenance integration must
preserve the fence and published invariants; it is not implemented in this slice.
[DuckLake conflict rules](https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution).

The fence is domain-local, not one global row for the whole deployment. It
intentionally serializes domain publication, not queries or durable ingestion.
It is not itself a leader-election service. The subsequent
[publication supervisor](PUBLICATION_SUPERVISION.md) coordinates standby candidates,
persists bounded-rate backoff, and exposes local health without repeatedly claiming
ownership. Production assignment, service lifecycle and failover policy still need
qualification.

## Bounds and retention limitations

Defaults are 64 MiB of encoded pending events and 1,024 pending batches **per
tenant**. These are enforced transactionally across concurrent writers using the
shared counters. A rejected batch rolls back heads, counter changes and retry
state. Existing retries and unchanged records still succeed at capacity.

Deletes that create a new tombstone also consume outbox space and can be rejected
at capacity; repeated deletes are unchanged. This differs from the old prototype's
payload-only admission exemption and must be resolved/documented before HTTP
cutover. There is no implicit infinite emergency queue for deletes.

Pending head payloads duplicate some outbox data; the quota measures encoded
outbox bytes, **not** total PostgreSQL disk/RSS. Current metadata, tombstones, retry
receipts, lake markers, catalog history, WAL and temporary work are not bounded by
that counter. Namespace/global disk admission, tenant-count bounds, age-based
backpressure, and complete physical accounting remain required. No claim of bounded
total storage follows from this milestone.

Current point reads do not pin each head's original publication snapshot forever.
They match the head revision in the current lake view; a racing replacement causes
a bounded retry, not a fallback to stale content. Corrupt/missing stable evidence
fails explicitly. A long-lived unchanged record therefore does not by itself
prevent expiry of its original snapshot. Tests expire one exact old snapshot to
check this property, but there is **no production expiration/GC worker yet**.
Future GC must protect active reader snapshots; follow-up snapshot leases and
retry/marker retention are separate requirements. Reader and publisher engines
must remain separate or a shared private connection would reintroduce blocking.

Applied-marker, retry and identity retention are intentionally not expired in this
slice. Safe finite retention, current-record lookup/pruning cost, file growth, and
batched publication efficiency must be measured before porting the full executor.
The current point read is a revision-filtered query, not an indexed distributed KV
lookup. This is a qualification implementation, not an approved 50-TB layout.

## Qualification coverage

Run the isolated stack from the repository root:

```sh
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm probe
docker compose -f tests/architecture/compose.yaml stop
```

Only this project's synthetic test processes are killed. Its namespaces, object
prefixes and named volumes are separate from the existing app and retained for
inspection. Ordinary host tests skip external operations. The Compose integration
binary is not race-instrumented; host race tests and static checks are separate.

Tests cover lifecycle and atomic rollback; 16 simultaneous identical request keys;
per-tenant batch/byte rejection; stable replay after replacement; automatic draining
and freshness waiting; newer pending head protection; in-flight stale writer
rejection; takeover after lake commit; and damaged marker/binding rejection.

Seven subprocess death points are exercised with signal-terminated children:

| Process death | Recovery expectation |
| --- | --- |
| Before PostgreSQL write commit | No visible write; identical retry creates revision/token 1. |
| After write commit, before response | Retry returns the committed original receipt, not revision 2. |
| After updating the uncommitted lake fence | No published marker/data; successor publishes once. |
| Before lake commit | Same rollback expectation. |
| After lake commit, before acknowledgment | Marker survives; successor replays without duplicate data. |
| Before PostgreSQL acknowledgment commit | Outbox/head eviction rolls back; marker safely drives replay. |
| After acknowledgment commit | Prefix and payload release persist; no second publication. |

The existing independent-reader/maintenance probe also remains in the default
suite. Process death is not host power loss, PostgreSQL primary failover, object
loss, disk-full recovery, or coordinated backup restoration. These tests do not
establish sustained throughput or physical storage stability.

### Recorded validation

The final isolated suite passed once and then passed three consecutive repeat
runs, including all seven signal-kill boundaries each time. The source package's
unit/race checks, static checks, and Compose validation pass. The existing full Go
race regression also passed; modified packages were rechecked after final edits.

See the [qualification record](../../testdata/measurements/write-publication-slice.json)
and [full single-run log](../../testdata/measurements/write-publication-slice.log) for the
tested image and exact case names. Test duration is not a throughput measurement.
The original app remains healthy on its previous image. The isolated test services
are stopped after validation and their synthetic volumes remain available.

## Next gate

Keep `/v1` and model work on the old reference implementation for now. Before a
full port, complete global admission and reader-safe retention, then qualify physical
layout and mixed-workload capacity. Domain-wide fair dispatch is now implemented in
the [supervision extension](PUBLICATION_SUPERVISION.md), still isolated from `/v1`.
Required query
metadata/schema projections must publish compatibly with data; this slice has only
raw current records and progress, not the new inferred catalog/executor.

The existing HTTP timestamp/snapshot contract and all old validation/error behavior
have not been ported wholesale. The new slice does not yet provide a replacement
`records.Store`, authentication, descriptions, LLM planning or joins. Gate 2 of
[the architecture plan](PRODUCTION_ARCHITECTURE.md) has working core write/recovery
mechanisms, not final production approval or complete API compatibility.
