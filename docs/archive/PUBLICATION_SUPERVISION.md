> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Automatic publication supervision

Optional [completion-journal recovery](MAINTENANCE_RECOVERY.md) now runs after
leadership acquisition and before native epoch activation. Only exact durable
completion evidence can clear an interrupted compaction handoff; unknown work
still stops activation. No reader registrations or drains are repaired by it.

Current-schema follow-up: [authority v3 and automatic compaction](AUTOMATIC_COMPACTION.md).
Fresh namespaces now include a durable maintenance gate, and existing v2 namespaces
need `MigrateCompactionGate` offline. Optional compaction runs on this same owner;
an unresolved merge blocks ownership takeover. The original v1-to-v2 supervision
migration and historical qualification are documented below.

Date: 2026-09-09

Status: implemented in the isolated `internal/authority` backend. This extends the
[durable write/publication slice](WRITE_PUBLICATION_SLICE.md), not the running
HTTP application. No new product, model, broker, or scheduling service was added.

## Durable, fair dispatch

Every content-changing write now inserts a tenant into PostgreSQL's
`publication_queue` in the same transaction as heads, retry receipt, and outbox.
An already-pending tenant keeps its existing deadline and failure count. Unchanged
writes do not create publication work. Newly encountered tenants need no manual
registration with the publisher.

The dispatcher selects a bounded, deadline-ordered page from an indexed queue.
It now publishes **one bounded window per tenant per turn** (up to eight consecutive
batches with a 16-MiB envelope target; individual API batches are never split).
The [capacity qualification](CAPACITY_QUALIFICATION.md) documents atomic prefix
acknowledgment and crash recovery. Acknowledgment atomically moves
unfinished tenants to the back of the ready queue, or removes the queue row when
accepted and published sequences match. This prevents a continuously busy tenant
from being completely drained before another tenant gets a turn. It does not
promise equal CPU time: batch sizes and object-store latency still differ.

Transient publication failures persist a capped exponential retry deadline and
fixed error code. Other ready tenants continue. Restarting the worker, or writing
more records for the failed tenant, does not erase its backoff. Retries continue
automatically at a bounded rate; there is no finite total retry-attempt limit or
automatic data-dropping dead-letter policy. Acknowledgment success resets backoff.
An uncertain acknowledgment response cannot postpone a later sequence: scheduling
checks both the ownership epoch and the original failed prefix under transaction.

Invalid state, damaged evidence, and stale ownership stop the worker explicitly.
They are not silently skipped or acknowledged. Pending records remain available
for diagnosis/recovery. A terminal invariant failure currently stops its whole
publication domain, not only the affected tenant.

## Ownership and health

Each candidate supervisor obtains one dedicated PostgreSQL connection and tries
a domain-scoped session advisory lock before allocating an epoch. Standby workers
poll without replacing the active owner. Connection loss ends that ownership;
the old worker exits and a standby can activate a new epoch automatically.
The dedicated owner connection is physically discarded on exit so a pooled
connection cannot accidentally retain ownership. A confirmed unsuccessful lock
attempt returns its unlocked connection to the pool.

The advisory lock coordinates candidates; it is **not** the cross-database write
fence. Existing lake guard-row conflicts and acknowledgment epoch checks still
reject stale writes, including transactions already in flight during takeover.
Session locks require a direct/session-affine PostgreSQL connection, not
transaction-mode connection pooling. PostgreSQL documents their lifetime in its
[advisory-lock semantics](https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS).

`Supervisor.Status()` returns local state, owner PID, completed-batch/retry counters,
last check/progress times, and a fixed error classification without acquiring a
publisher/database lock. These counters reset on each `Run`; durable queue state
does not. `idle` means no batch is executing, not necessarily zero backlog: work
can be in backoff. The last error code is historical, not an all-clear signal.
No raw payloads, SQL errors, or provider credentials are included in this status.

## Internal interfaces and defaults

| Interface/configuration | Contract |
| --- | --- |
| `NewSupervisor(publisher, config)` / `Run(ctx)` | Exclusively owns that publisher; automatic tenant discovery, standby, publication, retries, cancellation. |
| `Status()` | In-process snapshot; no HTTP health endpoint added yet. |
| `Store.ReadyTenants(ctx, limit)` | At most 128 due tenants, ordered by persisted deadline and tenant. |
| `Store.DeferPublication(ctx, task, epoch, delay)` | Durable, epoch/prefix-checked retry scheduling. |
| `MigrateSupervision(ctx, db, namespace, binding)` | Explicit offline authority schema v1 to v2 migration. |
| Page size | 64, configurable 1–128. |
| Idle/standby polling | 250 ms, configurable 1 ms–1 minute. |
| Operation context | 30 seconds, configurable 1 ms–1 minute. |
| Retry delay | Starts at 1 second, doubles to 1 minute; maximum configurable up to 1 hour. |

Use one publisher/lake connection per candidate; do not concurrently call its
`Acquire`, `Publish`, `PublishWindow`, or older single-tenant `Run` outside the supervisor. Keep
reader engines independent. Reserve database pool capacity beyond the dedicated
owner connection for writes, dispatch, and acknowledgment; a one-connection pool
would starve these operations.

The supervisor returns setup, ownership-transport, discovery, and terminal errors
to its caller. A deployed service still needs restart/backoff policy, readiness,
metrics, and shutdown wiring. Context deadlines are not proof that all native or
remote I/O stops immediately. There is no hard worker watchdog or host-loss HA
guarantee in this slice. Multiple domains and correlated-outage retry jitter remain
operational qualification work.

## Schema upgrade

Fresh authority namespaces use schema v2. `Open` refuses v1; it does not silently
create missing state or reset accepted writes. For an existing v1 domain:

1. Stop all old writers and publishers; old binaries do not maintain this queue.
2. Call `MigrateSupervision` with the existing namespace and matching lake binding.
3. The transaction creates the queue/index, seeds every tenant with an unpublished
   prefix, and records v2. Repeating the migration against v2 is a no-op.
4. Open using the new binary and start supervision. Pending work resumes itself.

This is an internal migration API, not a new migration command or HTTP endpoint.
Rolling mixed-version writes are unsupported. The existing `/v1` application uses
its original backend and requires no migration for this isolated milestone.

## Tests and remaining gates

Run the [isolated Compose suite](../../tests/architecture/README.md). Added cases cover
hot/cold fairness, discovery after startup, automatic queue removal, a deliberately
failing tenant while a healthy tenant proceeds, persisted backoff through reopen,
automatic recovery after fault repair, non-disruptive standby, owner-connection
loss/takeover, v1 migration with pending data, and terminal corruption/lock release.
Earlier lifecycle, concurrency, fencing, and seven process-death cases remain in
the same suite. See the [qualification record](../../testdata/measurements/publication-supervision.json)
and [single-run output](../../testdata/measurements/publication-supervision.log).

The final image passed once plus three consecutive full-suite repeats. Full host
Go race tests passed, with modified packages rechecked after the final code edit;
static checks and Compose validation passed. Host tests skip external integration,
and the Docker integration binary is not race-instrumented. An earlier run exposed
a shutdown error-classification race (`driver.ErrBadConn` after cancellation);
the corrected worker returns the caller's context error. That failed run is also
retained in the qualification record rather than discarded.

These are small correctness tests, **not** proof of thousands of concurrent users
or a 50-TB capacity envelope. One active publisher per domain remains intentional;
cross-domain assignment and realistic batching/physical layout need measurement.
Per-tenant outbox limits remain in force, but global bytes, tenant counts, age
admission, WAL/history growth, and physical disk pressure are not yet bounded.

Retention review did not authorize a cleanup worker. Snapshot expiry must protect
active readers; replay markers and retry receipts need a finite retention contract
that cannot lose accepted work or resurrect deleted records. No snapshots,
markers, receipts, or user records are automatically deleted by this supervisor.
Next: reader-safe retention/admission contracts and mixed-workload physical-layout
qualification before porting the full catalog/executor or resuming model features.
