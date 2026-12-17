> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Distributed publication: durable intent and real fault qualification

Measured 2026-09-16 UTC. Follow-up to the
[phase-0 capability slice](../../tests/distributed/README.md).
**Known-query recovery and cooperative publisher exclusion now have local fault
evidence. Phase 0, production availability and scale remain unqualified.**
Production `/v1`, existing prototype containers and credentials are unchanged.

**Newer write-path qualification:** [atomic receipts](DISTRIBUTED_ATOMIC_RECEIPTS.md)
recover a restricted raw-table commit after actual Trino restart/history loss.
That route uses a receipt inside the same MERGE as the data; it does not weaken
the query-history-dependent protocol described below or guess absent outcomes.

**Latest follow-up:** exact durable attempt discovery now also recovers a
committed write whose submitting process never received a query ID, provided
the coordinator still retains its query evidence. Two live runs passed this
case and the original nine recovery checks. See the new qualification below;
history loss remains unresolved.

## Implemented boundary

[The journal](../../tests/distributed/journal.go) records immutable SQL/hash per fixture
step, an ownership epoch, submission state, query ID and confirmed snapshot in
PostgreSQL. It reserves a statement durably **before** sending it to Trino.
There is one outstanding statement per ownership domain, not one deployment-wide
lock. This is a qualification journal, not yet the general accepted-batch API or
autonomous production publisher.

The [Go client](../../internal/execution/trino/client.go) persists the first query ID
through a callback before fetching subsequent pages. Recovery requires both:

1. The exact query's successful terminal state from the coordinator.
2. Exactly one snapshot attributed to that query ID in the intended table.

The coordinator route and missing-history behavior are checked against pinned
[Trino 483 QueryResource](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/server/QueryResource.java).
Missing history, a missing ID, FAILED, a nonterminal state, or a transport error
does **not** authorize replay or takeover. A snapshot alone and a successful
cancellation request are not quiescence proofs.

Confirmation stores the output snapshot and releases the busy statement in one
PostgreSQL transaction. Recovery of an already-confirmed step returns that same
snapshot without another mutation. Ownership can advance only with no outstanding
statement. Old epochs cannot reserve another statement or alter the journal.
Publication locks/checks the domain and validates confirmed output snapshots
inside the **same transaction** that activates the view. The existing exact
raw/projection multiset oracle still runs before activation.

This is a cooperative protocol: all qualified writes use the journal. The local
shared SQL credential can still bypass it. There is no claim that an epoch in
PostgreSQL cancels or fences an already-running Iceberg commit.

## Faults actually exercised

[The recovery runner](../../tests/distributed/recovery.go) starts separate writer
processes and uses an ephemeral in-process HTTP proxy for fault injection. It
does not introduce another persistent service.

| Fault | Injection | Required result |
| --- | --- | --- |
| Lost completion response | Trino returns FINISHED; the proxy closes the downstream TCP connection without delivering it; child exits before confirmation | Recover exact snapshot through a fresh PostgreSQL connection; exactly one child POST and one matching committed snapshot; no blind resubmission |
| Partial publication after child exit | Raw commit exists but projections/targets are not confirmed | New writes/takeover are refused; old published view retains its exact answers |
| Stale owner after recovery | Advance epoch after terminal reconciliation, then call old-epoch reservation, journal observation and publication | All refused; only the new epoch can publish the completed view |
| Lost first response | Query POST reaches Trino, but its first response never reaches the client | Durable submission stays unresolved; no query ID is guessed and no automatic retry/takeover occurs |
| Kill while remote work is running | Hold a row lock on only the disposable `inflight` table's Iceberg catalog entry; verify coordinator state RUNNING, then kill/reap the Go child | New ownership remains blocked before and after process death; releasing the catalog lock does not turn process death into a cancellation guarantee |

The unresolved cases use independent domains/tables, so they do not contaminate
the successfully recovered/published fixture. Their journals and objects remain
for inspection; the runner deliberately does not reset a stuck domain.

## Results and retained failures

The strengthened running-query fault passed on two fresh fixtures on the same
warm two-worker stack:

| Report | Recovery checks | Interrupted query state | Baseline publication |
| --- | --- | --- | --- |
| [Running barrier](../../testdata/measurements/distributed-recovery-running-barrier.json) | 9 passed | RUNNING | 1,094 ms — one-second miss |
| [Repeat 2](../../testdata/measurements/distributed-recovery-repeat-2.json) | 9 passed | RUNNING | 801 ms — one-second diagnostic pass |

Both runs retain exact old/new-view answers, recover the committed raw step
without a second POST, and reject stale publication. This is not a multi-host
failure test or proof of successful failover for every interruption point.

Earlier attempts are retained, not silently replaced:

- [Initial](../../testdata/measurements/distributed-recovery-initial.json),
  [diagnostic](../../testdata/measurements/distributed-recovery-diagnostic.json),
  [Host fix](../../testdata/measurements/distributed-recovery-host-fix.json), and
  [proxy diagnostic](../../testdata/measurements/distributed-recovery-proxy-diagnostic.json)
  stopped before fault injection. The proxy forwarded headers the pinned local
  Trino server does not trust; its header handling was corrected.
- [Forwarding fix](../../testdata/measurements/distributed-recovery-forwarding-fix.json)
  passed the initial, weaker interruption check. That check accepted unavailable
  query info as simply unfinished, so it did not establish a running statement.
- [Repeat 1](../../testdata/measurements/distributed-recovery-repeat-1.json) correctly
  failed after strengthening the query-state requirement: an ID from the initial
  queued response did not yet have full coordinator query info. The deterministic
  catalog-lock barrier now establishes RUNNING before interruption.

## What the latency breakdown says

`publication_stages_ms` measures the original no-fault three-table capability
publication. It does **not** include the later recovery journal/fault workflow
and is not an acknowledged-ingestion freshness SLO.

| Stage | Running-barrier run | Repeat 2 |
| --- | ---: | ---: |
| Three table statements | 607 ms | 540 ms |
| Snapshot attribution queries | 125 ms | 68 ms |
| Full-fixture coverage oracle | 353 ms | 186 ms |
| PostgreSQL registry transaction | 6 ms | 3 ms |
| Other / millisecond rounding | 3 ms | 4 ms |
| Total | 1,094 ms | 801 ms |

No mutation path was optimized to obtain the lower sample. Earlier runs measured
1,342 and 1,543 ms. Warm-up and run-to-run variability do not qualify the one-second
gate. In these tiny samples, SQL statements and coverage checking dominate;
registry activation is not the measured bottleneck. That is a local observation,
not a claim about PostgreSQL at large scale.

## Run and verify

Start the existing [isolated Compose profile](../../tests/distributed/README.md#run),
then from the repository root:

```sh
go run ./cmd/distributed-qualify -disposable -mode recovery \
  -output testdata/measurements/distributed-recovery-local.json

go test ./...
go vet ./...
go test -race ./internal/execution/trino ./cmd/distributed-qualify ./tests/distributed
```

Use a new report filename. The live runner creates only private fixture tables
and `qualification.recovery_*` journal tables. It runs all capability checks
before recovery checks. Ordinary Go tests do not implicitly run the native
Compose workload. Client unit tests cover identity-observation order/failure,
terminal-state identity/history refusal, redirects, continuation validation,
response bounds and cancellation without resubmission.

## Still blocking the architecture gate

- **Unknown-submission availability:** committed lost-ID writes can now recover
  through exact attempt discovery while query history exists. Absent/expired or
  ambiguous history and failed remote statements can still block indefinitely.
  This is safe refusal, not successful automatic recovery. Before production,
  qualify durable attempt/terminal evidence or a writer route with provable
  quiescence; do not solve it by expiring a lease or guessing the latest snapshot.
- **Full job/batch protocol:** this fixture persists individual prepared steps;
  it does not yet provide atomic accepted-batch intake, general revision/tombstone
  replay, cross-domain consistent cuts or an autonomous recovery supervisor.
- **Bounded coverage and freshness:** replace the full-table oracle with an
  independently checked bounded batch-coverage proof, retain this oracle for
  comparison, and measure the actual journaled publication path under the
  unchanged sustained workload. Merely skipping the oracle is not a valid fix.
- **Retention and scale:** reader protection, safe snapshot expiration, large
  mutable joins, metadata growth and 1/2/4-worker scaling remain unqualified.

The next implementation should close the unknown-outcome writer boundary and
bound coverage work before porting the API or claiming massive-scale readiness.

## Lost-query-ID discovery qualification

New journal entries bind the domain, step and complete statement to a SHA-256
attempt identifier in a leading SQL comment. Both the tagged SQL and its content
hash are durable before submission. Re-preparing the same job is stable;
different domains, steps or statement text produce different identifiers. The
existing domain/step uniqueness and no-resubmission rule remain mandatory.
This is an identity marker, **not a backend idempotency key**.

When the durable query ID is absent, recovery:

1. Validates the persisted statement's domain/step binding and content hash.
2. Reads the coordinator's `/v1/query` history and requires exactly one complete
   SQL/user/source match. No substring, timestamp, newest-query or largest-snapshot
   heuristic is allowed.
3. Persists that query ID under the existing ownership/inflight guard.
4. Requires FINISHED and exactly one attributed snapshot before confirming the
   step and releasing the domain, as in the original recovery protocol.

Discovery uses the pinned
[Trino query resource](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/server/QueryResource.java).
Its results are coordinator memory/history, not durable application receipts.
The client requires a deadline, caps the response at 8 MiB/10,000 entries, refuses
redirects, and returns no SQL history to the caller/report. This is a rare-fault
fallback, not an indexed per-write lookup. Large history can exceed its budget;
that explicitly blocks recovery rather than silently choosing a partial result.

No listener service or product was added. Trino's HTTP event listener supports
configurable delivery retries, but that alone is not a durable execution fence
or sufficient proof that an undelivered event means no write happened.
[HTTP listener configuration](https://trino.io/docs/current/admin/event-listeners-http.html)

### Actual injected failure and results

The `lost-all` fixture relay consumes the upstream statement response stream to
successful completion, withholds **every** response from the Go writer, then
closes the writer's POST connection. The writer exits with a durable `submitting`
step and **no query ID**. The recovery process uses a new database connection;
it does not receive the relay's query ID or choose a snapshot from a test side
channel. This deliberately exercises the committed/unknown case; it is not a
claim that Trino ordinarily completes a statement without continuation GETs.

| Report | Original recovery checks | Lost-ID checks | Mutation POSTs from child | Baseline publication |
| --- | ---: | ---: | ---: | ---: |
| [Initial discovery](../../testdata/measurements/distributed-discovery-initial.json) | 9 passed | 4 passed | 1 | 1,580 ms |
| [Repeat discovery](../../testdata/measurements/distributed-discovery-repeat.json) | 9 passed | 4 passed | 1 | 1,382 ms |

Each run proves the pre-recovery journal ID is absent, takeover is blocked until
reconciliation, exactly one attributed snapshot contains the expected exact
integer, repeat recovery returns that same snapshot, and the old epoch remains
rejected after handoff. The existing `lost-first` case may now discover a queued
query's identity, but still refuses handoff without successful terminal evidence.
The running-query interruption tests still verify RUNNING before killing the
writer. All fixtures are new; the coordinator is not restarted between these runs.

Unit tests cover attempt separation, corrupted/legacy binding rejection,
absent/duplicate/near-match/wrong-user/wrong-source identities, missing history,
oversized responses, bounded requests, and hidden-stream identity/continuation
validation. `go test ./...`, `go vet ./...`, and targeted race checks passed.
The repeat live run overlapped host Go checks; neither timing is a controlled
throughput or freshness benchmark. Both baseline publication samples miss one
second. No latency optimization or gate relaxation was made.

The same `-mode recovery` command now includes these tests. Old untagged jobs
with missing IDs cannot be retroactively matched safely and remain blocked.
Coordinator restart/history eviction **before** durable confirmation is still
an availability gap. This follow-up closes the tested retained-history case,
not the whole unknown-outcome architecture gate, general automatic failover,
finite retention or massive-scale qualification.
