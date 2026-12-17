> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded guarded query workers

Date: 2026-09-09

This adds an opt-in Go query boundary to the isolated backend, using the existing
[reader guard](READER_RETENTION_GUARD.md). No new service, dependency, public
endpoint, live model call, schema migration, or physical cleanup is introduced.
The running `/v1` application is unchanged.

## Implemented contract

`ReaderGuard.RunQuery(ctx, tenant, process, query)` accepts a typed, bounded batch.
The tenant is supplied separately by trusted server code; the query cannot set
credentials, executable paths, SQL, tenant, engine settings, or resource budgets.
The guard supplies its own authority-domain binding in the worker envelope.
Authentication still belongs to the future API integration, not this method.

The existing guard commits admission before launching a private child process.
The child calls `ServeReaderQuery` with its private attached engine and trusted
query budget. It validates the envelope and domain binding, opens one pinned
query session, executes the batch, closes the transaction, and writes one response.
The caller receives no result until the child has exited successfully, its exit
has been confirmed, and the durable registration has been released successfully.

Supported operations deliberately reuse already-qualified query-session behavior:

- Inspect explicit record IDs or an exact string metadata selector, with automatic
  structural field inference and explicit coverage/missing-record evidence.
- Run exact numeric comparisons against catalog-resolved field paths. Results
  contain record identity, revision and complete array ordinal ancestry. They are
  **element matches, not distinct-record counts**. Numeric constants are strings
  preserving their exact tokens, never floating-point request values.
- Assess explicitly supplied scalar key mappings, including up to four key pairs.
  Candidate/ambiguous/insufficient evidence is returned without executable joins.
  An array relationship still requires a separate ancestry contract and is rejected.

Scope aliases are local to this request. Scope results and operation results keep
request order. All operations share one snapshot and cumulative query budgets;
repeated numeric operations can reuse the session's temporary typed projection.
Catalog paths must match exactly: the server resolves them to inferred field IDs,
not executable JSONPath/SQL fragments. Unknown paths fail the entire batch.

An inspection-only batch is allowed. There is no interactive LLM conversation
while a worker holds a transaction: a later batch opens a fresh snapshot. Returning
the snapshot and coverage evidence lets a future planner distinguish that from a
same-snapshot follow-up. This does not yet implement a resumable snapshot handle.

## Internal request example

This is the `ReaderQuery` payload, not a new HTTP endpoint. `tenant` and worker
configuration are separate trusted arguments to `RunQuery`.

```json
{
  "scopes": [
    {"alias": "items", "selector": {"kind": "item"}},
    {"alias": "owners", "ids": ["person-1", "person-2"]}
  ],
  "operations": [
    {
      "kind": "numeric_matches",
      "scope": "items",
      "field_path": "$[\"measurements\"][*][\"value\"]",
      "operator": "gte",
      "number": "0.123456789123456781"
    },
    {
      "kind": "assess_keys",
      "scope": "items",
      "right_scope": "owners",
      "keys": [
        ["$[\"account\"]", "$[\"account\"]"],
        ["$[\"owner\"]", "$[\"id\"]"]
      ]
    }
  ]
}
```

## Failure and resource rules

- Requests are limited to 256 KiB, 16 scopes, 1,000 total explicit ID references,
  and 64 combined inspections/operations. Existing query-session budgets also
  apply to the combined selected records, payload, work, cells, and projections.
- Complete stdout responses are capped at 2 MiB and at the worker's configured
  result-byte budget. No evidence is silently truncated to fit. Session usage
  counters account for query results; the full wire envelope is checked separately.
- Stderr is discarded, with a 16-KiB allowance. Exceeding either stream allowance
  cancels the supervised worker. Bounded pipe consumers continue draining/discarding
  until `Wait` completes, so a noisy child cannot fill an unbounded parent buffer.
  Raw worker stderr/output is not included in returned errors.
- Strict JSON validation rejects duplicate keys, invalid Unicode, excessive
  depth/node count, unknown fields, trailing values, and lossy typed decoding.
  A round-trip check rejects extra entries in fixed-size key pairs and case-folded
  field names rather than accepting Go JSON decoding's permissive interpretation.
- Responses carry a hash of the complete request, including tenant and authority
  binding. A different request, wrong protocol version, wrong result cardinality,
  or executable inferred relationship is rejected. This is protocol integrity
  between trusted components, not a sandbox for a malicious executable.
- Any operation failure, malformed output, output overflow, worker failure,
  cancellation, or registration-release failure returns a zero result. Earlier
  successful operations are not exposed as a complete answer.
- Existing autonomous deadline/metadata-failure kill-and-reap behavior remains.
  Supervisor loss can still leave a protected orphan. No timer or protocol response
  is accepted as proof that such an orphan has terminated.

The worker executable, environment, and engine attachment remain trusted server
configuration. The worker must exit nonzero on `ServeReaderQuery` or engine-close
failure, must not spawn descendant readers, and must keep stdout protocol-only.
The optional learning configuration is also server-only; nil uses query-local
projections. This slice does not qualify a new autonomous learner deployment.

## Qualification and remaining gates

The new `TestAuthorityReaderGuardQueryBoundary` is in the separate guard test
group, not the long-lived core process. It checks metadata and explicit-ID scopes,
tenant isolation, exact adjacent decimals and array ordinals, compound candidates,
query-local projection reuse, replacement/deletion visibility in a later worker,
closed admission, bounded stdout/stderr, malformed output, nonzero exit, budget
failure and registration cleanup. Host tests check plan and wire validation and
bounded output sinks.

Additional traps use identical IDs and selectors across tenants, attach the worker
to a different valid domain containing identical records, alter an otherwise valid
response's request hash, and fail a late operation after earlier ones succeeded.
Each must fail closed or return only the correctly scoped evidence.

Verification passed: `go test -race ./...`, changed-package `go vet`, and the full
two-process Docker qualification. All 33 matching top-level tests were selected:
31 passed and two subprocess helpers intentionally skipped at top level (their
parent tests exercise them). The guarded-query test completed in 3.03 seconds;
that is a fixture duration, not a latency or throughput benchmark. Host race tests
skip external Compose cases; the Docker binary is not race-instrumented.

See the [machine-readable record](../../testdata/measurements/guarded-query-worker.json)
and [complete qualification log](../../testdata/measurements/guarded-query-worker-qualification.log).
The record pins the image, engine/extension versions, protocol bounds and source
hashes. The isolated stack was stopped with fixtures retained after qualification.

```sh
go test -race ./...
go vet ./internal/authority ./tests/architecture
docker compose -f tests/architecture/compose.yaml build probe
sh tests/architecture/run-qualification.sh
```

The [dedicated-reader follow-up](DEDICATED_READER.md) now adds a real admitted
read-only executable and bounded fixed-configuration client. Its focused concurrency
test passed, but the expanded full run reproduced a LinuxKit stall and remains
unqualified; the full runner now requires explicit disposable-runtime acknowledgment.
It is **not** an all-reader enforced deployment boundary. The subsequent
[reader-path enforcement](READER_PATH_ENFORCEMENT.md) routes `Read` through guarded
workers and restricts direct session/profiling APIs to reference builds. Maintenance
readers, external credentials and the existing API still require deployment work.
Next steps remain:

1. Supply a dedicated trusted worker executable with least-privilege credentials;
   route every production reader through enforced admission and budget handling.
2. Qualify worker-pool lifecycle, aggregate admission/fairness, attached-engine
   memory/spill behavior and concurrent workloads. One process per batch is a
   correctness baseline, not a thousand-user throughput result.
3. Preserve explicit snapshot/freshness/coverage contracts when connecting the
   planner and broader typed query operators. Do not infer joins from common values.
4. Add generation-bound orphan recovery and publisher/backup/restore coordination
   before enabling any physical history reclamation.

The earlier LinuxKit kernel stall remains unresolved. Keep core and fault groups
in separate processes. This work does not qualify 50-TB storage or model accuracy.
