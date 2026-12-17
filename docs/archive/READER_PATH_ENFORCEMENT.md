> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Guarded reader entry points

Follow-up: [deployment capabilities and remote reader broker](DEPLOYMENT_CAPABILITIES.md)
now add an API transport without lake credentials and fresh-domain component grants.
The library boundary below is retained; physical deletion remains disabled.

This closes direct **library read APIs** in normal builds of the isolated replacement
backend. It does not migrate `/v1`, restrict every holder of lake credentials, recover
unknown native operations, or enable physical deletion. No new service or dependency.

## Implemented boundary

`authority.Read(ctx, store, reader, tenant, id)` now requires a `GuardedReader`,
implemented by `ReaderClient` and `ReaderPool`. It no longer accepts `*sql.DB`.
Private interface methods prevent an external caller from supplying a raw-database
implementation. The reader must belong to the exact same `Store` instance, not merely
use a matching caller-provided tenant or binding string. Tenant remains server-owned.

PostgreSQL-resident heads return without opening a native engine. Published heads
use a typed point request through the existing durable registration and supervised
worker boundary. Both one-shot and pooled workers support it; neither has a raw
in-process fallback. Pools retain registration until confirmed process exit,
including idle time, and must be closed before waiting for a drain to become empty.

Point lookup checks the exact tenant, opaque ID, and authoritative revision. Count
and payload-size preflight and retrieval run in one pinned transaction. Duplicate,
deleted, null, corrupt-hash and over-budget rows cannot yield a successful record.
The coordinator also verifies the payload hash and metadata against the authority.
An absent revision triggers a fresh authority-head lookup: a changed head retries
at most three times, while an unchanged missing revision is an invariant failure.
Explicit deletions return not-found from the authority, including before publication.

Data stays a string containing the exact stored canonical JSON: no float64 decode,
field flattening, inferred join, or array reordering is introduced. Point requests
are exclusive of analytical scopes/operations. Responses must match their request
hash and type; strict decoding rejects extra or inconsistent fields. The complete
response is capped at 2 MiB (including JSON escaping/envelope), and normal per-query
work, raw-byte and deadline limits still apply. Oversized published records fail
closed, not truncate; large-record streaming is not implemented. These budgets
bound admitted payload/result work, not physical scan I/O or native RSS.

The direct entry points `ReadReference`, `OpenQuerySession`,
`OpenLearningQuerySession`, `ReadExactNumbers`, and `ServeReaderQuery` return
`ErrUnguardedReader` **before database access** in ordinary builds. Only the explicit
compile-time `authority_reference` tag enables them. There is no environment-variable
override. Worker internals use private implementations after admission validation.

## Reference builds and migration

The architecture-test executable needs raw reference readers for independent
oracles, pinned historical readers, and deliberate failure injection. Its Dockerfile
alone adds `-tags authority_reference` when compiling that executable. The dedicated
`json-reader` is built separately **without** the tag. As a backstop, both dedicated
worker entry points reject a reference-enabled build with `ErrReferenceWorker`.

Do not apply the reference tag to service builds. Tests that call raw library APIs
outside this harness must explicitly choose reference qualification. Normal
`go test -race ./...` tests fail-closed behavior; native architecture tests are
environment-gated and run inside the dedicated qualification VM.

Existing reference point-read assertions now call `ReadReference` explicitly.
Application callers must construct a client or pool from an installed reader guard
and pass it to `Read`. No HTTP endpoint was added or changed. The separate direct
learning-session API is also restricted: transporting its optional demand telemetry
through the dedicated worker remains integration work, not a reason to bypass guards.

## Verification

Host tests cover disabled direct entry points, nil/unrelated guarded readers,
reference-enabled worker refusal, point-plan validation, exact numeric bytes, and
missing/corrupt/mismatched protocol results. Container tests cover both client types,
cross-tenant reads, resident/published replacement, explicit deletion, missing records,
drain refusal, and corrupt/duplicate/missing/oversized lake data. Existing exact-array,
compound-assessment, worker-failure and compaction suites remain qualification gates.

The initial reader-fault report is retained at
[reader-boundary-faults.json](../../testdata/measurements/reader-boundary-faults.json).
Its two point-read cases failed because the new test compared canonical stored JSON
against unsorted input JSON. The corrected oracle canonicalizes expected data using
the same established storage contract; it does not change production behavior or
weaken numeric/array comparisons. Integrity and existing fault cases passed there.
The [intermediate rerun](../../testdata/measurements/reader-boundary-faults-corrected.json)
caught the same comparison mistake in the separate resident-during-drain assertion;
that expected value now also follows canonical storage semantics. Both failed
reports and their fixture data are retained.

Final normal-build native verification passed
[41 core tests](../../testdata/measurements/reader-boundary-core-final.json) and
[9 reader-fault tests](../../testdata/measurements/reader-boundary-faults-final.json).
Both used image
`sha256:4076898f19a5035c4bc8bc2c704c5ad496118b9230e7a9979a7fe99530afa9f5`
on the isolated qualification VM; elapsed times were 109.65 s and 29.43 s.
Host `go test -race ./...`, `go vet ./...`, and
`go test -tags authority_reference ./internal/authority` also passed.
Host architecture tests are environment-skipped; the linked container reports,
not the host compile, supply native integration evidence.

The unchanged [mixed-load compaction gate](../../testdata/measurements/reader-boundary-compaction-load.json)
passed on the same normal image: 480/480 analytical queries and 720/720 write batches
completed, with no rejection, expiry or failure. Query p95 was 306.71 / 112.17 ms for
tenants A/B; write acknowledgment p95 was 7.89 / 8.40 ms. Five merges ran in twelve
checks, with zero publication retries; all 722 total batches (including seeds)
published, all pending backlogs drained, and final registered-reader count was zero.
Final active data-file references were 101. Probe-cgroup peak memory was 537,460,736
bytes (about 513 MiB), excluding PostgreSQL and MinIO. No objects were reclaimed.
This is a one-minute small-data regression, not a point-read throughput benchmark,
long soak, full service-cost measurement, or 50-TB qualification.

The separate [native race-instrumented reader suite](../../testdata/measurements/reader-boundary-race-faults.json)
also passed all nine tests with no reported Go data race, using image
`sha256:1a09e027a7d2bf130162e832837b37c1011681510469ac84d5f8e5ec3c52bc4d`.
It was not used for latency measurement. Diagnostic containers were removed;
all fixture volumes and reports were retained. The original application's
`/readyz` still reports ready and was not migrated or restarted.

## Remaining physical-retention gates

1. Deploy distinct API, reader, publisher, and maintenance capabilities. Generic
   native-engine access and catalog/object credentials still permit direct SQL or
   external reads; a Go API boundary cannot revoke those capabilities. Backup,
   profiling, maintenance and restore readers need explicit lifecycle protection.
2. Qualify generation-bound process/container fencing and catalog-side resolution
   for unknown native outcomes and orphaned readers. Completed-operation recovery
   does not supply this proof.
3. Implement bounded, resumable deletion under drain and maintenance ownership,
   with exact candidate revalidation and partial-delete fault tests. Then qualify
   finite history and storage-byte bounds under long churn.

Until those gates pass, cleanup preview still reports `DeletionAllowed=false`, and
all superseded objects remain retained. This is not a 50-TB readiness claim.
