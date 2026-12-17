> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native per-record write authority and autonomous recovery

2026-09-25. Implements the next write-correctness gate from
[architecture go/no-go](ARCHITECTURE_GO_NO_GO.md), in `tests/nativejson`.
No change to `/v1`, no new database product, no file-plane publisher integration.
The native table remains the JSON store. PostgreSQL supplies durable per-record
authority and a **bounded temporary outbox**, not permanent raw-document history.

## What is implemented

`NewAuthority`, `Admit`, `Write`, `RecoverOne` and `Run` share one protocol.
`cmd/authority-worker` runs recovery continuously; the Compose overlay gives it a
restart policy. Caller retries are not required after a durable admission.

Identity is the unambiguous encoding of `(tenant, collection, record ID)`, hashed
for indexed lookup and checked against the retained full identity. Caller revisions
are positive integers. A delete normalizes its payload to `null`; it is not a patch.

| Request against the current authority head | Outcome |
| --- | --- |
| Lower revision | Reject |
| Same revision, different raw bytes or deletion state | Reject |
| Same revision, identical state | Current-state idempotent acknowledgement |
| Higher revision, unchanged raw bytes | Advance logical revision without a native write |
| Higher revision, changed raw bytes | Durably reserve the key and publish complete replacement |
| Delete a live record | Publish a sequenced native tombstone |
| Delete an already deleted/missing record | Advance the metadata tombstone without a payload rewrite |
| Different write while this key has an unresolved intent | Reject/backpressure; never free the reservation because of a timeout |

Logical and payload revisions are distinct. An unchanged logical revision 3 may
still reference payload revision 1. Native sequence ordering uses physical payload
revisions; it must not be presented as the latest logical acknowledgement.

### Recovery protocol

1. In a short PostgreSQL transaction, lock only the requested head, validate its
   revision/content, reserve queue capacity, and persist immutable encoded load
   bytes plus digest. Commit before attempting native I/O. No control transaction
   or domain-wide publisher lock spans the network call.
2. A worker claims one due intent with `FOR UPDATE SKIP LOCKED`, records a random
   token and bounded lease, then releases the transaction. Different keys can run
   independently; multiple workers may poll the same namespace.
3. Check native state by the exact record key, including tombstones. If it is
   already the intended revision/raw bytes/deletion/projection state, completion
   can proceed without loading anything again. A different same/newer revision is
   a disagreement, not successful recovery.
4. Otherwise submit the **persisted wire bytes**, with their original content-bound
   label. Check exact native visibility afterward even if the response was lost.
   HTTP success, a duplicate label, or a matching row count alone cannot acknowledge
   the write. The observation is bounded to one key, not a collection scan.
5. Under the intent token and original-head fence, atomically advance the current
   head, delete the outbox body, and release queue capacity. A completion response
   remains valid if another writer advances the key immediately afterward.

Process death before native submission or after native visibility leaves durable
work. Default leases expire after 90 seconds; retryable failures back off one
second. The worker polls automatically. Tests use shorter leases for deterministic
recovery; the implementation does not require an operator to requeue work.

Fresh synchronous `Write` now uses the same atomic admission/ownership reservation
already used by `WriteBatch`. It avoids the separate step-2 claim transaction and
step-3 recovery preflight for this newly committed owned intent. It still submits
only persisted immutable bytes and requires the full step-4 visibility proof and
step-5 token-fenced completion before acknowledging success. An ambiguous or failed
admission commit returns no publishable ownership. Previously pending, asynchronous
and recovered intents retain the preflight. A process dying after fresh admission
leaves the reserved lease to expire and the automatic worker to recover it.
`TestNativeFreshWriteProof` asserts one load/one proof/no extra claim for fresh
writes, proof-without-resubmission after interrupted completion, and no native
publication after admission rollback.

Token fencing protects PostgreSQL completion, but cannot cancel a request already
sent to the engine. Safety also relies on immutable admitted revision/body bindings
and native sequence ordering: an old worker can only replay the same admitted bytes,
and cannot replace a newer native payload or tombstone. It may find itself stale and
return an error; it must not release a newer worker's reservation.

## Retention and backpressure

- Exactly one current metadata head per identity and at most one pending intent
  for that key. No per-write historical receipt table.
- Per namespace, 64 deterministic admission lanes each allow at most 32 pending
  intents / 16 MiB encoded payload. An intent is at most 8 MiB. Thus queued wire
  payload is capped at 1 GiB per namespace, with at most 2,048 intents; PostgreSQL
  physical/WAL overhead is additional. Full lanes reject admission atomically.
- Lane counters briefly serialize **capacity accounting within a lane**, not native
  publication or the whole namespace. A full lane does not stop other lanes.
- Completed payload bodies are removed in the completion transaction. This is
  logical deletion, not immediate erasure from WAL/backups; normal PostgreSQL
  vacuum/WAL/backup lifecycle still applies. A corrupt or unavailable key retains
  its intent and backpressures that key rather than silently dropping accepted work.
- Current-state idempotence does not promise replay of an old acknowledgement after
  a newer revision. Such a request is stale. Existing API operation-receipt promises
  have not been migrated or weakened by this experiment.
- Metadata tombstones remain to reject delayed resurrection. Safe reclamation of
  arbitrarily old **record identities** requires an upstream replay cutoff or
  incarnation contract; it is not solved by expiring load labels. Do not delete
  these heads to make a retention test look smaller.

## Measured correctness

The [initial live run](../../testdata/measurements/native-authority-v1-initial.log) passes.
The [final acknowledgement-race run](../../testdata/measurements/native-authority-v1-final.log)
adds tenant isolation and a newer write immediately after confirmed completion.
The [in-flight independence run](../../testdata/measurements/native-authority-v1-inflight-regression.log)
also completes an unrelated key while another worker is paused before native I/O.
The real PostgreSQL/Doris tests check:

- independent connection pools racing incompatible same-revision writes: one winner;
- no native rewrite for unchanged replacement or repeated deletion;
- stale updates/resurrection rejection and tenant-scoped identity;
- dropped successful HTTP response recovered from exact native visibility;
- fabricated success without visibility remains pending while another key progresses;
- actual child-process death after durable admission, before submission, and after
  native visibility; two background workers recover all three without caller retries;
- live lease exclusion, takeover after expiry, and a paused old worker resuming
  after newer replacement, no-op advancement and deletion;
- removal of the **exact fixture label**, followed by a successful new native load
  of the old bytes: newer deletion and authority head remain intact;
- full-lane backpressure, independent other-lane progress, and zero pending intent
  bodies / queued bytes at the end.

The label-removal test uses the engine's documented
[CLEAN LABEL](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/data-modification/load-and-export/CLEAN-LABEL/)
operation and verifies that the old label really can load again. Only that test
label is removed; this is **not** a production cleanup policy. It exercises absence
of native label memory without waiting days, not the timing of automatic expiration.

The [full regression run](../../testdata/measurements/native-authority-v1-regressions.log)
passes with `go test -race`: authority tests, original native raw/array/replace/delete
semantics, the 8,192-record join/sum fixture, architecture consistency tests, and
protocol/unit tests. `go vet ./...` passes. No model calls were made.
The [structured report](../../testdata/measurements/native-authority-v1.json) retains each
run separately, including the still-negative direct-engine authority controls.

The actual Compose worker independently completed eight durable intents:
[seed](../../testdata/measurements/native-authority-compose-seed.log) only admitted them;
[verification](../../testdata/measurements/native-authority-compose-verify.log) only read
their completed heads/native rows. No in-process recovery call ran in either phase.

## Scope and next decision

This closes the tested **single-record admission/recovery gap** in the isolated
candidate. It does not complete Gate A or qualify a production system.

- The authority must be the exclusive writer of a fresh/enrolled native table.
  Existing native rows cannot be assumed to have authority heads. Direct engine
  writes, table recreation, or inconsistent PostgreSQL/native restore violate this
  contract; adoption and coordinated backup/restore are not implemented.
- This is one record per native submission, not atomic multi-record API admission
  or a throughput-qualified batcher. Existing direct-batch engine tests are separate.
- **Every changed body currently passes through PostgreSQL's temporary outbox.**
  Bounding retention does not remove that bandwidth/WAL cost. Single-record load
  overhead and outbox throughput must be measured before production promotion.
  If this control path limits ingestion, it needs a qualified batching/staging
  design; do not claim that adding native workers fixes PostgreSQL throughput.
- One PostgreSQL instance is not a demonstrated horizontally sharded control plane.
  Namespace/identity routing and head/tombstone growth remain Gate C work. The
  lane limits are backpressure for this candidate, not promised maximum deployment size.
- Current-head observation does not recreate historical operation receipts or
  snapshots. A native row may become visible before control acknowledgement; this
  is committed-current-read semantics, not an atomic PostgreSQL/Doris transaction.
- [Typed query coverage](NATIVE_QUERY_CONTRACT.md) now has a validated compiler
  and live correctness tests, including guarded numeric fallback. The next work
  is integrated schema/LLM/native execution and type-preserving column access;
  the compiler's current raw-JSON scan baseline is not qualified at scale.
- Node/database failure, backup/restore, sustained mixed load and horizontal scaling
  are unqualified. No 50-TB or broad LLM accuracy claim follows from these tests.

## Local execution

Keep the existing `json-storage-distributed-postgres-1` running. Stop the unrelated
Trino/old-engine services in the small qualification VM while native Doris runs;
preserve volumes. Use the native Compose base plus existing memory overlay.

```sh
cd tests/nativejson
DORIS_AUTHORITY=1 go test -race -count=1 -run '^TestNativeAuthority$' -v .
```

The test uses the local PostgreSQL fixture on port 15434 and native SQL/load ports
19030/18040. Override with `NATIVE_AUTHORITY_PG`, `DORIS_SQL_ADDR`, `DORIS_LOAD_URL`.
No `.env` model keys are read. Every run creates an isolated retained namespace.

For continuous recovery of a provisioned authority namespace:

```sh
NATIVE_AUTHORITY_NAMESPACE=nativejson_authority_example \
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.authority.yaml --profile authority \
  up -d --build authority-worker
```

Run that command from the repository root; replace the example namespace with an
actually provisioned native table/authority scope. The worker is local qualification
code using fixture credentials, not an externally exposed production deployment.
