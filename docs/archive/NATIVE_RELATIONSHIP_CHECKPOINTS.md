> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Durable relationship partition checkpoints

2026-10-01. Follow-up to the [bounded value-summary core](NATIVE_RELATIONSHIP_SKETCHES.md).
The native qualification adapter now maintains durable partition generations and
can rebuild/persist their value summaries automatically in the existing worker.
**This is checkpoint maintenance, not a completed replacement candidate-discovery
pipeline or production qualification.** No hosted calls, new service or dependency.

Follow-up: [adaptive ranges and durable aggregation](NATIVE_ADAPTIVE_RELATIONSHIP_RANGES.md)
now replace the selected worker's fixed-size rebuild with recursive range splits
and 16-child merges. The v1 protocol/results below are retained as historical
evidence; fixed range-size limits are now leaf work budgets. Field limits,
collection-wide candidate integration and scale qualification remain open.

## Consistency protocol

New physical writes increment a collection/key-hash partition's generation and
pending count in the SAME PostgreSQL transaction as the immutable outbox intent.
The outbox records its tracking generation. Recovery decrements pending in the
same transaction that updates the current head and removes the intent, and only
after native visibility was verified. Batched writes use the same admission and
completion paths. Content-identical logical revisions need no new checkpoint.

A reader cannot use a checkpoint while pending writes exist or its built
generation differs from the current generation. A builder:

1. Claims one dirty, non-pending partition with a durable random lease token.
2. Pages its current record identities through an indexed PostgreSQL key range.
   Reads raw data from the native engine in bounded ID batches; verifies payload
   revision, deletion state, exact raw length/hash, and complete page results.
3. Builds typed, tenant-bound coordinated summaries. Tombstones remove values;
   mixed/unsupported types quarantine the field rather than preserving old keys.
4. Publishes only if generation, zero-pending state and lease token still match.
   Failed builds retain the prior state and timestamp but remain unavailable as
   current evidence. An expired worker cannot overwrite a new lease holder.

No PostgreSQL transaction/partition row lock spans native I/O. The final update
locks one metadata row briefly; its contention and serialization cost still need
offered-load measurement. A crashed builder's lease expires; another instance
resumes from the durable dirty state. Nothing depends on an in-memory cursor.

The persisted hash format is versioned, canonical and bounded. Restore validates
field/capacity binding, cutoffs, sorted unique hashes, multiplicities and counts.
Unknown/duplicate/noncanonical fields, corrupted state and incomplete coverage
refuse. Hashes are private metadata, not anonymized exports or model context.
Corruption is detected on read; automatic repair of otherwise-clean corrupt
checkpoints is not implemented in this slice.

## Autonomous worker and compatibility

Opt in on the existing authority worker:

```dotenv
NATIVE_RELATIONSHIP_SKETCH_REFRESH=1
NATIVE_RELATIONSHIP_SCOPES=[{"tenant":"example","left":"sources","right":"targets"}]
NATIVE_RELATIONSHIP_REFRESH_SECONDS=30
```

This mode runs checkpoint maintenance INSTEAD OF the old prefix candidate
publisher, not both masquerading as one qualified discovery mechanism. It does
not yet publish replacement candidates or change approved relationships.
Without the flag, existing discovery behavior is unchanged. Invalid flag values
or missing enrollment refuse startup. Ready work drains in bounded 32-job turns;
the configured interval is used when idle, with a short yield between full turns.
Workers share the existing protected background execution permits.

Bootstrap marks only empty namespaces as fully tracked. Already-populated
namespaces require an explicit baseline migration, which is not implemented yet.
Restarting/bootstrap alone cannot label old data fully covered. Pre-upgrade
outbox intents have tracking generation zero and can finish without incorrectly
decrementing another intent's counter. New admissions are tracked even before
the optional summary worker is enabled.

All writers for an enabled namespace must run the updated authority protocol;
mixed-version rolling writes are NOT qualified. Do not enable this by silently
adopting existing production tables. No public application backend cutover.

## Bounds and remaining scale work

The first durable layout uses 256 identity-hash partitions per collection,
256 retained hashes per field, 64 observed paths per partition, 64 identities per
native lookup page, 2,048 current heads and 8 MiB raw input per rebuild, 64 KiB per
raw record, and 4 MiB per persisted checkpoint. Native work has a 15-second
deadline, claims a 30-second lease, and uses bounded retry scheduling. Limits
refuse incomplete results; they do not turn skipped input into missing fields.

These are prototype work envelopes, NOT a scalable final partition layout. Dense
partitions and wide schemas can exhaust them, so this is not qualified for large
collections merely because storage accepts more records. Required next work:

- Adaptive partition/field work manifests, generation-fenced baseline migration
  and durable hierarchical aggregation. Do not load every partition/field blob
  into a query process or rebuild an entire collection per change.
- Candidate indexes plus skew refinement/targeted membership checks. The small-
  source/large-target recall failure documented in the core remains unresolved.
- Complete-manifest fencing when publishing aggregate evidence/candidates, then
  integration with approval and `AskDiscovered`. A single checkpoint is not proof
  of a complete collection profile or a semantic relationship.
- Native query-plan/I/O checks, dirty backlog/age metrics and sustained concurrent
  reads/writes with added capacity. Admission now adds a generation-counter update
  and outbox binding, and completion adds a decrement; earlier capacity results
  do not qualify these extra costs. Repeated writes to a rebuilding partition may
  repeatedly invalidate it; refresh availability under load remains a gate.
- Restart/process-death testing beyond the lease-boundary simulation, explicit
  corruption repair, privacy policy and disk/metadata working-set budgeting.

The old unexplained live-model wrong answer remains open independently. Neither
durable checkpoints nor successful scripted queries resolve that failure.

## Verification

The checkpoint integration test exercises the actual local PostgreSQL/Doris
write/recovery path and the worker loop (with an accelerated test polling timer).
It checks pending-write refusal, no-op revisions, automatic replacement/deletion,
concurrent-write publication rejection, unchanged freshness on failure, restart
from durable state, stale lease-token refusal, type quarantine, oversized-record
refusal/retry, complete multipage reads, bounded persisted hashes, draining more
than one 32-job turn without waiting for the idle interval, corruption
refusal and untracked-namespace rejection. Lease expiry is fault-injected in the
fixture; it is not a claim of an OS process-kill test for this new worker.

One unit test initially found that the helper accepted trailing text after JSON;
an explicit whole-document validity check fixed it. The first combined native
suite also enabled replicated batch tests against the one-backend fixture; those
failed provisioning because they require three replicas/quorum two. That attempt
is not credited as a passing suite, and replication requirements were not relaxed.
Completed local verification:

- Core codec/sketch race suite: pass, 4.826 seconds; core `go vet`: pass.
- Full native race suite with single-node authority, relationship, collection
  discovery, field-catalog and checkpoint gates: pass, 199.611 seconds. This run
  preceded the final ready-backlog scheduling change.
- Final checkpoint/parser race tests, including that scheduling change: pass,
  12.025 seconds. [Retained checkpoint report](../../tests/nativejson/testdata/measurements/native-sketch-worker-v1.json)
  records 303 heads in one paginated partition and 256 retained field hashes.
- [Relationship/answer-contract regression](../../tests/nativejson/testdata/measurements/native-sketch-relationship-regression-v1.json)
  and [collection-discovery regression](../../tests/nativejson/testdata/measurements/native-sketch-discovery-regression-v1.json)
  retain the scripted checks from the full single-node suite. They exercise the
  existing candidate publisher, not a sketch-backed candidate pipeline.
- Native `go vet ./...`: pass. No hosted model calls in these runs.
- Full native race suite with the replicated batch gate on the proper one-FE,
  three-BE fixture: pass, 44.414 seconds. Includes an explicit assertion that
  batch completion settles all pending relationship counters. Reservation,
  cancellation, rollback, takeover and crash-recovery regressions also pass.

[Verification record](../../tests/nativejson/testdata/measurements/native-sketch-verification-v1.json)
retains run scopes and the initial failed fixture selection. Disposable Doris
fixtures use isolated volumes; their generated records are regenerable. The
existing control PostgreSQL retains test namespace metadata for inspection.

These fixtures validate correctness with bounded synthetic records. They do not
measure sustained load, added-capacity scaling or live-model answer accuracy.
