> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Automatic durable collection profiling

Date: 2026-09-19

This extends [collection raw storage](COLLECTION_RAW_STORAGE.md) with a persistent,
automatic profiling worker in the isolated distributed candidate. It does not
expose collection HTTP endpoints or enable the distributed LLM planner. It reuses
PostgreSQL, Trino and the existing Go profiler; no new third-party product is added.

Follow-up: [revision admission](COLLECTION_REVISION_ADMISSION.md) now suppresses
unchanged-payload file writes and profile invalidations, while advancing logical
revision metadata atomically. It adds current-head checks, not a payload mirror.

[Incremental snapshot profiling](INCREMENTAL_PROFILE_STREAMS.md) now processes
bounded pages into a resumable evidence union, rather than stopping at 1,024
total records. All existing schema, checkpoint and physical scan budgets remain.

## Publication and scheduling

Successful collection publication queues the affected physical slices in the
**same PostgreSQL transaction** as the published raw/derivative snapshot pair.
Failed publication cannot leave queued work behind, and a committed publication
cannot omit its invalidation. Preparation alone does not enqueue anything.

There is one job row per touched active slice, not one per record, collection or
revision. Repeated writes increment its generation, clear its old summary and
coalesce into pending work. Only bounded mutation/routing-key batches are examined;
there is no scan of all records, collections or routing leaves on each write.
Empty collection registration does not create jobs.

An atomic split removes the retired parent's job and queues 16 children, regardless
of collection count. A running parent attempt retains its independent snapshot
pin; its output cannot recreate the retired job. Physical slice maintenance also
requeues the selected slice, allowing a prior inventory-budget refusal to be
reconsidered after compaction. Collection maintenance now uses the existing
verified no-op path for its empty reserved derivative table.

The worker polls automatically once started. A partial index selects the oldest
pending job within its assigned namespace. Pending writes coalesce without losing
their queue age; a stale completed attempt yields its position so a repeatedly
dirtied slice does not permanently occupy the front. No all-namespace discovery
loop or per-collection service is introduced.

## Source consistency and recovery

Claim captures the current snapshot pair and routing version under the publication
lock, and atomically creates a durable reader pin and attempt record. Object reads
and database queries run outside that row lock. The worker retains a PostgreSQL
session advisory lock to serialize attempts within the namespace. A fresh token
also fences result/status writes by an old process whose connection was lost.

Completion atomically stores the bounded summary and releases its attempt/pin.
The summary is accepted only if the slice's desired generation still matches.
A concurrent replacement or delete makes the old output ineligible; newer pending
work remains. Splitting removes the parent job, so parent output is discarded.
Unrelated-slice changes need not invalidate an unchanged slice's evidence. Every
stored summary carries its original snapshot, route version and generation;
these are not silently relabeled as a newer table snapshot.

Recovery distinguishes:

- **Claimed, not submitted:** a restarted worker resumes the same protected source.
- **Submitted with a durable query ID:** it checks that exact query. A confirmed
  terminal read can be safely repeated if its result was lost, at most three
  submissions per page. Running queries remain protected.
- **Submission without a saved ID, or unavailable query history:** retain the pin
  and report uncertainty. No timeout, expired lease or cancellation acknowledgment
  is treated as proof that a remote reader stopped. This blocks this namespace's
  worker until the uncertainty is resolved; automatic recovery for this window is
  **not implemented**. Other namespaces are independent.

The last case is deliberately fail-closed, not a claim of complete autonomous
failover. Qualification kills a real process in each crash window. The uncertain
fixture retains its one pin; it must not be casually released in a real deployment.

## Bounded work and coverage

Current qualification limits are:

- One active attempt per assigned namespace; the existing maximum of eight total
  reader pins per namespace is unchanged.
- Existing partition admission: at most eight selected data/equality-delete files,
  four MiB selected file bytes and bounded metadata reads/manifest entries.
- At most 64 records / 128 KiB decoded identity/body bytes per page, and 32
  collections in one slice profile. Bounded evidence merges replace the original
  total-record cutoff; only proven EOF allows final publication. A truncated
  prefix is never reported as complete.
- Per collection: 64 fields, 128 retained distinct hashes per field, 32 KiB charged
  profile metadata, and the profiler's existing parser/depth/scalar limits.
- At most one MiB of serialized public summary and four MiB of separate private
  merge state per job. Samples are not retained. Private sketch hashes are not
  included in public summaries or sent to a model.

These are refusal/admission bounds, not proven architectural capacity ceilings.
Growing collection fanout, files or paths still requires bounded subdivision or
other qualified evidence layouts, not raising every cap or marking a prefix
complete. Streamed row processing is implemented; automatic split admission is
still a separate open gate. The selected file budget does not establish bounded
total Trino metadata work or cheap repeated scans across many pages.

`ready` means a bounded scan produced a summary; its `coverage_complete` flag can
still be false. Ambiguous JSON, unsupported evidence or field limits remain
explicitly incomplete. A whole-job budget/inventory failure produces `refused`
with no usable summary. A subsequent write, split or slice maintenance automatically
requeues work. Inventory/transport failures are not yet finely classified into
transient versus permanent refusals. Never treat an absent job, pending/refused
job, omitted collection or incomplete field profile as proof of data absence.

Only current per-slice summaries and private merge states are stored. There is no
unbounded summary history or PostgreSQL raw-payload mirror. The follow-up
[aggregation operator](COLLECTION_PROFILE_AGGREGATION.md) persists versioned
mergeable sketches and tests bounded parent rebuilding. The subsequent
[durable catalog](DURABLE_COLLECTION_CATALOG.md) now runs parent scheduling in this
same worker and offers bounded selected-collection field cards. Broad discovery
indexes, field-sharded inference and production qualification remain open.
The planner must not fetch every slice summary to answer each question.

## Running locally

The Compose profiler is an optional worker role using the same qualification image
and the existing isolated network. Assign an already-created collection namespace
with lifecycle enabled; the worker does not backfill historical domains silently.

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
FILEPLANE_NAMESPACE=fp_EXAMPLE docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml --profile profiler up -d --no-build profiler
```

Replace `fp_EXAMPLE` with the actual numeric `fp_...` namespace. Normal polling is
five seconds. Writes then schedule work automatically—there is no per-write
trigger command. This is an isolated candidate worker, not a production deployment
command or a profile service wired into `/v1`.

Reproduce the qualification with an unused report path:

```sh
go run ./cmd/distributed-qualify -mode fileplane-profile-jobs -disposable -output testdata/measurements/profile-jobs-new-run.json
```

The test uses 50-ms in-process polling for most checks and separately runs the
actual `/profile-worker` binary at its normal interval. Reports preserve the initial
and later local-disk-exhaustion failures; successful functional tests are separate
from the unchanged engine-memory gate. Only inspected obsolete binary build-cache
layers were removed to restore disk headroom; data volumes and reports were kept.

Evidence in `testdata/measurements`:

- `fileplane-profile-jobs-initial.json` and `fileplane-profile-jobs-final.json`:
  local VM disk exhaustion before functional checks; retained failures.
- `fileplane-profile-jobs-retry.json`: first successful recovery/split run.
- `fileplane-profile-jobs-verified.json`: adds empty-stage maintenance and the
  standalone worker process.
- `fileplane-profile-jobs-fairness.json`: final eight check groups pass in 8.36 s,
  including queue-position yielding after a stale attempt.
- `fileplane-profile-jobs-collections-regression.json` and
  `fileplane-profile-jobs-split-regression.json`: raw collection and legacy atomic
  split/crash/rollback regressions pass.

Engine lifetime peaks remain 89.24%, 84.14% and 87.16%, below the unchanged 95%
gate, without an engine restart to reset peaks. Root unit/static checks and nested
file-plane unit/race/static checks pass. These tiny-fixture durations and memory
results are not a throughput, fairness-under-load or production capacity SLO.

## Next gates

1. Cross-operation revision admission and unchanged-content suppression now pass
   in the follow-up, including a separate metadata-index cost measurement. Next
   qualify authority throughput, finite receipt/tombstone history and placement;
   there is still no PostgreSQL JSON mirror or whole-collection comparison scan.
2. Bound and aggregate profile evidence across many slices, qualify backlog/fairness,
   continuous mutation, pending-job growth, multi-domain workers, field/collection
   fanout and finite SQL storage. Continuous writes may prevent a current-generation
   result from completing; freshness must be measured, not assumed.
3. Resolve the uncertain remote-reader submission window before claiming complete
   automatic crash recovery or safe physical reclamation.
4. Deliver the first generic, validated natural-language join/aggregate over these
   collection schemas, including arrays, mutations and unrelated-domain fixtures.

No model calls, 50-TB scale test, thousands-user concurrency result or distributed
LLM accuracy result is credited to this worker test.
