> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Slice-scoped staging with a bounded exclusive fallback

This changes the isolated collection file-plane candidate, not production `/v1`.
It is a **partial removal of maintenance/write exclusion**, not a non-blocking
commit implementation or proof of massive-scale capacity.

## Implemented protocol

Previously, reserving any compaction or split blocked every collection write in
its physical domain for the entire remote rewrite. The automatic worker now:

1. Reserves the selected slice and pins the exact raw/items source pair. It does
   not set the domain's active operation while executing private repair SQL.
2. Rejects writes touching that slice, including mixed-slice batches. Writes to
   other slices can be admitted and published normally, with unchanged durability
   and receipt semantics. The reservation is checked again **inside admission,
   after acquiring the domain lock**, not just in an unlocked preflight.
3. Reconciles both private engine stages to terminal outcomes. Uncertain queries
   retain their job, intents and source pin; a timeout never authorizes cleanup.
4. Takes the domain lock, verifies the worker token/operation/epoch and checks
   pending admissions and unrelated open intents in a new statement after locking.
   Once repair is terminal it durably closes **new** admission, but lets previously
   admitted writers finish. This prevents continuous new traffic from starving
   publication. Restart retains the drain fence; a crashed admitted writer still
   needs normal receipt/owner recovery, not timeout-based abandonment.
5. If the source pair is unchanged, sets the ordinary exclusive publication fence
   and uses the existing hash/lineage validation and atomic pair/routing adoption.
6. If another writer changed either source address, **never publishes the stale
   pair**. In one transaction it retires exactly the two terminal private aliases,
   closes the old intents, records abandonment, swaps the source pin, and reserves
   a fresh operation against the latest pair **exclusively**. The worker resumes
   that operation automatically. There is at most one optimistic attempt followed
   by one exclusive attempt per repair, not repeated speculative retries.

The old operation cannot reuse the replacement token or reopen its closed
intents. Historical reader pins are not replaced or released. Candidate files,
metadata and completed statement records are retained; this transition deletes
only private catalog aliases, not stored JSON or object-store files.

Post-publication cleanup still blocks new writes until its durable job is removed.
Already-published collection request retries still return their original receipt.
Legacy persisted maintenance plans without the new flag retain exclusive behavior.
Migration-target compaction rejects the new flag and keeps its existing protocol.

No raw data enters PostgreSQL. No new service, language runtime, model call or
raised file/byte/reader/concurrency limit is introduced. The abandonment ledger is
operation metadata and, like the existing receipt history, still needs a finite
retention policy before production deployment.

## Why this is not a full scale fix

An unaffected write can now finish during the expensive private staging phase.
But any such publication invalidates whole-table candidate adoption. The bounded
fallback repeats the selected rewrite under the old domain-wide fence. Under
sustained unrelated writes, this can add repair work without eliminating pauses;
under a single hot slice, the original slice backpressure remains. Do not describe
this change as increased sustained throughput without load measurements.

The next architectural gate is **bounded, conflict-aware file-set reconciliation
against the latest snapshot**, or a durable batched-ingress/publication boundary
with explicit accepted-versus-query-visible semantics. Full reconciliation must
preserve concurrent replacements and equality deletes, both table snapshots,
route changes, reader pins and exact profile/catalog invalidation. It must not
scan all unrelated file entries or retry forever under a busy writer.

The repository already rejected the pinned Go `NewRewrite`/`ReplaceFiles` path
for this use unchanged: its metadata work grows with unrelated partitions. See
[the retained measurements](DISTRIBUTED_FILEPLANE_MAINTENANCE.md). Reintroducing
that implementation, lifting budgets or hand-editing Iceberg manifests is not an
acceptable shortcut. Prefer a qualified maintained commit primitive. If none can
meet the bound, change the physical publication boundary instead of adding more
queues or workers to hide the exclusion.

## Verification contract

`qualifyOptimisticIngest` runs deterministic live cases for both compaction and
splitting. It forces a replacement (including array shrinkage) and explicit delete
on another slice between an engine statement and its durable result checkpoint.
It verifies authoritative same-slice rejection, unfinished-admission yielding,
uncertain-attempt protection, one exclusive fallback, atomic pin exchange,
stale-operation fencing, post-publication recovery, exact identities/array counts
and byte-identical historical/current JSON retrieval.
The drain test admits a logical-only write immediately before publication, verifies
new admission is refused, then proves the admitted write still completes before
the repair proceeds.

The existing native-profile, crash-recovery, growth, relational-query and load
qualifications remain required. They are deterministic execution checks, not an
LLM accuracy score or evidence for 50 TB / thousands of concurrent users.

The final [live unit/recovery report](../../testdata/measurements/fileplane-optimistic-drain-units.json)
passes all 26 check entries (some are repeated across the compaction/split cases),
including durable drain fairness. It uses runner
`sha256:55f8d439706a339373571f5d243bec5da4dafda398004d4dcfac4736e0a57624`.
The earlier [pre-drain unit report](../../testdata/measurements/fileplane-optimistic-repair-units-v2.json)
and [pre-drain growth report](../../testdata/measurements/fileplane-optimistic-repair-growth.json)
passed on `sha256:bb2c06aaf39aee3476998ea603bda70904b47b747ba3a92499450af085746a20`.
The [first report](../../testdata/measurements/fileplane-optimistic-repair-units.json)
is retained as failed: its array oracle mistakenly counted root coverage rows
as array elements. The corrected oracle selects `ordinal >= 0`, checks exact
identities and cardinality, and adds the split-conflict case. No storage safety
limit or execution behavior was relaxed to make the test pass.

The final [mixed-load regression](../../testdata/measurements/fileplane-optimistic-drain-load.json)
passes both one-minute phases. The high-rate phase completes 60 scheduled writes
with zero missed slots, write p95 761 ms / maximum 1,592 ms, 66 exact fresh queries,
two explicit fresh-query refusals and 68 exact historical queries. Independent
readiness is 462/600 samples (77%); 57/60 acknowledged revisions are observed
ready before supersession. There are 22 compactions and one split. This workload
updates one hot key, not multiple independent writers; it is a regression check,
**not a throughput win for optimistic repair**. The roughly 1.6-second tail
confirms the remaining hot-slice pause.

The first final-build [growth run](../../testdata/measurements/fileplane-optimistic-drain-growth.json)
is deliberately retained as **failed**: the 58.8-GiB Docker filesystem filled and
PostgreSQL returned SQLSTATE 53100. Reclaiming only the inspected 338-MB runner
source-context cache restored space; no data or services were deleted and resource
limits were unchanged. That run subsequently passed its exact query checks and
released its pins, but correctly failed because worker errors had occurred.

The [clean final-build growth repeat](../../testdata/measurements/fileplane-optimistic-drain-growth-repeat.json)
passes all seven groups through 12,288 records in 112.56 seconds, including real
process deaths, exact cross-collection retrieval/counts, replacement/delete,
historical raw bytes, original child input budgets and complete pin cleanup.
Three additional inspected, unshared runner-binary cache copies were reclaimed
during the repeat to preserve disk headroom; no datasets were removed. Its elapsed
time is not a clean performance comparison because of that cache maintenance.

The [revision-admission regression](../../testdata/measurements/fileplane-optimistic-drain-admission.json)
passes all nine groups, including unchanged-payload suppression, actual catalog
generation fencing, receipt replay, tombstones, historical logical pins and real
process/owner recovery. Repository tests/static checks and nested-module race
tests/static checks pass. Live Docker qualifications use ordinary, non-race builds.

Next acceptance gate: repeat independent multi-key/multi-slice writer loads and
measure optimistic conflicts, duplicated repair work, drain duration and write
tails. Do not treat the single-hot-key regression as that test. The end-state
architecture still needs bounded reconciliation without repeating a whole
selected rewrite after each unrelated publication; this implementation does not
provide it.
