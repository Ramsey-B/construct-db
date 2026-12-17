> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Concurrent reads/writes during partition expansion

2026-09-28. Fresh opt-in candidate protocol:
`jsonstorage.native.records/online_expandable_v1`.

Bulk copying no longer requires pausing writes to the collection being expanded.
Reads and acknowledged writes continue against its live partition. This is **not
zero-pause resizing**: final outbox draining, changed-key catch-up, replacement and
reconciliation still fence new writes to that collection. Reads remain available.
The older maintenance-only protocol is unchanged. Follow-up:
[live pre-fence catch-up](NATIVE_LIVE_CATCHUP.md) implements version-safe cleanup
and bounded final-drain admission in a fresh `live_expandable_v1` layout. This
document describes the preceding online protocol, retained as a regression target.

## Implemented protocol

`CreateOnlineExpandableNamespace` provisions a fresh namespace. Existing
`RequestExpansion` and the normal `Authority.Run` loop manage durable jobs; workers
resume after restart without a new request. Automatic capacity sizing is separate
and is not implemented. No extra engine, queue service or model is introduced.

```text
active → copying + dirty-key tracking → draining/catch-up → verified → active
         reads and writes continue     reads continue; new writes retry
```

1. The request takes the scope's admission gate briefly and establishes a unique
   epoch. It also records pending intents admitted before that epoch. Those writes
   could become visible after a copy page has already passed their key.
2. Every admission during copying records its ID in PostgreSQL in the **same
   transaction** as the authoritative write intent. Repeated replacements retain
   one dirty entry, not copies of every raw payload. Failed admissions roll back
   their dirty entry too. Logical no-ops and retried pending writes are safe.
3. The first copy step selects a high-water key after the epoch has started.
   The high-water key and cursor are durable. New tail inserts cannot keep extending
   the bulk copy forever; they enter the dirty set. Inserts behind the cursor do too.
4. Native copy statements use explicit sets of at most 64 IDs, not mutable ranges
   that concurrent inserts could inflate. Verification streams source/target pairs,
   comparing raw bytes, revisions, tombstones and all projection/proof columns.
   A mismatch is acceptable during copying **only if its ID is durably dirty**.
   The journal is read after the native comparison: any mutation visible in that
   comparison had to commit its journal entry before dispatch. Dirty entries are
   never removed during this bulk phase.
5. Coordinators serialize using a transaction-scoped advisory lock separate from
   the admission gate. Bulk native work holds a shared gate lock, compatible with
   foreground admissions. Gate upgrades occur only for short control-state
   checkpoints. Native work is not held inside foreground admission transactions.
6. At the finite copy endpoint, the gate transition fences new admissions. The
   worker drains all pending immutable intents, then re-copies dirty IDs in 64-key
   pages from the stable live partition. Every pair must now match exactly.
   Deleting those journal entries and recording progress commit together; a crash
   before commit causes safe re-copy, not lost changes.
7. Existing never-reused generation names, native partition-ID validation and
   revision dominance protect replacement/reconciliation and late old writes.
   Only verified native state reopens admission. Successful writes are never
   acknowledged solely because they were queued.

The protocol assumes all writes use qualified authority workers, immutable
revision bodies and retained tombstones. Direct SQL writes, administrator DDL and
old unbound writers are outside that contract. The separate layout marker makes
older bound workers refuse this version. Do not relabel old tables in place.
Bootstrap adds one nullable high-water column and a dirty-ID control table; it
does not migrate existing native data or change previous layouts' admission rules.

Integrity failures quarantine the job (`ready_at = infinity`), never publish the
bad copy. If still in bulk copying, the original remains writable and changes
remain journaled. If already in final catch-up, admission stays fenced. Neither
case silently discards the dirty set. Repair/cancel workflows remain outstanding.

## Evidence and limits

The three-replica local fixture starts with 131 source records and 16 duplicate-
bearing compound-join targets. It exercises replacement, deletion, no-op writes,
pre-epoch pending intents, insertion behind the cursor and beyond the high-water
key, escaped Unicode IDs and an integer above 2^53. Six writes (five to the copying
collection, one to another collection) are acknowledged while a coordinator's copy
transaction is deliberately held open. Exact raw reads, scalar sums, same-element
array filters and compound joins run while that transaction remains open.

The final suite kills subprocesses after epoch creation, temporary creation,
uncheckpointed page loading, durable page checkpointing, final fencing, catch-up
loading, verification and native replacement. It then runs an entire second
expansion with two autonomous workers: **2 → 8 → 16 buckets**. Separate controls
corrupt both an unchanged and a dirty record; neither bad copy can replace the
original. Journal entries are reclaimed after successful catch-up.

Evidence is in `tests/nativejson/testdata/measurements/native-online-expansion-*`.
Earlier v1/v2 fixtures have fewer controls. The race-enabled v3 run adds the finite
high-water check and both corruption controls; its 70-dirty-key ordinary cutover
took **1,126 ms** from the observed fence notification to active notification.
That excludes most initial data loading and is not a latency SLO. The final v4
suite additionally kills a worker after an uncheckpointed online page load and
passes all eight crash boundaries, both corruption controls and the previous
maintenance/routed live regressions; its ordinary fence measured **1,184 ms**.
The bounded-layout live regression passes separately (the combined v4 command
skipped it because its opt-in flag was not set). Full module race tests and vet
also pass. Logs preserve these distinctions.
These are tiny correctness fixtures, **not sustained throughput, independent-node
capacity, 50-TB certification or hosted-LLM accuracy evidence**.

Reproduce from `tests/nativejson`, with the provisioned replicated fixture running:

```sh
DORIS_ONLINE_EXPANSION=1 \
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
NATIVE_ONLINE_EXPANSION_REPORT=/tmp/native-online-expansion.json \
go test -race . -run '^TestNativeOnlineExpansion' -v -count=1 -timeout=6m
```

## Next scaling decision — still required

Follow-up: [sustained coexistence gate](NATIVE_ONLINE_LOAD.md) now passes exact
concurrent reads/writes across record, byte-size and churn sweeps. It confirms a
remaining limit: write fencing grows to 3.752 seconds for 230 sampled dirty keys,
and doubling frontend CPU does not eliminate it. The subsequent live layout now
implements safe pre-fence catch-up and drain budgets, reducing the repeated churn
fence to 0.728 seconds on the original resource limits. Larger
capacity qualification remains open; the maximum tested fixture is 32.1 MiB.

Removing the full-copy write fence fixes one availability problem; it does not
establish unlimited scaling or a bounded cutover pause.

- Measure foreground read/write latency and copy throughput as **bytes and change
  rate** grow, including temporary replica space and compaction contention.
- The dirty set is O(distinct changed records), stored in the control database.
  It can approach the whole collection. Final catch-up can therefore approach a
  full-copy pause on a very hot collection. It needs an explicit pause/backlog
  budget and, if that budget fails, version-safe unfenced catch-up or a different
  engine growth primitive. Do not hide this with early acknowledgments.
- Page cardinality bounds Go working state, not native scan cost or bytes per
  page. High-water selection, key pagination and copy verification still need
  physical-cost qualification on much larger native data.
- Gate checkpoints can briefly return retryable `ErrMaintenance`; final draining
  can last longer. **Strict uninterrupted write availability is not implemented.**
- Multi-scope scheduler fairness, control-store capacity/HA, independent-node
  failures, automatic sizing/provisioning and integrity repair remain gates.
- Preserve the separate held-out LLM/catalog-growth accuracy program. This work
  changes storage availability, not model selection or relationship inference.
