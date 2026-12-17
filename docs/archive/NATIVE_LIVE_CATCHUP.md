> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Live changed-record catch-up before expansion cutover

2026-09-28. Fresh opt-in candidate layout:
`jsonstorage.native.records/live_expandable_v1`.

Expansion now reduces changed-record backlog while reads and writes continue,
instead of doing all that work under the final write fence. The same four-case
load sweep passes exact raw/revision, scalar, same-element array and compound-join
checks. Its final fence is **0.550–0.728 seconds**, compared with **0.615–3.752
seconds** in the earlier sweep on the same resource limits. This repairs a measured
availability bottleneck; it does not establish production capacity or LLM accuracy.

Important follow-up: the [512.3-MiB shared-worker gate](NATIVE_MULTISCOPE_EXPANSION.md)
exposed result-serialization memory pressure and a 17.719-second sampled fence
when other scopes delayed servicing cutover. Priority scheduling and byte-aware
bulk pages are now implemented. The small-fixture timing below is historical,
not a bound for larger collections or concurrent expansions.

## Implementation and correctness contract

`CreateLiveExpandableNamespace` provisions a fresh namespace. `RequestExpansion`
and the normal `Authority.Run` workers drive and resume it automatically. There
is no new service or manually triggered catch-up step. Automatic capacity sizing
and public API adoption remain separate. Existing native namespaces are not
relabelled or migrated; older bound workers refuse the new layout marker.

The finite bulk-copy cursor, exact native comparison, immutable revision bodies,
retained tombstones and never-reused generation names remain unchanged from the
[online protocol](NATIVE_ONLINE_EXPANSION.md). The new path adds:

1. **Versioned change markers.** Admission records the key, logical revision and
   wire size in the same PostgreSQL transaction as the intent. Higher revisions
   replace older markers; rejected admissions roll back their marker changes.
   Pending intents admitted before expansion are seeded while its gate is held.
2. **Eligible snapshot selection.** After bulk copy, each live pass selects at
   most 64 keys, with at most 8 MiB of sampled wire sizes. The same control-store
   statement checks the acknowledged physical payload revision and excludes
   pending intents. Selecting a pending revision and checking only at cleanup
   would be unsafe: that intent might finish between copy and cleanup.
3. **Exact native verification without record locks.** Copy and comparison hold
   no head/dirty-row locks across native I/O. All raw, revision, tombstone and
   projection/proof columns must match, and the copied physical revision must be
   at least the sampled acknowledged payload revision. Logical no-ops can have a
   newer logical revision than their physical payload. A delete of a never-stored
   record instead requires verified absence from both partitions.
4. **Conditional cleanup.** Delete the marker only if its sampled revision is
   still current and there is no pending intent. A concurrent admission either
   changes the revision first, making cleanup preserve it, or waits for cleanup
   to commit and then re-creates the marker. Tests exercise both lock orders and
   PostgreSQL's recheck after waiting on an uncommitted update. Reinsertion after
   a logical-only delete also leaves the new marker intact.
5. **Separate checkpoint commit.** Commit live cleanup without upgrading the
   shared scope gate. An admission can hold that shared gate while waiting for
   cleanup's row lock; upgrading first would introduce a deadlock cycle. A crash
   before commit repeats the work; a crash after commit preserves the verified
   progress. An unchanged, unexplained mismatch quarantines the job, not the data.
6. **Bounded cutover admission.** Only attempt the final fence with at most eight
   dirty keys, 1 MiB of their recorded wire sizes and four pending intents. Read
   only threshold-plus-one candidates, not a collection-wide count/sum. Recheck
   under an exclusive, non-waiting admission gate before committing the fence.
   A raced budget increase leaves writes available and returns to live catch-up.
7. **Pre-replacement drain deadline.** The persisted PostgreSQL-clock deadline
   allows two seconds for final drain/copy. If it expires while still draining,
   roll back unfinished cleanup and reopen copying, with a one-second cooldown.
   Do not reopen after reaching the verified/replacement stage: a late successful
   native replacement could otherwise discard newly admitted writes. Reconcile
   the actual native partition identity before reopening in that stage.

These are versioned qualification defaults, not a public tuning API. Wire sizes
are application input sizes, not native disk, RAM or I/O costs. Concurrent growth
can increase actual copied bytes beyond a live page's sampled 8-MiB budget; the
64-key and per-record limits still bound working state. The two-second deadline
is **not a total write-pause SLA**: scheduling, outages and unknown replacement
outcomes can extend the fence. Safety takes priority over acknowledging an
unapplied write.

Coordinators now prioritize fenced jobs and read ready scopes in 16-entry keyset
pages, skipping busy advisory locks and continuing past a fully busy page. This
removes the old fixed-window concurrency ceiling. Working state stays bounded,
but lock probes cost O(busy prefix); this is not a general multi-tenant fairness
guarantee. See the larger follow-up for the seventeenth-job control.

## Measured load gate

Same closed-loop workload, original one-CPU frontend quota, three one-CPU backends,
2-GiB FE/3-GiB BE container limits, one four-CPU VM; no added hardware or service.
Each fixture has a ten-second foreground baseline, concurrent expansion with two
normal workers, and post-cutover traffic. See the [load methodology](NATIVE_ONLINE_LOAD.md)
for exactness oracles and limitations. Largest initial raw population: 33,699,245
bytes, approximately 32.1 MiB. This is not a long-duration soak.

| Case | Records / payload / writers | Expansion | Final fence | Live passes | Sampled dirty peak |
| --- | --- | ---: | ---: | ---: | ---: |
| small | 256 / 4 KiB / 1 | 2.376 s | 0.550 s | 1 | 15 |
| rows | 1,024 / 4 KiB / 1 | 7.381 s | 0.561 s | 2 | 45 |
| bytes | 1,024 / 32 KiB / 1 | 12.758 s | 0.642 s | 1 | 70 |
| churn | 1,024 / 32 KiB / 4 | 19.060 s | 0.728 s | 6 | 230 |

The sweep completed 1,262 foreground writes and 2,228 exact aggregate/array/join
queries, excluding seed writes. Every acknowledged foreground write also passed
its exact raw/revision freshness check. Every case used one fence attempt, without
a deadline reopen. The churn case's
maximum per-writer acknowledgment gap was 1.005 seconds, versus 4.064 seconds in
the original sweep. Copying query p95 was 207 ms; write p95 was 329 ms. An earlier
live churn run also passed with a 0.762-second fence, five live passes and 208 peak
sampled dirty keys. These are individual local runs, not statistical latency SLOs.
The sweep preceded the final busy-scope scheduler change. Its subsequent final-code
churn repeat also passed: 19.411-second expansion, **0.819-second fence** and 233
peak sampled dirty keys. The dirty journal was reclaimed after completion.

The aggregate fixture keeps business fields invariant during load and changes an
epoch/raw payload; exact raw/revision checks detect stale replacements separately.
This is storage/compiler evidence, not new hosted-model navigation evidence or a
proof of arbitrary cross-statement snapshot semantics.

## Safety and regression evidence

`TestNativeLiveExpansion` covers concurrent replacement/delete/insert, logical
no-ops, rejected admissions, pre-epoch and mid-pass pending intents, cleanup lock
races, a byte-heavy dirty record, deliberate deadline expiry and autonomous
two-worker completion. Its independent raw/scalar/array/compound-join oracle runs
through the protocol. Seven subprocess deaths cover temporary creation, live
load, uncommitted cleanup, durable cleanup, final fence, verification and native
replacement.

`TestNativeLiveExpansionControls` separately covers corrupt-copy quarantine,
pending-count refusal, logical-only deletion/reinsertion, drain timeout, cleanup
waiting on an uncommitted admission, budget growth between checks and a busy first
scope. All seven pass, as do the previous online/maintenance/bounded/routed live
compatibility gates. Full module `go test -race ./...` and `go vet ./...` pass.
Evidence lives under `tests/nativejson/testdata/measurements/`:

- `native-live-expansion-v1` through `v5` (`.json/.log`); successive added controls.
  The v5 log retains final regression results but has truncated verbose routed
  evidence; its separate JSON contains the complete live protocol report.
- `native-live-load-churn-v1.json/.log`, `native-live-load-churn-v2.json/.log` and
  `native-live-load-sweep-v1.json/.log`.
- Earlier compatibility results: `native-live-online-compatibility.json` and
  `native-live-maintenance-compatibility.json` (combined v2 log).

From `tests/nativejson`, with the existing replicated Docker fixture running:

```sh
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_LIVE_EXPANSION=1 NATIVE_LIVE_EXPANSION_REPORT=/tmp/live-expansion.json \
go test -race . -run '^TestNativeLiveExpansion' -v -count=1 -timeout=10m

DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
DORIS_ONLINE_LOAD=1 NATIVE_ONLINE_LOAD_LAYOUT=live \
NATIVE_ONLINE_LOAD_REPORT=/tmp/live-load.json \
go test -race . -run '^TestNativeOnlineExpansionLoad$' -v -count=1 -timeout=35m
```

Optional `NATIVE_ONLINE_LOAD_CASES=churn` selects the highest-churn case. No model
credentials are used. Fresh test namespaces and preserved volumes retain evidence.
After testing, the native qualification containers were stopped and all seven
original application services were restored and checked healthy; no volumes were
deleted.

## What remains before production scale

This removes the requirement to drain *all* changes from the whole bulk-copy
interval under a write fence. It does not guarantee catch-up convergence if
ingestion consumes all available maintenance capacity. Above the entry thresholds,
normal reads/writes remain available, but resizing may not finish; small attempted
drains can also exhaust their time budget and retry. Explicit headroom/admission
policy, backlog observability and predictable multi-scope scheduling still matter.

Next gates should grow native **bytes and sustained change rate**, measure scan/
temporary-replica/compaction work and exercise multiple busy scopes, then show
additional independent-node resources restoring headroom. Do not replace that
with more tiny record-count tests. PostgreSQL authority/journal scale and HA,
frontend HA, automatic collection provisioning/sizing and integrity repair remain
unqualified. Keep the separate held-out LLM/catalog-growth accuracy gate: engine
correctness does not prove the model chose the right collection, join or filter.
No 5-TB/50-TB, thousands-of-users or unlimited-size claim is warranted yet.
