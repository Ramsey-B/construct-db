> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Durable expansion: maintenance protocol qualification

Follow-up: [concurrent-copy protocol](NATIVE_ONLINE_EXPANSION.md) implements a
separate fresh opt-in layout with reads/writes during bulk copying and durable
changed-key catch-up. Final cutover still fences writes. The maintenance-only
layout and evidence described below remain unchanged.

2026-09-28. Implemented an opt-in, fresh-only
`jsonstorage.native.records/expandable_v1` layout. A durable expansion request is
now resumed by the normal authority worker, including after process death or an
unknown native replacement outcome. **This is a maintenance-window protocol, not
low-pause online resizing or a 5–50 TB production qualification.**

## Safety boundary

`CreateExpandableNamespace` provisions native scopes and one PostgreSQL maintenance
row per scope. `RequestExpansion(scope, buckets)` records the operation and fences
new admissions. `Authority.Run` automatically alternates normal recovery with
bounded `MaintainOne` steps; restarting the worker does not require retriggering
the job. Deciding *when* more buckets are needed is not implemented here.

```text
active → draining → copying (durable page cursor) → verified → active
           │              │                          │
           └── failures keep admissions fenced ──────┘
```

- Admissions take a shared scope-row lock through their existing short control
  transaction. Expansion takes an exclusive lock. New admissions to that scope
  receive retryable `ErrMaintenance`; unrelated scopes continue writing.
- Already-admitted immutable intents drain through existing authority recovery.
  Copying cannot start until every such intent has reached exact native visibility
  and completed control acknowledgment. Lease expiry or an HTTP receipt alone
  never establishes this boundary.
- A paused old dispatcher may still send later. After draining, its revision is
  equal to or older than the copied native state. Immutable writes, native sequence
  ordering and retained tombstones make that retry harmless. Do not garbage-collect
  tombstones or allow direct writers outside this protocol. Labels and admitted
  bytes stay unchanged; safety does not depend on labels being retained forever.
- Native replacement adopts a unique generation name. Names are never reused.
  A late coordinator's `REPLACE` still names its retired source, so it cannot
  replace a subsequent generation. PostgreSQL ownership alone would not provide
  that native fence. The engine supports adopting the temporary partition name;
  this behavior is exercised against the pinned build.
  [Native replacement contract](https://doris.apache.org/docs/4.x/data-operate/delete/table-temp-partition/).
- Before reopening admissions, recovery checks the actual formal partition ID,
  routing value and bucket count against the durable job. An unknown or mismatched
  outcome stays fenced. It is never treated as success from a timeout.

The new marker is deliberately distinct from `routed_v1`: older binaries that
bind a table must refuse it rather than ignore maintenance. Provision before
starting writers, use only qualified bound writers, and do not rename/relabel a
live old namespace. An older unbound client or direct administrator SQL is outside
this qualification. Partial provisioning refuses writes until reconciled.

## Bounded work and verification

Each copy step moves at most 64 record keys using native `INSERT ... SELECT`.
The generated scope column is derived natively, not inserted into old wire bytes.
Progress is checkpointed only after exact verification of the page. Recovery
repeats an uncertain page safely instead of restarting a whole partition copy.

Verification streams paired source/target records from one statement, retaining
at most a pair of admitted-size records in Go. It compares original raw bytes,
identity, revision, tombstone, projection, document, schema tags and coverage.
JSON object key order is normalized with lossless number decoding; this is not
count-only or probabilistic hash verification. The end-of-copy check refuses
extra target rows beyond the final cursor. A corrupt copy never replaces formal
data. Integrity failures are quarantined with `ready_at = infinity`; they stay
fenced and require investigation, not a hot automatic retry loop.

Maintenance holds a scope-row lock over one bounded native step, with a 90-second
context bound. Ordinary writes still hold no control transaction over native I/O.
Competing maintenance workers use `SKIP LOCKED`; recovery requires at least two
control connections. Retryable operational failures back off and remain durable.
Per-step partition lookups filter by the exact source/target names; they do not
return all collection partitions for every copied page.
[Native metadata filtering](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/SHOW-PARTITIONS/).
This bounds returned metadata, not a claim about the engine's internal lookup cost.

## Local evidence

The pinned three-BE fixture grows the existing source partition from **2 → 8 → 16
buckets**. It starts with 67 source records, 16 join targets and a foreign-tenant
record; later writes test replacements, deletion, another writable scope and a
deliberately corrupt temporary copy. The source crosses a copy-page boundary and
includes an escaped Unicode ID, nested JSON and an integer above 2^53.

The final gate covers six abrupt subprocess exits (`os.Exit`, no cleanup):

1. After the admission fence commits.
2. After native temporary partition creation, before its ID is checkpointed.
3. After loading a page, before verification/checkpoint.
4. After a verified page cursor commits.
5. After all pages are verified, before replacement.
6. After native replacement, before PostgreSQL records/reconciles that outcome.

Two independent authority worker loops resume the job. Checks preserve complete
stored state, exact sums, same-element arrays, duplicate-bearing compound joins
and raw-record queries. A dispatcher paused before HTTP resumes after cutover and
a newer write without changing data or falsely acknowledging. Test-only fresh
labels also force old payloads through new native transactions: they cannot
overwrite newer data or resurrect a tombstone. A stale first-generation cutover
is refused after a second expansion. Copy corruption leaves original data intact
and the affected scope fenced/quarantined.

Evidence: `tests/nativejson/testdata/measurements/native-durable-expansion-v*.json`
and corresponding logs. Early passing versions have fewer fault controls;
**v6 and v7 pass the final six-crash suite with quarantine** on the warm cluster.
The separate
`native-durable-expansion-routed-compatibility.json` and compatibility log retain
the old routed/bounded live regression. Module race tests and vet pass. These are
tiny correctness fixtures with no hosted-model calls, not capacity measurements.
All test namespaces are retained; their quarantined poison copies are intentional.

Reproduce from `tests/nativejson` with the provisioned three-BE profile running:

```sh
DORIS_DURABLE_EXPANSION=1 \
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
NATIVE_EXPANSION_REPORT=/tmp/native-durable-expansion.json \
go test -race . -run '^TestNativeDurableExpansion$' -v -count=1
```

## Next go/no-go boundary

The affected collection's write pause currently lasts for the complete copy and
verification. Pages bound retry/memory costs, **not pause duration**. That can be
unacceptable for a very large hot collection. Before treating this as a production
scale-out solution, measure byte-growing copy throughput, admission pause, temporary
disk, compaction and foreground query cost while adding usable backend capacity.
Do not infer acceptable performance from these 67 source records.

If full-copy pauses violate the required workload, implement/qualify background
pre-copy with bounded final catch-up, or reassess the engine's online growth path;
do not hide the pause with queueing or acknowledge unapplied writes. Also outstanding:
automatic sizing policy, live collection provisioning, integrity repair/cancel
workflow, coordinator/control HA fault tests, sustained independent-node capacity
and held-out model navigation as catalogs grow. No new hosted accuracy claim.
