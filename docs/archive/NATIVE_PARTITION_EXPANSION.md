> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native partition expansion: component gate

2026-09-28. The pinned engine can grow existing hot data beyond its initial
tablet count without changing raw JSON, caller identity, or serialized writes.
**This is not a production migration implementation or a 5–50 TB qualification.**
The original experiment remains unqualified and is rejected by layout binding.
Follow-up [routed-layout integration](NATIVE_ROUTED_LAYOUT.md) adds a separate
opt-in fresh layout and automatic query predicates; existing tables stay unchanged.

## What ran

One FE, three BEs, replication three, on the existing local Compose fixture.
Image: `apache/doris:all-in-one-4.1.3@sha256:82a5cabc7900ebcd3d080412d636c0cebd6602799fffe2605c652b2ea7d42609`.
Runtime reports `doris-4.1.3-rc02-7126cf65d96`. The retained growth-v6 volumes
were reused; there was no restart between successful routed repeats. Each test
created a fresh synthetic database and left it for inspection.

| Stage | Logical tablets | Replica placements |
| --- | ---: | ---: |
| Four initial collection/tenant partitions, two buckets each | 8 | 24 |
| Add a new collection partition | 10 | 30 |
| Rebuild hot partition from two to eight buckets | 16 | 48 |
| Rebuild that same partition from eight to sixteen buckets | 24 | 72 |

This is 82 initial records, not a throughput benchmark. No hosted model was
called. Compiled plans are deterministic scalar sums, same-element array filters,
duplicate-bearing compound joins and raw records. They test execution correctness,
not whether a model selects the right collections or relationships.

The gate verifies:

- Exact raw bytes and native document, projection, coverage, schema tags,
  revisions and tombstones survive both partition replacements.
- A replacement and deletion after initial backfill make the copy stale; the
  harness refuses that copy and recopies under a test-only single-writer fence.
- Temporary partitions are invisible to ordinary queries; aggregates do not
  double-count the copy. Independent cache-disabled readers check exact results
  before and after each cutover while running concurrently with replacement.
- A previously encoded future write is delivered unchanged after growth.
  Older deliveries cannot replace a newer revision or resurrect a tombstone.
- Incompatible numeric data causes coverage refusal, not a partial sum.
- The application refuses to bind this unqualified layout as `replicated_v1`.

## Routing findings

Direct caller IDs in LIST partition literals are **not qualified**. The first
growth attempt rejected rows with quoted/backslashed identities. Six literal
forms in the retained diagnostic either fail DDL or do not match the original
inserted bytes. This is an observed pinned-build problem, not a claim that every
possible encoding is unsupported. Do not normalize, truncate or restrict caller
IDs to disguise it.

The passing experiment instead generates a native internal column:

```sql
scope VARCHAR(64) GENERATED ALWAYS AS
  (SHA2(CONCAT(HEX(tenant), ':', HEX(collection)),256)) NOT NULL
```

It partitions on `scope` with short server-owned partition names. The full
`tenant,collection,id` remain in the unique key, alongside the derived scope.
A digest collision would share storage, not merge distinct identities. Queries
must retain full identity and authorization predicates. Payloads never select
their own routing value. Native generation accepts the existing JSON Stream Load
wire, including frozen deliveries; application-side re-encoding is unnecessary.
Explicit copy statements omit the generated target column.

The routed gate passes with 128-byte tenant/collection identities containing
quotes, backslashes and Unicode, and escaped record IDs. Go's route calculation
matches the native calculation on every stored row after each growth stage.
Generated-column syntax follows the
[native table definition](https://doris.apache.org/docs/4.x/sql-manual/sql-statements/table-and-view/table/CREATE-TABLE/);
support for this particular key/load/rebuild combination is verified by our test.

**Query pruning is not automatic.** The retained EXPLAIN control with only tenant
and collection filters considers five of five partitions and 24 tablets. Adding
the derived scope predicate selects one of five partitions, the hot partition's
16 tablets, with the same exact sum. The component gate asserts pruning. The
integrated routed-layout compiler now adds scope predicates for every relevant
alias, including coverage and both sides of joins. This is layout-version-aware;
existing unpartitioned tables have no scope column. Models never supply this detail.

## Evidence

All files are under `tests/nativejson/testdata/measurements/`:

- `native-partition-expansion-v1.json/.log`: failed escaped-identity attempt.
- `native-partition-literals-v1.log`, `native-partition-literals-v2.log`: failed
  diagnostic encodings, retained rather than presented as successful retries.
- `native-partition-expansion-v2.json/.log`: passing direct-identity expansion,
  explicitly excluding escaped partition identities.
- `native-partition-routed-v1.json`: initial passing generated-route gate.
- `native-partition-routed-v2.json/.log`: race-enabled repeat with full raw-output
  comparison, pre/post reader checks, and EXPLAIN controls.
- `native-partition-routed-v3.json/.log`: warm race-enabled repeat additionally
  asserting pruning and aggregate equivalence.

## Next implementation, in order

Update: step 1 is implemented for explicitly provisioned fresh scopes in
[the routed layout](NATIVE_ROUTED_LAYOUT.md). The maintenance-window portions of
steps 2/3 now have [durable fencing and crash recovery](NATIVE_DURABLE_EXPANSION.md).
Low-pause online expansion and sustained growth/capacity qualification remain open.

1. **Versioned candidate provisioning and compiler integration.** Centralize and
   verify the generated expression, unique key, partition contract and routing
   encoding. Add trusted scope filters throughout compiled execution, with
   negative controls for foreign tenants, joins, escaping and unsupported layouts.
   Keep old wire replay and old layouts supported; never relabel old tables.
2. **Durable, bounded maintenance protocol.** A PostgreSQL lease alone cannot
   fence native writes already in flight. Stop dispatch for the affected scope,
   drain or resolve all submitted native loads, and prevent stale workers from
   dispatching after fencing. Establish that safety boundary before copying.
   Persist operation identity, source/target partition metadata, phase, ownership
   and recovery evidence. Accepting queued writes versus returning a retryable
   maintenance refusal must be explicit. Never acknowledge queued data as applied.
3. **Backfill and recovery.** Prefer the native temporary-partition/replacement
   primitives rather than adding application-side distributed SQL fan-out.
   Keep revisions/tombstones and all proof columns; verify complete state before
   replacement. The test's full in-memory comparison is an oracle, not a scalable
   migration algorithm. Design bounded, exact verification/catch-up. Crash at
   every phase, including an unknown ALTER outcome; reconcile native partition
   identity before retrying. Only reopen dispatch once the active layout is known.
   Old-partition replacement destroys that copy; explicit verification and recovery
   design are mandatory. See the
   [native temporary partition contract](https://doris.apache.org/docs/4.x/data-operate/delete/table-temp-partition/).
4. **Capacity and navigation gates.** Combine partition growth with actual added
   backends under ingestion/query load. Measure copy headroom, temporary disk,
   compaction backlog, FE metadata and resource-normalized useful work. Measure
   many-small-collection overhead before choosing one partition per collection;
   bounded grouping and hot-collection isolation remain design choices. Test
   automatic collection/relationship discovery and held-out model accuracy as
   catalog size grows, separately from engine exactness.

The experiment removes one feasibility uncertainty; it does not remove FE/control
plane limits, qualify unlimited partition counts, prove online writes during
migration, or guarantee model accuracy as the catalog grows.

## Reproduce

Use the documented provisioned three-BE profile in
[the collection/node gate](NATIVE_COLLECTION_NODE_GROWTH.md). From `tests/nativejson`:

```sh
DORIS_ROUTED_PARTITION_GROWTH=1 \
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
NATIVE_PARTITION_REPORT=/tmp/native-partition-report.json \
go test -race . -run '^TestNativeRoutedPartitionExpansion$' -v -count=1
```

`DORIS_PARTITION_GROWTH=1` opts into the direct-identity gate;
`DORIS_PARTITION_ROUTE_PROBE=1` selects the small generated-column probe.
The separate `DORIS_PARTITION_IDENTITY_PROBE=1` diagnostic currently **fails** on
the pinned engine; it is intentionally not part of the default success suite.
All gates write only new synthetic namespaces. The expansion gates replace only
partitions they created, after exact verification. No existing application data,
volume, production table, or `.env` is modified.
