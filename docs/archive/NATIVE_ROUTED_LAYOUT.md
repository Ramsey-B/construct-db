> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Routed layout and query integration

2026-09-28. Native routing is now connected to the candidate's Go authority,
metadata pipeline and compiler as an **opt-in, fresh-namespace layout**:
`jsonstorage.native.records/routed_v1`. This does not migrate existing namespaces
or implement automatic/online resizing.

## Implemented

- `CreateRoutedNamespace(ctx, []NativeScope)` provisions explicit tenant/collection
  scopes, with two initial buckets per partition, three replicas and a two-replica
  write quorum. Stored raw JSON and serialized write intents are unchanged.
- A native generated column computes the full SHA-256 routing value from the
  immutable tenant/collection pair. Original identities remain unique-key columns
  and query predicates. Partition names are bounded server-owned identifiers;
  a name collision or duplicate scope refuses provisioning, never adopts data.
- Startup validates the generated expression, key, coverage index, version,
  partition values/names and table properties. A separate `SHOW PARTITIONS` check
  verifies replication, distribution, bucket shape and mutability because table
  DDL omits per-partition overrides. Unknown/mismatched layouts fence admission,
  recovery and authority-backed catalog access.
- The bound scope set is startup-only. Unprovisioned scopes return `ErrNativeScope`
  before heads, metadata or outbox entries are created. This is deliberately not
  a dynamic collection-provisioning or migration protocol.
- Trusted catalogs carry layout policy through full/reference, maintained and
  bounded field-discovery paths. The compiler injects routing into reference/raw
  queries, scalar aggregates, same-element arrays, compound joins and independent
  coverage scans on both sides of joins. Authority visibility reads and reference
  profiling are routed too. Models cannot set the layout/hash, and neither is
  added to model context. Full identity predicates remain mandatory.
- Existing unversioned, bounded and replicated layouts do not acquire a `scope`
  predicate. Their wire formats and layout contracts remain unchanged.

The candidate permits 1–4,096 explicitly provisioned scopes per fresh namespace.
That is a startup/provisioning safety ceiling, not a measured partition capacity
or the final product's collection limit. Startup validation allows power-of-two
partition bucket counts from 2 to 65,536; it does not certify those sizes. The
default is two, and the earlier component gate tested 2 → 8 → 16. Many-small-
collection overhead and scope grouping remain open scale decisions.

## Verification

The gate runs on the pinned three-BE Compose fixture from
[partition expansion](NATIVE_PARTITION_EXPANSION.md), with five partitions and
27 initial records. Fixtures include incompatible foreign-tenant/unrelated values,
duplicate matching targets, mixed array elements and escaped/Unicode identities.
These are correctness tests, not large-byte load tests.

Two final warm race-enabled runs each pass **28 query cases** with exact scalar,
array, compound-join and raw-record results, also compared against an unpruned
control. All **52 native scan nodes** checked per run prune to **one of five
partitions**. Strategies include reference JSON, scalar columns, array subtrees
and columnar semi-joins, with indexed coverage on and off.

The bounded-discovery → independent-intent agreement → compiler → native-query
pipeline passes with a deterministic provider: sum 36 over eight source records,
647-byte planner context, 180-byte discovery context, 16,834 metadata bytes and
zero raw-profile bytes. Three scripted provider calls are not hosted-model calls
and do not establish natural-language accuracy.

Other passing checks: immutable outbox replay through a newly opened authority;
exact escaped-ID raw output; incompatible numeric-value refusal; successful query
after deletion of that incompatible row; unknown-scope rejection without control
state; and startup refusal after an actual test-only partition replica downgrade.
This is reopen/recovery testing, not a routed worker SIGKILL or migration crash test.

The old bounded-layout live lifecycle still passes, including its actual admission-
process-death/recovery case. `go test -race ./...` and `go vet ./...` pass in
`tests/nativejson`. Negative tests also caught and fixed a validator bug that
could accept the wrong version marker after canonical transformation.

Evidence under `tests/nativejson/testdata/measurements/`:

- `native-routed-layout-v1.json`: retained failed harness attempt. The wide
  synthetic catalog correctly required field discovery; the harness initially
  assumed a small catalog. No product budget was relaxed to make it pass.
- `native-routed-layout-v2` through `v4` JSON/logs: passing incremental gates.
- `native-routed-layout-v5.json/.log` and `v6.json/.log`: final 28-case warm repeats,
  without restarting native services between runs.
- `native-routed-layout-bounded-compatibility.log`: old-layout live regression.

`testdata/layout-routed-v1.sql` captures canonical native DDL for offline drift
tests. The live gate leaves its new namespace with one downgraded test partition
to test refusal. Do not adopt these evidence tables. No existing application
namespace or volume is deleted or migrated.

## Reproduce

From `tests/nativejson`, with the provisioned three-BE fixture running:

```sh
DORIS_ROUTED_LAYOUT=1 \
DORIS_SQL_ADDR=127.0.0.1:19430 DORIS_LOAD_URL=http://127.0.0.1:18441 \
NATIVE_ROUTED_REPORT=/tmp/native-routed-layout-report.json \
go test -race . -run '^TestNativeRoutedLayoutIntegration$' -v -count=1

go test -race ./... && go vet ./...
```

## Next critical work

Follow-up: [durable expansion](NATIVE_DURABLE_EXPANSION.md) now implements the
maintenance fence, verified paged copy and crash reconciliation in a separate
fresh `expandable_v1` layout. `routed_v1` is not silently upgraded. Full-copy write
pause/capacity qualification is the next deployment boundary; low-pause resizing
and automatic sizing remain unimplemented.

The original maintenance requirements carried into that work were to coordinate
scope admission/dispatch, account for already-submitted native writes, verify
backfill and revisions/tombstones, resolve uncertain replacement outcomes, and
recover after worker/coordinator death. A PostgreSQL lease alone does not stop
a previously submitted native write. Dynamic collection provisioning needs the
same ownership/reconciliation discipline, not unsynchronized DDL inside every
write. Static startup scope caches require coordinated rebind today.

Then combine growth with added backends under sustained ingestion/query load,
measure resource-normalized byte growth and metadata costs, and test held-out
model navigation across growing/confusing catalogs. Production and 5–50 TB
qualification remain open. This makes routing usable by the candidate; it is
not a guarantee of unlimited scale or model accuracy.
