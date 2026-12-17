> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Versioned bounded layout in the integrated native candidate

2026-09-27. Moves the [memory/compaction fix](NATIVE_MEMORY_STABILITY.md) from a
standalone storage fixture into authority writes, maintained field discovery,
validated planning, exact queries and worker recovery. No new service, public API
cutover, hosted-model call, existing-record rewrite or production-scale claim.

## Implementation

layout.go (retired source) defines
`jsonstorage.native.records/bounded_v1`. The version marker is a table comment,
created in the same native DDL as the table—not a separately published registry.
The version uses the qualified 64-path physical promotion budget on both VARIANT
columns, compact indexed coverage, replacement sequencing and automatic compaction.
Paths beyond the physical budget remain queryable in sparse storage. Raw JSON,
logical field metadata, supported query semantics and immutable wire versions are
unchanged. This does not remove existing document-size/type/profile budget checks.

- `Authority.CreateBoundedNamespace(ctx)` provisions only a fresh namespace.
  It refuses existing native databases or control-plane record heads. It does not
  use `IF NOT EXISTS` to adopt tables, or issue ALTER/DROP/backfill operations.
- `Authority.BindNativeLayout(ctx, BoundedNativeLayout)` opens an existing
  versioned table read-only and checks the actual canonical native DDL, including
  columns, types, keys, index, sequence policy, compaction and physical path caps.
  A comment alone is not sufficient evidence of compatibility.
- `Authority.Bootstrap(ctx)` automatically recognizes the marker when an existing
  recovery worker starts. New admissions derive the appropriate coverage proof;
  recovery replays the original persisted wire bytes rather than regenerating
  them under a new encoding. Unversioned historical tables retain legacy behavior.
- Unknown versions, mismatched layouts and failed provisioning block admission,
  recovery and `NativePipeline.Ask`. An explicitly pinned authority cannot silently
  downgrade to legacy mode on a second bootstrap. Failed workers return an error.

Provision/bind/bootstrap are startup operations: complete them before starting
concurrent writes, workers or queries. They are not online schema-change locks.
Out-of-band administrator DDL requires stopping and rebinding clients. For a
deployment that requires this version, call `BindNativeLayout` explicitly after
bootstrap rather than accepting an unversioned table.

The validator is deliberately pinned to the tested Doris 4.1.3 canonical DDL.
Unknown engine output fails closed and must be qualified before updating the
contract. Eight buckets and one replica describe this local profile, not a
production topology or an architectural ceiling. A larger topology needs an
explicit qualified layout contract; do not silently relax validation in service.

## Integration and tests

The existing question suites now have separate bounded-layout variants, preserving
the earlier layouts and their historical results:

- `TestNativeBoundedEvaluation` and `TestNativeBoundedChallenge`: authority writes,
  schema inference, bounded planner context, array filters, joins, aggregates, raw
  results and deliberate unsupported/ambiguous-query refusals. Providers are
  scripted unless their existing explicit hosted-test switches are enabled.
- `TestNativeBoundedFieldCatalog`: 64, 65, 256, 257 and 10,000 scalar fields; full
  paged catalog enumeration; long-tail lookup; wide records; schema changes;
  poisoning/recovery; tenant/cursor boundaries; compound joins and same-element
  arrays. These writes use the real authority path, not direct native fixture loads.
- `TestNativeBoundedLifecycle`: new provisioning, reopening without a manual
  coverage flag, immutable pending replay, real process death after admission,
  exact raw recovery, delete/reinsert and refusal of unknown, mislabeled,
  unversioned-for-provisioning and partially provisioned namespaces.
- `TestNativeLayoutDefinition`: mutations of captured canonical DDL must reject
  changes to keys, raw types, coverage indexes, versions, path caps, sequence
  columns, compaction and merge policy.
- The existing sustained memory test now uses the same provisioning function and
  reports `native_layout`. Its direct batched loads remain a storage-load test,
  **not** an authority ingestion-throughput measurement.

Reproduction (the isolated native database and qualification PostgreSQL must be
running; do not run the old full stack beside it in the 8-GiB VM):

```sh
cd tests/nativejson
DORIS_PIPELINE=1 DORIS_NATIVE_LAYOUT=1 go test -race . \
  -run '^TestNative(Bounded.*|LayoutDefinition)$' -count=1 -v -timeout 10m
```

The Compose qualification service exposes `DORIS_NATIVE_LAYOUT`. Existing
`DORIS_MEMORY_SOAK` and fresh `NATIVE_MEMORY_REPORT` paths select storage-load
evidence. Keep failures and do not overwrite earlier layout reports.

The [first combined Compose regression](../../tests/nativejson/testdata/measurements/native-bounded-integrated-v1.log)
passes all nine selected suites. Its
[three-minute versioned-layout soak](../../tests/nativejson/testdata/measurements/native-bounded-integrated-soak-v1.json)
passes 46,080 replacements and 6,124 exact concurrent reads, plus all 512 long-tail
field oracles before/after, delete/reinsert and raw identity. Peak sampled RSS is
1.93 GiB under the unchanged 3-GiB BE limit, and table versions drain to 52.
The backend was started for this session; this is not a continuation of the
previous session's backend uptime. No restart/flush occurs within this session's
validation sequence. Do not compare its cooler memory samples as another speedup.

The wide catalog suite enumerates all 10,001 nodes (10,000 scalar fields plus the
root) in 79 pages. Its 10,000-field query sends 677 bytes of final query context
plus 210 bytes of discovery context, and reads 69 field-lane rows / 6,003 metadata
bytes. Full administrative enumeration is slower and is not on that query path.
This is evidence that the physical cap does not truncate discovery or force the
whole schema into the model prompt—not a 50-TB capacity extrapolation.

The [second full Compose regression](../../tests/nativejson/testdata/measurements/native-bounded-integrated-v2.log)
also passes all nine suites, now including actual admitted-process death and
repeated-bootstrap refusal controls. Its shorter
[one-minute warm confirmation](../../tests/nativejson/testdata/measurements/native-bounded-integrated-soak-v2.json)
adds 15,360 replacements / 2,142 exact reads, drains to 56 versions and peaks at
2.01 GiB sampled RSS. Both reports have backend start time `2026-09-28 00:03:26`.
This shorter run confirms integration; it does not replace the longer soak.

A final control-database initialization guard also fences admission when native
layout verification succeeds but PostgreSQL bootstrap fails. The
[final race/authority/lifecycle regression](../../tests/nativejson/testdata/measurements/native-bounded-final-race.log)
passes, as do adapter-wide `go test -race ./...` and `go vet ./...`.
The [rebuilt final Compose image](../../tests/nativejson/testdata/measurements/native-bounded-final-compose.log)
also passes the layout and lifecycle tests, including that control-initialization
failure guard. The recovery-worker image is rebuilt from the same final code.
After verification, the isolated backend is stopped and the six paused original
services are restored (distributed PostgreSQL remained running). Only the two
completed disposable qualification containers are removed; their logs/reports and
all database volumes are retained.

## Migration and remaining scale gate

No migration is implemented or implied by the version marker. Never relabel an
old table and assume its historical records have the new proof. A migration needs
a separately provisioned namespace, authoritative record/revision/tombstone
transfer, regenerated metadata/proof, exact raw/answer checks and an explicit
coordinated cutover with concurrent writes accounted for. Partial provisioning is
left for explicit reconciliation, not automatically dropped or adopted.

This integrates the measured physical-layout fix; it does not establish massive
deployment capacity or improve a hosted-model accuracy score. Next is an equal-
workload, multi-tenant/worker test of the **integrated** path, measuring authority
publication lag, metadata work/context size, query service rate and compaction
recovery as bytes and schema diversity increase. Keep exact answer oracles and
report refusals separately. Local resource exhaustion must be separated from an
architectural serialization limit before a go/no-go verdict.
