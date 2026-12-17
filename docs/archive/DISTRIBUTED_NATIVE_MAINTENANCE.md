> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Native partition compaction: a route past the manifest-entry scan

Follow-up: [fenced staged adoption](DISTRIBUTED_MAINTENANCE_ADOPTION.md) now passes
local atomic-publication, stale-writer and crash-recovery tests using the unchanged
catalog guard. It remains an isolated implementation; metadata lifecycle and
sustained mixed-load qualification are still required.

Decision: use the **existing Trino/Iceberg native rewrite implementation** as the
next maintenance integration candidate. Keep Go as coordinator and ingest writer.
Do not fork Iceberg Go or add another service for this particular blocker. This
is a tested local primitive, **not production online maintenance**.

The [previous Go rewrite probe](DISTRIBUTED_FILEPLANE_MAINTENANCE.md) remains a
valid failed gate: its 16/61/397 preparation opens are not fixed by this work.
Instead, `fileplane-native-maintenance` executes:

```sql
ALTER TABLE lake.<fresh_namespace>.<raw_or_items>
EXECUTE optimize(file_size_threshold => '8MB') WHERE tenant = 'target';
```

The table property `commit.manifest-merge.enabled=false` is essential to this
experiment. Iceberg otherwise enables automatic manifest merging, with a default
minimum count of 100. That can turn a small partition rewrite into a broader
metadata operation. Disabling implicit merging does **not** remove the need for
separately scheduled, bounded metadata maintenance. See
[Iceberg configuration](https://iceberg.apache.org/docs/latest/configuration/)
and [Trino optimize](https://trino.io/docs/current/connector/iceberg.html#optimize).

## Measured comparison

Both variants use fresh tables, the same target of two data files plus one
partition-scoped equality-delete file, and 1/16/128 unrelated native partitions.
No prior Trino queries warm these tables' metadata caches. The existing Compose
cluster and ephemeral Go test runner do all the work; no new product is added.

| Unrelated partitions | Default native metadata GET/HEAD requests | Implicit merge disabled: metadata GET/HEAD requests | Disabled: raw metadata response bytes | Selected Parquet GET requests |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 11 | 11 | 28,350 | 3 |
| 16 | 11 | 11 | 54,599 | 3 |
| 128 | 142 | 11 | 240,235 | 3 |

Request counts match for raw and array tables. Array metadata responses with
merging disabled are 29,975 / 56,399 / 242,906 bytes. Exactness passes in both
variants, but the [default-merge baseline](../../testdata/measurements/fileplane-native-maintenance-growth.json)
correctly fails the root bounded-work gate. The
[disabled-merge result](../../testdata/measurements/fileplane-native-maintenance-no-merge.json)
passes it. The older Go library's open counters have a different observation
boundary and must not be treated as directly equivalent to S3 request counts.

Each case compares complete ordered raw bodies and array rows with an independent
oracle, including replacement, explicit deletion, arrays shrinking to one and
zero, duplicate array values/ordinals, exact decimals and colliding IDs in other
tenants. Both old pinned and new snapshots must match. Actual live `$files` must
contain one data file per remaining partition and **zero delete files**. Old
physical files remain available; no expiration or reclamation is performed.

At 128 unrelated partitions, disabled-merge raw metadata responses comprise:

- Manifest entries: 11,709 bytes across three requests.
- Manifest lists: 18,680 bytes across four GET/HEAD requests.
- Table metadata JSON: 209,846 bytes across four GET/HEAD requests.

The manifest-entry scan is removed; **snapshot history and manifest-list bytes
still grow**. A constant request count is not constant metadata work or evidence
of arbitrary-scale operation. Partition count and snapshot history increase
together in this fixture; their independent growth needs separate qualification.

The first passing job took 17.74 seconds and Go peaked at 142,110,720 bytes under
its unchanged 3-GiB cap. All engines passed existing identity, lifetime-memory,
no-restart and no-OOM/limit-event gates. These are small-fixture results, not
production latency estimates.

The [final scoped repeat](../../testdata/measurements/fileplane-native-maintenance-scoped-repeat.json)
also passes: 11 metadata requests, three selected Parquet reads and **zero
unrelated manifest-entry reads** in all six raw/array cases. Candidate selection
uses four metadata opens each. Both snapshots remain exact and live delete-file
counts are zero. Its job took 16.24 seconds, Go peaked at 152,440,832 bytes, and
all host resource gates passed. Root `go test ./...` / `go vet ./...` and nested
`go test -race -mod=readonly ./...` / `go vet -mod=readonly ./...` pass.

## Measurement boundary

The Go probe uses the existing AWS signer dependency to subscribe to local
MinIO S3 trace. It retains only method, object path, response status and byte
counters—not headers, bodies, credentials or signed query strings. HTTP paths
are unescaped exactly once for comparison with Iceberg keys; regression tests
cover encoded equals signs and literal percent sequences.

Signed missing-object HEAD markers verify subscription readiness and drainage.
Positive metadata/data controls, stream errors and collector size limits fail
closed. Counters cover native optimize through its completed catalog commit, not
fixture creation, Go preflight or later verification. They include coordinator
and worker object-store traffic that SQL processed-row counters do not capture.

This is **measurement, not enforcement**. MinIO's trace buffer can drop events
under overload; this single-node, no-competing-load probe is not audit-complete
production monitoring. The 32 metadata-request / 1-MiB response gates run after
the operation. Unlike the previous Go FileIO gate, they do not abort a commit
before a budget is exceeded.

Preflight bounds selected compressed inputs to eight files / 4 MiB, rejects
unsupported delete coverage and observes candidate planning separately. Native
optimize plans again, so preflight is not race-safe admission until bound to the
real commit fence. The 8-MiB optimize threshold is a per-file selection threshold,
**not** a total input or decoded-memory cap.

The final probe also compares native manifest-entry reads with the manifest set
observed by the partition-filtered Go scan. With merging disabled, unrelated
manifest-entry reads fail, as do unselected Parquet reads. New files are actually
written by the engine, never reconstructed from the oracle.

## Remaining implementation gates

1. **Fenced commits and coherent publication.** The probe uses fresh unregistered
   `fn_*` namespaces, never weakens the guarded `fp_*` entries, and is single-writer.
   Native SQL cannot simply be enabled on guarded tables: operation digest,
   original base, owner epoch, atomic receipt, response-loss recovery and raw/array
   publication must bind at the actual commit boundary. A lease or cancellation
   is not equivalent. Qualify concurrent replacement/deletion and takeover before
   enabling automatic work. The subsequent
   [staged-adoption implementation](DISTRIBUTED_MAINTENANCE_ADOPTION.md) passes
   these local fault cases; it is not yet an automatic production worker.
2. **Bound metadata bytes.** Retain only history needed by pinned readers and
   unresolved receipts, with measured limits and backpressure. Consolidate
   manifests using separately admitted jobs that retain partition grouping.
   Disabling merges forever permits growing lists; unbounded background
   `optimize_manifests` only relocates the problem. Test larger inventories and
   repeated maintenance/retention cycles, not just one successful compaction.
3. **Sustained mixed traffic.** Measure ingest, exact joins/aggregates, publication
   lag, metadata bytes, query tail latency, write amplification and maintenance
   backlog under fixed resources. Add skew, large arrays and spec evolution
   beyond this single-spec fixture before generalizing delete coverage.

Only afterward enable autonomous scheduling and safe physical reclamation.
Generic JSON and LLM query contracts remain unchanged. These storage tests do
not qualify LLM answer accuracy; they preserve the data semantics it relies on.

## Reproduce

From the repository root with the isolated distributed cluster running:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-native-maintenance -disposable -output testdata/measurements/native-maintenance-new-run.json
```

Use an unused output path. The host runner includes resource/identity gates and
exits nonzero for a failed bounded-work result. To reproduce automatic merging
directly, without that host resource monitor:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm -e FILEPLANE_NATIVE_MAINTENANCE=1 -e FILEPLANE_NATIVE_MANIFEST_MERGE=true qualification /fileplane.test -test.run='^TestComposeFilePlaneNativeMaintenance$' -test.v -test.timeout=24m
```

The inner test reports correctness and bounded work separately in `SOAK_EVIDENCE`;
the host runner makes the combined exit-status decision.

Early failed reports `fileplane-native-maintenance-initial.json` and
`fileplane-native-maintenance-trace.json` are retained. They stopped on the
observer's escaped-path comparison bug, not a demonstrated cross-partition read;
neither qualifies correctness or bounded work. No dataset or prior measurement
was deleted. Two unused architecture-probe images and two identified obsolete
build-cache records were removed for disk capacity; they are rebuildable.
