> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded cross-request group commit

Measured 2026-09-16. Follow-up to the
[shared-table publication qualification](DISTRIBUTED_COHORT_PUBLICATION_QUALIFICATION.md).
This remains an isolated Go qualification path. Production `/v1` is unchanged;
there is no new service, dependency, larger queue or higher container resource cap.

## What changed

Follow-up: [publication cost and bounded growth](DISTRIBUTED_COHORT_CAPACITY_QUALIFICATION.md)
now tests single-pass exact verification, larger requests and heavier arrays.
The limits and measurements below describe the original group-commit experiment;
the follow-up records its changed record ceilings and unchanged byte limits.

The publisher can now combine a contiguous range of already-accepted requests
into one raw MERGE, one array MERGE, one changed-key proof and one atomic view
activation. A singleton mode remains available in the same runner for comparison.

Hard group limits, checked on inputs **before** coalescing:

- Four accepted requests, 512 record operations, 512 KiB of encoded request
  payloads and four physical partitions.
- The acceptance queue still permits four pending requests and 1 MiB, including
  requests being applied. The group limit does not release capacity early.
- No deliberate batching delay: take the bounded prefix already queued now.
  When idle, the existing publisher loop polls every 50 ms. A singleton is
  published without waiting for future requests to fill the group.

These are fixture budgets, not universal product limits. Larger documents,
array fan-out and wider typed projections need separate work/output budgets.
The workload still uses 128-record requests, tiny documents and two-item arrays.

## Ordering, visibility and recovery boundary

Acceptance sequence is assigned under the queue head lock. Under the same lock,
group selection persists its first/last sequence, ordered input payloads, base
snapshot vector, journal identity and SHA-256 digest before any analytical write.
The selected requests become applying and ownership covers the whole table pair.
Reopening a selected group loads this frozen payload, not the current queue.
Later arrivals cannot become members of an already-selected group.

The coalescer walks requests backwards and retains the final operation per
`(tenant, opaque ID)`. A surviving record receives **its originating request's
revision**, not the group's last revision. Replacement/deletion remains a full
record operation. The native array compiler removes stale ordinals and derives
new elements from the exact resulting raw snapshot. Cross-partition relocation
of the same identity within a group is refused; general physical routing/moves
are not implemented by this fixture compiler.

Before writing, the caller's group must match the durable selection digest.
Before activation, another digest/boundary check and the existing journal's
confirmed-snapshot checks run under the head lock. One PostgreSQL transaction:

1. Marks every selected request published with one common publication timestamp.
2. Marks the group published and records the new raw/array vector.
3. Advances the published-through watermark to the group's final sequence.
4. Releases exactly that group's pending request/byte budgets and ownership.

Readers pin one published vector for the whole query; none of the intermediate
raw/array commits are visible through this registry. The watermark may jump
from, for example, 1 to 4. There is no published snapshot for sequences 2 and 3.

**Publication means applied through that sequence, not historical visibility of
every intermediate replacement.** If request 3 replaces a key and request 4
deletes it in the same group, the published view has no such key. The durable
request/status remains inspectable; it is not silently lost. Awaiting a watermark
at least as new as a request gives that request's effects or a subsequent accepted
replacement/delete. It does not promise an exactly-as-of-that-request read.
This explicit qualification contract does not change existing API semantics.
Conditional revisions or a public exact-request snapshot API must be specified
and tested before a production integration.

Selection reopening is **not** uncertain-outcome failover. Unknown engine writes
retain the reservation; no timer grants replay or another writer permission.
The existing journal still depends on query evidence for these native MERGEs.
History-independent atomic receipts, process/engine crash recovery and autonomous
resumption of this grouped publisher remain unqualified. A new queue handle in
the test is not a process crash or a backend restart.

## Correctness checks

- An independent forward-order reference model supplies expected raw values and
  revisions; it does not invoke the reverse coalescer. Two hundred seeded unit
  trials mix shared keys, replacements, deletes and colliding tenant IDs.
- Unit tests cover 512-operation input accounting, per-request revisions within
  one group, overflow, group request/byte limits, deterministic serialization and
  unsupported relocation. The encoded-byte limit can stop a group before its
  request count is full.
- The live semantic fixture checks replace/replace, replace/delete,
  delete/replace, delete/delete, array shrink, an all-delete request, and matching
  IDs in two tenants. Exact changed-record/revision and full raw/array oracles
  run against real native tables.
- A group containing requests 2–3 is frozen, another request is accepted, and a
  new queue handle must reopen exactly 2–3. The next claim must start at 4.
  Both selected request statuses become published atomically.
- Both singleton and four-request safety fixtures deliberately pause after raw
  commit until a reader started during that interval successfully queries the
  old raw/array pair. Partial, modified-selection, wrong-source and repeated
  activation must fail. The four-request fixture preloads only for this safety
  test; it is excluded from throughput comparisons.
- Concurrent readers continuously check exact aggregates, duplicate array
  elements, parent/child revisions and compound joins against pinned expectations.
  Final oracles and other-tenant checks run outside throughput timing.

Fixture cardinality counters in the published vector are independent expectations
for the load generator's known unique inserts. They are not a generic cardinality
inference algorithm. Adversarial semantic fixtures use explicit record/revision
oracles instead of those counters. The compiler still handles a hand-selected
array shape, not arbitrary inferred JSON schema or natural-language questions.

## Initial measurement

[Initial report](../../testdata/measurements/distributed-cohort-group-commit-initial.json):
610 SQL checks passed in 106.423 seconds with Go's race detector. This initial
report precedes the additional four-request safety barrier, durable pre-write
selection check and explicit input-byte/group-count telemetry in the repeat.
Both comparison modes within each run use the same implementation and limits.

Each comparison has four producers, two readers, 128 record operations/request,
and fixed global arrivals every 250 ms. Requests beyond admission capacity are
refused and are not retried. Throughput includes arrival plus queue-drain time.

| Offered requests | Publisher | Accepted / refused | Commit groups | Operations/s | Publication lag p95 | Reader p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | Singleton | 5 / 11 | 5 | 53.86 | 9.415 s | 586 ms |
| 16 | Grouped | 5 / 11 | 3 | 78.54 | 5.559 s | 871 ms |
| 48 | Singleton | 8 / 40 | 8 | 52.26 | 9.948 s | 745 ms |
| 48 | Grouped | 12 / 36 | 6 | 90.69 | 6.113 s | 748 ms |

The longer grouped burst used group sizes `1,3,1,3,1,3`: queue capacity remains
reserved during each commit. All accepted requests published and every queue
drained. The low-rate grouped case published three singleton groups, with no
refusals and 1.175-second publication-lag p95; it did not wait for a full group.

This indicates useful amortization, **not adequate massive-scale capacity**.
In the longer test grouping improved observed operations/s by about 74% and
accepted 50% more requests, but still refused 36/48 and missed a one-second
freshness diagnostic. The shorter test accepted no additional requests: its
benefit was a faster drain. Reader latency did not improve uniformly.

As before, these are small, sequentially ordered local trials on shared tiny
hardware, not a controlled saturation benchmark, long soak or SLO estimate.
There are 8,192 background parents per case, mostly empty arrays. They do not
model 50 TB, large manifests, thousands of readers or wide/fan-out-heavy JSON.
Reported operations include superseded operations and repeated missing-key
deletes. Effective keys include delete markers, not just surviving records.
The repeat reports encoded input bytes separately from stored/compressed bytes.

## Repeat and verification

The [repeat report](../../testdata/measurements/distributed-cohort-group-commit-repeat.json)
passed 659 SQL checks in 111.906 seconds with the race detector enabled. It
includes the forced four-request partial-commit barrier, pre-write durable
selection validation and explicit byte/group accounting. No services restarted
between the two runs.

| 48-request comparison | Singleton | Grouped |
| --- | ---: | ---: |
| Accepted / refused | 8 / 40 | 12 / 36 |
| Published groups | 8 | 6 |
| Input record operations/s | 50.17 | 90.89 |
| Encoded input bytes/s | 17,210 | 31,179 |
| Publication-lag p95 | 10.330 s | 5.912 s |
| Reader p95 | 678 ms | 603 ms |

The grouped sizes were `1,3,2,2,2,2`. Every accepted request published and every
case ended with zero pending requests/bytes. The four-request safety case used
one atomic group; the low-rate case again used three singleton groups, with
1.208-second publication-lag p95. The roughly 31 KB/s figure is encoded input
throughput on this tiny-fixture path, emphatically not a 50-TB ingest result.

Verification: `go test ./...`, `go vet ./...`, and race tests for the Trino client,
distributed fixtures and qualification command passed. Compiler/reference unit
tests supplement the live race-enabled runs; they do not establish crash recovery
or sustained capacity.

## Remaining capacity decision

Keep group commit as a bounded optimization behind the same consistent-view
boundary. Do not increase the queue simply to improve the acceptance count.
The write plane still needs a meaningful capacity improvement before the API/LLM
port; this result does not justify declaring the architecture production-ready.

Next experiments should isolate the cost floor of two native commits plus exact
validation, sweep larger **byte-bounded** work units with realistic array fan-out,
and measure CPU/planning/scan work rather than just raise request counts. Require
freshness and reader-latency tradeoffs alongside ingestion throughput. Before
turning larger groups into a deployment strategy, qualify recovery for the exact
native grouped compiler and sustained metadata/file growth with retention.

If a single safe publication domain remains inadequate for one large tenant,
the architecture needs a different write/publication boundary, not unrestricted
parallel writes into the same raw/array tables. Any independent publication
domains must preserve native broad joins and bounded query planning and must
prove cross-domain snapshot/coverage semantics. Do not reintroduce per-slice
SQL UNION growth to hide the shared-table limit.

## Reproduce

The existing isolated Docker stack is reused. No service restart or cleanup is
performed. Each invocation creates fresh fixtures and an exclusive new report.

```sh
go run -race ./cmd/distributed-qualify -disposable -mode cohort \
  -output testdata/measurements/distributed-group-commit-local.json
```

Reports retain `scale_qualified: false`. Preserve failed reports and unresolved
intents; do not replay an unknown engine mutation to get a passing run.
