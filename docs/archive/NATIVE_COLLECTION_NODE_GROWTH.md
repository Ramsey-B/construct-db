> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Collection growth and usable node capacity

2026-09-28. This gate follows [replicated recovery](NATIVE_REPLICATED_RECOVERY.md).
The product requirement is unchanged: 5 TB / 100 collections and 50 TB / 1,000
collections should preserve query semantics and answer reliability when enough
compute and disk are provisioned. Neither data nor the entire catalog belongs in
the model context. No local tiny-data pass establishes that production capacity.

## Implemented gate

`tests/nativejson/growth_test.go` exercises the real admission, immutable outbox,
native load, maintained catalog, structured-planning and guarded-query path.

- Seed 100 collections on three backends, with four source records and eight
  duplicate-bearing relationship targets per collection pair.
- Verify a raw-JSON aggregate oracle over **every** collection, plus 12 scripted
  questions spanning the first, middle and last pairs. Shapes include scalar
  aggregation, same-element arrays, compound relationships with duplicate targets,
  and cold fields. Count and sum must both match; pending writes and refusals fail.
- In the node-growth mode, add a fourth backend and require redistribution of the
  **existing** table: eight tablets, three distinct replicas per tablet, 24 total,
  across all four backends. Temporary extra clone replicas are allowed only while
  waiting; the stable assertion is unchanged. No forced move or decommission.
- Grow to 1,000 collections / 6,000 records and repeat the independent full oracle
  and sampled questions. Record planner/discovery bytes, metadata reads, native
  placement and full execution profiles. Merely finding an IP address in a query
  profile is not proof that the node scanned useful rows or increased throughput.
  The post-expansion harness also records actual `RowsRead` counters under each
  host's pipeline separately from RPC/address mentions; these may include both
  coverage and value scans and are not distinct output-record counts.
- Collection-only mode separately exercises 100 → 1,000 on three backends. It does
  not add a node or qualify horizontal capacity.

All providers are scripted. Scope is explicitly supplied as one or two collections;
this is **not** a test of an LLM finding the right collections among 1,000. The
fixtures are small, largely share field shapes, and do not qualify arbitrary-schema
accuracy, large-byte execution, skew, ingestion concurrency or economic scaling.

## Retained evidence

1. [Node-growth v1](../../tests/nativejson/testdata/measurements/native-growth-v1.json)
   fails during admission: synchronous recovery could not claim a fresh intent.
   [Log](../../tests/nativejson/testdata/measurements/native-growth-v1.log). No false
   acknowledgment; the historical timing cause is not proven.
2. [v2](../../tests/nativejson/testdata/measurements/native-growth-v2.json) completes 600
   writes but fails because the test oracle addressed the wrong projection root.
   The independent oracle now extracts `amount` from stored raw JSON. This was a
   test error, not evidence of lost database values.
3. [v3](../../tests/nativejson/testdata/measurements/native-growth-v3.json) passes the
   100-collection stage: 600 completed writes, all collection aggregates and 12
   exact questions, at most 1,771 planner bytes and 12,588 metadata bytes per ask.
   It then **fails** the five-minute existing-table redistribution deadline:
   original placement stays 8/8/8; the healthy fourth backend receives no tablets.
   [Log](../../tests/nativejson/testdata/measurements/native-growth-v3.log).
4. The separate [collection-growth run](../../tests/nativejson/testdata/measurements/native-collection-growth-v1.json)
   **passes** in 491 seconds on three BEs. All 6,000 writes complete; every one of
   the 100/1,000 collection aggregates matches. Both 12-question checkpoints pass
   (24 total), with maximum context unchanged at 1,771 bytes and metadata reads
   unchanged at 12,588 bytes per ask. The final raw JSON population is only
   4,523,544 bytes. This demonstrates isolation from unrelated collection count
   for explicitly scoped queries, not arbitrary-schema navigation or TB capacity.
   [Complete log](../../tests/nativejson/testdata/measurements/native-collection-growth-v1.log).
5. [Post-disk-expansion v4](../../tests/nativejson/testdata/measurements/native-growth-v4.json)
   **passes existing-data relocation but fails the combined growth run**. The
   original table redistributes to 7/6/7/4 replicas across four backends; all 12
   questions and all 100 collection aggregates still match. The added backend
   actually reads two source rows in the traced query, not merely receiving RPCs.
   At 5,427 acknowledged writes (collection 0904), BE 172.31.83.13 refuses a write
   with `MEM_LIMIT_EXCEEDED`: process use reaches its configured 1.5-GiB limit.
   The fourth-node fixture overcommits aggregate container ceilings on an 8-GiB
   VM. A per-process refusal is not an OOM kill or a successful write, and the
   pre-relocation checks do not turn this run into a pass.
   [Complete failure log](../../tests/nativejson/testdata/measurements/native-growth-v4.log).
6. [Provisioned warm v5](../../tests/nativejson/testdata/measurements/native-growth-v5.json)
   fails the placement deadline at 8/8/6/2 replicas, before the 1,000-collection
   phase. It passes 600 writes and 12 baseline questions, not the full gate.
   The returning fourth backend retains old tablets; this is a **rejoin**, not a
   fresh capacity addition. The scheduler reports all backends `MID`, with global
   scores approximately 0.901/1.032/1.032/1.034 and a 0.1 balancing tolerance.
   Some tablets move, but the per-table minimum of four on each node is not met.
   No scheduler threshold was changed. [Log](../../tests/nativejson/testdata/measurements/native-growth-v5.log).
   The harness now rejects a retained fourth-node population up front. An optional
   volume-name prefix allows an isolated fixture without deleting earlier data;
   it does not claim the warm rejoin criterion was fixed or passed.
7. [Fresh, provisioned v6](../../tests/nativejson/testdata/measurements/native-growth-v6.json)
   **passes the full gate** in 456.56 seconds: 6,000 completed writes, all
   100/1,000 collection aggregate oracles and 36 exact scripted questions across
   three checkpoints. Existing table replicas move from 8/8/8 to 8/5/7/4 across
   four backends. The new backend reads a source row in the post-move traced query.
   Planner context remains at most 1,771 bytes and metadata reads 12,588 bytes per
   ask. [Complete log](../../tests/nativejson/testdata/measurements/native-growth-v6.log).
   The raw population is 4,523,544 bytes. This uses separate named volumes
   `json-storage-native-growth-20260928-v6_*`; earlier data remains intact.
   [Container-lifetime peak/event snapshot](../../tests/nativejson/testdata/measurements/native-growth-resources-v6.json)
   shows no cgroup OOM events and BE peaks of about 1.65–2.01 GiB under 3-GiB
   limits. These are cgroup charges, not simultaneous process RSS; startup is
   included. Fresh volumes and resource limits both changed, so this is **not**
   proof of a warm-memory fix. Distribution is not uniform and one backend still
   has all eight tablets: no linear throughput or usable-byte scaling is claimed.

Current verdict: the small fresh-node addition plus collection-growth correctness
gate passes. Retained-node rebalance, sustained warm resource behavior, automatic
collection discovery, existing-partition expansion and large-byte/independent-node
capacity remain unqualified. No public API cutover or hosted-model evaluation.

[Final authority/wide-catalog race regressions](../../tests/nativejson/testdata/measurements/native-growth-regressions-v1.log)
pass: eight durable authority/recovery checks, explicit initial-claim scheduling
and immutable-byte checks, and 10,001-field enumeration over 79 pages, including
compound joins, array correlation, schema changes and refusal controls.
The same suites [pass again after v6](../../tests/nativejson/testdata/measurements/native-growth-regressions-v6.log)
on its populated four-node cluster without a restart (28.17 seconds). Native
module `go test -race ./...` and `go vet ./...` also pass. No hosted model calls.

The VM disk is about 96% used; all four BE volumes share it. Its active balancing
watermark is 85%. [Captured state](../../tests/nativejson/testdata/measurements/native-growth-disk-v1.txt).
Doris excludes disks above that watermark from balance destinations, independently
of the less restrictive load flood-stage check. That explains why small writes can
succeed while relocation cannot. [Upstream disk semantics](https://doris.apache.org/docs/dev/admin-manual/maint-monitor/disk-capacity/).
The harness now captures and checks the active disk thresholds before attempting
node growth. Do not lower safety thresholds, silently prune unrelated data, or
count a failed relocation as a pass. Provision actual additional disk headroom.

The dedicated Colima profile `json-qualification` was subsequently stopped cleanly
and expanded from an 80-GiB to a 120-GiB disk, keeping four CPUs and 8 GiB RAM.
No volumes, records or images were deleted. The host had 344 GiB free before the
change; the resulting Docker filesystem reports 118 GiB total, 73 GiB used and
41 GiB available (65% used). This is an environment change, not an engine fix or
a horizontal-throughput claim. [Supported Colima disk growth](https://colima.run/docs/configuration/).

## First-attempt scheduling fix

New intents explicitly start with `attempted=false`. Their first claim does not
depend on wall-clock readiness, but still requires no existing token. Claiming
atomically sets the flag and the lease; later retries honor `ready_at`. Existing
intents migrate conservatively with `attempted=true`; stored wire/digest are not
rewritten. A live regression forces a future initial timestamp, checks first claim,
active-lease protection, retry backoff, token renewal and unchanged stored bytes.
The authority race suite also passes. This removes a demonstrated scheduling
dependency; it does not prove that all earlier intermittent refusals had that cause.

Rollout must stop old admission/recovery workers before enabling new admissions.
An old worker does not set the new flag: after clearing its token for retry, a new
worker could otherwise interpret that old-worker retry as a first attempt. Mixed-
version retry-backoff compatibility is not claimed. Existing leases stay fenced.

## Architectural limit to remove next

Follow-up: the [partition expansion component gate](NATIVE_PARTITION_EXPANSION.md)
now verifies native hot-partition rebuilds and generated identity routing on the
pinned build. It also exposes mandatory explicit query-pruning predicates.
The protocol and scale gates below remain; the supported application layout has
not been migrated and production write fencing/recovery is not implemented.

The current versioned native table is unpartitioned with **eight fixed tablets**.
More replicas improve availability, not logical sharding. More backends can spread
those tablets, but do not create additional logical shards. Setting a larger initial
bucket count only postpones the limit. Doris's default bucket alteration affects
new partitions, not existing partitions; it does not apply to unpartitioned tables.
[Upstream distribution contract](https://doris.apache.org/docs/dev/sql-manual/sql-statements/table-and-view/table/ALTER-TABLE-DISTRIBUTION/).

There is a concrete native mechanism: temporary partitions can use a
different bucket count and atomically replace a formal partition after data is
loaded. The follow-up verifies this component on our pinned binary, but it is
**not yet a verified online growth protocol**. Preserve revision sequence, tombstones, raw bytes,
projection and coverage when copying; never backfill only non-deleted rows and
allow an older pending intent to resurrect a deleted record.
[Native temporary partition operations](https://doris.apache.org/docs/4.x/data-operate/delete/table-temp-partition/).
Automatic LIST partitioning supports multiple identity columns, but its generated
partition-name length constraints can conflict with our 128-character tenant and
collection IDs. Test long/escaped identities; use an explicit bounded partition
name with verified full identity values if needed, never truncate user identities.
[Automatic partition constraints](https://doris.apache.org/docs/4.x/table-design/data-partitioning/auto-partitioning/).

Required implementation sequence, before further throughput tuning:

1. **Engine-native partition growth feasibility.** In an isolated namespace,
   evaluate a new versioned partitioned layout using immutable identity-derived
   routing (never mutable payload fields or ingestion time). Collection growth
   must create additional useful storage units; a single hot collection must also
   be able to outgrow its initial units. Keep one native relational execution
   domain for complete cross-partition aggregates and joins.
   First test native collection/tenant identity partitioning with a small initial
   bucket count, then rebuilding an existing hot partition with more buckets.
   Measure the many-small-collection tablet/metadata tax too: one partition per
   collection is an experiment, not an assumption that unbounded tiny partitions
   are cheap. Do not introduce application-side SQL fan-out to paper over a failed
   native growth contract.
2. **Existing-data growth protocol.** Verify the pinned engine's supported
   rebuild/partition-replacement operations, not just its current documentation.
   Define a write fence, snapshot/backfill, revision/tombstone catch-up, exact
   coverage verification, atomic reader cutover and crash recovery. Immutable
   pending intents must remain routable without re-encoding their bytes. Old
   tables cannot simply be relabeled. If this needs a second custom distributed
   storage engine, stop and reassess the candidate rather than recreate the former
   file-plane complexity. A bounded maintenance fence may be an initial capability
   test; it is not a production online-migration claim.
3. **Native execution during growth.** Grow an existing hot dataset beyond its
   original tablet count, add capacity, and run exact replacements/deletes,
   same-element arrays, duplicate-bearing joins and complete aggregates before,
   during and after movement, including crash/retry. Record useful scan work per
   backend, bytes transferred, compaction debt and completed work per resource.
4. **Catalog navigation growth.** Connect bounded, tenant-authorized collection
   retrieval and relationship traversal to the native pipeline. Test 100 → 1,000
   unrelated and confusing collections without caller-supplied answers, including
   multi-hop/ambiguous questions. Freeze cases and count wrong answers, refusals,
   completed coverage and model cost separately. Fixed prompt size cannot excuse
   omitting a necessary collection or producing a partial aggregate.
5. **Control-plane growth and production qualification.** Partition authority/
   catalog work and measure hot-key contention, queue lag, FE/control HA and
   sustained ingestion/query/rebalance coexistence on independently provisioned
   nodes. Demonstrate byte-growth curves, not just record counts. These remain
   prerequisites for a 5–50 TB deployment claim.

## Reproduce

Start only the default three backends in `compose.replicated.yaml`; be4 belongs to
the optional `growth` profile. Reserve memory for the fourth BE, adequate free disk
and PostgreSQL on port 15434. The local topology is not a throughput benchmark.

After the v4 refusal, the dedicated VM was increased to 16 GiB RAM (host: 64 GiB,
memory-pressure probe reported 85% free). The repeat uses 3-GiB BE containers with
a 2304-MiB process limit and a 2-GiB FE container with 1-GiB Java heap. Four BE
ceilings plus FE and PostgreSQL now total 14.5 GiB, below VM capacity. The harness
rejects aggregate overcommit and also checks currently available memory before
starting be4. More RAM is **not** claimed to fix unbounded engine memory growth;
sustained warm-load and resource-normalized capacity remain separate gates.

Use identical resource overrides when starting Compose and invoking the node test
(it invokes Compose to add be4). From `tests/nativejson`, on the provisioned VM:

```sh
export DORIS_BE_CONTAINER_MEMORY=3g DORIS_BE_MEMORY_LIMIT=2304M
export DORIS_FE_CONTAINER_MEMORY=2g DORIS_FE_HEAP=1024m
export DORIS_REPLICATED_VOLUME_PREFIX=json-storage-native-growth-unique-run
docker --context colima-json-qualification compose --env-file /dev/null \
  -f compose.replicated.yaml up -d --wait --wait-timeout 180
```

Choose a new prefix for an isolated node-addition run; do not reuse the example if
it already contains a populated be4. Stop the previous native fixture first.
Compose uses the same dedicated container/network names but new **named volumes**;
previous volumes remain intact. Keep the same prefix in the Go test environment,
because its fourth-node startup invokes Compose. Without an override, original
volume names are unchanged. A retained fourth node belongs in a separate rejoin
test, not a new-capacity claim.

From `tests/nativejson`:

```sh
DORIS_COLLECTION_GROWTH=1 NATIVE_GROWTH_REPORT=/tmp/collection-growth.json \
  go test . -run '^TestNativeCollectionNodeGrowth$' -v -count=1 -timeout=30m
DORIS_GROWTH=1 NATIVE_GROWTH_REPORT=/tmp/node-growth.json \
  go test . -run '^TestNativeCollectionNodeGrowth$' -v -count=1 -timeout=30m
```

Do not combine the flags: collection-only mode intentionally skips node growth.
Stop the fixture with `docker --context colima-json-qualification compose
--env-file /dev/null -f compose.replicated.yaml --profile growth stop` to include
be4. Preserve volumes/evidence and restore services stopped for the experiment.

Handoff environment: the dedicated VM remains configured with four CPUs, 16 GiB
RAM and a 120-GiB disk. Both original and v6 native volumes are retained; no record,
volume or image cleanup was performed. The native FE/four BEs are stopped, and the
original distributed/architecture services are restored. Container images were not
rebuilt or promoted; the native code changes were exercised by host Go tests.
