> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded segment-generation lifecycle

**Follow-up:** [concurrent load and physical reclamation](SEGMENT_CAPACITY_RECLAMATION.md)
now integrate this protocol with a million-record string-identity workload and a
private-fixture reader barrier. Guarded physical cleanup and retry pass; the
initial eight-segment capacity run fails every phase. The small correctness
results below remain valid, but do not approve that maintenance layout.

## Assessment against the goal

The direction is promising because measured changes have reduced write and read
cost while retaining exact tested answers, without adding services or sending
raw datasets to a model. The membership workload completed its three-reader
25-QPS phase twice, and its failed two-reader repeat is still recorded. Those
tests do **not** establish 50-TB capacity, production economics, or correct LLM
interpretation of arbitrary questions.

This next step targets lifecycle correctness: expensive work must be bounded by
a segment, not the entire dataset, and continuous replacement must not silently
discard active readers' history. It is a separate native qualification under
`tests/architecture`, not an API cutover or integration into the million-record
capacity workload.

The membership compiler is now connected to this small lifecycle fixture:
95 native query results match independent expected answers across generation
switches and old views. This is correctness integration, **not** integration
with the numeric-placement capacity workload or evidence of query scalability.

## Implemented protocol

The fixture routes opaque record IDs by a SHA-256 prefix into eight stable
segments. Cold raw partitions use tenant/segment/generation; cold memberships
now use tenant/segment plus the injective `generation_key` described in
[pruning qualification](SEGMENT_PRUNING_QUALIFICATION.md). Generation/segment
checks remain bound SQL predicates. Caller ID syntax is never interpreted.
Hot versions remain in separate tenant-partitioned tables shared across segments.
The coverage fingerprint is `segment-membership-v5-generation-key`. Rebase input now
includes the bounded shared hot buffer, not only one physical segment. Earlier
evidence files retain their original layouts and are not silently migrated.

Each segment has an active generation, monotonically increasing publication
head, base-row count and hot-version count. Raw JSON and a fixture-specific typed
projection share a row; correlated tuple memberships are a separate partitioned
table. Unknown JSON fields remain in the raw image. The typed schema is not an
implementation of arbitrary automatic schema evolution.

For each new single-record request, the serialized owner:

1. Checks its durable receipt. Identical retries return the original revision;
   different content under the same request ID is rejected.
2. Reads and validates the target segment's manifest and generation identity.
3. If the hot allowance is full, logically retires at most one unleased old
   generation and checks the retained-generation allowance.
4. Reads only the target generation into a bounded temporary stage, selecting
   the latest version of each ID. Deleted records are omitted from the new base.
5. Writes a replacement raw/typed base and tuple memberships, validating both
   with exact bidirectional bag comparisons before changing the manifest.
6. Appends the requested new version/memberships and publishes its receipt and
   updated manifest in the **same DuckLake transaction**.

A pre-commit failure rolls all of that back. A lost acknowledgment after commit
is recovered by reopening the lake and replaying the receipt. New generations
do not overlay older bases, so omitting a tombstone from a complete replacement
base cannot expose an older live record. Unchanged segments keep their current
generations and existing files. Maintenance is called automatically by `put`,
not manually triggered by the test at each boundary.

## Query visibility and coverage

The `segment-v2` fixture records each generation's minimum readable head,
latest atomically published head, and a fingerprint covering the index,
source/target table bindings, field definitions and compound relationship keys.
The reader validates exactly one lease entry for every segment and exactly one
matching covered generation, including the head bounds, in the same native
transaction used to execute the query. Missing/duplicate entries, changed
definitions and released views fail closed; they do not produce partial counts
or silently switch to the current generation. Older fixture bindings are not
migrated by this qualification.

The query adapter supplies the existing membership compiler with the visible
tuple projection across the leased generations. It keeps opaque IDs as strings;
it does **not** manufacture numeric placements from hashes or caller ID syntax.
Latest hot heads come from raw versions, including tombstones and empty-array
replacements, so absent membership rows still shadow older memberships. Only
the latest live version's complete tuples can contribute to an answer.

The existing count optimization is shared: one existential group fixing every
indexed tuple field can count rows; partial tuple predicates and independent
groups retain distinct-parent counting. Compound relationships use a semi-join
so source multiplicity cannot multiply target records. Distinct target records
with identical compound keys still count separately.

Targets are a fixed, **immutable** table in this fixture. There is no target
mutation endpoint, target epoch, or cross-source publication protocol here.
This pass must not be extended to claims about concurrently changing targets.
The adapter computes anchor buckets and joins the leased bundle at query time;
it does not yet establish production partition pruning, metadata scalability,
numeric-placement performance or concurrent admission capacity.

## Reader views and hard limits

A durable logical reader view copies all eight active `(generation, head)`
pairs in one transaction. Later reads—including from another engine—use these
pairs rather than silently switching to newer data. Generation data cannot be
logically retired while a view references it. Releasing a view permits a later
owner-loop maintenance turn to retire that generation. There is no unsafe
timeout that assumes an old reader has finished.

The intentionally small qualification limits are:

| Resource | Limit |
| --- | ---: |
| Base records per segment | 128 |
| Hot versions per segment before automatic rebase | 4 |
| Raw JSON bytes per admitted record | 4,096 |
| Logically retained generations per segment | 3 |
| Active reader views per tenant | 8 |
| Durable request receipts per tenant | 512 |

Rebase input is therefore at most 132 raw images for this protocol. A replacement
base exceeding 128 rows or 512 KiB of raw JSON is refused; there is no whole-lake
fallback. A pinned-reader backlog fills the generation allowance and rejects new
publication, preserving existing views. Releasing a view allows progress.
Receipt exhaustion likewise rejects new requests while existing retries remain
valid. These are safety bounds, not proposed production sizing or an indefinite
retention policy. Typed/membership, catalog and historical-file bytes are extra.

## Native evidence

### Query/lifecycle integration

`testdata/measurements/segment-rebase-membership-queries.json` passed in
32.324 seconds (watchdog elapsed), with image
`sha256:d348cc24b38293d82bfc69f5fe5f6003ddc41f3acd822c1500a822b5a1323508`.
The retained lake binding is `segment_rebase_1789512194919145171`.

The native test executes **95 exact queries across five shapes**: rare-value
count, common correlated tuple count, compound related-record count, root-scoped
count, and independent array existential groups. Expected answers are calculated
from the independent Go raw-record map and target fixture, not from SQL output.
Checks cover old heads within the same generation, retained old generations,
new views, repeated replacements/deletes/rebases, and engine reopening. The
initial target fixture also includes duplicate compound keys, a wrong-account
record and a wrong-tenant record. These are deterministic execution tests, not
95 model-generated questions or an LLM accuracy score.

All 15 committed generation switches, rollback/retry checks, logical retention
bounds, and **132 unchanged files across seven untouched segments** still pass.
Staging reads 14 files initially and five subsequently; this is a maintenance
input bound, not a query-read bound or publication-latency measurement.

Local guard tests additionally reject ten forms of missing/ambiguous/out-of-range
lease or generation metadata, plus changed index/relationship/target bindings.
They verify isolation with colliding source IDs, revisions and lease names in a
second tenant. These corruption/isolation injections run locally, not as part
of the native 95-query count. Repository tests, targeted race tests and `go vet`
pass. No service, dependency, paid model call or production endpoint was added.

### Earlier lifecycle-only baseline

`testdata/measurements/segment-rebase-single-pass.json` passed in 20.551 seconds
with image
`sha256:c0556572002e9506c9f023c9fcce39e0a6440f1c7744d36a2dc7809d8112a7b7`.
The retained lake binding is `segment_rebase_1789510708992160208`.

The test starts with 80 records across eight segments and modifies ten existing
IDs in one segment. It reaches generation 16: **15 committed generation
switches**, plus injected rolled-back attempts. It tests full replacement,
deletion, resurrection, empty arrays, duplicate/different correlated tuples,
unknown raw JSON fields, old views, fresh views, admission refusal and recovery.
Full visible raw record sets are compared to a Go map oracle. Each rebase checks
its raw/typed images and membership tuples before publication.

The target ends with three logically retained generations and 29 retained raw
rows. All seven untouched segments preserve their content checksum and all
**132 active raw/membership file identities and paths**, verified through native
partition metadata. This is evidence that unrelated segment files are reused,
not rewritten by this workload.

The rebase staging profiler reports 14 file reads for the initial fragmented
generation and five for each later generation, within the target input bounds.
Staging samples are approximately 7–15 ms; they exclude validation, retirement,
manifest work, commit and the new append, and are **not publication latency**.
The fixed 4-CPU/2-GiB probe and existing engine limits remain unchanged; external
PostgreSQL/MinIO resource use remains outside the probe cap.

`segment-rebase-initial.json` preserves a failed first attempt: reusing the
multi-branch read relation during staging reported 32 file-read events against
an allowance of 28. That profile did not identify every file path, so it does
not prove those events came from unrelated segments. The retained maintenance
query uses one ranked scan of the already bounded segment. It passes a stricter
one-pass bound, while the independent reader implementation stays unchanged.

Full local repository tests, targeted race tests and static checks passed.
The native faults are transaction-boundary/lost-ack/reopen injections, **not OS
process death, host loss or a concurrent multi-writer qualification**.

## What this does not solve yet

- **Physical reclamation:** this lifecycle-only mode still performs logical
  retirement. The separate follow-up now tests actual scheduled-file deletion
  behind a process-local reader barrier. Distributed ownership, orphan cleanup,
  and physical-backlog admission are missing; bounded bucket usage and compliance
  purge remain unproven.
- **Capacity integration:** the segmented lifecycle is not yet wired into the
  million-record **numeric-placement** capacity workload. A separate concurrent
  string-identity follow-up now exists, but its initial capacity gate fails.
  This small-fixture mode remains a correctness test without offered-load timing.
- **Dynamic segmentation:** eight fixed hash buckets are a fixture choice, not
  a 50-TB design. Oversized segments currently stop. Production needs bounded
  splits, generation-aware routing and skew handling without global rehashing.
- **Reader/receipt lifecycle:** durable view ownership, safe dead-reader
  recovery, production fencing and a defined retry-retention policy are missing.
- **Broader evidence:** heterogeneous schema changes, target-side updates,
  jointly changing cross-source views, long-duration ingestion, cold storage,
  large catalog counts and end-to-end LLM question accuracy remain open.

The visibility contract now has a larger concurrent string-identity diagnostic,
but its capacity gate fails. Next reduce hot-write/query file work, integrate
compatible numeric placements and qualify distributed reader/reclamation
ownership. Neither cleanup nor receipt/view expiration should be guessed from
elapsed time alone. The earlier two-reader append capacity repeat also remains
failed; a separate correctness pass does not override either failed gate.

## Reproduce

Build the current `tests/architecture/compose.yaml` probe, then:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode segment-rebase -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-rebase-new.json
```

This mode requires `SEGMENT_REBASE_COMPLETE`, does not load `.env`, and makes
no model calls. No new service, dependency, or production endpoint is added.
