> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Atomic receipts: recovery without coordinator query history

Measured 2026-09-16. This qualifies **restricted raw and array-projection write paths**,
including two-table snapshot activation, not general production failover or massive scale. Production
`/v1` is unchanged. No product, running service, or Go dependency was added.

## The change in the write boundary

The prior [recovery protocol](DISTRIBUTED_PUBLICATION_RECOVERY.md) needed retained
Trino query history to recover an unacknowledged commit. The new fixture compiles
one bounded batch into **one Iceberg MERGE containing both user changes and an
internal receipt**. There is no separately committed receipt that can get ahead
of the data, and no user/principal impersonation to encode an attempt ID.

The physical envelope has `row_kind` (`data` or `receipt`), tenant, ID, revision
and JSON body. A receipt has a random attempt token and a SHA-256 hash binding its
domain, declared parent snapshot and exact input changes. Its JSON is valid but
internal; data queries explicitly require `row_kind='data'`. The fixture tests
counts and array multiplicity without counting receipts as user records.
The public input schema and existing tables are not migrated to this layout.

[The compiler](../../tests/distributed/receipt_plan.go) accepts at most 64 distinct
tenant/record keys, 64-KiB bodies and a 512-KiB serialized batch. Those are test
admission bounds, not proposed production capacity limits. It generates only a
single fixed-shape MERGE. Tenant/key/kind predicates bound its mutation scope;
revision conditions prevent an older change from modifying a present newer row.
Input JSON number tokens remain strings in the raw representation, not float64.
Deletion tombstones and general resurrection authority are **not** implemented
by this compiler; the existing revision authority must be integrated before use
outside qualification.

The pinned connector's MERGE path creates its write from one transaction and
commits a row delta. Iceberg snapshots provide an atomic table state; the
application protocol adds receipt and ownership rules around that boundary.
[Trino 483 merge implementation](https://github.com/trinodb/trino/blob/483/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java),
[Iceberg snapshot specification](https://iceberg.apache.org/spec/#snapshots).

## Positive commit proof

Preparation persists the plan and its compiler-generated, tagged SQL before
submission. The existing journal reserves the statement and prevents another
owner/statement from entering the domain while its outcome is unresolved.
Receipt recovery validates all of the following before confirmation:

1. The stored SQL and hash match the restricted compiler and declared domain.
   Arbitrary SQL cannot opt into this recovery route.
2. Exactly one snapshot is a direct child of the predeclared parent snapshot,
   and it is the current `main` head. No timestamp/MAX/latest heuristic selects
   among unrelated commits.
3. That pinned snapshot contains exactly one matching receipt with the correct
   input hash.
4. Its declared changed keys have exactly the expected bodies/revisions and
   deletions, including multiplicity checks rather than a count-only shortcut.
5. The journal's original owner/inflight reservation still matches when the
   attributed snapshot/query ID is durably confirmed.

The query ID is read from the committed snapshot summary; coordinator query
history is not consulted for this proof. This is **positive evidence of this
restricted atomic mutation**, not permission to infer that a missing receipt
means a write never ran. Missing receipts, unexpected lineage/head, mismatched
contents and compiler/hash mismatches remain blocking outcomes.

The proof assumes a sole cooperative mutation authority for this fixture table,
no concurrent compaction/DDL/expiry, and no automatic query resubmission. The
client now explicitly sends `retry_policy=NONE`; the runner verifies that value
in actual query metadata. It does not rely on SHOW SESSION, which hides this
property in the pinned version.
[Pinned session property](https://github.com/trinodb/trino/blob/483/core/trino-main/src/main/java/io/trino/SystemSessionProperties.java).

This is not a backend credential fence or a general proof that a live remote
query has stopped. The history-loss qualification actually restarts all three
isolated engine processes. It does not establish online domain failover under
arbitrary in-flight work or authorize resetting receipt-less attempts.

## Live fault and changed-key coverage tests

The writer sends one mutation POST. The fault relay drains the upstream response
stream but delivers none of it to the writer; the child exits with no durable
query ID. The test then restarts the coordinator and both workers, records their
changed start identities, waits for two active workers, and confirms that the
old query is absent from coordinator history.

A new PostgreSQL connection recovers from the persisted plan, Iceberg lineage,
receipt and changed-key contents. Repeated recovery returns the same snapshot;
handoff becomes possible and the old owner remains rejected. Old pinned data
and duplicated array elements remain correct.

The larger fixture includes 4,096 unrelated records, a colliding ID in another
tenant and the integer `9007199254740993`. After the changed-key validator, an
independent full-table `EXCEPT ALL` oracle verifies all expected records, including
unrelated data. That oracle remains outside the proposed changed-key path; it
has not been removed to manufacture a faster result.

| Report | Outcome | Notes |
| --- | --- | --- |
| [Initial](../../testdata/measurements/distributed-receipts-initial.json) | Passed | Four seed records; real engine restart/history loss |
| [Unrelated-record fixture](../../testdata/measurements/distributed-receipts-unrelated.json) | Passed | Adds 4,096 unrelated records and full multiset oracle |
| [Retry-policy check attempt](../../testdata/measurements/distributed-receipts-repeat.json) | Failed before receipt mutation | SHOW SESSION did not expose the hidden property; retained, not counted as a pass |
| [Recorded session proof](../../testdata/measurements/distributed-receipts-session-proof.json) | Passed | Explicit no-retry header plus coordinator metadata verification; seven receipt checks |
| [Final repeat](../../testdata/measurements/distributed-receipts-final-repeat.json) | Passed | Fresh fixture; same seven checks, engine restart, and full-oracle agreement |

In the recorded-session run, changed-key validation reported **2 processed rows,
3,377 bytes and 1,177 ms** after engine restart. The independent full-table oracle
reported **8,198 processed rows, 820,204 bytes and 1,793 ms**. The oracle scans both
sides of multiset comparison; processed rows are engine metrics, not unique
record counts. Background files deliberately have nonmatching key bounds, so this
is a favorable pruning fixture. General skew, overlapping file bounds, large
documents, metadata growth and larger cardinalities are not qualified.

The final repeat again processed 2 rows/3,377 bytes in the changed-key check,
but took 2,043 ms after restart; its full oracle took 2,073 ms. Less data work is
not yet lower interactive latency on this cold, resource-capped distributed
profile. The repeat's original three-table baseline took 1,766 ms and also missed
the one-second gate. Both final runs passed correctness, not freshness.

This establishes a bounded **logical changed-key check** and observed pruning in
one small layout. It does not establish constant physical work at arbitrary size.
Snapshot/manifest lookup cost and receipt retention still need explicit bounds.
These earlier measurements cover one raw table. The extension below adds a
separate two-table publication path; it does not change the original three-table
baseline or qualify general projection/relationship coverage.

The original three-table baseline publication measured 1,837 ms in that run,
missing the one-second target. Its timing is separate from the restart/recovery
fixture. Neither cold-restart validation latency nor one favorable pruning result
is a production throughput/freshness pass.

## Raw plus array projection: consistent publication

The [projection compiler](../../tests/distributed/projection_receipt_plan.go) binds the
complete raw plan, its confirmed output snapshot, the prior array snapshot and
the fixed definition version `items-name-version-ordinal-v1`. Its single MERGE
changes array rows and inserts a matching projection receipt atomically. The
source reads pinned raw data, not a moving table head.

For each changed tenant/parent key, a full outer join of old and new ordinals
produces replacements, inserts and explicit deletes. Shrinking arrays remove
obsolete ordinals; parent deletion removes all its members. Duplicate members
remain distinct through ordinality. Name/version predicates apply to the same
element. The fixture checks a colliding ID in another tenant, a split-element
false-match trap, and empty/null/missing arrays. This is a specific projection
contract, not automatic schema inference; heterogeneous element types and nested
array semantics still require the general compiler.

The [recovery and publication path](../../tests/distributed/projection_receipt.go):

1. Checks the restricted compiler/hash, confirmed source raw snapshot, exact
   projection parent/head and atomic receipt.
2. Compares raw-derived and materialized rows for changed parents only, using
   bidirectional `EXCEPT ALL`, including parent revisions and ordinals.
3. Confirms the projection in the durable journal. Repeated recovery is idempotent.
4. Accepts only the complete `{raw, items}` vector matching those confirmations.
   Within one PostgreSQL transaction it checks the owner epoch, idle domain and
   exact prior published base vector, inserts the immutable next view and advances
   the current pointer by compare-and-swap. No data scan occurs inside activation.

The seed view has a full-data oracle check before registration. The delta proof
then relies on that correct base, the compiler's restricted mutation scope and
exclusive cooperative authority. Without those assumptions, checking changed
parents alone cannot prove untouched rows correct. Independent full-table oracles
remain tests outside the new recovery/publication path.

The live fault fixture withholds every projection write response, exits the
writer with no query ID, then restarts all three Trino processes again. A fresh
PostgreSQL connection recovers from durable evidence without resubmitting the
mutation. Prepared/uncertain projection publication, missing snapshots, an old
raw source, an old projection snapshot and a stale owner are all refused. The
old published pointer remains unchanged during the gap. Successful activation
is followed by a rejected duplicate activation and a full-data correctness check.

The [first two-table run](../../testdata/measurements/distributed-projection-receipts-initial.json)
passed all six projection checks. It had 4,096 unrelated **raw records without
array members**. Changed-parent validation processed 10 rows / 15,096 bytes in
3,434 ms after restart; the full oracle processed 8,204 rows / 63,024 bytes in
1,531 ms. These are different cold/warm workloads, not a speedup comparison.
Registry activation took 5 ms; that excludes writing, attribution and validation
and is **not** end-to-end publication latency. The original three-table baseline
was 1,744 ms, still a one-second miss.

The current fixture also gives every unrelated raw record an array element.
This prevents an empty background projection from making pruning appear scalable.
Changed-parent scope bounds logical keys, **not physical I/O or array fan-out**;
growing file counts, overlapping bounds, large arrays and retained history remain
scale gates.

The [expanded-array run](../../testdata/measurements/distributed-projection-receipts-unrelated-arrays.json)
passed the same six checks with 4,096 unrelated elements and explicitly detected
the stale projection's six multiset differences before attempting publication.
It exposed a concrete read-amplification problem:

| Check | Processed rows | Processed bytes | Elapsed ms |
| --- | ---: | ---: | ---: |
| Raw changed-key validation (2 keys) | 2 | 3,423 | 1,447 |
| Array changed-parent validation (2 keys) | 3,986 | 24,630 | 2,633 |
| Independent full projection oracle | 16,396 | 961,445 | 2,046 |

Registry activation was 6 ms. The original three-table baseline was 1,770 ms,
still missing its one-second target. The array comparison has two EXCEPT inputs;
processed rows are engine-reported scan work, not unique parents or result rows.
Do not compare the cold delta and warm full oracle as equivalent latency samples.

**The current four-bucket array layout is not a scalable fixed-key validation
path.** Adding unrelated elements increased its processed rows from 10 to 3,986,
despite identical changed-parent count. That is evidence of inadequate pruning,
not a measured universal capacity limit of Iceberg or Trino. The fixture does
not yet collect per-file or object-store request traces, so the exact file/delete
contributions still need measurement. Do not solve this by blindly increasing
bucket count: that may trade scan amplification for tiny files and metadata cost.

The immediate next experiment is a fixed-key growth curve with unrelated array
data and retained update rounds, followed by measured layout/mutation alternatives.
Hold the changed parents and array fan-out constant; report scan bytes/rows,
file/manifest counts, mutation cost and end-to-end journaled publication separately.
Include overlapping key ranges and skew, not only favorable separate files.
Resolve this boundary before broader backend/LLM feature porting or a massive-scale
claim. No additional product is justified by this measurement alone.

Follow-up: the [fixed-key growth qualification](DISTRIBUTED_PRUNING_QUALIFICATION.md)
now implements those curves, sorted/bucket alternatives, measured compaction and
an explicit target-key MERGE optimization. Static buckets still have growing
selective read work. New receipt fixtures enable the hash-bound target-pruning
option; old plans retain their original compilation. The physical routing proof
is now the next scale gate, not another bucket-count increase.

## Run

Start the existing [isolated Compose profile](../../tests/distributed/README.md#run),
then use a new report filename:

```sh
go run ./cmd/distributed-qualify -disposable -mode receipts \
  -output testdata/measurements/distributed-receipts-local.json
```

**This mode restarts only the three `json-storage-distributed` Trino containers
in `colima-json-qualification`.** Do not run competing probes on that stack while
it runs. PostgreSQL/MinIO, retained objects/reports and the existing API are left
intact. It now performs two restart cycles: raw recovery and projection recovery.
The original capability, recovery and discovery checks run first.

Go regression, vet and targeted race checks cover this implementation. Negative
unit cases include duplicate input keys, malformed/oversized plans, SQL quoting,
wrong parent/token/domain, forged SQL/content hashes and missing/non-NONE retry
evidence. Projection tests additionally cover source/base/definition binding,
unconfirmed or partial vectors, arbitrary SQL, cross-domain plans and changed-key
predicates on both comparison inputs. This remains a qualification package, not
an exposed writing endpoint.

## Remaining work in order

1. The growth/layout experiments are now recorded in the follow-up above. Qualify
   directory-selected physical slices and snapshot-preserving splits to bound
   selective data/metadata work. Measure the actual journaled critical path
   against the unchanged freshness target before investing in a broad port.
2. Integrate authoritative revisions/tombstones and all table writers/maintenance
   into the receipt-bearing protocol; persist versioned compiler/definition
   contracts and qualify uncertain outcomes without positive receipts.
3. Generalize the tested raw-plus-one-array proof to inferred typed and relationship
   projections, including version transitions/backfill and bounded array fan-out.
   Preserve independent full-table oracles as tests. The two-table fixture is not
   a general multi-batch publisher or an inferred projection catalog.
4. Add finite receipt/snapshot retention with reader protection and an autonomous
   recovery/publication supervisor. Receipt rows are not allowed to accumulate
   forever in a production design.
5. Run one-large-tenant joins/aggregates and 1/2/4-worker scale-out tests. The local
   cold fault fixture is not a throughput or multi-host qualification.

Do not extrapolate this result to 50 TB, arbitrary schema inference, LLM answer
accuracy, or production availability. It removes the tested **committed-write
history-loss dependency** without claiming all the other gates are complete.
