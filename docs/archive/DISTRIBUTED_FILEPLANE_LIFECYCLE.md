> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# File-plane lifecycle: bounded logical history, remaining manifest growth

This isolated implementation bounds **logical snapshot history** and retires
completed private catalog aliases. It does not reclaim object-storage bytes,
bound the durable SQL ledger, enable autonomous maintenance, or qualify 50-TB
scale. The production `/v1` backend and LLM planner are unchanged.

Follow-up: [bounded partition rebuilding](DISTRIBUTED_PARTITION_REBUILD.md) identifies
the growth below as dangling equality deletes. The repaired 100-cycle test passes
with at most five manifests, and a 1/16/128-partition growth repeat reads no
unrelated manifest entries. The original baseline and failures below are retained;
physical reclamation and production-scale qualification are still open.

## Result and stopping point

The [strengthened 20-cycle repeat](../../testdata/measurements/fileplane-lifecycle-repeat.json)
passed in 12.70 seconds inside the test runner (13.07 seconds including launch).
Each cycle replaces JSON records, changes array lengths, alternates explicit
deletion/recreation, runs native partition compaction, adopts the result, expires
unprotected snapshots and checks full current and pinned raw/array results.

| Measurement | Observed in the repeat |
| --- | --- |
| Retained snapshots per table | 3 initially, then 4 |
| Previous-metadata log entries | 4 |
| Largest current metadata JSON | raw 5,675 bytes; arrays 6,037 bytes |
| Private table-alias rows retired | 40; zero remaining after each cycle |
| Current manifest count | raw 4–5; arrays 4–9 |
| Go runner peak memory | 96,083,968 bytes under the unchanged 3-GiB cap |

The engine memory checks passed at unchanged resource limits. This is a tiny,
sequential correctness/lifecycle workload, not a throughput or concurrent-load
benchmark. Full raw/array equality is checked; this test does not add a new
complex-join or model-accuracy qualification.

**The extended growth test fails.** With the same budgets, the
[40-cycle attempt](../../testdata/measurements/fileplane-lifecycle-growth-limit.json)
stopped at cycle 34: the array table had 13 current manifests, exceeding the
12-manifest test budget. Its snapshot count was still four, previous log count
four, and current metadata JSON 5,991 bytes. Exact current and pinned results
passed before that cycle's budget assertion. The failing measurement is retained;
the limit was not increased to obtain a pass.

Thus snapshot-list growth is addressed in this fixture, but native data
compaction plus snapshot expiration is **not a complete manifest lifecycle**.
The trend needs investigation and bounded consolidation/delete cleanup. Thirteen
manifests is our deliberately small qualification threshold, not an Iceberg or
Trino engine maximum or a universal data-size limit.

## Implemented protocol

The implementation is in [lifecycle.go](../../tests/fileplane/lifecycle.go) and its
[tests](../../tests/fileplane/lifecycle_test.go); it uses the existing Go, PostgreSQL,
MinIO and Trino/Iceberg stack without adding a service.

1. Enroll a qualification domain in lifecycle tracking. Reader pins capture the
   published raw/array pair while locking that domain. They require explicit
   release: no timeout silently revokes a reader that may still be running.
2. Keep the current/ref snapshots, the configured recent tail, registered reader
   pins, and the current snapshots of open-intent base/receipt metadata. Unknown
   outcomes remain protected. Missing protected snapshots fail closed.
3. Prepare metadata using the maintained Iceberg `remove-snapshots` update with
   post-commit deletion explicitly disabled. The previous-metadata log is capped
   at four entries; old metadata objects are **not** removed from storage.
4. Capture a protection generation. Pin changes and intent creation/closure
   increment it. Commit both metadata pointers, stage receipts and the published
   pair atomically through the existing catalog fence, requiring the same owner,
   original bases, no active partial operation, and unchanged generation. Object
   IO is outside the SQL transaction. A reader arriving during preparation forces
   retention to reprepare.
5. Recover an ambiguous retention commit using the immutable operation-and-policy
   bound publication receipt. Do not infer success from latest table heads or
   blindly repeat expiration. The suite checks receipt lookup after later
   publications, not an injected retention-process crash.
6. Close acknowledged, fully committed operations. For native maintenance this
   also requires a successful, validated terminal query and an exact match of
   each private alias pointer to its frozen candidate. Delete only those catalog
   rows and their empty namespace properties, never `DROP ... PURGE`. A changed
   alias pointer rejects the transaction. The catalog guard and intent admission
   now additionally reject closed operations.

Pinned readers and unresolved intents are deliberately distinct roots in the
repeat. Releasing the reader expires its old snapshot while the unresolved
operation's older snapshot remains queryable. Unresolved operations and staged
but unadopted candidates cannot be declared closed merely to reduce history.

Qualification limits reject work rather than silently dropping protection:
eight reader pins, 32 open stage intents inspected, 32 protected snapshot IDs,
64 input snapshots, a recent tail of 1–8, and at most 1 MiB per metadata JSON
read/write. These are test admission limits, not production tuning recommendations.
An abandoned pin or unresolved operation can therefore stop progress and requires
safe reconciliation. Do not automatically expire it by age.

The first [live attempt](../../testdata/measurements/fileplane-lifecycle-initial.json)
failed because Trino rejects metadata filenames without numeric versions. The
writer now uses Iceberg's location provider and validates the prior version;
unit tests cover invalid names/overflow. The
[versioned run](../../testdata/measurements/fileplane-lifecycle-versioned.json) passed,
then the strengthened repeat added independent roots and retention recovery.

## What remains before a sustainable automatic loop

- Identify which manifests/delete files survive repeated array shrinking and
  compaction. Qualify separately budgeted consolidation through the same private
  staging and fenced-adoption path. Do not re-enable implicit table-wide merging:
  the earlier unrelated-partition growth test showed why that is unsafe for
  bounded preparation. Recheck partition pruning and the 1/16/128 growth curve.
- Build physical reachability reclamation, including published pairs, readers,
  refs, prepared/unresolved writes, private aliases and recovery retention.
  Fencing adoption does not stop late object uploads. Writer completion/fencing,
  immutable inventory, grace/recheck and shared-file reachability must be proven
  before any object deletion. Expired snapshots alone are insufficient.
- Bound closed intents, receipts, publications and candidate records while
  preserving idempotency and the promised recovery horizon. They remain durable
  and grow in this implementation. A finite metadata-log length does not bound
  old S3 metadata/data objects or SQL storage.
- Run sustained overlapping ingest, exact joins/aggregates, readers, maintenance
  and cleanup under fixed resources. Measure bytes, work, lag, latency and backlog
  over many cycles and larger unrelated datasets. Then add autonomous scheduling
  and safe reconciliation. A manually driven test loop is not that scheduler.

`scale_qualified`, `physical_reclamation` and `automatic_maintenance` remain false.
The architecture remains a candidate, not a proven unbounded-scale system.

## Validation and reproduction

Root `go test ./...` / `go vet ./...` and nested file-plane race tests/static
checks pass. Root tests do not include the nested module. The
[adoption regression report](../../testdata/measurements/fileplane-maintenance-adoption-lifecycle-regression.json)
reruns the existing native-adoption fault suite against the strengthened guard.
Live Compose binaries are not race-instrumented.

With the isolated distributed cluster running:

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
go run ./cmd/distributed-qualify -mode fileplane-lifecycle -disposable -output testdata/measurements/lifecycle-new.json
FILEPLANE_LIFECYCLE_CYCLES=40 go run ./cmd/distributed-qualify -mode fileplane-lifecycle -disposable -output testdata/measurements/lifecycle-growth-new.json
```

The default is 20 cycles; the override accepts 20–100. The longer command currently
exits nonzero on manifest growth. Each run uses fresh disposable namespaces and
a new report; it does not wipe prior fixtures. Three individually inspected stale
binary build-cache entries were removed to free local VM space (about 468 MB);
they are rebuildable. No existing data volumes or evidence reports were removed.
Alias retirement affects only this test's fresh catalog entries and purges no
shared objects; durable candidate records retain their former metadata locations.
