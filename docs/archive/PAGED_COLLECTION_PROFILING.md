> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded, resumable collection profiling

2026-09-25. Implemented in the isolated Go/Compose `tests/fileplane` candidate.
No new service, dependency, model, prompt, public API, or enlarged query budget.

## Why this change

The retained [1,030-collection failure](../../testdata/measurements/conjunction-saturation-v1-batched.json)
stopped before discovery: each routing slice's single evidence envelope admitted
only 32 collections. Increasing that envelope or routing depth would move the
problem into memory or the raw-query slice limit. Collection fan-out now causes
the automatic native worker to switch to persisted collection pages instead.

The [first unchanged acceptance rerun](../../testdata/measurements/profile-fanout-paged-initial.json)
passes at 134/198/390/**1,030 populated collections**, including two exact scripted
count/related-record executions at each rung. The 100,000-card metadata-only
index ladder remains separate evidence. Neither is a new hosted-LLM accuracy
measurement, a 50-TB test, or production qualification.

## Data and completion contract

1. **File contributions:** read one admitted immutable physical file/delete unit
   per turn, retaining at most 32 collection accumulators per input batch. Flush
   collection contributions into PostgreSQL inside one bounded-file transaction.
   A deferred foreign key requires the unit's EOF marker before commit. Death
   before EOF rolls back the entire unit; completed units survive restart. The
   marker records the expected number of distinct collection contributions.
2. **Collection merge pages:** keyset-merge at most 32 collections per turn. Each
   of at most eight admitted unit indexes supplies at most 33 keys; the database
   deduplicates only that bounded union. A collection's at most eight contributions
   merge independently. There is no all-collection evidence decode or global
   collection sort per page. The page's evidence, range proof, per-unit consumed
   counts, and cursor commit atomically.
3. **Completion:** EOF must agree with every unit marker's contribution count.
   Only then may the existing token/generation/snapshot fences publish a compact
   completion manifest. Restart after a page commit resumes its cursor; restart
   after final-page commit can finish publication without repeating its counts.
   Concurrent replacement/delete invalidates the old attempt, not just its cursor.
4. **Collection reads:** catalog construction reads the completion manifest,
   indexed range proof, and one collection's evidence in the same repeatable-read
   transaction. Missing expected evidence, a missing range, or a digest mismatch
   refuses. Absence is returned only when the complete range proof certifies it;
   a missing database row alone is never treated as an empty collection.

Private evidence retains source binding, schema completeness, cardinality
sketches, formats and array ancestry through the existing merge implementation.
This changes how schema evidence is stored/read, not the raw JSON or query
semantics. Incomplete field/schema evidence still cannot become complete coverage.

## Automatic operation and bounded retirement

- Small native profiles retain their existing fast path. A large file or a union
  of small cached units exceeding 32 collections switches to paging automatically;
  cached small units can be converted without fetching raw data again.
- Previously refused `profile collection fanout budget` jobs are automatically
  requeued by the native worker. No user rebuild trigger or data rewrite is needed.
- The first high-fan-out file can be probed by the small-profile path and replayed
  once on switching. Completed paged units are reused, not reread for every page.
- Old final evidence and range proofs are removed in batches of at most 64 rows.
  Two indexed run-ID ranges exclude the active run without repeatedly scanning
  its growing pages. Existing repeatable-read readers retain their old view via
  PostgreSQL MVCC. Abandoned evidence is cleaned before new page construction.
- A failed attempt's pages can remain until the next rebuild or job deletion;
  repeated rebuilds retire prior attempts rather than accumulate them indefinitely.

## Safety qualification

`TestComposeProfileCollectionPages` uses 80 collections in one routing slice,
real writes, actual child-process death, and the catalog reader. It checks:

- death inside an uncommitted file rolls back contributions and its EOF marker;
- death after a 32-collection page leaves the slice pending and resumes exactly;
- rotated ownership rejects stale completion;
- removing a collection row or range proof refuses, rather than reporting empty;
- removing a unit contribution prevents successful EOF certification;
- old fan-out refusals retry through ordinary worker polling;
- replacement, deletion and insertion during page construction cannot publish
  mixed generations; obsolete fields disappear and deleted collections are empty;
- merging a collection across files retains new array ancestry, document counts
  and distinct-value estimates;
- catalog publication consumes paged evidence, including a proven-empty collection;
- obsolete page generations and attempt pins are released after rebuilding.

Evidence: [final safety log](../../testdata/measurements/profile-collection-pages-safety-final.log),
[existing native-unit and job regressions](../../testdata/measurements/profile-pages-unit-job-regressions.log).
The latter includes split, compaction, late fields, restart, replacement/delete,
array correctness and automatic-worker recovery. The legacy SQL-cursor job suite's
32-collection report describes that unchanged compatibility path, not the new
native paged path.

The [combined final report](../../testdata/measurements/profile-pages-final-regressions.json)
retains the structured results from all three final log files. Nine Compose test
suites pass: paged safety, profile jobs, native units, conjunction saturation,
catalog construction, catalog search, compared-discovery guards, discovery
pressure, and relational execution. `go test -race ./...` and `go vet ./...` pass
in `tests/fileplane`. No hosted calls were enabled.

In the [final acceptance/regression log](../../testdata/measurements/profile-pages-final-regressions.log),
the unchanged conjunction fixture passes in 71.03 seconds across four populated
rungs and the separate synthetic index ladder. At 1,030 populated collections,
the measured selective lookup takes 3 ms, reads one 2,300-byte schema, and both
scripted raw-record/count answers match their exact oracles. This is a narrow
warm local lookup measurement, not ingestion throughput or an end-to-end LLM SLA.
The original fixture SHA-256 remains
`de4a7fd6a6dcd8feea65bc0c7a368e6291b8d80f4a146b5315b8f67fcc8835a0`.

## Limits and next scale gates

- This removes a **fixed collection fan-out refusal**, not all capacity limits.
  Native profiling still admits at most eight files / 4 MiB per slice and bounds
  each unit's decoded data (16 MiB) and physical rows (65,536). Raw execution still
  admits 16 slices / 32 files / 8 MiB. Larger admitted work needs routing, scheduling
  and execution qualification, not higher memory caps.
- Evidence is bounded per collection (4 MiB), but persisted metadata grows with
  actual collections, fields and contributing files. PostgreSQL write volume,
  WAL, vacuum and retained MVCC snapshots need realistic wide-schema/load testing.
  A 32-collection page is not a 32-byte or universally cheap transaction.
- Retiring an old file unit cascades its contributions, bounded by that admitted
  file's rows, **not** by the 64-row final-page cleanup limit. Large retirement
  transactions and job deletion remain write-latency qualification work.
- One file transaction spans its bounded fetch/decode/write; it does not hold the
  domain publication lock during remote I/O. It can nevertheless hold database
  row/FK locks, so this is not a claim of lock-free ingestion.
- Split membership treats paged child summaries conservatively as unknown and
  retains bounded child targets. It does not infer absence from an empty summary
  array. Rewrite carry-forward reprofiles paged evidence rather than attempting
  an unbounded whole-slice decode. Optimize these only with matching proofs.
- Whole-slice `ReadSliceEvidence` explicitly refuses paged manifests. Internal
  collection-scoped catalog reads support them; public API/native replacement
  integration is still separate work. The SQL-cursor compatibility profiler
  retains its original fan-out limit.
- Next measure increasing populated collections and wide arrays under continuous
  replacement/delete, concurrent discovery/querying, and worker restart. Report
  readiness lag, per-turn bytes/memory, database contention and safe refusal rates.
  Then test reserved natural-language/schema variants on top of that workload;
  scripted exact execution must not be relabeled as live-model accuracy.

## Reproduce locally

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_PROFILE_COLLECTION_PAGES=1 qualification /fileplane.test -test.v \
  -test.run '^TestComposeProfileCollectionPages$' -test.timeout=10m
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_CONJUNCTION=1 -e FILEPLANE_CONJUNCTION_LARGE=1 \
  qualification /fileplane.test -test.v -test.run '^TestComposeConjunctionSaturation$' -test.timeout=15m
```

Use fresh measurement filenames. Retain original failures and unchanged fixtures.
These commands make no hosted model calls.
