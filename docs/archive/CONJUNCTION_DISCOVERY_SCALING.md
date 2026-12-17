> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Exact field combinations beyond the rare-term limit

2026-09-25. Isolated `tests/fileplane` implementation; no public API or model
prompt changes, and no new service/dependency. This extends the
[compared-fields repair](DISCOVERY_PRESSURE_EVALUATION.md#compared-fields-and-output-intent-repair).

Follow-up: [paged collection profiling](PAGED_COLLECTION_PROFILING.md) now passes
the unchanged 1,030-populated-collection rung. Historical failures below remain
unchanged; the repair uses bounded evidence pages rather than increasing caps.

## Change and safety contract

The previous search needed one complete lexical posting list with at most 64
collections. If every individual term was common, it refused before checking a
potentially selective combination. Raising that cap or intersecting truncated
prefixes would not solve the underlying issue safely.

The original bounded B-tree path remains the first choice. When all anchors
overflow **and the request specifies exact required leaf names**, published
discovery falls back to PostgreSQL's native array-containment GIN index:

- Each last-good schema card stores deduplicated scoped keys for structural terms
  and actual field leaf names. Namespace, tenant, and term-versus-leaf domains are
  part of the key. No raw values, record embeddings, or precomputed field pairs.
  Storage is linear in the existing maximum 256 terms plus 64 fields per card.
- The database evaluates the full term-and-leaf conjunction, returning up to 17
  keys. Seventeen means overflow and refusal; zero through sixteen must be a
  complete result. There is no ranking or arbitrary accepted prefix. Full schemas
  are still checked before cards reach the comparison planner.
- Query execution keeps the existing repeatable-read view, tenant scope,
  publication-version check, five-second context deadline and two-second statement
  timeout. The fallback explicitly disables approximate `gin_fuzzy_search_limit`
  and sets a transaction-local 4-MiB `work_mem`. Bitmap rechecks remain exact.
  It also uses a transaction-local `enable_seqscan=off` preference and a scope
  expression that does not offer a namespace-ordered B-tree scan. This is narrowly
  applied to the saturated fallback, not global PostgreSQL tuning. It discourages
  undesirable plans rather than constituting a hard ban; see PostgreSQL's
  [planner configuration caveats](https://www.postgresql.org/docs/17/runtime-config-query.html).
- The index is updated atomically with schema publication. Value-only observations
  do not rewrite it. Missing index keys are `NULL`, not an empty set: discovery
  refuses incomplete coverage. The existing automatic worker backfills one card
  at a time, alongside normal pending profiling, using a row lock and `SKIP LOCKED`.
  Backfill of unchanged derived metadata does not change the published schema view.
- One GIN index plus a partial pending-backfill B-tree index are added to the
  existing metadata table. `fastupdate=off` avoids a pending-list scan on reads,
  at the cost of doing index maintenance during schema publication. Production
  online/concurrent index rollout and write-throughput qualification remain open;
  this local bootstrap is not a zero-downtime migration procedure.

PostgreSQL documents native array containment and the tradeoffs of GIN pending
lists and approximate search limits in its [GIN documentation](https://www.postgresql.org/docs/17/gin.html).
The implementation uses exact matching, not the optional approximate limit.

## What the measurements must distinguish

`intersection_rows` is the number of keys returned to Go, **not** the number of
index entries examined. GIN can perform substantial internal work even for one
result. This patch removes a fixed recall cutoff, not the computational cost of
arbitrary set intersection. Database timeouts bound admission; they do not promise
constant work, latency, or successful answers at unlimited scale.

The local qualification has two separate parts:

1. Real JSON writes and automatic profiling at 134, 198 and 390 populated
   collections. It checks that all three lexical term probes overflow at 198/390,
   retrieves the intended lending schema, and executes two unchanged
   scripted plans against exact count/raw-record oracles. This is retrieval and
   executor evidence, **not new live LLM accuracy evidence**.
2. A synthetic metadata-only ladder at 1,000, 10,000 and 100,000 cards. Both exact
   fields are individually common, but only a small intersection matches. The
   test records `EXPLAIN (ANALYZE, BUFFERS)`, asserts use of the native GIN index,
   and records shared index size. Its fabricated metadata is not credited as raw
   ingestion, actual schema inference, or a populated 100,000-collection test.
   These narrow synthetic cards have four or five scoped index keys, not the
   maximum-width 320-key shape; the footprint does not predict wide-schema costs.

The first run is retained in
[conjunction-saturation-v1-initial.log](../../testdata/measurements/conjunction-saturation-v1-initial.log).
It passed both exact-result checks at 198 collections, then failed because the
test loader attempted a registration request over the existing 256-collection
batch limit. The loader now uses multiple legal registration batches; no runtime
budget or frozen accuracy expectation changed.

The [first retrieval-only attempt](../../testdata/measurements/conjunction-saturation-v1-retrieval.log)
also remains a failure: at 10,000 synthetic cards, a LIMIT-driven estimate chose
a sequential scan, filtering 12,857 rows despite returning only two matches.
This motivated the fallback-local planning correction above; the index-use
assertion was not weakened to accept that scan.

The [batched larger run](../../testdata/measurements/conjunction-saturation-v1-batched.json)
([log](../../testdata/measurements/conjunction-saturation-v1-batched.log)) passes all six
exact scripted executions through 390 populated collections but **fails** at
1,030. This is not a successful large-catalog end-to-end qualification.
[Database diagnostics](../../testdata/measurements/conjunction-large-profile-diagnostic.json)
show all 16 profile jobs refused with `profile collection fanout budget`, leaving
all 1,030 catalog roots refused and zero published. The profiler at that point admitted
at most 32 collections per routing slice; the depth-one fixture has 16 slices.
Thus the 1,030-collection run never reaches discovery. The metadata-only test
cannot substitute for that missing end-to-end result.

The failed artifact is not relabeled as a pass. A separate
[paged-profiler rerun](../../testdata/measurements/profile-fanout-paged-initial.json)
now passes the unchanged larger rung with `FILEPLANE_CONJUNCTION_LARGE=1`.
The default retrieval-only run still stops at 390 populated
collections so it can independently measure the native index at 100,000 synthetic
cards. Raw-query and profiling budgets have not been increased.

## Indexed retrieval result

The [corrected indexed run](../../testdata/measurements/conjunction-saturation-v1-indexed.json)
([log](../../testdata/measurements/conjunction-saturation-v1-indexed.log)) passes in
38.86 seconds. All six scripted count/related-raw-record checks pass at
134/198/390 populated collections. At 198 and 390, all three lexical probes return
65 rows (overflow); native intersection returns one complete candidate and reads
one 2,300-byte schema instead of refusing. No raw values reach a model; there are
zero model calls in this test.

| Synthetic metadata cards | Exact matches | Native SQL execution (EXPLAIN, ms) | Shared buffer hits / reads |
| --- | --- | --- | --- |
| 1,000 | 1 | 0.068 | 12 / 0 |
| 10,000 | 2 | 0.449 | 24 / 0 |
| 100,000 | 3 | 3.957 | 105 / 0 |

Every plan uses the GIN bitmap index, without lossy heap pages in this run.
Matches increase because each rung retains the previous target and adds one more.
The full measurement loops (lookup, EXPLAIN, and index-size query) took 52/2/11 ms;
the SQL timings above are not end-to-end API latency. All recorded reads hit shared
buffers: no cold-cache or concurrency claim. The shared GIN index was 1,024,000
bytes at the last rung, including other namespaces; this is not total metadata
storage or a production footprint estimate. Index work grows, despite a tiny
response; the result is not constant-time search.

The run also verifies incomplete-index refusal and automatic backfill without a
schema-view change, exactness despite a fuzzy session default, empty/broad result
distinction, stale-view rejection, value-only no-op publication, rollback, and
removal of stale leaf keys after a committed schema change.

Final verification after the worker idle-work optimization:
[combined report](../../testdata/measurements/conjunction-final-regressions.json)
([log](../../testdata/measurements/conjunction-final-regressions.log)) passes the
conjunction ladder, existing 100,000-entry catalog search, compared-discovery
guards, all 24 frozen scripted pressure checks, and existing relational tests.
Nested-module `go test -mod=readonly -race ./...` and `go vet -mod=readonly ./...`
also pass. No hosted model calls were made. This final retrieval-only regression
does not include or supersede the retained failed 1,030-populated-collection rung.

## Reproduction

```sh
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml build qualification
docker --context colima-json-qualification compose -f tests/fileplane/compose.yaml run --rm --no-deps -T \
  -e FILEPLANE_CONJUNCTION=1 qualification /fileplane.test -test.v \
  -test.run '^TestComposeConjunctionSaturation$' -test.timeout=15m
```

No hosted model calls are made. Preserve fresh logs instead of replacing prior
results. Existing 16-slice/32-file/8-MiB raw execution caps remain unchanged.

## Remaining gates

- **Profile fan-out repair implemented:** [bounded collection pages](PAGED_COLLECTION_PROFILING.md)
  pass the retained 1,030-collection acceptance target and crash/mutation safety
  tests. Next qualify wide evidence, sustained changes and metadata retirement
  cost. Increasing routing depth still needs query admission qualification,
  since raw execution retains its 16-slice limit.
- Broader live-model questions without literal field names and independent domains.
- Dense intersections, large tenants, shared-database interference, concurrent
  readers/writers and index rebuild/backfill throughput; include timeout/refusal
  rates and publication cost, not just successful selective-read latency.
- Validate PostgreSQL plan stability and cold-cache behavior at larger metadata
  sizes. Exactness does not depend on index choice, but performance does.
- Broader raw-data execution capacity and general join/aggregate support are
  separate work; this is not a claim of 50-TB or production readiness.
