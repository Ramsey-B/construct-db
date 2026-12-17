> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Indexed coverage: avoid decoding every record's proof

2026-09-27. Implemented and exercised in the native qualification adapter. This
is an **opt-in physical layout**, not a public API cutover, a namespace migration,
or a production-capacity decision. No new service or hosted-model call.
See [current memory/compaction status](NATIVE_MEMORY_STABILITY.md) for subsequent
warm mixed-load failures and fixes; query-cost passes alone do not qualify capacity.

## Implementation and correctness contract

The old guard decodes the original-type tags of every live record in each selected
collection. The new guard looks for incompatible records through a native inverted
index on a nullable `coverage ARRAY<STRING>` column. These markers are derived from
the same bounded original-value type evidence as the old guard, including every
consulted structural ancestor, array element and leaf.

For each observed path, the original v1 encoding records incompatibility with each of
the five supported expectations: string, boolean, integer, object and array.
Original null/absence remains permitted; a scalar replacing an object/array does
not become absence. Mixed integer/decimal paths remain incompatible with integer
queries. The protocol marker is `coverage_v1`; unavailable/unsupported proof adds
`unqualified`. An absent column value or missing protocol marker fails closed.
Unusual combined-type requirements retain the old row guard rather than weakening it.

New opted-in admissions now use `coverage_v2`: one token per **observed non-null
type bit**, rather than one per incompatible expectation. The path hash is encoded
as URL-safe base64 with **all 256 bits retained**, not truncated. Ordinary single-type
fields emit one token instead of four; mixed types emit all observed bits. A query
looks for any bit other than its expected type. Null/absence is still allowed.
The predicate supports both protocols in the same table, rejects missing/unknown
or simultaneously present protocol markers, and keeps the existing union-mask
fallback. Frozen v1 encoding remains available for pending-intent verification;
old bytes are never silently reinterpreted as v2. No new default for existing layouts.

Markers, raw JSON, typed values, tags and the revision are published **together in
the same native record**. There is no separately updated PostgreSQL coverage total
and no asynchronously refreshed summary whose freshness the answer must assume.
The index applies the engine's current-row visibility to those same records.

The compiler keeps coverage and answer computation in one SQL statement. Critically,
the coverage branch references native storage directly, not a shared materialized
scope subquery. A shared scope caused the engine to decode all markers before it
filtered them, defeating the index. Separate physical scans within the same statement
preserve the existing snapshot contract while exposing the index predicate.

The underlying mechanism is native [array-membership index filtering](https://doris.apache.org/docs/4.x/sql-manual/sql-functions/scalar-functions/array-functions/array-contains/).
The pinned Doris **4.1.3** execution counters and exactness tests—not documentation
alone—are the basis for this qualification.

Code: markers and guard (retired source),
aggregate compiler (retired source),
authority publication/recovery (retired source),
cost and mutation qualification (retired source).

## Measured evidence

Latest compact-proof evidence is in
[v6 local/race](../../tests/nativejson/testdata/measurements/native-coverage-index-v6-compact.json).
It passes all 42 query/cost executions and the existing mutation/array/join controls,
plus three exact mixed-version answers and two mixed-version refusals, including
v1 pending-intent recovery and actual v1-to-v2 replacement. At 16,384 rows the
coverage branch still reports zero column bytes with the index, versus about
0.896 MB with the index disabled. The complete nonempty query reads 0.359 MB versus
0.982 MB with the row guard, but median latency is **46.16 vs 37.23 ms** (slower).
The empty-result query reads about 2.1 KB versus 0.982 MB. Compact writes do not
eliminate index-probe and planning overhead; this is not a latency improvement claim.

The [post-restart Compose repeat](../../tests/nativejson/testdata/measurements/native-coverage-index-v6-compose-restart.json)
also passes all 42 executions and controls. At 16,384 rows its complete nonempty
query reads 0.326 MB versus 0.918 MB, with median 38.85 vs 29.96 ms (again slower).
Its concurrent type-change test returns 34 exact answers and 26 refusals; the first
v6 run records 31/29. The first Compose attempt failed at the BE memory limit;
[failure evidence and limitations](NATIVE_COVERAGE_STORAGE.md) remain visible.

See [write/storage measurements and limits](NATIVE_COVERAGE_STORAGE.md) for the
matched no-proof/v1/v2 ingestion and compaction experiment. The earlier v5 evidence
below remains intact and is not relabeled as compact-proof evidence.

The [final Compose report](../../tests/nativejson/testdata/measurements/native-coverage-index-v5-compose.json)
passes 42 measured executions: seven query/control shapes, two populations and
three repetitions. Populations are 2,048 and 16,384 records, with fractional fields,
nulls, arrays and 1 KiB unrelated payloads. Both empty-result and nonempty integer
aggregate answers are checked against fixed arithmetic oracles. SQL, query-result
**and condition/predicate caches are disabled** for physical measurements. Index
and data-page caches remain warm/unspecified; this is not a cold-storage benchmark.

At 16,384 records in the Compose run:

| Shape | Old guard column reads | Indexed column reads | Median elapsed, old / new |
| --- | ---: | ---: | ---: |
| Coverage branch alone | 1.30 MB | 0 reported | 52.40 / 29.40 ms |
| Complete empty-result sum query | 1.28 MB | 0.012 MB | 49.69 / 41.40 ms |
| Complete nonempty sum query | 1.28 MB | 0.513 MB | 45.41 / 44.96 ms |

Reads are approximate sums of reported uncompressed scanner bytes, not total
storage/network/index I/O. Zero column reads still entails index probes, metadata,
bitmap operations and scheduling. Disabling the inverted index makes the same
marker guard read about **5.14 MB**; the performance gate requires this negative
control to exercise row decoding. The complete-query gate also requires fewer
column bytes than the original row guard. At 2,048 rows some indexed complete
queries are slower despite fewer bytes. **Do not claim a general latency speedup.**

An independent [race-enabled final repeat](../../tests/nativejson/testdata/measurements/native-coverage-index-v5-race-repeat.json)
passes all seven shapes and controls too. At 16,384 rows the complete nonempty query
reads about 0.365 MB versus 0.993 MB (63% less), but its median latency is **26.59 ms
versus 20.55 ms**, i.e. slower in this small run. Its empty-result query reads about
2.5 KB versus 0.993 MB. Do not select only the run with favorable latency. Differences
in segment/compaction state and warm local caches are not controlled away here.

Additional final Compose controls:

- 22 exact array/scalar/compound-join control executions, eight coverage refusals,
  and 30 consistent reads during 20 same-record array/scalar replacements.
- Ten refusals for incompatible nonmatching records and ten exact recoveries
  after deleting them, compared against the old guard.
- 60 reads during 20 type-and-predicate-changing replacements: 32 exact answers,
  28 explicit coverage refusals, zero wrong accepted observed. The bad revision
  intentionally does not match the filter, so it cannot safely become an empty answer.
- Old and new pending intents recover through a separate worker instance. Two
  queries against legacy rows without indexed proofs refuse, including after an
  unchanged-raw no-op replacement; an actual compatible replacement then answers.
- Unit tests exhaust all 128 possible original type masks against all five
  expectations and reject forged marker arrays during persisted-intent decoding.

The existing race-enabled authority, raw query, field-local numeric, maintained
pipeline and paged scripted-planner regressions also pass. These are database and
scripted-provider checks, **not new hosted-model semantic-accuracy scores**.
The final independent type-change repeat records 30 exact answers and 30 coverage
refusals; the Compose split above is 32/28. Neither run observed a wrong accepted answer.

## Failed approaches and measurement corrections retained

The first experiments indexed generic VARIANT tags and removed COALESCE from
predicates. Pinning the private tags to an integer schema template also did not
remove the row-proportional read work. Their reports remain as v1/v2 evidence.

The initial token-index report showed zero reads but did not disable Doris's
separate condition cache. The index-off check caught that confound. v3 results
are not credited as clean index-effect measurements. v4 disables that cache and
proves the isolated index benefit, but its full compiled query still materializes
the shared scope and reads more data. v5 fixes that physical plan and adds the
complete-query read gate. Those earlier results have not been overwritten:

- [Generic tags](../../tests/nativejson/testdata/measurements/native-coverage-index-v1-initial.json)
  and [typed tags](../../tests/nativejson/testdata/measurements/native-coverage-index-v2-template.json).
- [Confounded token run](../../tests/nativejson/testdata/measurements/native-coverage-index-v3-tokens.json)
  and [failed index-off control](../../tests/nativejson/testdata/measurements/native-coverage-index-v3-controls.json).
- [Cache-controlled shared-scope result](../../tests/nativejson/testdata/measurements/native-coverage-index-v4-cache-controlled.json).
- [Independent-scan race run](../../tests/nativejson/testdata/measurements/native-coverage-index-v5-independent-scan.json).

## Compatibility and reproduction

`NewCoverageRecord` opts direct fixture loads into the new representation. An
explicitly provisioned qualification authority uses `coverageIndex` to derive
markers at admission and advertise the physical strategy in its paged catalog.
Existing `NewRecord` callers and unconfigured authorities keep their previous wire
format and row guard. Persisted intents with markers are regenerated and checked
against source data, then replayed using the **original wire bytes**. Visibility
acknowledgment also checks the marker array. Old intents without markers remain
replayable, but their rows cannot pass the indexed guard until explicitly migrated.
The raw-identity no-op rule is unchanged; it is not an implicit backfill mechanism.

With the native engine and control PostgreSQL running:

```sh
cd tests/nativejson
go test -race ./... -count=1
go vet ./...
DORIS_COVERAGE_INDEX=1 NATIVE_COVERAGE_REPORT=/tmp/coverage-fresh.json \
  go test -race . -run '^TestNativeCoverageIndex$' -count=1 -v
```

Compose exposes `DORIS_COVERAGE_INDEX` on the existing `qualification` service;
run it with `-test.run '^TestNativeCoverageIndex$' -test.v`. No model credentials
are needed. Final qualification image manifest:
`sha256:60e3149aa41d407d092e47618b48228bbff916879027fec4f52d2737dfa47ae9`.
When Docker uses a VM without shared host paths, retrieve mounted report files
explicitly; successful container execution does not imply the file exists on the host.

## Remaining scale gates and next work

This removes full **proof-column decoding** for the qualified healthy-scope checks.
It does not make arbitrary aggregation constant-time or prove unbounded scale.
Index dictionaries/bitmaps and segment fan-out still cost work; an unselective answer
still processes matching data. Unindexed layouts, unsupported query shapes and
raw-output/null/missing fallbacks retain their existing scans. Multi-tenant skew,
long-tail schema diversity, many bad records and multi-worker mixed load remain open.

The first encoding intentionally prioritizes a checkable proof, not storage economy:
the 16,384-live-row fixture has **18,715,800 raw JSON bytes** and **41,970,156 bytes of
rendered marker JSON** before compression. That is logical representation size, not
settled compressed storage or index size. It must not be extrapolated to 50 TB.
Additional parsing, wire/outbox bytes, index building and compaction are real write costs.

The compact representation and initial matched-layout compaction measurements are
now implemented; [results and remaining gates](NATIVE_COVERAGE_STORAGE.md). Next:
qualify sustained automatic-compaction headroom, batch sizing, schema breadth and
mixed-load behavior before enabling the layout by default. Preserve the old row
guard as an oracle and fail closed for missing proof. Then run horizontal
worker/capacity gates. The production/migration verdict remains
**not qualified**; this is a demonstrated removal of one query-cost bottleneck.
