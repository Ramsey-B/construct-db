> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Columnar type evidence: measured tradeoff

2026-09-25 local qualification, under [architecture go/no-go](ARCHITECTURE_GO_NO_GO.md).
This improves the candidate's query path; it is **not production, scale, or LLM
accuracy qualification**. No new service or database product.

Subsequent update: the user approved the expanded hosted transfer/call scope;
the [first v2 hosted evaluation](NATIVE_MAINTAINED_LIVE_EVAL.md) ran once and passed
7/10 strict cases. This supersedes the approval-pending status recorded below,
not the storage/scale limitations or historical observations.

## Implemented change

Private per-record `schema_tags` now use native VARIANT integer subcolumns instead
of a JSON-encoded STRING. The compiler reads only the version and type masks for
consulted fields and their ancestors. Raw JSON, projection and tags still publish
atomically in the same record. The compatibility guard still runs in the answer
statement across the full live query scope, including nonmatching records.

The wire representation is an object, not a quoted JSON string. Visibility checks
compare bounded integer maps because native objects can reorder keys; original
raw bytes still compare exactly. Duplicate keys, null/fractional/string masks,
missing/extra evidence and source-mismatched tags are rejected. Unsupported raw
documents retain null tags and cannot silently acquire typed-query coverage.

All fresh qualification fixtures use `schema_tags VARIANT`. Old databases and
persisted STRING-tag intents are deliberately not migrated. Do not point the new
worker at an old fixture or mix old/new writers. Public APIs are unchanged.

Implementation: compiler guard (retired source),
record encoding (retired source),
authority verification (retired source),
cost experiment (retired source).

## Experiment and results

Same synthetic JSON in three isolated tables: no-tag unsafe measurement control,
previous text tags, and columnar tags. Each table has 8,192 records, 8,702,279 raw
bytes, ZSTD compression, eight buckets and one replica. Records have 24 additional
scalar fields, nested objects/arrays and four optional shapes. The tag map totals
20,742,144 uncompressed bytes before storage encoding/compression. This is a modest
fixture, not representative proof for arbitrary schema diversity.

Two checkpoints (2,048 / 8,192 rows), five interleaved scalar-count repetitions per
layout, query caches disabled, last repetition profiled. Each run returned all
30 expected counts. The no-tag control is **not a safe implementation option**.
Direct 256-record loads characterize layout, not authority throughput.

Repeat run at 8,192 rows; scanner CPU sums two scanner instances. Uncompressed
read units below are the engine's displayed units, not measured physical I/O.

| Layout | Scanner CPU | Uncompressed bytes read | Median query time | Later compacted table bytes |
| --- | ---: | ---: | ---: | ---: |
| No-tag control | 13.717 ms | 182.20 KB | 21.133 ms | 6,010,434 |
| Text tags | 39.004 ms | 2.38 MB | 32.979 ms | 6,043,072 |
| Columnar tags | 20.259 ms | 398.94 KB | 28.301 ms | 6,195,637 |

The repeat's profiled columnar scan used about **48% less scanner CPU** than text
tags. The first run also favored columnar tags: 19.354 vs 33.682 ms, about 43% less.
Only the last query per layout/checkpoint was profiled; these are not confidence
intervals or a general latency guarantee. All profiled pages were cached and
compressed bytes read were zero. No cold-storage I/O savings were measured.

EXPLAIN identifies the value subcolumn and three required tag subcolumns for this
query, with no raw scan slot. The maintained regression now explicitly asserts
these tag access paths. All 8,192 rows were still read: **column pruning is not
row elimination**. This optimization alone does not make broad exact queries cheap
at 50 TB, and array/join execution still uses the raw-JSON baseline.

### Storage is lifecycle-dependent

The first experiment failed its 30-second storage-statistics wait, despite all
query checks passing. Preserve that failure. A repeat with a 120-second polling
budget passed in 70.77 seconds. Its first nonzero asynchronous observations were
8,669,845 / 14,339,190 / 20,880,521 bytes for no tags / text / columnar respectively.
Those are neither settled sizes nor measured peak disk usage.

Later both fixtures reported the identical compacted sizes in the table above.
Variant tablet inspection showed all 8,192 rows across eight tablets, version 33,
two visible versions per tablet. A sampled tablet reported successful cumulative
compaction into a `[2-33]` data rowset, while retaining stale-rowset entries.
This supports compaction/reporting lifecycle as the explanation for changing size
observations; it does not measure compaction CPU, total stale-file space or write
amplification. No compaction was manually triggered.

The observed compacted overhead is 0.54% for text tags and 3.08% for columnar tags
relative to the control; columnar adds 152,565 bytes over text. Do not extrapolate
these ratios to 50 TB. In-flight data, many small rowsets, stale-file retention,
replication and sustained ingest may materially change the economics.

Measurement interfaces: [Doris table-data API](https://doris.apache.org/docs/4.x/admin-manual/open-api/fe-http/show-table-data-action/)
and [query profile API](https://doris.apache.org/docs/dev/admin-manual/open-api/fe-http/profile-action/).
Table-accounted bytes are not total VM filesystem usage.

## Correctness and evaluation status

- Full native opt-in regressions under `-race`: pass, 25.120 seconds, including
  authority crash/retry recovery, exact raw output, arrays, compound joins and
  concurrent mutations. The saved output is explicitly a truncated excerpt.
- Final targeted race run: pass, 4.859 seconds; checks physical tag access paths,
  schema-drift refusals and all ten frozen scripted questions.
- Final Compose maintained run: 12 exact concurrent answers / seven value writes,
  zero raw profiling bytes. Ten frozen scripted questions pass with 16 simulated
  provider calls. This is not a hosted accuracy score.
- Unit race tests and `go vet ./...` pass. Qualification and authority images build.
- Hosted v2 evaluation was blocked by the approval reviewer before any calls:
  sending synthetic candidate plans and allowing up to 20 calls extends the prior
  ten-question approval. Explicit approval was requested; none received this turn.
  No provider request was retried, and no credentials or real records were sent.
  The previous hosted result remains **6/10**.

Evidence: [initial failed run](../../testdata/measurements/native-tag-cost-v1-initial.json),
[initial storage follow-up](../../testdata/measurements/native-tag-cost-v1-storage-followup.json),
[verified repeat](../../testdata/measurements/native-tag-cost-v1-verified.json),
[repeat log](../../testdata/measurements/native-tag-cost-v1-verified.log),
[later storage](../../testdata/measurements/native-tag-cost-v1-post-compaction.json),
[tablet inspection](../../testdata/measurements/native-tag-cost-v1-tablets.tsv),
[sampled compaction state](../../testdata/measurements/native-tag-cost-v1-compaction.json),
[race excerpt](../../testdata/measurements/native-columnar-tags-regressions-excerpt.log),
[targeted race log](../../testdata/measurements/native-columnar-tags-maintained.log),
[Compose log](../../testdata/measurements/native-columnar-tags-compose.log).

## Next gates, tied to the product goal

1. Once approved, run the frozen hosted v2 evaluation once; retain wrong accepted
   answers, over-refusals, failures and cost. Then add independent held-out cases.
2. Measure varied-schema growth, sustained authority ingest/query and compaction
   together. Current table-wide VARIANT subcolumn limits and sparse fallback need
   characterization across collections; do not assume every path stays columnar.
3. Qualify native array/compound-join access paths and safe row elimination against
   the exact oracle. Reducing scalar guard CPU is not a substitute for this work.
4. Complete current-statistics/catalog lifecycle and bounded discovery, then the
   existing 1/2/4 independent-worker growth gate. No production migration before
   these accuracy, availability and scaling gates.

## Reproduce the local cost test

With the isolated native engine running and the current qualification image built:

```sh
OPENAI_API_KEY= PLANNER_API_KEY= PLANNER_PROVIDER=disabled \
DORIS_PIPELINE_MODEL=0 DORIS_MAINTAINED_MODEL=0 \
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/nativejson/compose.yaml -f tests/nativejson/compose.memory.yaml \
  -f tests/nativejson/compose.pipeline.yaml --profile pipeline \
  run --rm --no-deps -T -e DORIS_TAG_COST=1 \
  -e DORIS_FE_URL=http://doris:8030 qualification \
  -test.v -test.run '^TestNativeTagCost$' -test.timeout=7m
```

Creates three fresh isolated tables, retains them for inspection, makes no model
calls and does not wipe existing data. The harness reports the first nonzero FE
size; later compacted measurements must be recorded separately, not substituted.
