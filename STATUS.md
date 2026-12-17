# North-star status

Updated 2026-12-16 Mountain time. This scorecard tracks the product capabilities.
[North star](northstar.md) defines the product;
[ROADMAP](ROADMAP.md#architecture-acceptance-gate--active) owns core acceptance;
[UI_ROADMAP](UI_ROADMAP.md) independently owns frontend work;
[ARCHITECTURE](ARCHITECTURE.md) maps components and data flow.

## Current qualification

**Passed the local sustained growth test.** In the
[December 16 comparison](tests/readcapacity/sustained-growth-2026-12-16/README.md),
every burst finished within 15 seconds and all live questions returned
the correct plan, verified sources and exact result within 20 seconds.
The API received five scheduled writes every 15 seconds during active
cleanup. Each unit also queried a fixed 5,767,168-record fixture. The
mutable HTTP dataset grew 16×. The test used MinIO, Iceberg, DuckDB,
Go publication, Spark preparation and Gemini 2.5 Flash.

| 18 minutes per arm | One unit | Two units | Two units, 16× data |
| --- | ---: | ---: | ---: |
| Initial HTTP records / collections | 345 / 6 | 345 / 6 | 5,520 / 21 |
| Setup seconds | 51.14 | 31.39 | 452.41 |
| Exact scripted responses including trailing work | 16,050/16,050 | 28,223/28,223 | 23,348/23,348 |
| In-window exact answers/s · p95 | 14.86 · 292 ms | 26.13 · 341 ms | 21.61 · 379 ms |
| Selective record p95 | 336 ms | 418 ms | 444 ms |
| Live questions correct / attempts at provider | 5/5 · 6 | 5/5 · 5 | 5/5 · 7 |
| Bursts including prior sums, all originals and close within 15 s | 72/72 | 72/72 | 72/72 |
| Full burst p95 · worst, seconds | 7.48 · 7.87 | 7.87 · 8.72 | 13.72 · 14.81 |
| Confirmed drain after window, seconds | 2.16 | 5.55 | 6.14 |
| Large completions in window | 145 | 222 | 206 |
| Exact large queries within 20 s including trailing work | 146/146 | 224/224 | 208/208 |

Adding a unit delivered **1.76× scripted and 1.53× large throughput**.
Growth retained **82.7%** of scripted throughput. All 1,080 scheduled
writes and 165,531 original JSON comparisons passed. The slowest burst
had 192 ms to spare. The [previous comparison](tests/readcapacity/sustained-growth-2026-12-15/README.md)
missed four deadlines and one live question. Separate [cleanup and
restart evidence](tests/readcapacity/raw-retention-2026-12-15/README.md#scheduled-writes-during-cleanup)
covers physical deletion.

## What of the north star is implemented?

“Implemented” means working code with the linked finite evidence; deployment and
scale qualification are separate from implementation.

| Requirement | State and evidence |
| --- | --- |
| Varied JSON collections, caller IDs, exact raw retrieval, replacement and deletion | **Implemented through 32 MiB per API record.** **Streamed storage passes at 1 GiB** with an Iceberg revision, commit replay and exact pinned reads through replacement and deletion. The streamed HTTP path still needs durable receipts, reclamation and query routing. [Preparation evidence](tests/lakecontract/streamed-record-preparation-2026-11-18.json), [Lifecycle and inline regression evidence](tests/lakecontract/streamed-record-lifecycle-2026-11-18.json). |
| Automatic deep schema | **Implemented.** Nested paths, arrays, mixed types, formats, examples, cardinality and explicit completeness. Bounded field/population pages replace whole-collection field/record ceilings. Native inference covers 5,977 units / 6,001 records; wide lifecycle checks cover 512/2,304 fields. Sustained volume readiness belongs to the active gate. |
| Weighted automatic relationships | **Implemented within supported operators.** Partial overlap, differently named and non-ID fields, arrays, nullable/tiny domains and compound/source-scoped keys. FV4 authorizes 96/96 useful and 0/112 labeled unrelated pairs; indistinguishable copied namespaces remain hypotheses. Three older unchanged hosted runs return/replay 21/21 exact answers. Broad live-estate calibration remains open. [FV4 local](tests/lakecontract/relationship-fv4-local-2026-10-25.json), [hosted/default rollout](tests/lakecontract/relationship-fv4-hosted-2026-10-25.json). |
| Expert descriptions and explicit complex relationships | **Implemented for typed operators.** Tenant/subset/collection/field meaning, tags, compound mappings and registered segment/prefix constructions. Arbitrary prose/CPE instructions do not automatically become executable code. [Scoped meaning and tags](tests/lakecontract/collection_tags_test.go). |
| Provider-neutral LLM planning over bounded metadata | **Implemented and tested on finite held-out catalogs.** No corpus embeddings. Existing hosted evidence includes 66/66 supported questions across three 1,000-collection catalogs and 24/24 final held-out plans/answers/replays. The new combined run returned 15/15 correct plans and exact live answers with the test-only Gemini JSON transport. [Large-catalog hosted](tests/lakecontract/questions-release-growth-adversarial-live-2026-10-22.json), [frozen semantic holdout](tests/lakecontract/semantic-relationship-heldout-v1.json). |
| Complex queries returning usable data | **Implemented bounded query language.** Typed filters, OR branches, null/missing semantics, same-element predicates and positive exact match counts on one output array, multihop/compound joins, sums/groups and exact parent JSON. Responses include inspectable logical queries. Raw records support signed snapshot pagination; grouped pagination/export remains open. |
| Follow-ups preserving an earlier selection | **Implemented bounded subset.** Filters, mappings, receipts, historical/current contrasts and explicit group-key drill-down survive. Unpinned scope expansion and ranked/HAVING antecedents remain open. |
| Autonomous discovery and enrichment | **Partial.** Durable publication triggers, weighted direct/compound discovery, generated descriptions and validated registered-transform exploration exist. Roaming discovery of unregistered meanings, navigation-miss triggers and workload-driven physical optimization remain open. [Unfamiliar semantic gate](tests/lakecontract/semantic-relationship-unfamiliar-2026-10-26.json). |
| Concurrent writes and accurate queries | **Passed one large collection under four bursts.** Writes became visible in 2.66–7.13 s. Current aggregate and raw checks finished in 5.26–13.83 s. Counts and membership caught up within the deadline. [Exact answers](tests/readcapacity/digest-ranges-2026-12-12/trial/summary.txt). |
| Efficient growth beyond RAM and added capacity | **Local throughput and growth targets passed.** The large readers spilled to disk and peaked below 436 MiB against 512 MiB each. The sustained comparison passed at the measured local load. |
| Portable bucket-backed deployment | **Local implemented.** Common Iceberg/Parquet semantics, DuckDB default, optional Trino. Aurora remains an unimplemented optional adapter; Doris remains retired. Current qualification is local Compose. |
| Browser UI | **U0–U15 implemented and qualified.** Chat now inspects, acts and continues within a bounded turn, with query/catalog/draft workers, visible progress, saved partial results and independent draft reviews. Provider-reported parent and planner usage rolls up together. Host/API race, PostgreSQL, desktop/mobile and configured-model checks on verified synthetic data pass. [U15 agent evidence](tests/lakecontract/ui-u15-agents-2026-11-18.json), [query-worker evidence](tests/lakecontract/ui-u15-chat-workers-2026-11-18.json). [UI_ROADMAP](UI_ROADMAP.md) keeps U16 upload completion next; the core queue remains separate. |

## Limits a caller will encounter today

Metadata pages, query work budgets and signed cursor lifetimes are finite; they
are not collection field-count or dataset-size ceilings. Grouped pagination,
unregistered executable transformations, broader follow-up scope expansion and
the optional Aurora adapter remain incomplete. Actual answers use protected cuts,
explicit completeness and strict source/relationship compatibility checks.

## Remaining path

1. **Extend the measured envelope.** The simultaneous live questions
   cover five prompts on up to 21 collections. Qualify growth of the
   mutable joined data beyond reader memory, including unrelated rows
   and new catalog distractors, under the same correctness rules.

2. Continue the roadmap's remaining understanding/product capabilities, including
   unregistered semantic discovery and workload-driven optimization. Do not replace
   these gates with component benchmarks or a percentage-complete estimate.

The full former status narrative is retained in the
[historical status](docs/archive/status-before-concurrent-growth-2026-11-18.md).
Detailed run histories belong beside their tests; this file stays a short scorecard.
