> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Query accuracy and mixed-load qualification

Date: 2026-09-09

Decision: continue qualifying the independent PostgreSQL/DuckLake/Go-worker
architecture. It removes the old application's shared scan/write/maintenance
gate. It is a better scaling foundation, not an approved 50-TB deployment.

Follow-up: the [sustained guarded workload](SUSTAINED_LOAD.md) removes the closed-loop
write limitation for a new small fixture, uses dedicated admitted reader processes,
and records time-series backlog/resource/storage evidence. The original measurements
below retain their original scope and are not relabeled as sustained results.

## Does the LLM design still work?

The subsequent [integration cross-reference pack](INTEGRATION_CROSS_REFERENCE_TESTS.md)
adds raw provider-shaped data, cross-source software questions, provenance, and
identity/coverage traps. It supplements the generic workload below, not its scale
or future model-evaluation requirements.

The [evidence-aware query session](SMART_METADATA_AND_PROJECTIONS.md) now adds a
bounded reader-side implementation: automatic sample field cards, non-executable
relationship assessments, temporary typed projections and shared query budgets.
This does not port the persistent catalog or qualify wide-query physical I/O.

The [durable learner](DURABLE_PROJECTION_LEARNING.md) extends this with bounded
record-set/path promotion, revision-checked reuse and automatic idle retirement.
The measured reduction is admitted numeric parsing work, not yet physical reads,
latency or persistent catalog/planner coverage.

Yes, the intended navigation layer is independent of the mutable storage engine.
The LLM should retrieve a small, relevant catalog, propose a constrained plan,
and receive deterministic execution results with provenance. It should not read
terabytes of documents, guess joins from arbitrary shared values, or treat sampled
profiles as exhaustive evidence. The backend change does not require a vector
database, graph database, or embedding every record.

| Required property | How it is preserved / qualification still needed |
| --- | --- |
| Discover wildly varying JSON | Incrementally inferred paths, types, coverage, and collection/cohort scopes; preserve raw JSON. The new backend's inferred catalog is not ported yet. |
| Understand domain meaning | Scoped user descriptions and relationship evidence remain catalog inputs, not vendor-specific ingestion requirements. Descriptions cannot override authorization or execution safety. |
| Filter arrays correctly | Same-element correlation, duplicates, empty arrays, and missing/null distinctions require exact execution semantics. Nested-array/ancestry variants remain a separate gate. |
| Join records correctly | Explicit tenant/collection scope and all required compound-key fields. A repeated value alone is a candidate relationship, not permission to join. |
| Answer follow-ups consistently | Data, relationship evidence, and catalog versions bind to a compatible retained snapshot. Snapshot protection across GC is not implemented yet. |
| Learn useful structure | Workload-driven projections/indexes are optional accelerators with coverage/version metadata; an optimization must not change answers. |
| Avoid confidently wrong answers | Independently checked query plans and golden answers; ambiguous relationships, unsupported semantics, stale evidence, or exhausted budgets must clarify/fail explicitly. |

Storage correctness does not establish natural-language reasoning accuracy. These
tests deliberately exclude model calls: first qualify the deterministic substrate,
then port the catalog/planner and run the existing model evaluation suite against
it. A future model upgrade is not a substitute for exact query semantics.

## New executable qualification

[mixed_test.go](../../tests/architecture/mixed_test.go) adds an opt-in mixed-workload
harness to the existing isolated Compose test image. No service or dependency was
added. The running `/v1` API and model integration remain unchanged.

The test uses generic assets, component arrays, and principals; these are fixtures,
not production schemas. It creates two tenants with colliding record/source IDs,
and principals sharing an ID across two accounts. The query is equivalent to:

> Which assets contain component `editor` at version `8`, and which principals
> own those assets, using both account and source ID?

Every successful query checks the complete sorted record-ID and relationship
sets, plus missing versus explicit-null counts, against an independent Go oracle.
It does not merely check an approximate aggregate or that SQL returned successfully.
The fixture includes duplicate matching components and a deliberately wrong-element
pair (`editor` at `7`, a different component at `8`). Low-cardinality values such
as `active` and `true` are attributes, not relationship keys.

The exact expected state is keyed by publication prefix. Data and prefix are read
in one statement/snapshot, avoiding a shared lock with the publisher. During query
traffic, a hot set is replaced, deleted, recreated, and repeatedly changed. A
separate pinned transaction repeats the original query after these mutations;
a fresh reader must see the final published state. No GC runs during this test.

The SQL is trusted, hand-written qualification code, not a new public raw-SQL
endpoint or proof that the model will select the correct paths and joins.

## Reproducible profiles

| Setting | Smoke | Pressure |
| --- | --- | --- |
| Assets per tenant (two tenants) | 64 | 1,024 |
| Additional principals per tenant | 16 | 16 |
| Independent reader engines | 1 / 2 / 4 / 8 | 1 / 2 / 4 / 8 |
| Total offered query requests/sec | 20 | 100 |
| Waiting queue capacity | 16 | 16 |
| Mutation batches / records per batch | 8 / 16 | 12 / 64 |
| Minimum query-traffic duration | 3 seconds | 10 seconds |
| Query deadline including queue time | 5 seconds | 5 seconds |
| Maximum subtest context | 120 seconds | 180 seconds |

Profiles are checked in as [smoke](../../tests/architecture/mixed_profile.json) and
[pressure](../../tests/architecture/mixed_pressure_profile.json), validated, and embedded
in the image. These are explicitly **local qualification assumptions**, not agreed
customer SLOs. Record sizes are synthetic and small; neither profile exceeds a
worker's cache/memory. Rebuild after changing a profile.

```sh
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm \
  -e ARCHITECTURE_MIXED_LOAD=1 probe \
  '-test.run=^Test(Mixed|LakeProcessIsolation|Authority)' -test.v -test.timeout=600s
docker compose -f tests/architecture/compose.yaml run --rm \
  -e ARCHITECTURE_MIXED_LOAD=1 -e PROBE_MIXED_PROFILE=pressure probe \
  '-test.run=^TestMixed' -test.v -test.timeout=900s
docker compose -f tests/architecture/compose.yaml stop
```

Run profiles sequentially; concurrent sweeps would contaminate their comparison.
Only the isolated synthetic PostgreSQL/MinIO stack is used. No provider credentials
or LLM API calls are required. Ordinary host tests check the oracle/profile and
skip external integration; the existing default Compose command stays small.

## What the measurements mean

Queries are offered on a clock, not after the previous request completes. A bounded
queue rejects overload rather than growing forever. Missed ticker intervals are
counted when the producer catches up. Reports distinguish offered, completed,
rejected, and failed requests. Latency includes queue delay; the query context
deadline starts at its scheduled arrival. Percentiles use nearest rank and include
successful requests only, so always read them alongside failure/rejection counts.

Ingestion is deliberately **closed-loop** in this first harness: one atomic batch
is durably written, then its publication is awaited, before the next batch. This
proves progress with concurrent query traffic, not sustained ingress saturation,
backlog growth under independent offered write load, or multi-tenant write fairness.
Publication-wait samples measure elapsed time after the write acknowledgment, not
an exact internal commit timestamp. The small write sample count is reported.

Each reader owns a separate DuckDB instance, but all instances in this sweep share
one test process/container with four CPUs and a 2-GiB limit. Engines are configured
for two threads and 256 MiB each; these are not whole-process RSS limits or reserved
capacity. Increasing workers on fixed hardware may increase overhead and contention.
The earlier [process-isolation test](../../tests/architecture/README.md) separately proves
the independent OS-process boundary; this sweep does not test process-level worker
admission, distributed query execution, or query-worker crash recovery.

Storage measurements include PostgreSQL relation sizes (including indexes/TOAST),
and catalog-registered lake data/delete-file counts and sizes including retained
history. They exclude WAL, backups/replicas, temporary spill, actual bucket inventory,
unregistered orphans, and unrelated schemas. Internal lake metadata column access
is tied to the tested extension image and must be requalified on upgrades.

A passing pressure test means checked answers were exact, write publication made
progress, snapshots stayed consistent, and accounting balanced. It does **not**
mean every offered request was served: queue rejections are allowed and reported.
No throughput or latency SLO is marked achieved merely because the test passes.

## First bottleneck found and corrected

The original publisher executed one delete/insert pair per record, even though
the entire API batch shared a transaction. On the pinned engine this produced
per-record Parquet files: 320 registered data files in the smoke fixture and
2,940 in the one-reader pressure baseline. Transaction grouping alone did not
combine these inserts into a useful physical batch.

The publisher now uses two set-based statements per API batch: one delete against
the incoming IDs, then one insert of the full incoming batch. Canonical JSON is
stored as text extracted from the event envelope, not cast through floating-point
types. All existing fence/marker/progress/acknowledgment boundaries are unchanged.
`TestAuthorityBatchPublicationFiles` prevents the small fixture from regressing to
per-record files while checking exact large numbers, decimals, escaped text,
metadata, replacements, and deletion.

This is the first physical-layout correction, not the final layout. Single-record
API requests still produce small publication batches; cross-request microbatching,
clustering/partition pruning, typed projections, and reader-safe maintenance remain
necessary qualification work. No schema migration or HTTP contract changed here.

## Recorded results

The corrected full architecture/smoke suite passed, including all seven signal-kill
boundaries and the new batch-file regression. Both mixed profiles returned only
exact answers; no query execution failures occurred. Host Go race and static checks
passed; final modified packages were rechecked after the last edit. These host
checks skip external integration; the Docker test binary is not race-instrumented.
The final crash/lifecycle/fencing/file-growth/supervisor suite also passed two
consecutive repeats after the pressure sweep.

Pressure profile (100 nominal offered queries/sec, 1,024 assets plus 16 principals
per tenant, two tenants):

| Publisher / readers | Offered | Completed | Queue rejected | Query p95 including queue |
| --- | ---: | ---: | ---: | ---: |
| Before / 1 | 2,574 | 439 | 2,135 | 1,103 ms |
| Batched / 1 | 999 | 693 | 306 | 272 ms |
| Batched / 2 | 1,000 | 1,000 | 0 | 21 ms |
| Batched / 4 | 999 | 999 | 0 | 22 ms |
| Batched / 8 | 999 | 999 | 0 | 20 ms |

The pre-fix mutation loop took longer, extending the traffic window to about
26 seconds versus 10 seconds afterward; compare rejection rates and the recorded
durations, not raw completion totals. Only one pre-fix pressure worker count was
run. These are short, sequential single-run observations on fixed local hardware,
not confidence intervals or a linear scaling claim. Two readers sufficed for this
offered load after batching; this does not mean eight readers are always better.

At the same final mutation state, the one-reader pressure fixture went from
2,940 registered data files to 122 data files plus one delete file. Registered
file bytes including history fell from 5,533,348 to 163,803. Lake metadata relation
bytes fell from 4,431,872 to 499,712. Authority relation bytes did **not** improve
(1,548,288 versus 1,744,896), and exclude WAL; short-run vacuum/timing can affect
these physical measurements. This change fixes lake file amplification, not all
storage overhead. The smoke fixture changed from 320 data files to 42 plus one
delete file, with all offered queries served in every final worker sweep.

The final image is
`sha256:7596fa73c83f2ffdf32a5e28705f8a3ca778796c28297596b82a0760645b4f45`.
See [machine-readable results](../../testdata/measurements/mixed-query-qualification.json),
[final smoke/regression log](../../testdata/measurements/mixed-query-after-smoke.log),
and [pressure log](../../testdata/measurements/mixed-query-after-pressure.log).
The record also preserves baseline measurements and an intermediate SQL binding
failure corrected by explicit parameter numbers. The delete test fixture was
corrected to respect the existing identity-only delete API; validation was not
relaxed. The running application was not replaced.

## Next decision gates

[Selector scopes and cached catalogs](SELECTOR_CATALOG_REUSE.md) now remove repeat
raw profiling for covered bounded queries and keep scope demand stable as metadata
membership changes. This improves the warm path, not the qualification's scale
envelope: selector pruning, incremental large-scope coverage and safe physical
reclamation still need evidence.

Do not infer linear scaling from worker count or accept a bigger PostgreSQL server
as the whole architecture answer. Single-query scans/joins still run in one worker;
distributed execution remains a pre-port decision if representative queries need it.

Before cutover, expand to realistic document/array sizes, large tenants, skew,
selectivity and relationship fan-out; cold reads and data exceeding worker memory;
open-loop writes and queries; partition pruning; file/metadata amplification;
reader-safe retention and physical reclamation through several churn cycles;
domain/global admission; and failure/restore drills. Required inferred catalog and
relationship projections must publish consistently with the data. Preserve the
old implementation as a correctness oracle until this evidence supports a port.
