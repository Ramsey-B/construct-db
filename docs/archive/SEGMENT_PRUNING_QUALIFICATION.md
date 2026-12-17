> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Snapshot-bound generation pruning

**Follow-up completed:** [scale limits and execution decision](SCALE_LIMITS_AND_DECISION.md)
records the matched v5 pruning-on/off capacity runs and active-data growth test.
Pruning does not establish a capacity benefit; increasing data still increases
scan/join work. The next gate is horizontal execution/online shard growth, not
further single-node layout tuning. The original evidence below is preserved.

This follows [scan-cost qualification](SEGMENT_SCAN_QUALIFICATION.md). It targets
historical cold-file reads without adding a service, separate index or answer
cache, or relaxing correctness and capacity gates. The final candidate widens
the existing membership projection with a composite routing key.
Production `/v1` remains unchanged.

## Transaction-local authority

The adapter reads the complete current or leased generation/head bundle and
validates coverage in a native transaction. The resulting internal read view is
bound to that transaction pointer, tenant, definition fingerprint and complete
segment vector. Query execution rejects a different transaction, tenant,
definition, incomplete vector or invalid generation/head. A closed transaction
cannot execute the resulting query. This object is not a user-supplied plan or
a cross-publication cache.

An initial candidate used a bound `VALUES` relation instead of the catalog
visibility join. The final candidate retains the established catalog join and
uses the validated bundle only for its physical pruning filter. Both metadata
reads and data execution remain inside the same transaction. Cold predicates
pair each generation with its exact segment set. Generation/head/tenant values
remain bound parameters; segment ordinals are generated from the validated
vector, never caller record IDs. Hot data remains tenant-packed and retains its
generation/head joins and tombstone/empty-array shadowing.

Exact label equality, tuple uniqueness, independent/correlated array semantics
and compound relationships are unchanged. Query work is still bounded by the
fixture's segment count (64 in the load test, supported configuration maximum
256), not claimed to cover an arbitrary number of production segments.

## Matched historical-view diagnostic

The new `segment-prune` qualification builds one million parents and 100,000
immutable targets. It pins the original view, writes one replacement per
segment and rebases 32 segments, pins the intermediate view, writes another
replacement per segment and rebases 16 of those segments again. The result has
112 retained cold generations across 64 segments and three current generation
groups. Changes include deletion, resurrection, empty arrays, duplicate tuples
and split-element predicates. Hot files are merged before measurements.

The initial three query forms are compared in both execution orders: the previous catalog
join, the transaction-bound bundle without extra pruning, and the bundle with
explicit generation/segment pruning. All use the same snapshot and compare to
independent Go answers for old, intermediate and current views. The diagnostic
does not warm the separate offered-load fixture.

## Initial UNION candidate: physical success, capacity regression

`testdata/measurements/segment-prune-bound-bundle.json` passes in 63.069 seconds.
Image: `sha256:466ca9db1ff91833819276db155fb8e754d7b0c5360d1011ebaed83e295df252`.
Binding: `segment_prune_1789524424912317474`.

This candidate used one cold `UNION ALL` branch per generation group. All 90
answers were exact. In the warmed current-view round, rare/common/scoped queries
went from 115 to 66 file-read events, related queries from 116 to 67, and the
independent-array query from 228 to 131. Without explicit pruning, the bound
bundle alone read 114/115/227 files respectively: it avoided a metadata scan but
not the historical cold files. Intermediate views similarly dropped from
99/100/196 to 66/67/131. Original views already pruned generation two/three and
mainly benefited from avoiding the extra metadata scan.

The current-view isolated times improved modestly: rare 106 → 98 ms, common
156 → 135 ms, related 220 → 191 ms, scoped 150 → 135 ms, independent 274 → 255 ms.
These improvements did **not** establish adequate concurrent capacity.

`testdata/measurements/segment-load-generation-pruned.json` fails in 90.202
seconds on that image. Binding: `segment_load_1789524536385523125`.

| Phase | QPS | Exact / offered | Errors / rejected | Late writes / 30 | Query p95 | Write p95 | Committed rebases |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 10 | 300 / 300 | 0 / 0 | 0 / 30 | 373 ms | 229 ms | 0 |
| 1 | 10 | 296 / 300 | 0 / 4 | 0 / 30 | 1.174 s | 760 ms | 12 |

The second phase regresses relative to the two earlier unbucketed passes. File
work stays low (66/66/67/66/131 events), but isolated independent-array execution
rises to 292 ms, with more join-operator time. Extra UNION-plan work is a
hypothesis being tested, not a proven universal explanation. No 25-QPS phase is
run after the lower gate fails. All 3,840 changed images/tuple sets, old logical
views and native recovery checks remain exact. Cleanup permanently removes 814
retired objects from this private fixture; live data/reports remain retained.

The follow-up keeps a single cold scan with a grouped composite predicate to
test whether the same pruning can be achieved without extra UNION branches.
It must independently pass the physical-file reduction checks before being
credited as a pruning implementation.

## Single-scan two-column predicate: no physical pruning

`testdata/measurements/segment-prune-single-scan.json` fails in 46.073 seconds.
Image: `sha256:ba10484be1ec9b0dd184b8fc1a2552a9b7edbba2346198aad46fb99a63d3aec6`.
It retains correct answers up to the failed physical gate, but current rare
queries read 115/114/114 files for catalog/bound/bound-filtered plans. The grouped
`(generation = g AND segment IN (...)) OR ...` predicate does not prune the
historical files in this engine/layout. It is rejected as the solution, and is
not credited with a capacity improvement.

## Single-column composite routing key

The v5 candidate stores `generation_key = decimal(generation) + '/' + decimal(segment)`
on membership rows. This is an injective encoding of server-owned positive
generation and bounded segment integers, not a hash or an interpretation of a
caller record ID. A query binds the exact key set from its validated read view.
Cold membership partitions are now `(tenant,segment,generation_key)`; cold raw
partitions remain `(tenant,segment,generation)` and both hot tables stay
tenant-partitioned. Original generation/segment/head joins are retained.

The intent is a single-column `IN` predicate that the engine can prune without
expanding the visibility plan over generation-specific UNION branches. Key
derivation occurs in the same raw/membership publication transaction. Rebase bag
comparison and full changed-record tuple verification include the key; a local
test proves a deliberately corrupt key fails verification.

Fingerprint `segment-membership-v5-generation-key` separates this layout from
the v4 experiments. All native tests use new private fixtures. Existing catalogs
and reports are **not** migrated or overwritten. On-disk key overhead and query
benefit must be measured, not assumed free.

`testdata/measurements/segment-prune-generation-key.json` passes in 63.782 seconds
on image `sha256:4f9c46ae4b4f82c50d60100e03bd4d6b17d09b0998ca99c1d433ba6e39e27db4`.
Binding: `segment_prune_1789525126299141363`. All 90 answers remain exact. Current
rare/common/scoped/related/independent file events fall from 115/115/115/116/228
to 66/66/66/67/131. Warmed query times are 79/118/105/162/236 ms respectively.
Thus the single-column key achieves physical pruning without generation-specific
UNION branches.

However, the `VALUES`-based visibility variant still fails concurrent acceptance:
`testdata/measurements/segment-load-generation-key.json` finishes in 90.198
seconds on that image. Binding: `segment_load_1789525228457243854`. Phase zero
passes (300 exact, zero errors/rejections/late writes, query p95 457 ms). Phase
one completes 12 committed rebases but returns 297/300 exact answers, rejects
three requests, and has query p95 1.048 seconds. All 60 writes are on time;
3,840 changed images/tuples/routing keys and recovery remain exact. Cleanup
permanently removes 814 retired objects. Higher load is not attempted.

The next controlled change retains the original catalog visibility join while
adding only the composite-key pruning filter. The diagnostic now compares four
forms on the same fixture. The attempted fresh run of the previous v4 image is
recorded as **blocked**, not a control result, in
`testdata/measurements/segment-load-unbucketed-control.json`: neither its manifest
nor platform image remained available locally, and the runner did not rebuild
or pull an approximation. Earlier v4 reports remain historical comparisons.

## Final candidate: retain the catalog visibility join

Image: `sha256:2b577b3e3580bef91ce3bb5d05a2cc2153c8228f0d3052f23824a41a5be03672`.
It is retained locally as
`json-storage-architecture-probe:generation-key-catalog-qualification` so later
builds do not silently remove this control image.

`testdata/measurements/segment-load-generation-catalog.json` fails in 87.784
seconds. Binding: `segment_load_1789525624792570406`.

| Phase | QPS | Exact / offered | Errors / rejected | Late writes / 30 | Query p95 | Write p95 | Committed rebases |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 10 | 300 / 300 | 0 / 0 | 0 / 30 | 405 ms | 238 ms | 0 |
| 1 | 10 | 299 / 300 | 0 / 1 | 0 / 30 | 944 ms | 768 ms | 12 |

All completed answers, 3,840 changed images/tuple/routing-key sets, old views and
native recovery remain correct. All 60 publications are on time. The remaining
rejection still fails acceptance: it is not rounded down or excused by p95 being
below one second. Higher load is not attempted. Physical cleanup permanently
removes 814 retired objects; live fixtures and all reports are retained.

The result is a verified physical-pruning mechanism, not a proven capacity
upgrade over the earlier v4 baseline. No production cutover is authorized by
these experiments.

The fresh repeat, `testdata/measurements/segment-load-generation-catalog-repeat.json`,
finishes in 132.963 seconds on the same image. Binding:
`segment_load_1789525806342800236`.

| Phase | QPS | Exact / offered | Errors / rejected | Late writes / 30 | Query p95 | Write p95 | Committed rebases |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 10 | 300 / 300 | 0 / 0 | 0 / 30 | 603 ms | 246 ms | 0 |
| 1 | 10 | 300 / 300 | 0 / 0 | 0 / 30 | 881 ms | 774 ms | 12 |
| 2 | 25 | 258 / 750 | 0 / 492 | 0 / 30 | 1.511 s | 898 ms | 42 |

Both 10-QPS phases pass in the repeat; the first run's one rejection means this
is **not repeatable 10-QPS acceptance**. Across the four lower-rate phases,
1,199/1,200 queries complete exactly and all 120 writes are on time. The repeat's
25-QPS phase fails; the three-reader phase is not run. Full changed-record checks
cover 5,760 images/tuples/keys, and old views and recovery remain exact. Its
cleanup permanently removes 1,170 retired objects.

Current-view file events stay at 71/71/72/71/136 through the first 12 rebases,
and 73/73/74/73/138 after 42. Compare the earlier v4 unbucketed run's
115/115/116/115/222 after 42: the cold-history amplification is removed, while
small metadata/hot-file variation remains. Those reductions do not establish a
throughput SLO; remaining read execution and concurrent tail costs still matter.

### Final matched diagnostic and storage

`testdata/measurements/segment-prune-generation-catalog.json` passes in 60.034
seconds, with **120 exact answers** across four query forms, three logical views,
five shapes and two execution orders. Binding:
`segment_prune_1789525959848116955`.

| Warmed current-view shape | Catalog join | Catalog join + pruning | File events before → after |
| --- | ---: | ---: | ---: |
| Rare | 101 ms | 73 ms | 115 → 67 |
| Common | 144 ms | 112 ms | 115 → 67 |
| Related | 199 ms | 156 ms | 116 → 68 |
| Scoped | 132 ms | 103 ms | 115 → 67 |
| Independent groups | 244 ms | 226 ms | 228 → 132 |

A read-only catalog comparison of the matched initial v4 and first v5 diagnostic
fixtures finds the same 112 live cold files and 3,149,384 rows per membership
table: 43,177,313 versus 43,197,500 bytes, an increase of 20,187 bytes (~0.047%).
Raw tables likewise retain 112 files / 1,750,055 rows, at 66,605,680 versus
66,606,643 bytes. These are whole-layout file measurements, including encoding/
ordering variation; they are not an isolated per-column formula or 50-TB cost
forecast, and exclude catalog/retired-object storage.

### Lifecycle, reclamation and regression checks

On the final image, `testdata/measurements/segment-rebase-generation-key.json`
passes in 32.788 seconds. All 95 original lifecycle query checks and 15 additional
shared-hot checks remain exact, alongside full raw-view checks. The 132 cold
files belonging to seven untouched segments remain unchanged. Old hot-head
views survive merging; other segments' versions survive retirement. Rollback,
lost-acknowledgment and reopen recovery checks pass.

`testdata/measurements/segment-gc-generation-key.json` passes in 9.957 seconds.
An active native reader blocks cleanup, and the old logical view remains exact
after cleanup. Expiration retry and object-delete/catalog-rollback retry pass.
Cleanup permanently removes 109 retired objects from this private fixture;
live objects and reports remain retained. The fault log's `objects_after: 0`
means unmeasured, not an empty bucket. This validates the existing process-local
barrier, not a distributed reader fence or orphan cleanup.

`go test ./...`, `go vet ./...`, and
`go test -race ./tests/architecture -run 'TestSegment|TestMembership' -count=1`
pass. Scope-guard and deliberately corrupted routing-key tests pass. These
checks do not supersede the failed concurrent capacity gate.

## Follow-up status

The matched v5 offered-load control and cost attribution are now completed in
[the scale decision](SCALE_LIMITS_AND_DECISION.md). They preserve the visibility
join, key column, zero-rejection/freshness gates and long-lived views, but do not
establish an accepted capacity upgrade. Production cutover remains blocked.
Horizontal execution and online shard growth are the next architecture gate;
longer runs, tenant/segment scale, bounded physical backlog and distributed reader
ownership remain unqualified.

## Reproduce

Use the retained final image in the isolated qualification context, running one
native probe at a time with unused report paths:

```sh
go run ./cmd/runtime-qualify -context colima-json-qualification \
  -image json-storage-architecture-probe:generation-key-catalog-qualification \
  -mode segment-prune -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-prune-new.json

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -image json-storage-architecture-probe:generation-key-catalog-qualification \
  -mode segment-load -workers 4 -timeout 9m -disposable \
  -output testdata/measurements/segment-load-new.json
```

For source changes, build `tests/architecture/compose.yaml` separately and use
that new image explicitly; do not overwrite the retained qualification tag.
Check free space before creating further fixtures: the qualification VM had
approximately 1.3 GiB available after these runs.

Resource limits remain four probe CPUs, 2 GiB, two native threads and 256 decimal
MB managed memory per engine. PostgreSQL/MinIO are outside the probe cap. There
is no separate capacity-reader warmup, no `.env` loading and no model call.
Coverage validation and the existing eight-request queue, two-second query
deadline, one-second query-p95/freshness gate and early-stop policy remain intact.
Fixed fixture schemas and immutable targets do not qualify arbitrary-schema
evolution, LLM interpretation accuracy, distributed ownership, physical backlog
stability or 50-TB economics.
