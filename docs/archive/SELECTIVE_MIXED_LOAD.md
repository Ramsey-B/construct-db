> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Batched index maintenance under concurrent queries

This follows [selective access paths](SELECTIVE_ACCESS_PATHS.md). The implementation
is still in the Go architecture qualification harness, not the production API.
No services or dependencies were added. The objective is to reduce index write
amplification without breaking exact queries during replacement and deletion.

## Implementation

`elementIndex.maintainBatch` accepts 1–1,024 distinct parent IDs. Within the caller's
transaction, after all raw and typed records have been replaced/deleted, it:

1. Reads source revision and index coverage once.
2. Checks current parent uniqueness for the entire batch.
3. Deletes old elements for those IDs in one statement, then inserts current
   elements with one statement.
4. Advances index coverage and source revision once, atomically with source data.

Single-record maintenance delegates to the same implementation with one ID.
IDs remain bound SQL parameters. Empty, oversized or duplicate-ID requests are
rejected. Stale coverage stays stale: a batch cannot claim to repair a missed
publication. Errors require the caller to roll back the entire transaction.
This is a one-index publication mechanism; multiple indexes need a shared revision
coordinator, not repeated calls that independently advance the source epoch.

This removes repeated SQL planning, scans and per-statement index-file creation.
It does not add a write queue, automatic batching, autonomous index selection or
compaction. Production batch limits will also need byte/element budgets, not just
an ID-count limit.

## Mixed test

The existing one-million-source/100,000-target fixture is used. Two warmed reader
engines receive 50 scheduled queries/second for 30 seconds per phase, with an
eight-request queue. Arrivals use fixed wall-clock deadlines; overdue arrivals
are reported as rejections rather than silently slowing the offered rate.

One closed-loop writer targets a 64-record publication each second. It cycles a
256-record hot set through replacement, empty arrays, explicit deletion and
recreation. Some replacements have 32 duplicate matching elements; others put
required values in different elements. Every publication includes raw data, typed
records, element index and revision. The per-record phase calls maintenance 64
times within the SAME transaction; the batched phase calls it once. Both source
write paths already replace the 64 raw/typed records in bulk.

Independent Go expected counts for all four query shapes and all possible batch
revisions are computed before timing. A query reads the source revision in its
transaction and checks the answer against that revision's oracle. The harness
adds this extra revision read for verification. We count queries started while a
writer publication is in progress and distinct observed revisions, not just
assert that goroutines were launched together.

The strengthened run rebuilds the index before each phase. Logical source data
is reset, but prior catalog history and source-file history are retained; this is
not a randomized cold-cache comparison. Full changed raw/typed record sets are
now compared after each phase by the [routing follow-up](SELECTIVE_ROUTING.md);
the earlier bounded report ran this check before load only. A 64-record publication is deliberately rolled back,
and an attempted publication with duplicate current source IDs must fail without
advancing revision. Existing snapshot, tenant, coverage and mutation tests run
after the mixed phases.

The writer is closed-loop: if a publication takes longer than a second, it does
not maintain the target write rate. In-flight writes may finish after the read
offer ends; read drain and total duration are reported separately. A passing
correctness report is NOT proof of either target throughput.

## Initial evidence

[Initial mixed report](../../testdata/measurements/scale-selective-mixed-initial.json):

| Maintenance | Publications / target 30 | Record changes | Write p95 | Reads completed / offered | Rejected | Read p95 |
| --- | --- | --- | --- | --- | --- | --- |
| Per record | 2 | 128 | 16.01 s | 1,356 / 1,500 | 144 | 249.9 ms |
| Batched | 30 | 1,920 | 532.0 ms | 1,236 / 1,500 | 264 | 279.8 ms |

Every completed answer was exact. Batching met the write target in this interval,
but neither phase met the read target. The busier batch writer published fifteen
times as many changes; these are NOT equal achieved write workloads. Lower read
throughput must not be presented as a read-capacity improvement.

Per-record maintenance created 96 registered index data files for two publications;
batching created 60 for thirty (48 versus 2 per publication). Active index files
changed 32→128 and 32→24 respectively. The hot set is deliberately small, so full
file invalidation helps bound active files here; spread-out updates may behave
differently. Registered data/delete-file totals include retained history, not
unregistered orphan files, bucket-wide bytes, catalog/WAL or backups.

The initial run did not rebuild the index between phases and did not yet include
the full raw/typed or duplicate-parent checks. Its report is preserved separately.

The [first strengthened run](../../testdata/measurements/scale-selective-mixed-qualification.json)
FAILED after its per-record phase: the new SQL full-outer-join integrity check
exhausted the 256-MB engine-managed memory budget (32 MiB requested with 220 MiB
already used). It had completed 1,433/1,500 mixed reads exactly and two publications;
the batched phase did not run. This is not a passing whole-run result. The check
was replaced with two bounded, parameterized fetches of the changed IDs and Go
comparison of full decoded documents, preserving null versus empty arrays and
rejecting duplicate records. Memory limits were not raised.

## Final bounded qualification

[Bounded qualification report](../../testdata/measurements/scale-selective-mixed-bounded.json)
passed in 136.4 seconds with peak probe memory 1,273,384,960 bytes. Image:
`sha256:e77ab13729b7f99ad233d807e26795656933eac1236c4c24ff1e9ae19a7b9501`.
Retained namespace: `selective_1789092808382474509`.

| Maintenance | Completed publications | Record changes | Write p95 | Reads completed / offered | Rejected | Read p95 |
| --- | --- | --- | --- | --- | --- | --- |
| Per record | 3 | 192 | 14.06 s | 1,445 / 1,500 | 55 | 221.6 ms |
| Batched | 30 | 1,920 | 434.7 ms | 1,397 / 1,500 | 103 | 240.8 ms |

All 2,842 completed load reads matched their revision-specific Go oracle. The
per-record phase took 42.05 seconds including its last in-flight write; the batched
phase took 30.20 seconds. Only two per-record publications became visible during
the read interval (three observed revisions including the initial state), versus
30 batched publications (31 revisions). Thus the completed publication counts are
not equal-duration throughput measurements. The write p95 values, especially the
three-sample baseline, are observations rather than stable latency guarantees.

Both phases began with 16 active index files. Per-record maintenance ended with
160; batching ended with 24 despite completing more writes. Registered new index
data files were 144 for three publications versus 60 for thirty: **48 versus 2 per
publication**. Their registered index data/delete-byte increases during the phases
were 194,004 versus 135,413 bytes. Neither figure includes unregistered orphans or
storage outside those index files. Retained history from backfills/reset operations
is present in the before totals and must not be attributed to timed writes.

The pre-load bounded raw/typed full-document comparisons, duplicate-parent rejection and
64-record rollback checks passed, as did the existing pinned snapshot, stale or
incomplete coverage, tenant collision, replacement/delete and array regressions.
There were 1,445 and 534 queries started during an in-progress writer publication
in the two phases. No scheduled arrivals were rejected for generator lateness;
the reported rejections were admission-queue saturation.

Default `go test ./...`, targeted race-enabled tests and `go vet` passed. Default
Go runs skip the opt-in native workload; the Docker report is separate evidence.
No paid model calls were made. All reports, including the failed run, are retained;
only the watchdog's disposable containers were removed, with data volumes untouched.

**Conclusion:** bounded batch publication materially improves write work and file
amplification. It met the target of 64 changed records/second for this short hot-set
test. It did NOT sustain the concurrent 50-QPS read offer, and does not prove a
production ingestion rate, arbitrary-JSON accuracy, or 50-TB scale. The next
capacity work needs query/update contention profiling and equal-achieved-write-rate
comparisons, alongside dispersed updates and longer growth tests. Do not compensate
for slow writes by silently reducing the intended write workload.

## Reproduce

With the existing local qualification dependencies running:

```sh
docker --context colima-json-qualification compose --env-file /dev/null \
  -f tests/architecture/compose.yaml build probe

go run ./cmd/runtime-qualify -context colima-json-qualification \
  -mode scale-selective-mixed -workers 4 -timeout 9m -disposable \
  -output /tmp/scale-selective-mixed-new.json
```

The host watchdog retains a fresh dataset namespace and report and removes only
its labeled probe container. It applies the same four-CPU/2-GiB native bounds as
the selective-read test. PostgreSQL and MinIO are outside the probe's memory limit.

## Remaining gates

Thirty-second phases are bounded mixed-load tests, not a long-running soak.
Many tenants, dispersed writes, larger hot sets, larger arrays across the whole
dataset, multiple indexes, schema drift, crash recovery, compaction/retention and
data beyond VM cache remain unqualified. No new LLM accuracy/generalization claim
is made: this changes physical maintenance, not the model's logical query contract.
Production integration and 50-TB capacity remain unproven.
