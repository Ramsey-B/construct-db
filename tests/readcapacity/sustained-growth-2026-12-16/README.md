# Sustained writes, live questions and 16× growth

December 16, 2026, Mountain time. **ACCEPT for the local sustained profile.**
Both comparisons passed the [sustained protocol](../sustained-growth-protocol.json)
and its [live requirements](../live-growth-protocol.json). The final build
also eliminated the three unavailable reads observed in the first comparison.
See the [final grade](final/comparison.json), [final checks](final/checks.json),
[initial grade](schema/comparison.json) and [initial checks](schema/checks.json).

## Decision by axis

| Axis | Frozen local target | Final observation and decision |
| --- | --- | --- |
| Unrelated growth | Selective p95 and mixed bucket bytes per completion each ≤4× with 16× HTTP data | PASS for the mixed workload. Selective p95 rose from 418 to 444 ms (1.062×), bytes per completion rose 1.133×. Isolated physical reads for unrelated growth were NOT RUN. |
| Relevant growth | Retain ≥50% of scripted throughput. Every large query exact within 20 s, spill on every reader, peak ≤512 MiB | PASS. Retained 82.7%. Each larger joined answer included 1,920 extra matches and 245,760 more in the sum. All 578 independent large queries passed. Mutating the same beyond-memory joined data was NOT RUN. |
| Added capacity | ≥1.5× throughput for each stream | PASS. Scripted 28,219 / 16,048 = 1.758×, large 222 / 145 = 1.531×. These are concurrent completions. |
| Sustained reads and writes | Setup ≤900 s, all checks ≤15 s, drain ≤90 s, ≥99% scripted success, zero wrong, p95 ≤10 s | PASS. All 216 bursts and 67,621 scripted responses succeeded. Worst full check 14.808 s. All five queues drained in each arm. |
| Intelligence and accuracy | All five questions per arm available with correct plan, verified sources and complete exact result within 20 s each | PASS. 15/15 on all four checks, 18 provider calls. |

The broader [architecture gate](../../../ROADMAP.md#architecture-acceptance-gate--active)
remains open. The largest mutable seed was 5,520 HTTP records in 21 collections.
The 5,767,168-record spill fixture ran concurrently and stayed fixed. The
next measurement needs to separate unrelated reads and put mutations and live
questions on the same joined dataset larger than reader memory.

## Final measurement

Each column used a fresh warehouse. Each unit ran two HTTP loops on one API
reader (1 CPU, 1 GiB) and one independent large reader (1 CPU, 512 MiB,
128 MiB DuckDB buffer, 1 GiB spill limit). Shared services included the Go
publisher (1 CPU, 2 GiB), two Spark workers, PostgreSQL and MinIO (2 CPUs,
512 MiB). See the [resource limits](../external-capacity-protocol.json) and
per-arm container ledgers in the reports. The test driver and hosted Gemini
2.5 Flash are outside local container accounting. No AWS deployment was used.

| 1,080 seconds per arm | One unit | Two units | Two units, 16× |
| --- | ---: | ---: | ---: |
| Seed records / collections | 345 / 6 | 345 / 6 | 5,520 / 21 |
| Exact scripted including trailing | 16,050 | 28,223 | 23,348 |
| In-window exact/s · p95 ms | 14.86 · 292 | 26.13 · 341 | 21.61 · 379 |
| Selective p95 ms | 336 | 418 | 444 |
| Large in window / total | 145 / 146 | 222 / 224 | 206 / 208 |
| Large p95 / max s | 8.46 / 8.90 | 11.16 / 11.74 | 11.54 / 12.30 |
| Live available / planned correctly / exact | 5 / 5 / 5 | 5 / 5 / 5 | 5 / 5 / 5 |
| Provider attempts · worst live s | 6 · 11.105 | 5 · 8.716 | 7 · 16.404 |
| Current visibility p95 / max ms | 6,988 / 7,486 | 7,286 / 8,144 | 11,574 / 12,897 |
| Full check p95 / max ms | 7,483 / 7,869 | 7,872 / 8,718 | 13,715 / 14,808 |
| Previous originals checked byte for byte | 9,097 | 9,097 | 147,337 |
| Setup s · setup CPU s | 51.14 · 102 | 31.39 · 57 | 452.41 · 878 |
| Measured stack CPU s · peak MiB | 3,963 · 6,336 | 5,567 · 7,042 | 5,784 · 7,681 |
| Mixed MinIO traffic GB | 54.57 | 83.43 | 78.26 |
| Large peak / spill MiB | 435.8 / 231.8 | 429.7 / 227.7 | 429.6 / 228.1 |
| Pending at last in-window sample | typed | empty | count, membership |
| Confirmed drain s | 2.158 | 5.551 | 6.136 |

Only in-window completions count for throughput. Measurement includes trailing
work and drain. Sampled stack memory includes cache. No OOM or swap occurred.
Queues started empty and peaked at 3 schema, 3 field, 3 typed, 1 count and
1 membership. Bucket traffic includes writes, maintenance and both read streams.

Every 15 seconds the driver scheduled five writes independently of reads.
Each arm verified 72 distinct source versions per changing collection. Checks
included receipts, current and prior sums, every page of prior matching JSON
and snapshot closure. Two-unit arms alternated readers. Five unscoped questions
at the start and after bursts 1, 31, 48 and 64 covered an inferred relationship,
compound array matching, multiple joins, aggregates and original records.
The protocol uses a test transport for Gemini JSON output and production
validation. One transient provider 503 recovered in the final comparison.

## What changed

The [previous comparison](../sustained-growth-2026-12-15/README.md) missed four
16× deadlines. At those bursts the first observed empty schema queue after the
backlog was 11.85–13.32 seconds from the scheduled arrival. The schema worker
now takes another claim immediately after a successful refresh. New field work
can wait once for pending public schema publication before starting a duplicate
profile. A generation check protects wakeups and a 10-second fallback permits
progress. During the 16× windows, failed enrollment phases dropped from 174
(94.818 cumulative seconds) to zero in the initial comparison and two (0.874 s)
in the final one. The final worker deferred 208 times. These changes were
measured together.

| 16× burst | Previous full ms | Final acknowledgment ms | Schema ready ms | Current query ms | Visible ms | Replay ms | Final full ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 24 | 15,183 | 281 | 10,170 | 413 | 10,599 | 1,366 | 11,975 |
| 25 | 15,832 | 266 | 9,631 | 449 | 10,095 | 1,248 | 11,364 |
| 62 | 16,794 | 198 | 9,580 | 584 | 10,180 | 2,219 | 12,481 |
| 66 | 15,097 | 261 | 11,063 | 496 | 11,574 | 1,895 | 13,473 |
| 42 (final slowest) | — | 768 | 12,207 | 654 | 12,876 | 1,927 | 14,808 |

Schema ready measures elapsed time through the last receipt-bound field
lookup. Current query and replay are durations. The final 16× p95 values
were 10,950 ms through schema lookup, 991 ms for the current query and
2,270 ms for replay. The slowest full check had **192 ms** to spare.

The previous two-unit original-record question timed out after 20.002 s.
For a default timeout with budget for two attempts, the provider now reserves
time for one retry of the identical request. A slow first response can cost
another charged attempt. Limits remain 20 seconds, four calls and 8,192
reserved output tokens per question. In the initial 16× comparison a 9.898 s
stall recovered on a 1.831 s retry, returning the exact answer in 12.807 s.

The initial comparison had 64,590 exact scripted responses in 64,593 attempts.
Three 503s around burst 33 in the one-unit arm coincided with four PostgreSQL
deadlocks at 19:20:15–19:20:18 UTC. Compaction held a shard while updating
posting snapshots. A reader held a work row while waiting on the shard.
Compaction now locks eligible work rows in scope order before updating the
shard. A stale generation, table identity or snapshot rolls back the entire
transaction. A concurrent PostgreSQL test reproduced the blocked shard with
the old order and passed 20 repetitions with the fix. The final comparison
had zero deadlocks and zero unavailable reads.

## Reproduce the grades offline

Each build directory contains build receipts and resource observations. Each
arm contains the original report, phase log, large-reader logs, disk samples
and cgroup observations. The checks files include uncompressed report hashes.
From the repository root, run the following in a shell with Go installed.

```sh
(
  set -eu
  out=$(mktemp -d)
  trap 'rm -rf "$out"' EXIT
  for profile in schema final; do
    src="tests/readcapacity/sustained-growth-2026-12-16/$profile"
    for arm in one two growth; do
      mkdir -p "$out/$profile/$arm"
      gzip -dc "$src/$arm/report.json.gz" > "$out/$profile/$arm/report.json"
    done
    READ_SUSTAINED_GROWTH=1 READ_LIVE_COMPARE="$out/$profile" \
      go test ./tests/readcapacity -run '^TestLiveComparison$' -count=1
    cmp "$out/$profile/comparison.json" "$src/comparison.json"
  done
)
```
