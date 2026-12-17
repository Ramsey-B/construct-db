# Sustained writes, live questions and 16× growth

December 15–16, 2026, Mountain time. **Both comparisons rejected.**
The [original decision](publisher/comparison.json) and [updated decision](readers/comparison.json)
use the [same limits and questions](../sustained-growth-protocol.json).
Capacity and Growth report their numeric thresholds independently. Pass
also requires every arm to pass its write, read, resource and live checks.

## What changed

The baseline ran the current capture, prior sum and paged original-record
checks on the publisher. The updated deployment test routes them through
the same loaded API readers, alternating by burst. This is client routing
in the capacity test. Operators running separate hosts need to route reads
to those hosts. The Go publisher also changed how it advances physical
snapshot pointers for peers on shared shards. There is no additional service,
reader, memory allocation or change to the cleanup schedule. The two changes
were tested together, so the observed time savings cannot be assigned to one.

Each arm received 360 writes at fixed times over 1,080 seconds. All three
queried collections changed every burst. The larger arm had 5,520 initial
HTTP records across 21 collections versus 345 across six. The independent
5,767,168-record spill fixture stayed fixed. Each unit has a one-CPU API
reader with 1 GiB and a one-CPU large reader with 512 MiB. The publisher
has one CPU and 2 GiB. Two Spark workers prepare data. The hosted planner
and test driver are outside container accounting. No AWS deployment was used.

| Run · units · HTTP scale | Scripted exact / attempted | Exact/s | p95 ms | Large in window / total | Live exact | Late visibility / full checks | Full p95 / max s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original · 1 · 1× | 16,040 / 16,040 | 14.85 | 305 | 140 / 141 | 5/5 | 0 / 0 | 11.41 / 13.43 | 2.02 |
| Original · 2 · 1× | 26,894 / 26,896 | 24.90 | 342 | 214 / 216 | 5/5 | 0 / 0 | 11.69 / 12.77 | 7.05 |
| Original · 2 · 16× | 22,071 / 22,071 | 20.43 | 380 | 202 / 204 | 4/5 | 5 / 40 | 21.49 / 23.46 | 26.39 |
| Updated · 1 · 1× | 15,862 / 15,862 | 14.69 | 307 | 141 / 142 | 5/5 | 0 / 0 | 8.18 / 10.23 | 4.79 |
| Updated · 2 · 1× | 26,221 / 26,221 | 24.28 | 390 | 212 / 214 | 4/5 | 0 / 0 | 9.41 / 10.60 | 2.62 |
| Updated · 2 · 16× | 23,230 / 23,230 | 21.51 | 388 | 200 / 202 | 5/5 | 0 / 4 | 15.10 / 16.79 | 16.22 |

All large queries were exact within 20 seconds. Only completions by the
common deadline count toward throughput. The updated pair scored 26,217 /
15,860 = 1.653× for scripted reads and 212 / 141 = 1.504× for large reads.
One fewer in-window large completion would have failed. The updated 16× arm
retained 88.6% of scripted throughput. Its selective p95 rose from 498 to
500 ms. Aggregate bucket bytes per completion rose 7.5%. This mixes ordinary
queries, independent large queries, writes and cleanup.

| Run · units · HTTP scale | Setup s | Setup CPU s | Measurement CPU s | Sampled stack peak MiB | MinIO traffic GB | Large peak / spill MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original · 1 · 1× | 51.50 | 105 | 4,011 | 6,300 | 52.78 | 434 / 228 |
| Original · 2 · 1× | 34.90 | 66 | 5,696 | 7,191 | 80.55 | 432 / 230 |
| Original · 2 · 16× | 481.65 | 894 | 5,807 | 7,737 | 76.71 | 427 / 226 |
| Updated · 1 · 1× | 49.09 | 107 | 4,013 | 6,371 | 53.15 | 431 / 228 |
| Updated · 2 · 1× | 35.59 | 69 | 5,573 | 7,136 | 79.86 | 431 / 229 |
| Updated · 2 · 16× | 416.66 | 819 | 5,831 | 7,763 | 76.10 | 436 / 227 |

Measurement includes trailing work and drain. Peak stack memory includes
cache. Every arm started drained. Maximum queue depths were 3 schema, 3
field, 3 typed, 1 count and 1 membership. At the last in-window sample the
original arms had respectively zero, count and membership, and all five
queues pending. Updated arms had zero, count and membership, and count and
membership pending. The first confirmed empty sample after workers finished
sets the drain time. Physical bucket deletions have a separate lifecycle.

## Failure analysis

The [control log timestamps](deadlocks.txt) cover 05:22–07:33 UTC December 16.
All 13 PostgreSQL deadlock errors occurred before the new run at 06:29 UTC.
The original two-unit 503s were at 05:45:00.528 and 05:52:29.083 UTC. Both
cycles involved query scope locks and an update of another collection's
posting snapshot. The second work update required a foreign key check on
the locked parent. Another cycle involved a work row held during shard
capture. The new single update skips locked parent and work rows. The
[PostgreSQL test](../../../internal/lakerecords/fieldvalue_peer_test.go)
held each conflicting lock separately. The old operation hit SQLSTATE 55P03
in both cases. The replacement passed 20 repetitions of each, protecting
old and new snapshots during reclamation and catching up after release.

All [updated misses](readers/checks.json) occurred at 16× volume. Times in
milliseconds below start at the scheduled arrival, except replay duration.

| Burst | Acknowledged | Last observed schema work | Current exact sum | Prior replay duration | Finished |
| --- | ---: | ---: | ---: | ---: | ---: |
| 24 | 987 | 11,336 | 12,985 | 2,194 | 15,183 |
| 25 | 518 | 11,772 | 13,416 | 2,412 | 15,832 |
| 62 | 1,108 | 12,810 | 14,594 | 2,198 | 16,794 |
| 66 | 402 | 12,248 | 13,380 | 1,694 | 15,097 |

Capture began at acknowledgment on all four. Their median time to current
sum was 13.40 s versus 9.31 s for the 68 passing bursts. The median replay
duration was 2.20 s versus 1.73 s. Queue observations are sampled roughly
every half second and cannot attribute the delay to one worker. At 16×,
p95 from visibility through pin close fell from 7.22 to 2.23 s.

The original 16× selective count returned local HTTP 429 after 8.879 s.
All six provider calls in that arm returned 200. The updated small two-unit
records question timed out at 20.002 s. The relay observed no HTTP response
on attempts lasting 14.999 and 4.549 s. A separate 503 recovered inside
the budget on the preceding question. Original and updated runs used 16
and 19 provider attempts respectively. Each run passed 14 of 15 questions,
including the inferred join on every arm. These are five repeated questions.

## Reproduce and audit

Use the [live runner instructions](../README.md#live-questions-under-writes-and-catalog-growth)
with READ_SUSTAINED_GROWTH=1. The [original](publisher/checks.json) and
[updated](readers/checks.json) files contain uncompressed report checksums,
missing deadlines and original counts. Every arm had 72 unique sources per
changing collection. At every burst the two small arms agreed and the grown
arm added exactly 1,920 matches and 245,760 to the sum. Previous original
counts equaled the preceding cut's exact count throughout.

To recompute a decision offline from the repository root, use either
profile. Both commands that grade these reports should reject. The final
comparison file must match the stored result byte for byte.

```sh
for profile in publisher readers; do
  src="tests/readcapacity/sustained-growth-2026-12-15/$profile"
  out=$(mktemp -d)
  for arm in one two growth; do
    mkdir "$out/$arm"
    gzip -dc "$src/$arm/report.json.gz" > "$out/$arm/report.json"
  done
  READ_SUSTAINED_GROWTH=1 READ_LIVE_COMPARE="$out" go test ./tests/readcapacity -run '^TestLiveComparison$' -count=1
  cmp "$out/comparison.json" "$src/comparison.json"
done
```
