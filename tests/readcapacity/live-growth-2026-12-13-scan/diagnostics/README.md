# Same-warehouse comparison

The [original diagnostic](../../live-growth-2026-12-13-readwork/diagnostics/README.md)
and [new replay](reads.json) used the same two completed warehouses, isolated
MinIO, stopped writer and a newly started reader per warehouse. Each pin
capture already ran a sum. All 40 repeated responses matched the independent
JSON traversal on each build. Medians exclude the first read per mode.
No live model was used in these measurements.

| Measure | 1× original | 1× new | 16× original | 16× new |
| --- | ---: | ---: | ---: | ---: |
| Sum median ms | 32.0 | 30.3 | 32.6 | 30.4 |
| Selective records median ms | 89.1 | 34.1 | 95.8 | 34.7 |
| First selective GETs | 129 | 19 | 168 | 9 |
| First selective HEADs | 23 | 19 | 13 | 15 |
| First selective bytes sent | 502,025 | 93,282 | 1,218,736 | 252,699 |

Both prepared graphs qualify for direct scan. No posting lookups occurred
on the new replay. Warm medians on both builds used zero GETs, so they
measure the effect of skipping index and control work on warmed data.
First-read counts include range requests. These small graphs cannot establish
pruning for larger or fragmented sources.
