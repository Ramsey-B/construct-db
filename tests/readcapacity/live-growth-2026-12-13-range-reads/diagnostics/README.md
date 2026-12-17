# Parquet request timing on a retained source

The question was whether serialized reads explained the previous
[large throughput miss](../../live-growth-2026-12-13-planning/assessment.json).
This screen ran the production reader on the unchanged 5,767,168-record
source with the same 512 MiB, one CPU, 128 MiB DuckDB buffer pool, one
thread and 1 GiB spill allowance per reader. MinIO used two CPUs. Each
process ran one sum then one grouped query, with fresh protected captures,
the frozen source proof and independent answer checks. No concurrent API
or Spark workload ran in this screen. All 32 queries passed the answer
and source checks. Use the parent comparison for capacity decisions.

| Two simultaneous readers, first reader shown | Sum seconds | Group seconds | Sum GETs | Sum MB | Sum HTTP ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Previous build](baseline-2-1.log) | 9.55 | 10.17 | 4,139 | 313.14 | 5,761 |
| [Disable external file cache](no_cache-2-1.log) | 11.30 | 11.90 | 5,883 | 294.70 | 7,294 |
| [Prefetch all Parquet](prefetch-2-1.log) | 9.59 | 10.17 | 4,135 | 313.12 | 5,873 |
| [Use curl](curl-2-1.log) | 9.81 | 10.55 | 4,143 | 313.16 | 6,051 |
| [Download files under 1 MiB](small-2-1.log) | 9.60 | 10.24 | 4,135 | 313.12 | 5,972 |
| [Disable filter pushdown](postfilter-2-1.log) | 7.05 | 7.87 | 2,450 | 375.30 | 3,764 |
| [Group scope checks only](grouped-2-1.log) | 6.97 | 7.61 | 2,342 | 370.05 | 3,655 |

The matching second-reader logs end in `-2-2.log`. The second reader's
sum fell from [9.56](baseline-2-2.log) to [6.98 seconds](grouped-2-2.log).
Its small ranges fell from 2,911 to 1,117. The scope comparison preserves
the tenant, collection and live-row predicates. No optimizer setting
changes in production. Reading across gaps adds about 18% in bytes here.
Workloads limited by bandwidth may see a different tradeoff.

## Measurement method

The temporary diagnostic used the [capacity worker](../../../../internal/lakerecords/query_external_capacity_test.go)
with a two-query loop. Before the existing meter cleared the DuckDB HTTP
logs, it aggregated `duckdb_logs_parsed('HTTP')` on the execution connection.
`http_ms` sums request.duration_ms including HEADs. Compare that to the
monotonic query time with caution. The HTTP fields have millisecond
granularity and include client work. The probe itself adds accounting
overhead. No raw requests or response headers were saved.

The probe compared request starts with the preceding log timestamp in
start order. It observed no overlap within either baseline process.
Range lengths and gaps came from Content-Range, sorted by start offset
within a hashed URL. Small ranges are under 16 KiB. The optional size bins
round file bytes up in 256 KiB increments. Only the three manifests fit
under 1 MiB. The [single-reader grouped log](grouped-1-1.log) contains a
wall-clock discontinuity on its second query, so its HTTP times are
excluded. Neither single-reader probe contributes to the table.
