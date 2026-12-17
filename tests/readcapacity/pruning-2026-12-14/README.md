# Isolated selective read result, December 14

**PASS** under the [fixed local protocol](../pruning-protocol.json).
[Comparison](comparison.json) contains the medians. Each of three pairs
started fresh reader containers against the completed
[two](../live-growth-2026-12-13-range-reads/two/report.json) and
[growth](../live-growth-2026-12-13-range-reads/growth/report.json) warehouses.
The four write bursts were already visible. No concurrent writer, Spark job
or independent large scan was running. The reader had one CPU and 1 GiB.
MinIO had one CPU and 512 MiB. PostgreSQL had half a CPU and 512 MiB.

The same three-way compound array query joined items to owners and active
groups and selected bucket0. The three participating collections grew from
296 to 4,736 records within estates of 345 and 5,520 records. All **24**
answers matched the same 41 IDs and original JSON bytes. Each answer also
matched that warehouse's three expected sources. The Go traversal provided
the oracle. This test used a structured query with no inference.

| First data request, medians of three | Small | 16× | Ratio |
| --- | ---: | ---: | ---: |
| Distinct objects touched by GET or HEAD | 36 | 47 | 1.31× |
| Distinct Parquet objects touched | 25 | 31 | 1.24× |
| GET requests | 39 | 68 | 1.74× |
| HTTP 206 responses | 29 | 53 | 1.83× |
| HEAD requests | 35 | 35 | 1.00× |
| Bytes sent by MinIO | 253,875 | 499,230 | 1.97× |
| Reader CPU seconds | 0.407 | 0.415 | 1.02× |
| Reader, MinIO and PostgreSQL CPU seconds | 0.533 | 0.545 | 1.02× |
| HTTP latency | 419 ms | 407 ms | 0.97× |

The first request acquired its snapshot directly in records mode. No sum
ran first. The reader process was new. OS and storage caches could persist.
The three repeats per reader used the same pin. All repeats made 19 HEADs
and zero GETs. Median repeat latency was 41 and 45 ms respectively.

MinIO trace events were bracketed by two distinct HEAD requests outside
the resource window. GET and HEAD counts reconciled against independent
server counters. Only aggregate work was retained. CPU includes the three
services' background work inside the window. Metadata binding before the
request and closing the snapshot afterward were excluded.

The measured request growth stayed under the 4× budget on both endpoints.
Two sizes cannot establish an asymptotic bound. This comparison measures
total work for the selective query, including snapshot acquisition. It
does not determine which individual pruning mechanism saved those reads.
See [replay instructions](../README.md#isolated-selective-reads).
