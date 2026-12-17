# Where record and sum reads spend time

[Individual requests](reads.json) are outside the scored comparison.
The two retained arms have 345 and 5,520 HTTP records. Each capture runs
a sum, followed by 10 sum and 10 selective record requests on that pin.
The replay validates every result against a Go traversal. The medians here
exclude the first request of each mode. Those observations remain in the file.

With the writer stopped and a new reader on each completed baseline warehouse,
the first selective read took 129 GETs and 502,025 bytes at the smaller size,
168 GETs and 1,218,736 bytes at the larger size. These are MinIO API counters
for the whole isolated bucket. The sum that acquired the pin had already
loaded the data used by the repeated sums. The warm medians follow.

| Volume and mode | HTTP ms | Before engine excluding posting lookups ms | Posting lookups ms | Matching ms | GET | HEAD | Sent bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1× sum | 32.0 | 5.9 | 0 | 9.9 | 0 | 18 | 0 |
| 16× sum | 32.6 | 6.0 | 0 | 9.7 | 0 | 14 | 0 |
| 1× records | 89.1 | 8.9 | 55.6 | 15.6 | 0 | 23 | 0 |
| 16× records | 95.8 | 8.4 | 67.5 | 16.1 | 0 | 13 | 0 |

The pre-engine interval includes HTTP handling, cursor authority, schema
binding, compilation and execution enrollment. Timings omit other work such
as manifest resolution and cleanup. Posting time includes the seed and
join lookups only. GET counts are requests and may include range reads.

A second replay used two other disposable fixture pairs, each after a fifth
five-operation burst and before preparation finished. The local writer ran
without Spark. Per-read bucket traffic cannot be separated from the writer.
The original image (fresh) spent 4.1 and 3.9 ms checking inputs on the
small sum and records reads, 21.7 and 20.9 ms on growth. The new image
(after) measured 3.7 and 3.6 ms on small, 20.4 and 20.9 ms on growth.
No cursor switched to prepared files during these short observations.
There is little evidence of an isolated hashing win. Separate warehouses,
background work and variable file layouts preclude causal timing claims.
The three-arm comparison is the decision test.

Reproduce with TestRetainedReadWork as described in the [harness guide](../../README.md).
Match query_trace sequence 2 onward to zero-based turns. The initial capture
is sequence 1. The refresh count is the number of cursor_prepared events.

The extended test holds the same pin until the schema, projection and field
queues clear, then repeats both modes. The first setup read saw restoration
writes still pending. A subsequent attempt timed out waiting for unrelated
Spark-dependent count and membership queues on the isolated writer. The
diagnostic now verifies restoration with write receipts and waits for only
the three relevant queues. This does not change the scored run's five queues.
Both arms passed 22 reads each. All three sources on the small arm and two
on growth adopted exact publications. The record requests spent 190.1 and
127.3 ms in index lookups, versus 15.1 and 26.3 ms in matching. See the
last two trace events per arm in the handoff files.
