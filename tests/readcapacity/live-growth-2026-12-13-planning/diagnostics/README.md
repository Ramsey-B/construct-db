# Model retry across a write burst

The [HTTP regression](../../planning_snapshot_test.go) runs against a
completed disposable warehouse with a local DuckDB publisher. It uses
the second live question and the real HTTP provider retry path. The
response body is scripted. The model receives no hosted requests.
See the [replay instructions](../../README.md#live-questions-under-writes-and-catalog-growth).

| Reader | At planning | After five writes | Returned | Original plan, sources and count |
| --- | ---: | ---: | ---: | --- |
| [Previous, small](pin-before-two.log) | 137 | 96 | 96 | Fail on sources and count |
| [Updated, small](pin-after-two.log) | 137 | 96 | 137 | Pass |
| [Updated, 16×](pin-after-growth.log) | 2,057 | 2,016 | 2,057 | Pass |

Both snapshots are checked against independent fixture data. The larger
test crosses the same two counts as the previous hosted failure in the
opposite direction. Writers completed before the relay released the retry.
These checks measure correctness only. The separate [PostgreSQL test](pin-pg.log)
uses controlled head changes to check incremental discovery, missing and
released sources, cleanup and retained child protection.
