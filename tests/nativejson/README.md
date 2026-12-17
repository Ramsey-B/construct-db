# Retired experiment evidence

The Doris implementation was removed on 2026-10-10 at the user's request.
This directory contains historical evidence and data fixtures only: no Go module,
backend, worker, SQL layout, Dockerfile or Compose deployment remains.

[Retirement inventory](retirement-2026-10-10.json) records every removed path and
checksum and the external temporary recovery archive. Measurements, including
failures, remain unchanged. They are not qualification of the current backend.

The JSON question/relationship suites in `testdata/` are retained for the shared
query evaluation work. [Exact raw seed records](testdata/pipeline-seed-v1.json)
preserve the original pipeline dataset, scopes and relationship definitions.
Historical unsupported expectations describe that earlier feature set, not a
permanent restriction on the current product.

See [current status](../../STATUS.md) and [the sole roadmap](../../ROADMAP.md).
