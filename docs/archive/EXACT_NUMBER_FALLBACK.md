> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Bounded exact-number fallback

Date: 2026-09-09

The replacement backend now has a small, generic correctness path around the
[JSON numeric extraction failure](INTEGRATION_CROSS_REFERENCE_TESTS.md#numeric-accuracy-blocker-discovered).
This is an internal Go interface, not a new HTTP endpoint or a completed planner
port. It adds no service, dependency, persistent table, or migration.

## Contract

`authority.ReadExactNumbers(ctx, tx, tenant, ids, path, limits)` accepts an explicit
candidate ID set and **one** selected path. The caller owns a pinned lake read
transaction and its deadline. It returns live record IDs, revisions, and selected
occurrences from that transaction's published snapshot. Pending PostgreSQL writes
are not overlaid; callers needing read-your-writes must first wait for publication.

- IDs are opaque and tenant-scoped; duplicates and invalid inputs are rejected.
- Paths use the existing `records.Segment` key/array distinction. Literal `*`,
  numeric object keys, dots, and slashes are not interpreted as traversal syntax.
- Each occurrence retains its complete array ordinal ancestry. Null slots are
  not compacted. Two numeric paths may only correlate through the appropriate
  common array ancestry, record ID, revision, and tenant—not value equality alone.
- Terminal missing, null, non-number, and number states remain distinct. A path
  blocked by a non-container emits `wrong-container`; an empty traversed array
  emits `empty-array`. Those have incomplete ancestry and are not element matches.
- Numeric tokens are decoded in Go with `json.Number`, never `float64`. Supported
  values are converted to exact fixed-point strings for `DECIMAL(38,18)`.
- The domain permits up to 20 integer places and 18 fractional places after
  removing insignificant zeroes. Large integer IDs such as `9007199254740993`
  remain exact. Values such as `1e-19` and `1e20` are unsupported, not rounded.
- Any unsupported number **at the selected path anywhere in the candidate set**
  fails the entire call with `ErrExactNumericRange`. An unsupported value in an
  unrelated field does not poison this path. Non-numeric values are not coerced.
- `records.ProjectExactNumbers` is the lower-level pure projection helper. It
  retains unsupported tokens as explicitly marked cells; callers must not drop
  those cells and claim exact coverage. The authority wrapper enforces rejection.
- Missing/deleted IDs are absent from the returned record list. Callers must
  compare requested and returned IDs when missing evidence matters. An absent
  record is not proof of a negative predicate or an empty upstream inventory.

Parameter numbers must also pass `records.ExactDecimal` before SQL comparison.
The architecture test demonstrates an ephemeral JSON envelope containing exact
**string** values, safely cast to DECIMAL and correlated with raw string context
using full array ancestry. Raw numeric extraction must not be substituted there.
This does not qualify aggregates: overflow, accumulator types, division/rounding,
and result serialization require separate contracts and tests.

## Bounds and scale

Required limits have hard ceilings of 1,000 requested records, 8 MiB selected raw
payload, and 100,000 emitted occurrences. Applications should usually set smaller
budgets. The serialized output has the same byte ceiling, counted separately from
input. Input JSON also obeys the existing depth/node/ambiguity validation rules.
Exceeding any budget returns an error and **no partial answer**.

A same-snapshot count/byte preflight runs before fetching payloads. It is not a
physical scan bound: finding selected IDs and measuring their payloads may still
read substantial Parquet data without an appropriate physical layout. Go decoding
and validation also allocate more heap than the input byte count. These are work
guards, not proof of bounded I/O, total memory, latency, or concurrency capacity.
[Query sessions](SMART_METADATA_AND_PROJECTIONS.md) now add shared counters and a
whole-session deadline above bounded reader operations, plus temporary selective
typed projection reuse. The low-level standalone fallback still requires callers
to enforce their overall request budget. Global admission/physical scan limits
and durable adaptive projections remain separate work.

Use this path after a small candidate set has been resolved. Do not chunk an
unbounded full-dataset query through it and call that scalable. Do not derive the
candidate set with a lossy numeric prefilter: excluded true matches cannot be
recovered by exact evaluation afterward. Likewise, projection errors cannot be
converted into empty results, skipped records, or an apparently exact count.

The production direction remains selective typed projections, revision/snapshot
coverage metadata, automatic workload-based promotion, and server-enforced query
budgets. A universal per-leaf EAV index or a second full numeric document copy is
not introduced by this fallback. Authentication/tenant authorization must wrap the
internal interface before it becomes user-facing.

## Verification

Unit tests cover exact decimal boundaries, exponent spellings, invalid numbers,
unsupported precision/range, heterogeneous nested arrays, scalar roots, literal
keys, duplicate keys, invalid Unicode, and all-or-nothing budget failures.

`TestAuthorityExactNumbers` runs against isolated PostgreSQL/DuckLake/MinIO and
checks adjacent decimals, same-element nested-array correlation, safe typed casts,
range rejection, byte/cell limits, missing IDs, duplicate IDs, replacement,
explicit deletion, tenant isolation, and pinned-snapshot consistency. Existing
publication/crash and cross-reference tests remain separate regression gates.

Recorded result: the final Compose architecture suite passed, including all seven
signal-kill recovery boundaries, all fifteen integration question cases, and the
new fallback tests. The original laboratory fixture now reports a successful
bounded exact fallback alongside its still-false raw extraction capability.
The full host race suite passed; focused race tests and vet rechecked the final
edits. See the [qualification record](../../testdata/measurements/exact-number-fallback.json)
and [Docker regression log](../../testdata/measurements/exact-number-fallback.log).

```sh
go test ./internal/records -run '^(TestExactDecimal|TestProjectExactNumbers)' -count=1
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm probe \
  -test.run '^TestAuthorityExactNumbers$' -test.v -test.timeout=90s
```

Passing this gate establishes a supported bounded numeric execution route. It
does **not** make raw JSON extraction lossless, migrate `/v1`, demonstrate LLM
planning, or establish 50-TB readiness.
