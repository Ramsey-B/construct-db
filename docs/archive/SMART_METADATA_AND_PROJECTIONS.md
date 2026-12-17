> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Evidence-aware metadata and selective query projections

Distributed-candidate follow-up: [bounded collection profiling](COLLECTION_PROFILING.md)
adds storage-independent structural/cardinality evidence with real pinned Iceberg
slice tests. The session APIs and DuckDB reference limits below are not implicitly
ported; persistent aggregation and generic collection writes remain separate work.

Build-boundary update: direct session entry now requires the explicit
`authority_reference` test build. Normal readers use the supervised typed protocol;
see [reader-path enforcement](READER_PATH_ENFORCEMENT.md). The session semantics and
reference-test evidence below are unchanged.

Date: 2026-09-09

Status: implemented bounded reader-side slice. No new service, dependency, lake
schema migration, connector or model call. The running `/v1` app is unchanged.
“Environment” here means the ingested data and its source context, not inspecting
local secrets or environment variables to invent domain knowledge.

Follow-up: [durable projection learning](DURABLE_PROJECTION_LEARNING.md) now adds
an opt-in PostgreSQL/lake extension and automatic supervised promotion for bounded
record sets. This document still describes the base reader/session behavior;
the follow-up distinguishes implemented durable safeguards from the broader
production-learning roadmap below.

## Implemented interface

`authority.OpenQuerySession(ctx, privateReaderDB, tenant, budget)` owns a pinned
lake transaction, one overall deadline, and cumulative work accounting. These
are internal Go methods, not endpoints exposed to a user or model.

| Operation | Result and boundary |
| --- | --- |
| `Inspect(recordIDs)` | Automatically inferred paths, types, record presence, occurrence counts, unsupported decimal counts and array-parent field IDs; includes snapshot, exact record-set scope and missing IDs. |
| `InspectSelector(metadata)` | Bounded, exhaustive-as-published selection by exact top-level metadata strings. Fails on excessive membership; does not assert complete upstream ingestion. Learning-enabled readers may reuse a coverage-validated catalog. |
| `NumericMatches(scopeID, fieldID, operator, number)` | Automatically builds a **temporary typed projection of that requested field** on first use and reuses it for later filters in the same snapshot. Returns record revisions and complete array ordinals. |
| `AssessKeys(leftScope, rightScope, fieldPairs)` | Overlap, distinctness, missing/non-key coverage and target fanout for a proposed mapping. Explicit scalar compound mappings are supported. Never authorizes a join. |
| `Usage()` / `Close()` | Report cumulative counters; cancel/roll back the transaction and its temporary projections. |

`Inspect` reuses the existing structural profiler without constructing its old
all-number companion. It needs no supplied JSON schema. No scalar example values
are emitted in field cards or relationship reports. Field names themselves may
still be sensitive or adversarial text and must be treated as data.

An explicit ID set is **not** a discovered structural cohort: the legacy cohort
slot is left empty and scope provenance lives on the enclosing evidence object.
Collection coverage is always unknown, even if every requested ID was found and
every field in those records was profiled. A field's record presence does not
establish its presence in every array element; occurrence/type counts are separate.

Snapshot identity binds the catalog, tenant and published sequence. It is not a
GC lease or durable time-travel API. Evidence/projections are reusable only in the
owning transaction. Fresh sessions re-read publication state. Pending authority
writes are not overlaid; wait for publication for read-your-writes.

### Numeric execution

Local temporary tables contain record ID, revision, full ordinal list, state and
`DECIMAL(38,18)`. Numbers come from lossless Go parsing and cross the JSON envelope
as strings. Unsupported precision/range is rejected. Raw JSON numeric extraction
remains unsafe and is never substituted as the source of typed values.

Only requested paths are materialized. Repeated filters reuse the typed relation
without repeat raw parsing/materialization. Close removes it through rollback.
This is **query-local reuse**, not a persistent adaptive index.

Operators are allowlisted: `eq`, `ne`, `lt`, `lte`, `gt`, `gte`. They compare numeric
occurrences only. `ne` is numeric inequality, not logical negation including
null/missing/string values. Results are element evidence, not implicit distinct
record counts. Multiple predicates still require same-array/ordinal correlation;
this is not a complete boolean/string/join planner. Missing requested records or
incomplete profiling prevent numeric execution rather than yielding a partial
answer presented as complete.

## Relationship evidence, not confident guessing

Equality is exact and type-sensitive within caller-selected scopes. Number `1`
and string `"1"` differ. No implicit case folding, fuzzy matching, hostname
normalization or concatenated-key guessing is applied.

- Booleans, null, missing fields, empty strings, objects and arrays are not scalar
  relationship keys. Array relationships require a separate ancestry contract.
- Common status values and low-diversity fields cannot become candidates merely
  because they overlap. The conservative heuristic requires four distinct shared
  keys and four distinct target keys.
- Repeated target keys produce `ambiguous`, including unreferenced duplicates.
  Duplicate sample record IDs are rejected instead of inflating support.
- A candidate also needs complete key presence in both samples and at least 80%
  source-record overlap. Counts remain visible; thresholds are a reproducible
  prioritization policy, **not a calibrated confidence probability**.
- Account-plus-ID may remove ambiguity that ID alone cannot. Compound mappings
  are explicitly supplied; equality covers every component. At most four scalar
  component pairs are supported. Arrays are rejected until semantics are specified.
- All reports have `executable: false`, including perfect sample matches.
  Namespace collisions, sampling bias, stale observations and accidental shared
  identifiers can still make a statistically attractive candidate wrong.

The implementation assesses proposed mappings. It does not enumerate all field
pairs, confirm semantic identity, or execute inferred joins. Field cards provide
the groundwork for bounded candidate discovery. No metadata decision increases
budgets or creates a privileged SQL path.

## Shared query budgets

Defaults/hard ceilings; server callers may choose smaller values:

| Counter | Ceiling |
| --- | --- |
| Loaded records across scopes | 1,000 |
| Loaded raw payload bytes | 8 MiB |
| Cumulative admitted payload-processing bytes | 32 MiB |
| Profiled/projected occurrences | 100,000 |
| Cumulative returned JSON bytes | 2 MiB |
| Cumulative projection-envelope bytes | 8 MiB |
| Operations / scopes / projections | 64 / 16 / 8 |
| Whole-session deadline | 30 seconds default; at most 60 seconds |

Different overlapping scopes are charged again. Identical scope inspection can
reuse cached data but still spends an operation and response bytes. Relationship
assessment and new projections spend processing bytes. Failed work is not refunded.
Concurrent callers share serialized counters. Exhaustion stays terminal, even on
cache hits. Returned evidence cannot mutate cached metadata.

These counters do **not** bound physical Parquet I/O, total heap/RSS, native spill
or CPU directly. The raw-byte preflight may itself scan large files. They do not
provide cross-session/tenant admission: the future request owner must prevent a
model from opening new sessions to reset allowances. Global admission, physical
scan/spill limits and selective storage layout remain production gates. This is
not a 50-TB or thousand-user capacity qualification.

## Plan for durable, autonomous learning

Keep four evidence classes separate in the persistent catalog:

1. **Observed:** types, presence, ancestry, distributions and overlap, with source
   scope, snapshot/prefix, sample selection and coverage—not guessed business facts.
2. **Suggested:** relationship hypotheses and machine-written descriptions, with
   reasons, contradictions and proposer/version. Hints, never trusted instructions.
3. **Declared:** user descriptions and relationship contracts with stable tenant,
   source/account/collection/field selectors, identity namespaces, all compound
   components, cardinality and any normalization rules. Ephemeral query scope IDs
   are not durable description selectors.
4. **Validated for execution:** independently checked declared contracts with
   required coverage and current revision/snapshot compatibility. Declarations do
   not waive duplicate-key, type, authorization or budget checks.

Candidate discovery should use bounded scoped field inventories and prioritize
type-compatible, high-information fields. Measure support **and contradictions**;
do not compare all fields/all values pairwise across the lake. Unknown coverage
is not proof that no relationship exists. Persist minimal bounded summaries, not
raw matching values or low-entropy value hashes in planner-facing cards.

Natural-language descriptions help retrieve applicable fields. Keep author,
scope, version and review state distinct from observed facts. Optional exploring
agents may propose descriptions/contracts but cannot overwrite user entries,
validate their own claims, expand access or execute arbitrary SQL. Preserve
conflicting descriptions rather than silently choosing one.

The durable learning roadmap is:

- Bounded workload tracking keyed by tenant, stable data scope and structural
  path, not literal values or guessed domain names. Separate successful verified
  execution from failed/proposed model queries.
- An automatic reconciler weighing repeat demand, avoided work, selectivity,
  storage cost, update churn and rebuild cost. Popularity alone is insufficient.
  Require a stability window, cooldown and per-tenant/global budgets.
- Versioned selective Parquet projections with exact domain, full ancestry and
  source revision/prefix coverage manifests. Partial/stale coverage must use a
  bounded exact fallback or reject; never silently exclude uncovered records.
- Atomic publication/replay for replacement/delete, reader leases, retention and
  bounded rebuild/retirement. Retract eligibility when facts or contracts change.
- Oracle comparisons of accelerated/fallback answers through updates, including
  false relationships, account collisions and conflicting source observations.

The base session demonstrates automatic **local** materialization and reuse.
The follow-up implements bounded stable-demand reconciliation, manifests, exact
revision coverage, replacement fallback/rebuild and idle retirement through the
existing fenced publisher. Broad scopes, physical storage reclamation, catalog
publication and planner integration remain unfinished.

## Verification

Unit tests cover inference order independence, heterogeneous arrays, unsupported
numbers, suppression of scalar examples, low-diversity/boolean fields, typed keys,
tiny samples, missing keys, compound tuples and unreferenced target duplicates.

`TestAuthorityQuerySession*` checks actual local typed tables/reuse, array ancestry,
scoped field cards and compound evidence, caller-mutation isolation, replacement,
deletion, tenants, pinned/fresh snapshots, temporary-table cleanup, numeric range,
cumulative budgets, concurrent callers and cancellation. Existing crash/publication
and cross-reference tests remain regression gates. No model behavior is claimed.

Recorded validation: the full Go race suite and changed-package vet passed. The
final Compose architecture suite passed, including the new reader tests, eleven
budget/cancellation subcases, all seven crash-recovery boundaries, and all fifteen
integration question cases. The Docker binary is not race-instrumented; host race
tests skip Compose-only operations. See the [qualification record](../../testdata/measurements/smart-metadata-query-session.json)
and [regression log](../../testdata/measurements/smart-metadata-query-session.log).

```sh
go test ./internal/records -run '^(TestInferSample|TestRelationshipEvidence)' -count=1
docker compose -f tests/architecture/compose.yaml build probe
docker compose -f tests/architecture/compose.yaml run --rm probe \
  -test.run '^TestAuthorityQuerySession' -test.v -test.timeout=120s
```
