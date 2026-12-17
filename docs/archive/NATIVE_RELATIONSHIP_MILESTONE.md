> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Discovered relationships → approved catalog → exact native data

2026-09-30 local work session. Native qualification adapter only; no public API
cutover, new service, vector database, embedding pipeline or model upgrade.
The [mission milestone](PRODUCT_MILESTONE.md) remains incomplete.

Continuation: [schema-informed field navigation](NATIVE_FIELD_BINDINGS.md) fixes
the original array-discovery failures and an unrelated-field metadata scan.
It retains new model failures and growth/ambiguity checks; the live gates still
do not qualify general accuracy or scale. Results below describe the earlier run.

## What is now connected

The existing Go authority worker can periodically refresh evidence for enrolled
tenant/collection pairs. It rebuilds from current visible native records, including
replacement/deletion effects, instead of merging an endless append-only sketch.
Typed scalar digests are compared in memory; samples/raw values do not enter the
model context or the persisted evidence. Candidate receipts expose sampled row
counts, observed distinct counts, directional overlap and target uniqueness.

Candidate thresholds are deliberately provisional: at least eight distinct values
per field, source distinct-value containment ≥0.8 and target observed uniqueness
≥0.95. Repeated source values are allowed for many-to-one hypotheses. Boolean,
array, mixed-type and low-distinctness status fields do not produce mappings.
Integer and string values do not coerce. Unrelated decimal fields do not prevent
discovery of eligible keys. Nested scalar paths work; array-element keys and
compound/transformed inference are not implemented.

Approval takes the candidate ID, expected evidence fingerprint, intended meaning
and expected revision—not handwritten field pairs. The model cannot approve a
candidate. Approval materializes the inferred pair as a trusted declaration.
`AskDiscovered(..., nil, question)` retrieves approved mappings itself. Unapproved
or ambiguous mappings refuse. Native type/coverage/array/compiler checks still
apply; approved sampled uniqueness is NOT a uniqueness constraint on the database.
Later sample refreshes do not silently alter approved semantics.

Approval/revocation use persistent CAS revisions and pair epochs. Revoke/reapprove
ABA during planning invalidates the answer after execution. A transaction-scoped
lock serializes refresh publication for one pair; background refresh shares the
existing protected admission budget. Failed refreshes leave the prior successful
receipt with its original timestamp, not a fabricated fresh success.

Natural entity terms now search the complete union of exact collection names and
description postings. A physical-name match never shadows a conflicting semantic
match. Missing description terms have epoch zero, so transient additions/removals
also invalidate in-flight answers. Existing explicit name/field/description lookup
contracts remain available. No ranked top-k omission is introduced.

## Configuration and adapter methods

In the existing `compose.authority.yaml` worker overlay:

```dotenv
NATIVE_RELATIONSHIP_SCOPES=[{"tenant":"demo","left":"inventory_x","right":"directory_y"}]
NATIVE_RELATIONSHIP_REFRESH_SECONDS=60
```

Enrollment enables an immediate pass and then autonomous periodic passes. The
interval is 30 seconds–24 hours; at most 16 unique directed scopes per worker.
The reverse direction is a separate enrollment. Namespaces must already be
provisioned and catalog-complete. No automatic global collection-pair search.

| Go adapter operation | Contract |
| --- | --- |
| `RunRelationshipDiscovery(ctx, scopes, interval, onError)` | Existing worker's automatic refresh loop; stops on cancellation. |
| `RelationshipCandidates(ctx, scope)` | Latest successful receipt and refresh timestamp. |
| `ApproveRelationship(ctx, tenant, id, fingerprint, description, expected)` | Trusted approval/edit; expected zero creates, later calls require revision. |
| `RevokeRelationship(ctx, tenant, id, expected)` | Tombstones the approval and increments revision/epoch. |
| `ApprovedRelationships(ctx, tenant, collections)` | Bounded complete active set for one pair, plus epoch. |
| `AskDiscovered(ctx, tenant, nil, question)` | Loads approved relationships without caller-supplied join definitions. |

These are implemented Go contracts, not newly exposed HTTP endpoints. The existing
public endpoint migration must retain these authority and concurrency guarantees.

## Evidence

The fixture has two differently shaped domains in one tenant: flat string keys
and nested integer keys; each has 256 source records and 16 targets. All writes
use the authority path. Each discovery sample sees only 128 sources, while exact
counts, sums and returned records use the complete 256-record population.

The deterministic integration checks ten original queries: forward/reverse
parent-distinct counts, integer sums, exact raw bytes and same-element array
filters with duplicate and split-element traps. It then applies replacements and
deletions on both sides, waits for the automatic timer (no manual refresh), and
checks two updated counts. It also tests unapproved execution, wrong-tenant and
stale-evidence approvals, stale revocations, revoke/reapprove ABA, conflicting
name/description matches and previously absent description-posting ABA.

The first attempt passed the ten initial queries but failed on an invalid test
tombstone payload; the fixture was corrected to the existing valid-JSON contract.
The second race-enabled integration passed all twelve exact queries in 47.903 s.
Both attempts are retained. The final default module race suite passes (21.145 s)
and `go vet` passes. The final combined race-enabled native regression passes:
collection/description checks in 58.56 s and the relationship milestone in 44.77 s
(104.683 s total). This includes the new entity-union and negative-posting ABA
checks, with all twelve relationship query results exact. These deterministic
passes do not override the failed live-model gate below.

### Actual-model checks, not scripted accuracy

Ten agent-authored questions were fixed before the first hosted run: eight
supported queries and two negative cases. Only synthetic questions, bounded schema
cards, approved relationships and scoped descriptions were sent to the existing
`gpt-4.1-mini` configuration (reported `gpt-4.1-mini-2025-04-14`). No raw records,
tenant IDs, expected answers or manually supplied join pairs were sent. Each run
has a hard 48-call ceiling; no per-question automatic retries or model upgrade.

| Run | Supported exact / 8 | Correct negative / 2 | Wrong accepted | API calls |
| --- | ---: | ---: | ---: | ---: |
| Initial | 0 | 1 | 0 | 10 |
| Entity union lookup | 5 | 2 | 0 | 21 |
| Root-population instruction clarification | 6 | 2 | 0 | 23 |

All three strict live gates **failed** and are preserved, not averaged or replaced
with the best score. Final failures still add `apps` or `apps name`/`apps version`
as collection hints. They refuse before execution; scripted array execution is
exact. This isolates the next product bug to schema navigation rather than
native join/array execution. Six exact answers plus two supported-query refusals
is not “100% accurate.” Reusing failures makes this development/regression data,
not an independent holdout. Broader accuracy and repeatability remain unqualified.

OpenAI Docs informed the separation of task-specific exact-result checks from
model behavior, and the insistence on retaining failed development runs; see
[official evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices).
No external evaluation service or LLM judge was added.

Reports are in [measurements](../../tests/nativejson/testdata/measurements), named
`native-relationship-milestone-*`, `native-relationship-model-v1/v2/v3` and
`native-relationship-discovery-regression-*`. Run locally with:

```sh
cd tests/nativejson
DORIS_RELATIONSHIPS=1 go test -race . -run '^TestNativeRelationshipMilestone$' -count=1 -v
```

`DORIS_RELATIONSHIP_MODEL=1` additionally enables the same frozen hosted suite using
the existing selected planner environment. It is intentionally a failing gate
until supported availability and both negative outcomes pass. Reports can be
saved with `NATIVE_RELATIONSHIP_REPORT`; credentials are never included.

## Scale limits—do not extrapolate this test

The receipt represents a deterministic record-ID-prefix sample, not a uniform
sample, population cardinality, complete overlap or proof of semantic meaning.
128 independent record samples can miss a real high-cardinality join entirely.
A negative unit control explicitly captures that defect. More hardware alone
does not repair sampling recall. This source must be replaced/qualified before
claiming autonomous relationship discovery at large scale.

Current caps: 128 sampled records per side plus a sentinel, 64 KiB per returned
raw record, 64 observed paths per collection, 64 proposed pairs, 16 enrolled
collection pairs per worker and eight active mappings per query pair. Ambiguous
multiple mappings refuse; the query compiler still supports one two-collection
relationship. Oversized raw records are counted as skipped; over-wide or unsafe
records fail the refresh. LIMIT bounds returned rows, not native scan/sort I/O.
Native physical work, cancellation behavior and sustained refresh costs remain
unqualified. No 50-TB, horizontal-capacity, global discovery, S3-cost or complete
JSON-query-language claim follows from this implementation.
