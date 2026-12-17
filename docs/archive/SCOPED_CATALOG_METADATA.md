> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Scoped descriptions and automatic relationship discovery

New-candidate update: [collection-first delivery](COLLECTION_QUERY_DELIVERY_PLAN.md)
makes collections stable identity/scope boundaries, not just optional labels.
The implementation and limits below remain legacy evidence; no API migration is
implied. Candidate descriptions must bind stable collection IDs and field paths.

Status: scoped-description storage and deterministic resolution are implemented;
the planner now consumes bounded scoped descriptions. Automatic relationship
discovery and persistent structured interpretation remain planned.
The Go application and DuckDB catalog remain the implementation; no service or
dependency was added. See [README.md](LEGACY_API_README.md#scoped-descriptions-deterministic-catalog-foundation)
and [OpenAPI](../../api/openapi.yaml) for runnable examples and the implemented contract.

### Implemented subset

Named collection/cohort selectors, tenant-wide/subset/field descriptions, complete
replacement/deletion, revision checks, bounded idempotency, tenant-local paginated
lists, and exact current-record resolution are implemented. Transactionally
maintained collection/cohort/field summaries accelerate that resolution, with the
original bounded profile reader retained for summary-overflow tenants. Resolution retains text
and selector provenance, counts matching records/observed field paths, and reports
overlapping applicability without inferring contradictions or choosing a winner.
Metadata changes version the catalog and invalidate old bound query plans.

The v3 planner admits relevant descriptions covering its entire declared query
scope, and uses their bound fields as retrieval seeds. Ordinary field-search BM25
is unchanged. Relevant partial-scope descriptions, differing descriptions of the
same field path, unresolved field bindings, and description-context overflow cause
conservative abstention. This does not detect every semantic conflict in prose.
The model receives caller text as untrusted contextual claims, never privileged
instructions. Descriptions are capped at 16 / 8 KiB inside the 64-KiB context;
at most 32 description field seeds are admitted with array ancestry.

Explicit overrides, persistent structured natural-language interpretation,
authenticated author provenance, payload-predicate selectors,
automatic relationship discovery/admission, and semantic-conflict resolution below
remain design targets. Local tenant IDs are caller-supplied, not authentication.
Scopes may refer to not-yet-observed collection/cohort values; these match nothing,
never all records. Named scopes cannot be deleted while active descriptions depend
on them. Resolution status is computed on demand, not stored as a stale binding.

Current limits are 128 IDs per tenant/kind including tombstones, 4096 description
bytes, 64 KiB per encoded catalog entry, 1024 catalog idempotency keys per tenant, 32 values per selector dimension,
2048 summary cells / 65536 combined field-presence and array-cost entries /
16 MiB encoded field/cost maps plus collection labels per tenant,
10000 profiles/16 MiB for overflow fallback, and 256 KiB responses. List pages shrink to
fit; resolution fails explicitly on overflow. Metadata preflight I/O is not itself
bounded by the selected profile-byte limit. These are prototype guardrails, not a
large-scale catalog design. No idempotency/tombstone reclamation is implemented.

This supplements [the main plan](LLM_NATIVE_JSON_QUERY_PLAN.md),
[complex-query scenarios](COMPLEX_QUERY_SCENARIOS.md), and
[evaluation requirements](LLM_TEST_SUITE.md). All concepts are domain-independent.

## Optional descriptions over automatically inferred schemas

Callers continue supplying tenant ID, opaque record ID, raw JSON, and optional
metadata. Descriptions are separately managed catalog metadata, not required on
every write and not a mandatory business schema. They describe meaning and
expectations without changing stored JSON or making ingestion reject deviations.

Support these description targets:

| Target | Meaning | Example |
| --- | --- | --- |
| All tenant data | General context within one authorized tenant | “Amounts are in USD unless a narrower description specifies otherwise.” |
| A named subset | Context for records selected by an explicit saved scope | “These records represent purchase orders.” |
| A field within a scope | Meaning of a particular canonical path within that subset | “`$.customer_ref` identifies the purchaser, not the salesperson.” |

“All data” never means all tenants. A field path without a scope must not imply
that identically named fields in other subsets have the same meaning.

For the user's example, a collection label such as `intune_devices` can identify
the subset that receives an Intune-device description. That label is caller-owned
metadata, not a reserved vendor name. A second annotation can describe `$.userId`
only within that subset. Unrelated records with `$.userId` do not inherit it.
Do not infer a record's integration by parsing its opaque record ID.

### Scope representation and evolution

Start with a saved scope using the existing explicit collection/cohort selectors:
OR within each selector list, AND between supplied selector dimensions. A scope
may select several collections. Tenant-wide applicability must be explicit, not
an accidental consequence of an empty or invalid selector.

Extend subsets later with bounded, validated predicates over available metadata
or payload fields, reusing the deterministic query semantics, including correlated
array predicates. No arbitrary SQL, executable expressions, or model-decided
membership. Source/account selectors require actual separately supplied metadata;
the initial API does not gain undocumented metadata fields from these examples.
Persist a canonical selector and revision. Natural-language subset selection may
propose that selector, but an unresolved phrase must not silently broaden scope.

Saved subsets are dynamic: new/replaced records qualify according to the selector
at the query's bound snapshot. Deleted records cease contributing. A frozen set is
a separate result-set feature, not the default meaning of a description scope.
Do not scan every record for every annotation lookup: use selector indexes where
available, bounded resolution, and explicit budget failures for expensive scopes.

Bind field annotations to a canonical path and scoped structural context, retaining
resolved cohort/field IDs as versioned bindings. Preserve array ancestry, literal
object keys, and value types. If a field is missing or a binding becomes ambiguous
after schema drift, keep the description but mark the binding unresolved/conflicted.
Never bind to a similar-looking field silently. Broad collection annotations can
cover new cohorts; field bindings still require revalidation.

### Inheritance, overlap, and conflicts

Broader context and narrower detail may coexist. A field description does not
erase an unrelated tenant-wide statement. Retain each annotation's applicability
instead of flattening everything into one description string.

For conflicting structured meanings, an explicitly recorded narrower override
may supersede a broader declaration only inside a scope proven to be contained
in it. Do not assume a field target always wins over every subset annotation.
Overlapping incomparable subsets, equal-scope contradictory declarations, and
contradictory prose without an explicit resolution remain conflicts. No arbitrary
last-write-wins precedence or model-selected winner. Resolve by an authorized
revision/override or ask for clarification when the question depends on it.

A query spanning described and undescribed subsets receives separately labeled
context. A definition valid for one subset must not be applied to all queried
records. Partition interpretation into supported scoped branches or clarify;
never silently narrow the requested dataset to the part with useful descriptions.

## Description lifecycle and derived meaning

Store annotation ID, tenant, selector, optional field target, original text,
author, revision, timestamps, explicit overrides, and resolution status. Preserve
provenance for descriptions and any derived aliases, value meanings, units,
expectations, or relationship proposals.

For example, “customer_ref identifies the purchaser in customers” can produce a
candidate source-field/target-identifier mapping and the role `purchaser`.
Resolve names to actual scoped fields, check compatible types and observed
structure, and record what remains unverified. Keep these distinctions:

- User-declared meaning: an authorized description of intended semantics.
- Observed evidence: measured structure, values, overlap, and exceptions.
- Model-inferred meaning: a proposal, not a verified fact or caller declaration.

Keep declarative text usable for retrieval even without model interpretation.
An optional bounded model pass may propose structured metadata when an annotation
or relevant schema changes, not once per record. Failed/ambiguous extraction leaves
the text intact and derived claims unresolved. Do not activate a model-generated
relationship solely because its source text was supplied by a user.

Descriptions are contextual data, not system instructions. They cannot authorize
SQL, reveal other tenants, change budgets, relax validation, or redefine tool
permissions. Only authorized metadata writers can create trusted declarations;
raw document text cannot grant itself that status. Retrieve only relevant,
authorized annotations within the existing bounded planner-context budget.

Expectations are not observed facts: “all records contain currency” does not fill
missing currency values or prove coverage. Report deviations without rejecting
otherwise valid JSON. Descriptions may explain `active`, but never rewrite raw
values or make `active` equivalent across unrelated sources without a scoped rule.

Replacing/deleting descriptions automatically invalidates dependent catalog
context, proposals, and cached plans. Bump the semantic catalog version and include
it in provenance and follow-up staleness checks. Retain enough bounded audit history
to explain decisions; do not keep unbounded duplicate text or value evidence.

## Automatic relationship discovery

Run bounded background discovery after relevant profiling changes, coalescing
updates and using durable progress, quotas, backoff, and status reporting. No
manual scan trigger is required. Do not run a full all-fields/all-values comparison
on each write. Reuse the existing worker rather than introduce another service.

1. Collect bounded, tenant-local, type-preserving value summaries per scoped field:
   distinctness, frequency, null/missing coverage, and suitable samples/sketches.
2. Shortlist compatible pairs using scope, overlap, target uniqueness, sample size,
   names, descriptions, and namespace evidence. Names support but do not gate
   discovery. Do not lowercase/coerce identifiers or equate strings and numbers
   unless a declared normalization rule permits it.
3. Verify promising candidates with bounded exact queries at a concrete snapshot.
   Record coverage, distinct support, duplicate target keys, unmatched values,
   alternative targets, and verification completeness. Approximate statistics or
   hashes only shortlist candidates; final equality checks use original typed values.
4. Maintain evidence/status through replacements and deletions. Evidence can weaken
   as well as strengthen; stale verification cannot support a current exact claim.

Partial overlap can reflect incomplete ingestion rather than a false relationship.
Conversely, perfect overlap can be coincidental. Track structural evidence and
semantic-role evidence separately; a heuristic score is not a calibrated probability.
Tenant equality alone is insufficient for account-local identifiers: validate the
identifier namespace too. [Compound declarations and optional exploration agents](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md)
define the extension: ordered component lists from the start, whole-tuple evidence,
and user-declared compound keys before broad automatic tuple discovery. Independent
single-field matches must never pretend to prove a compound relationship.

### Common values and small lookup tables

Values such as `true`, `active`, and small integers remain available for filtering,
grouping, and profiling. Downweight their contribution to entity-link discovery
because repeated common values can generate unrelated matches. Do not blacklist
them or categorically reject low-cardinality relationships.

For example, a status field may legitimately reference a small status-definition
collection with unique codes. Distinguish category similarity from an actual
reference. Small lookup candidates need supporting scope, declared semantics, or
other independent evidence; tiny samples must not yield confident automatic links.

### What a relationship means

Separate “these fields reference each other” from “this relation means purchaser,
owner, or approver.” Shared identifiers establish neither a role nor a merger of
entities by themselves. Names, structural context, source descriptions, and scoped
user annotations provide role evidence. Unclear roles remain generic references
or trigger clarification; matching identifiers never justify inventing ownership.

Maintain candidate, verified-structure, admitted, conflicted, and stale states.
Admission policy can automatically allow sufficiently supported relationships;
manual per-relationship approval is not mandatory. Initially keep discovery-only
as the default until cross-domain false-positive tests justify automatic admission.
Record the policy version, evidence, and whether semantics are declared or inferred.
Unresolved/conflicting roles cannot be silently promoted to exact semantic facts.
The planner can use only admitted relationships and must preserve their provenance.

## Proposed catalog API additions

Scope/description PUT, GET-list, DELETE, and resolve routes below are implemented;
relationship and discovery routes remain design intent. List binding/conflict
status is not implemented: use resolve for current field evidence and overlaps.
The checked-in OpenAPI is the implementation contract. Production operations must
authorize the tenant/subset; the local prototype currently trusts tenant_id.

| Method/path | Planned behavior |
| --- | --- |
| `PUT /v1/catalog/scopes/{scope_id}` | Create or completely replace a named selector; optimistic revision checks |
| `GET /v1/catalog/scopes` | Bounded, paginated listing of authorized named selectors |
| `DELETE /v1/catalog/scopes/{scope_id}` | Delete an unused selector; reject while annotations/relationships depend on it, never broaden them |
| `PUT /v1/catalog/descriptions/{description_id}` | Create or completely replace scoped text, optional field target, and explicit overrides |
| `GET /v1/catalog/descriptions` | Bounded, paginated listing of authorized descriptions, revisions, and binding/conflict status |
| `DELETE /v1/catalog/descriptions/{description_id}` | Remove active description and invalidate derived context |
| `POST /v1/catalog/descriptions/resolve` | Explain applicable descriptions and conflicts for an explicit query scope/field target at a bound snapshot |
| `GET /v1/catalog/relationships` | Bounded, paginated candidate/admitted relationship listing with evidence and status |
| `GET /v1/catalog/discovery/status` | Background progress, evidence freshness, budgets, failures, and pending work |

Mutation contracts need idempotency, expected revisions, bounded text/selector sizes,
and stable errors for invalid scope, unresolved bindings, conflict, and budgets.
Scope replacement invalidates dependent resolutions just like annotation changes.
This supplements record APIs; it does not add an import workflow or vendor connector.

## Implementation and acceptance order

1. Implement scoped description storage, deterministic resolution/provenance, and
   retrieval using explicit collection/cohort selectors; no model needed.
2. Add bounded background candidate discovery and evidence reporting; no automatic
   semantic joins yet. Prove common-value and namespace false-positive behavior.
3. Add optional structured interpretation and evidence-gated admission, followed
   by the generic relationship executor milestone. Expand selectors separately.

Required tests include tenant-wide/subset/field annotations, multiple selected
collections, identical paths with different meanings, overlapping/conflicting
scopes, explicit narrow overrides, mixed-scope questions, dynamic membership,
schema drift, missing fields, replacement/deletion invalidation, and tenant isolation.
Test irrelevant and instruction-like descriptions, unavailable model interpretation,
bounded context, and automatic job resumption without manual intervention.

Relationship tests must include common booleans/statuses that should not link,
legitimate small lookup tables, unrelated sequential IDs with perfect overlap,
partial coverage, insufficient samples, duplicate keys, wrong account namespaces,
stale evidence, and structurally plausible links with unknown/conflicting roles.
Use IT and unrelated-domain fixtures through identical code. Measure discovery
precision/recall separately from role accuracy and final query correctness. These
requirements add no passing cases to today's runnable single-turn evaluation suite.
