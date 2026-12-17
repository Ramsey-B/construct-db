> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Complex queries: relationships and follow-up result sets

Status: planned capabilities, not implemented join or conversation support.
Reference date: 2026-09-08. This extends [the main plan](LLM_NATIVE_JSON_QUERY_PLAN.md)
and [the evaluation suite](LLM_TEST_SUITE.md); it adds no service or dependency.

## Domain-independent design

Build reusable query capabilities over arbitrary JSON: correlated collection
filters, declared relationships, distinct result entities, bounded traversal,
aggregation, and follow-ups over earlier result sets. Do not add device, software,
user, vendor, or industry-specific branches to the storage engine or planner.
Entity types and relationship roles are catalog data, not hardcoded enums.

The application must not require customers to normalize their payloads into a
shared business schema. Infer structural schemas automatically; layer optional
relationship definitions and semantic annotations over the original records.
Fields that look alike are not automatically the same business concept.

[Scoped descriptions and relationship discovery](SCOPED_CATALOG_METADATA.md)
specifies automatic value-overlap candidate discovery, weak/common-value handling,
and separate structural versus semantic-role evidence. Descriptions can apply to
all data in one tenant, named subsets, or individual fields inside a subset.
Scope resolution, conflicting declarations, evidence freshness, and admission
policy are prerequisites for using those meanings in complex queries.

Relationship definitions must leave room for ordered compound keys, not just one
field per side. [Compound declarations and optional agents](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md)
specifies tuple semantics and user-described mappings, plus opt-in exploration that
produces evidence-backed drafts. Neither feature is implemented by today's planner.

Use structurally equivalent acceptance families in different domains:

| Example domain | Initial selection | Follow-up |
| --- | --- | --- |
| IT inventory | Devices with a particular installed application/version | Users associated with that same device set |
| Commerce | Orders containing a product with a specified line-item quantity | Customers associated with those orders |
| Logistics | Shipments containing items from a specified lot | Destinations associated with those shipments |

Each family should cover embedded arrays and separate related records, duplicate
edges, missing relationships, multiple roles, and result-set continuity. The
record shapes and path names must differ, not just the natural-language labels.
At least one non-IT family must pass the same deterministic and live evaluation
gates before claiming this capability is general. Specialized operators, such as
software-version ordering, remain optional separately tested extensions; they are
not prerequisites for the generic relationship milestone.

## Worked example: software → devices → users

This example makes the semantics concrete. Its nouns are fixture data, not core
types, mandatory ingestion fields, or privileged query operations.

1. “How many devices have Notepad++ version 8.6.4 installed?”
2. “What users are those devices connected to?”
3. “Only show those whose primary user is disabled.”

The version is an illustrative exact-match fixture value, not a recommendation.
The first response must count distinct devices with matching installation evidence.
The follow-up must use the entire original device set, even when the first answer
is only a count or a truncated display. The third turn intersects that set; it
must not silently search all devices again.

```text
matching software evidence
  → distinct device set (count + server-owned reference)
  → named device/user relationship
  → bounded device/user results and unmatched-device summary
```

## What works today, and what does not

The existing executor can count device records with a correlated `array_any`
predicate when software name and version are inside the same embedded app object.
This assumes one current record per device in the selected scope. It does not
deduplicate representations of the same physical device across integrations.

Separate software/device/user records require new relationship operators.
Current planner requests have no prior-result reference, and current plans have
no joins, distinct entity aggregation, or software-version range operator.
Historical snapshot reads are also not implemented. A larger model cannot make
these operations available merely by emitting a more elaborate plan.

## Data and meaning

Microsoft Graph's [detectedApp resource](https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-detectedapp?view=graph-rest-1.0)
has application name/version fields and a `managedDevices` relationship. Its
aggregate `deviceCount` is not a substitute for ingested membership evidence:
it cannot identify devices for a follow-up or support arbitrary device filters.
Keep raw resource responses intact; ingest relationship evidence separately when
it is not already present in the payload. Do not invent an embedded software
array and label it an unmodified Intune response.

Intune's [primary user can differ from the Entra device owner](https://learn.microsoft.com/en-us/intune/device-management/inventory-and-status/find-primary-user).
Catalog relationships by meaning: example roles `installed_on`, `primary_user`,
`registered_owner`, and `last_observed_login` are not interchangeable. These are
configurable catalog labels, not a built-in vocabulary. Ask for clarification when
multiple meanings fit “connected,” unless a documented tenant default applies;
state that default in the answer. A last-login relationship also needs an explicit
observation-time policy. Missing evidence must not be presented as “no user.”

Keep the storage API generic: tenant ID, opaque record ID, raw JSON, and optional
metadata. Schema inference remains automatic. Relationship definitions/evidence
are an optional separate layer, not a required universal device schema.
Inference may suggest a relationship, but matching field names or values alone
must not establish identity. Support caller-declared reusable mappings and
evidence-based admission policies; manual approval of every relationship is not
required. Query planning only selects admitted catalog relationships. Begin with
discovery-only until cross-domain tests justify automatic admission, and retain
declared versus inferred semantics in provenance.

Each relationship definition needs source/target scopes and key namespaces,
direction, role, expected cardinality, mapping version, and provenance. Evidence
must track owning record revisions and endpoint identities so replacement/delete
cannot leave a stale active relationship. Enforce tenant boundaries on every hop.
Do not parse opaque record IDs or merge devices/users by hostname or email alone.
Cross-integration physical-device deduplication needs separate trusted identity
evidence; otherwise state the source-scoped count rather than implying a global
unique physical-device count.

Software names use explicit, versioned aliases only when configured. Preserve
raw names/versions. Exact version equality comes first. A later “older than”
operator must declare a comparison scheme and handle missing/unparseable values
as unknown. Neither string ordering nor decimal conversion is valid general
version ordering (`8.10` versus `8.9`); not all vendor versions are SemVer.

## Minimal implementation sequence

1. Add independently checked, mixed-collection fixtures and expected entity/edge
   sets in IT and at least one unrelated domain. Cover both embedded arrays and
   separate related records without requiring a common payload schema.
2. Extend the existing Go catalog and DuckDB executor with approved relationship
   discovery and bounded existence joins. Start at devices and test whether a
   matching app exists, preserving one row per device regardless of installation
   multiplicity. Add bounded relationship projection for the user follow-up.
   No arbitrary model-authored SQL, graph database, or vector index is needed.
3. Extend validation with source/target scope checks and explicit hop, scanned-byte,
   intermediate-row, time, and result-size limits. Begin with short, bounded paths
   through declared relationships in each domain; no unrestricted recursive
   traversal. A budget failure must
   never become a partial result labeled an exact count.
4. Add server-owned result-set references containing the normalized selection,
   entity domain, tenant/authorization scope, snapshot/catalog/relationship
   versions, expiry, and provenance. Keep large sets in the database or re-execute
   the bound selection; never pass millions of IDs through model context.
   Recheck authorization on every use; knowing a reference is not authorization.
   Initially reject changed snapshots and require explicit refresh. Do not claim
   a preserved historical set until historical reads/pinning and retention exist.
5. Extend the closed planner contract with relationship IDs and a caller-supplied
   prior-result reference. The server supplies its bounded description; the model
   cannot select another tenant, create authority, or silently widen the set.
   Document request/response changes in the contract and OpenAPI with their
   implementation; do not advertise a new endpoint before it exists.
6. Add multi-turn live evaluation, then benchmark a stronger configured model
   against the current inexpensive baseline. Version comparisons beyond exact
   equality are a separately gated executor extension.

The answer should report the chosen relationship, source scope, snapshot and
inventory freshness/coverage where known. Return device→user associations plus
distinct-user totals when requested, rather than confusing user and device counts.
Separate known-unassigned, unresolved/missing evidence, and conflicting mappings.
An unobserved installation is not proof of absence; incomplete inventory must
qualify claims about the whole estate.

## Required acceptance cases

| Case | Required result |
| --- | --- |
| Duplicate matching installations on one device | Count that device once |
| Notepad++ at another version; another app at 8.6.4 | No false same-element match |
| Two matching devices share one primary user | Two devices, one distinct user, two associations |
| Matching device has no primary-user evidence | Keep device in count; report unresolved relationship |
| Primary user differs from owner or recent login | Use named relation or clarify; never substitute |
| Same source ID appears in another tenant/account | No cross-scope join or identity collision |
| Same physical device appears in two integrations | Deduplicate only with trusted identity mapping |
| Membership is absent but app has a reported count | Do not fabricate a follow-up device set |
| First response shows only one of many devices | Follow-up includes the full selected set |
| User changes filter in turn three | Intersect the intended prior set, not a display page |
| Record/relationship changes between turns | Explicit stale/refresh behavior; no silent drift |
| Expired/foreign result-set reference | Reject without leaking data |
| Missing inventory, malformed version, ambiguous alias | Report unknown or clarify; do not guess |
| Version range includes 8.9 and 8.10 | Use declared version semantics, never lexical/decimal order |
| Large join fan-out or output truncation | Enforce budgets and label truncation, preserve exactness claims |

Use an independent Go oracle for exact entity IDs and relationship pairs across
all selected domains (device/user IDs in the IT example).
Counts alone can pass even when the wrong devices were selected. Keep paraphrases,
counterexamples, and mutations from one scenario family in the same data split.
These are future acceptance requirements, not additional passing cases in the
current 38-case single-turn suite.

## Model evaluation and cost

A stronger model is a candidate for interpreting intent and choosing relationship
paths. The database still performs joins, filtering, version comparisons, and
counting. Model context stays bounded to field/relationship cards, prior-set
metadata, and small authorized results, independent of total dataset size.

Follow [official OpenAI evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices):
use task-specific cases, evaluate workflow steps, and compare measured outcomes.
Keep evaluation in the existing Go/Compose harness. Compare models using frozen
fixtures/contracts, repeated runs, exact set correctness, safe clarification,
end-to-end conversation success, latency, tokens, and cost per successful answer.
Record each model's settings and enforce existing call budgets. Do not change the
default model based on presumed intelligence or a handful of successful examples.

Start with explicit model selection for benchmarks. Automatic routing is later
work: promote a cheaper model only for slices where it meets the quality gate,
and bound any escalation. Model self-confidence and valid JSON are not proof of
semantic correctness. No model should be asked to compensate for missing data or
an unsupported executor operation.
