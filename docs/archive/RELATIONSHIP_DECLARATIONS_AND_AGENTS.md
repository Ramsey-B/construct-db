> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Compound relationships and optional catalog exploration

The [collection-first delivery plan](COLLECTION_QUERY_DELIVERY_PLAN.md) supplies
the new-candidate identity, directional overlap/uniqueness, structured JSON results
and scale gates. Relationship scores remain hypotheses, not executable proofs;
policy-driven automation must preserve that distinction.

Status: design only. Tuple-key joins, relationship declaration APIs, and catalog
exploration agents are not implemented. They extend the generic
[relationship plan](COMPLEX_QUERY_SCENARIOS.md) and
[scoped metadata design](SCOPED_CATALOG_METADATA.md), without requiring another
database, service, agent framework, or vendor-specific schema.

## Declare keys as tuples from the start

Represent a relationship's keys as ordered lists of paired components, even when
there is only one component. For example:

```text
orders.(account_id, customer_ref)
  → customers.(account_id, id)
role: purchaser
```

The relationship definition should retain its tenant, source/target saved scopes,
ordered component mappings, identifier namespace, role/direction, cardinality,
normalization/null policies, revision, provenance, and admission status. Each
component references a structurally bound field, not arbitrary SQL or a guessed
substring of an opaque record ID. Metadata components can be added through an
explicit typed reference mechanism; do not invent fields absent from the input.

Start with one to eight scalar components and equality only. Validate each pair's
types and target binding, then verify target uniqueness on the **whole tuple** in
the declared target scope. Individual columns may repeat freely. Report duplicate
target tuples; reject a claimed many-to-one relation when they make its target
ambiguous. Explicit many-to-many relations are a separate cardinality/budget case.
Tenant isolation still applies even if a tuple also contains an account ID.

Keep tuples typed and ordered. Do not join by naive concatenation: `(ab,c)` must
not collide with `(a,bc)`. Missing/null components make the default reference
incomplete, not a match to another incomplete tuple. Strings and numbers remain
distinct; case folding, coercion, padding, and delimiters require a declared,
versioned transformation with tests. Prefer direct component-wise comparisons.

If components live in an array of objects, every component of one key must come
from the same element. Never form tuples by independently flattening two arrays
or taking their Cartesian product. Array-valued keys and transforms should remain
unsupported until the executor has an explicit correlated-domain contract.

### Natural-language declarations

A user can write a scoped description such as:

> An order's customer is identified by the combination of account_id and
> customer_ref. Match both to account_id and id in the customers collection.

That text can become a draft structured relationship, resolving source and target
paths against the catalog and returning uncertainties for clarification. Text
alone must not activate a join. The caller can confirm the resolved declaration
or use an explicit declaration-admission policy; evidence checks and exact execution
remain deterministic. A description may explain intent even when the current data
is incomplete, but intended semantics and verified coverage stay separate.

Plan the relationship CRUD/admission API around the same component-list shape;
do not first ship a single `source_field_id` / `target_field_id` contract that
requires a redesign for compound keys. Scope mutations, record replacement/deletion,
and mapping edits invalidate dependent evidence and plans. Do not change the
current record identity contract or require clients to normalize payloads.

### Discovery policy

Initial automatic discovery searches single-field candidates only. We do not
need to search all pairs/triples of fields: arbitrary tuple search grows quickly,
and component overlap alone does not establish tuple inclusion or meaning.
Compound candidates initially come from user declarations, scoped descriptions,
or optional agent proposals anchored in actual evidence. An explicitly bounded
search over a small supplied component shortlist could be added later if measured
workloads justify it. Broad automatic compound discovery is not a release gate.

## Optional catalog exploration agent

An opt-in background job can inspect a chosen tenant/subset and propose useful
descriptions, aliases, coverage notes, and relationship declarations. Begin with
one bounded worker through the existing provider adapter and Go scheduler; it need
not be a swarm of agents or a new Compose service. Keep the feature disabled by
default. Once enabled for a scope, run automatically on relevant schema/data
changes and periodic freshness checks, with coalescing rather than one call per
record. The ordinary ingest/query paths remain usable when the model is absent.

Use two separate capabilities:

1. **Explore:** read authorized field cards, scoped aggregate evidence, existing
   descriptions with provenance, and deterministic relationship-candidate status.
2. **Propose:** write bounded drafts into a separate proposal store. This is not
   permission to replace caller-authored descriptions or publish executable joins.

No arbitrary SQL, shell, network tools, raw bucket access, record mutation, or
tenant widening. No raw row samples by default. If examples are later enabled,
make allowed fields, redaction, sample count/bytes, and remote disclosure explicit
per scope. Hosted-model consent must cover these examples separately; configuring
a provider key is not blanket permission to export customer data for exploration.

The controller, not the agent, owns maximum calls/tokens, tool steps, elapsed time,
scanned bytes, returned bytes, proposed entries, and concurrency. Reserve budgets
before inference, stop at exhaustion, and use bounded retry/backoff for transient
failures. Persist job checkpoints/deduplication keys so restarts do not repeat an
unbounded paid exploration. Inspect the smallest relevant catalog region first.

Every draft records its exact scope/field bindings, model/configuration, prompt
version, source snapshot/catalog versions, evidence references, unresolved issues,
and `origin=agent`. Store conclusions and concise evidence, not hidden reasoning.
Agent text is never relabeled as a user declaration. A second agent agreeing with
the first is not independent data evidence; previous generated descriptions cannot
serve as sole proof for promoting later claims.

### Publication and drift

Default to reviewable drafts. An operator may enable automatic publication for
explicitly allowed low-risk categories, such as structural summaries backed by
deterministic checks. That policy is separate from exact-relationship admission.
Do not auto-publish inferred ownership, units, complete inventory coverage, or
business definitions merely because an LLM assigns high confidence.

Publication needs scope authorization, current bindings/evidence, expected revision,
and a versioned policy decision. Never overwrite human-authored text automatically.
Retain rejected/superseded decisions with bounded audit retention. On drift,
invalidate or quarantine affected claims and re-evaluate within budget; do not
silently broaden scope, preserve stale certainty, or reactivate rejected drafts.

Implement authenticated authorship/proposal separation before enabling this on
customer data. The current local API trusts tenant_id, so it does not yet establish
who is human or grant an agent a limited publication role.

These boundaries follow the official [OpenAI guidance on untrusted agent inputs](https://developers.openai.com/api/docs/guides/agent-builder-safety):
keep retrieved text out of privileged instructions, constrain data flow, and treat
prompt-injection defenses as imperfect. The implementation remains local Go/Compose;
no hosted agent-building or evaluation product is required.

## Acceptance requirements

Tuple tests must cover repeated single components but unique tuples, account-local
collisions, component-order mistakes, delimiter collisions, mixed types, missing/null
components, duplicate target tuples, correlated array elements, and replacement/
delete drift. Include unrelated IT, commerce, and logistics shapes without changing
executor logic. An unavailable compound operator must yield unsupported_request,
not a weakened single-field join or unfiltered count.

Agent tests must cover cross-tenant/subset attempts, instruction-like data, fake
evidence, stale snapshots, rejected-draft loops, restart budgets, provider failure,
raw-sample disclosure limits, and attempts to overwrite human descriptions. Measure
draft correctness, evidence validity, scope accuracy, cost, and publication errors
separately; evaluate on frozen cases rather than accepting the agent's self-grade.

Implementation order: scoped planner context (current milestone), deterministic
single-field discovery, declared tuple relationship contract/executor, then opt-in
exploration/proposal jobs once provenance and admission controls exist. Agent work
and broader compound discovery must not block useful manual declarations.
