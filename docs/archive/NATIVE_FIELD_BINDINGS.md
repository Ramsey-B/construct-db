> Archived evidence/design, not the current roadmap. See [current status](../../STATUS.md) and [remaining work](../../ROADMAP.md). Historical commands assume their original working directory; feature/status claims describe the checkpoint below.

# Schema-informed collection and field navigation

Native qualification adapter only. No new service, model upgrade, public API
cutover or production/50-TB qualification. Continues the
[product milestone](PRODUCT_MILESTONE.md).

Continuation: [observed field choices](NATIVE_FIELD_CHOICES.md) replaces generated
paths with catalog-bound IDs and adds semantic output binding. It retains an
incorrect accepted answer found in a later challenge, despite passing replays.
The run history below describes this earlier implementation, not current qualification.

## Implemented

`AskDiscovered` can distinguish an unresolved entity term such as `apps` from
an additional collection by looking up observed structure inside the selected
collections. Explicit collection/description misses never downgrade to fields.
When population hints establish roots, field hints are mandatory operands in
those roots; field-only requests retain cross-collection discovery. Conflicting
population matches are retained, never silently ranked away.

Field lookup accepts exact leaves, canonical bracket paths and dotted/space
suffixes. Both literal-key and nested-path interpretations are retrieved. Multiple
structural matches refuse even when one has an incompatible type. Broad posting
lists, incomplete catalogs and metadata-budget exhaustion refuse rather than
truncate. A container can identify a required array, but is not a scalar operand.
The compiler requires its element fields to participate in filtering/aggregation.
Omitting a resolved scalar operand also refuses.

Request-local bindings accompany the full question through planning. They supply
structure, not values, join authority or permission to discard conditions.
Schema versions and description/relationship epochs are rechecked before returning
data; a new path/type or changed interpretation during planning/execution clears
the answer. Same-shape record replacement does not change schema epochs.

## Physical lookup repair

A retained PostgreSQL plan exposed an important distinction: bounded metadata
output did not mean bounded database work. The old join read 960 field-lane rows
and discarded 896 to return the requested 64. Parameterized per-field index
lookups now fetch those 64 directly. Shared buffer hits fell from 777 to 138 in
that small warm fixture. This is evidence about that lookup, not total query
cost, throughput or TB capacity. An integration assertion checks the actual
production lookup SQL for field-ID index conditions and unwanted join filtering.

Plans: [before](../../tests/nativejson/testdata/measurements/native-field-bindings-plan-v1.json)
and [after](../../tests/nativejson/testdata/measurements/native-field-bindings-plan-v2.json).

## Tests and honest limits

Two differently shaped domains exercise approved joins without injecting the
relationship into each query. Eighteen additional scripted same-element array
checks return exact counts at 0, 100 and 1,000 unrelated collections. At the last
stage, each source also has 256 extra historical fields, forcing bounded field
selection without changing the current answer population. Maximum binding reads
remain 256 metadata rows / 28,032 bytes including the before/after checks;
scripted model context stays at most 2,109 bytes. These are binding metrics, not
the cost of the complete query. The original twelve exact queries and mutation/
autonomous refresh checks remain.

Controls cover literal/nested ambiguity, conflicting collections, incompatible
siblings, missing terms, broad field postings, omitted operands, array-container
omission, transient description changes and schema changes during planning.

Actual model: existing `gpt-4.1-mini`; exact deterministic data oracles, no model
judge. Every run below failed the strict all-cases gate. Wrong accepted answers
observed in these runs: zero. Refusal on a supported question is a failure, not
an accuracy success.

| Retained run | Supported exact / 8 | Correct negative classification / 2 |
| --- | --- | --- |
| model-baseline-v1 | 3 | 2 |
| model-baseline-v2 | 3 | 2 |
| model-baseline-v3 | 7 | 1 |
| model-challenge-v1 | 0 | 2 |
| model-challenge-v2 | 4 | 2 |

Reports are under `tests/nativejson/testdata/measurements/native-field-bindings-*`.
Baseline questions are unchanged from the preceding milestone, but the schema is
now deliberately wider, so these are not identical-condition model comparisons.
The challenge was frozen before its first model run and adds reverse raw lookup,
filtered sums and empty-result cases. It is agent-authored development data, not
an independent holdout; after examining failures it must not be called held out.
No examples or expected answer values were added to model context.

Both original array questions now pass in baseline-v3. The remaining supported
baseline failure selects the object `link` instead of its scalar child. Its
average question also fails field lookup rather than receiving the intended
unsupported-operation classification. Challenge-v2 passes reverse raw lookups
and empty counts but fails four array count/sum cases: field selection invents
`apps[][name]` / `apps[][version]`, despite retrieved canonical paths. These are
availability/navigation failures, not demonstrated wrong accepted answers. Zero
observed errors on this small reused set is not an accuracy guarantee.

The first scripted run failed an overly specific error assertion: the existing
wide-schema required-field guard refused an omitted operand before the newer
semantic guard. The corrected test accepts either refusal only with no execution
or exposed data; a separate narrow-schema check exercises the semantic guard.
Both attempts are retained as local-v1 and local-v2.

Final verification: `go vet ./...` passed. The complete native-module race suite
with relationship, collection-discovery and field-catalog gates enabled passed
in 181.047 seconds. This includes field-catalog sizes through 10,000 fields and
the final incompatible-sibling/schema-drift controls. Final reports:
[relationship and binding checks](../../tests/nativejson/testdata/measurements/native-field-bindings-local-final.json)
and [collection regression](../../tests/nativejson/testdata/measurements/native-field-bindings-collection-regression.json).
These local gates use scripted providers; they do not override the failed live gates.

Evaluation practice follows the [OpenAI evaluation guidance](https://developers.openai.com/api/docs/guides/evaluation-best-practices):
separate deterministic plumbing from live-model evaluation, preserve failures,
add adversarial cases and avoid promoting development scores as general quality.

## Next work tied to the mission

1. Replace fragile free-text field guessing with bounded schema-backed selection
   and validation feedback. Preserve all requested operands and ambiguity; do not
   accumulate permissive syntax rewrites to force this suite green. Replay the
   captured traces and then use separately authored questions/schema variants.
2. Replace ID-prefix relationship samples with a statistically appropriate,
   partition-maintained candidate/evidence scheme. Current samples can miss real
   high-cardinality joins regardless of added hardware. Measure precision AND
   recall, including replacements/deletions and unrelated schema growth.
3. Qualify that same end-to-end path under concurrent writes, reads and metadata
   refresh with added resources. Track answer exactness, supported-query
   availability, metadata lag, physical work and cost separately. Do not combine
   old capacity checks with these model results into a scale claim.

This closes concrete navigation and metadata-work defects. It does not yet prove
general natural-language accuracy, scalable relationship recall, compound/CPE
inference, multi-hop/grouped queries or the complete production product.

## Reproduce

From `tests/nativejson`, with the existing disposable Doris fixture and control
PostgreSQL running:

```sh
DORIS_RELATIONSHIPS=1 DORIS_COLLECTION_DISCOVERY=1 DORIS_FIELD_CATALOG=1 go test -race ./... -count=1
```

Add `DORIS_RELATIONSHIP_MODEL=1` and securely supplied planner credentials to run
the baseline live gate. Also set `DORIS_FIELD_HINT_CHALLENGE=1` for the frozen
challenge instead. `NATIVE_RELATIONSHIP_REPORT` sets the report path. Live calls
are capped at 48 per run; no credentials belong in reports or committed files.
