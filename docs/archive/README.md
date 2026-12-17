# Historical evidence and design archive

The 164 former root documents are preserved here. They contain useful contracts,
operating instructions and failed/passing measurements across several architectures.
Their status statements are historical, even when they say “latest” or “next.”

**Use [STATUS](../../STATUS.md) for current completion and [ROADMAP](../../ROADMAP.md)
for remaining work.** Archiving an implementation report does not mean its code is
dead. It means the report is evidence rather than the active work queue.

## Useful entry points

| Subject | Historical source |
| --- | --- |
| Detailed status reports before the north-star scorecard rewrite | [Status history, 2026-10-12](STATUS_HISTORY_2026-10-12.md) — includes superseded assessments; not current completion |
| Original broad vision and requirements | [Original plan](LLM_NATIVE_JSON_QUERY_PLAN.md) |
| Existing HTTP application's commands and behavior | [Legacy README](LEGACY_API_README.md) — commands still assume repository-root working directory |
| Architecture changes and go/no-go history | [Engine decision](NATIVE_JSON_ENGINE_DECISION.md), [go/no-go checkpoints](ARCHITECTURE_GO_NO_GO.md) |
| Integrated product/model work | [Product milestone history](PRODUCT_MILESTONE.md) |
| Latest scale, model and payload results, including failures | [Scale-out qualification](NATIVE_SCALEOUT_QUALIFICATION.md) |
| Current candidate's bounded query contract | [Query contract](NATIVE_QUERY_CONTRACT.md) — verify against code before extending |
| Relationship/background discovery design | [Indexed discovery](NATIVE_INDEXED_RELATIONSHIP_DISCOVERY.md), [declarations and agents](RELATIONSHIP_DECLARATIONS_AND_AGENTS.md) |
| Optional cloud direction | [Backend portability](BACKEND_PORTABILITY_PLAN.md) — plan, not implemented support |

Other files keep their original descriptive filenames for search. Relative Markdown
links were relocated with the documents; raw measurement files remain in their
original test directories. Earlier documentation saying a feature is unimplemented
may be superseded by later candidate code; the current scorecard resolves that
distinction. Do not resume archived experiments solely because their closing
paragraph proposes a next step.
