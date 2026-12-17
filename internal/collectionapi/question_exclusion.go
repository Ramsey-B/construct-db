package collectionapi

import "strings"

// Shared by scope discovery and query planning: dropping a source is not an
// implementation of excluding entities that also occur in that source.
const questionExclusionInstructions = `Resolve SOURCE versus ENTITY exclusion BEFORE selecting scope.
"Use current records, not the archive source" selects collections; keep matching
entities even if they also occur in the excluded source. Do not invent an anti-join.
"Remove entities whose keys occur in the archive" needs an unsupported anti-join:
abstain unsupported_request, never drop the condition or substitute source selection.
Excluding a class of people/objects is NOT explicit permission to merely ignore
its collection. If current and historical sources describe those entities, ask
whether to ignore the historical SOURCE or remove matching ENTITIES
(ambiguous_request), unless question/caller meaning resolves it. Do this before
discarding sources; their absence from the final scope cannot resolve intent.
Overlap cannot settle intent. Do not question clear source-only wording.

`

// questionRequestsAntiJoin recognizes explicit negative relationship existence,
// which the current join-tree contract cannot represent. Keep this deliberately
// narrower than general negation: ordinary != predicates and explicit
// null/missing field checks remain supported.
func questionRequestsAntiJoin(question string) bool {
	lower := " " + strings.Join(questionControlWords(question), " ") + " "
	for _, phrase := range []string{
		" do not own any ", " does not own any ",
		" do not have any ", " does not have any ",
		" that have no ", " that has no ",
		" not connected to any ", " not linked to any ",
		" not assigned to any ", " not belong to any ", " not belongs to any ",
	} {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}
