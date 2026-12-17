package collectionapi

import (
	"encoding/json"
	"sort"
	"strings"
)

const discoveryAmbiguityInstructions = `indistinguishable_sources groups candidates with identical field-only retrieval
evidence and complete matching field shapes, no distinguishing tags/names, and a
complete revision-fenced lookup that found no applicable descriptions. This is
evidence about these candidates, NOT proof that the whole catalog was searched.
First determine whether the group matches the requested role AND its full path
qualifiers. Unrelated groups do not make a grounded query ambiguous.
If the question asks for one of these populations without distinguishing its sources,
clarify ambiguous_request NOW. Re-inspecting these schemas or searching their
descriptions cannot supply the missing user choice. Do not rank them by record
counts, overlap, arbitrary names or order, and do not silently union them.
This is NOT a ban on joins: an explicitly grounded cross-source query may use the
supplied relationships. Search remains available for a genuinely missing entity,
hop or meaning outside the group. A group does not itself select or reject scope.

`

// These hints expose already-read negative meaning evidence before the model
// spends another inspection/search round trip. They never terminate navigation
// or remove tools; only the existing selected-single-source guard rejects scope.
func indistinguishableSourceGroups(meta discoveryContext, prepared *preparedQuestion) [][]string {
	if prepared == nil || prepared.descriptionRevision == nil || prepared.prefetchedFields != nil || prepared.metadata.DescriptionNavigation != nil {
		return nil
	}
	cols := append([]QuestionCollection(nil), prepared.metadata.Collections...)
	sort.Slice(cols, func(i, j int) bool { return cols[i].Collection < cols[j].Collection })
	seen := map[string]bool{}
	var groups [][]string
	for i, col := range cols {
		if seen[col.Collection] {
			continue
		}
		group := []string{col.Collection}
		for _, other := range cols[i+1:] {
			if seen[other.Collection] {
				continue
			}
			pair := *prepared
			pair.metadata.Collections = []QuestionCollection{col, other}
			if indistinguishableFieldScope(meta, &pair, []string{col.Collection}) {
				group = append(group, other.Collection)
				seen[other.Collection] = true
			}
		}
		if len(group) > 1 {
			groups = append(groups, group)
		}
	}
	return groups
}

// A field-only lookup cannot choose between structurally indistinguishable
// populations using sample sizes, arbitrary IDs, rank order or overlap. Nor may
// it silently union several such populations unless the question explicitly asks
// for a multi-source result. This narrow guard does not reject ordinary joins,
// explicit scopes/names, scoped prose, tags, partial schemas, or candidates found
// through distinguishing non-field evidence.
func indistinguishableFieldScope(meta discoveryContext, prepared *preparedQuestion, selected []string) bool {
	if prepared == nil || len(selected) == 0 || meta.FollowUp != nil || len(prepared.metadata.Descriptions) != 0 {
		return false
	}
	for _, search := range meta.Searches {
		if search.Request.Text != "" || search.Request.ExactCollection != "" || search.Request.DescriptionText != "" || len(search.Request.Tags) != 0 {
			return false
		}
	}
	fieldMatches := map[string]string{}
	for _, card := range meta.Candidates {
		paths := []string{}
		valid := len(card.Matches) > 0
		for _, match := range card.Matches {
			valid = valid && match.Kind == "field"
			paths = append(paths, match.Text+"\x00"+match.Path)
		}
		if valid {
			sort.Strings(paths)
			b, _ := json.Marshal(paths)
			fieldMatches[card.Collection] = string(b)
		}
	}
	shape := func(col QuestionCollection) string {
		if col.FieldsPartial || len(col.Fields) == 0 || len(col.Tags) > 0 || strings.Contains(strings.ToLower(meta.Question), strings.ToLower(col.Collection)) {
			return ""
		}
		fields := append([]QuestionField(nil), col.Fields...)
		for i := range fields {
			fields[i].ID, fields[i].CardinalityClass = "", ""
			fields[i].Int64Range, fields[i].ExactDomain, fields[i].Examples = nil, nil, nil
		}
		sort.Slice(fields, func(i, j int) bool { return fields[i].Path < fields[j].Path })
		// QuestionField.MarshalJSON represents type/format presence, not counts.
		b, _ := json.Marshal(fields)
		return string(b)
	}
	shapes := map[string]string{}
	for _, col := range prepared.metadata.Collections {
		shapes[col.Collection] = shape(col)
	}
	if len(selected) == 1 {
		chosen := shapes[selected[0]]
		if chosen == "" || fieldMatches[selected[0]] == "" {
			return false
		}
		for _, col := range prepared.metadata.Collections {
			if col.Collection != selected[0] && fieldMatches[col.Collection] == fieldMatches[selected[0]] && shapes[col.Collection] == chosen {
				return true
			}
		}
		return false
	}
	if explicitMultiSourceQuestion(meta.Question) {
		return false
	}
	for i, left := range selected {
		if shapes[left] == "" || fieldMatches[left] == "" {
			continue
		}
		for _, right := range selected[i+1:] {
			if fieldMatches[right] == fieldMatches[left] && shapes[right] == shapes[left] {
				return true
			}
		}
	}
	return false
}

func explicitMultiSourceQuestion(question string) bool {
	if questionRequestsAdditiveSources(question) {
		return true
	}
	q := strings.ToLower(question)
	for _, phrase := range []string{
		"across all sources", "across every source", "across sources",
		"across all tools", "across every tool", "across tools",
		"all data sources", "all sources", "every source", "both sources",
		"all tools", "every tool", "both tools", "all integrations", "every integration",
		"all collections", "every collection", "both collections",
		"combined sources", "combine sources", "union of",
	} {
		if strings.Contains(q, phrase) {
			return true
		}
	}
	return false
}
