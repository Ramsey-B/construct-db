package collectionapi

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// explicitQuestionOutputCollection recognizes only a literal, request-leading
// entity mention. It is an independent semantic guard over a model-produced
// join tree, not a general natural-language classifier. If multiple selected
// collections share the same words (for example Intune and CrowdStrike device
// collections), no output is asserted and the model remains responsible for
// resolving the source with scoped meaning.
func explicitQuestionOutputCollection(question string, selected []string) (string, bool) {
	if explicitQuestionMode(question) == "" || len(selected) == 0 {
		return "", false
	}
	words := questionControlWords(question)
	if len(words) == 0 {
		return "", false
	}
	// Relationship and condition clauses begin after the requested entity in
	// the explicit forms accepted by explicitQuestionMode. Bound the head even
	// when no marker is present so later join entities cannot become the output.
	head := make([]string, 0, min(len(words), 12))
	for _, word := range words {
		if len(head) >= 12 {
			break
		}
		if len(head) > 1 && questionHasWord(word,
			"that", "who", "whose", "where", "with", "having", "have", "has",
			"connected", "associated", "map", "maps", "mapped", "link", "links", "linked",
			"resolve", "resolves", "resolved", "correspond", "corresponds", "using", "used",
			"lead", "leads", "led", "owned", "assigned",
			"containing", "grouped") {
			break
		}
		head = append(head, outputEntityLemma(word))
	}
	headWords := map[string]bool{}
	for _, word := range head {
		headWords[word] = true
	}
	best, bestScore, tied := "", 0, false
	for _, collection := range selected {
		score := 0
		seen := map[string]bool{}
		for _, term := range discoveryQuestionTerms(collection, 32) {
			term = outputEntityLemma(term)
			if term != "" && !seen[term] && headWords[term] {
				score++
				seen[term] = true
			}
		}
		switch {
		case score > bestScore:
			best, bestScore, tied = collection, score, false
		case score > 0 && score == bestScore:
			tied = true
		}
	}
	if bestScore == 0 || tied {
		return "", false
	}
	return best, true
}

func outputEntityLemma(word string) string {
	word = strings.ToLower(word)
	if len(word) > 4 && strings.HasSuffix(word, "ies") {
		return strings.TrimSuffix(word, "ies") + "y"
	}
	if len(word) > 3 && strings.HasSuffix(word, "s") &&
		!strings.HasSuffix(word, "ss") && !strings.HasSuffix(word, "us") && !strings.HasSuffix(word, "is") {
		return strings.TrimSuffix(word, "s")
	}
	return word
}

// explicitQuestionCollectionIDs recognizes collection identities literally named
// anywhere in the question. It is a narrow grounding guard, not semantic source
// inference: opaque IDs and differently named provider collections remain the
// model's responsibility. Every token in a collection ID must be present, so a
// verb such as "grouped" does not select device_groups.
func explicitQuestionCollectionIDs(question string, available []string) []string {
	questionWords := map[string]bool{}
	for _, word := range discoveryQuestionTerms(question, 256) {
		questionWords[outputEntityLemma(word)] = true
	}
	out := []string{}
	for _, collection := range available {
		terms := discoveryQuestionTerms(collection, 32)
		matched := len(terms) > 0
		for _, term := range terms {
			matched = matched && questionWords[outputEntityLemma(term)]
		}
		if matched {
			out = append(out, collection)
		}
	}
	sort.Strings(out)
	return out
}

// canonicalQuestionPlan removes a redundant model decision from join-tree
// planning. The model names the output collection once; the executor roots the
// undirected relationship tree at that same collection. Older equal-field
// proposals remain valid, while conflicting fields are never repaired by guess.
func canonicalQuestionPlan(raw []byte) ([]byte, error) {
	if len(raw) == 0 || len(raw) > 16<<10 || !utf8.Valid(raw) {
		return nil, queryspec.ErrPlan
	}
	profile, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "model", CollectionID: "plan"}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
	if profile.Observe(raw) != nil || !profile.Summary().Complete || !strictKeys(raw, reflect.TypeOf(queryspec.Plan{})) {
		return nil, queryspec.ErrPlan
	}
	var plan queryspec.Plan
	if json.Unmarshal(raw, &plan) != nil {
		return nil, queryspec.ErrPlan
	}
	// The older two-collection executor uses collection as its left endpoint and
	// output as the literal side name (left/right); it does not contain the
	// redundant join-tree choice this helper removes.
	if plan.Version != queryspec.JoinTreeV1 {
		if _, err := queryspec.Decode(raw); err != nil {
			return nil, queryspec.ErrPlan
		}
		return raw, nil
	}
	if plan.Output == "" {
		return nil, queryspec.ErrPlan
	}
	if plan.Collection == "" {
		plan.Collection = plan.Output
	} else if plan.Collection != plan.Output {
		return nil, queryspec.ErrPlan
	}
	canonical, err := json.Marshal(plan)
	if err != nil {
		return nil, queryspec.ErrPlan
	}
	if _, err = queryspec.Decode(canonical); err != nil {
		return nil, queryspec.ErrPlan
	}
	return canonical, nil
}
