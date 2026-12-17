package collectionapi

import (
	"context"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"jsonstorage/internal/jsonprofile"
)

// A successful unique search may follow an initial miss. Keep that negative
// evidence guarded, but do not lose the one bounded preparation opportunity just
// because the model found the first candidate on its second turn.
func uniqueDiscoveryRoot(searches []DiscoverySearch) bool {
	if len(searches) == 0 {
		return false
	}
	for i, search := range searches {
		if search.Page.NextCollection != "" {
			return false
		}
		if i == len(searches)-1 {
			return len(search.Page.Collections) == 1 && search.Request.AfterCollection == ""
		}
		if len(search.Page.Collections) != 0 {
			return false
		}
	}
	return false
}

// This first fast path recognizes literal identifier hints, not arbitrary prose
// meaning. Every term is searched in every candidate; no field is chosen by rank.
// No terms, too many terms, misses, incomplete pages or paged meaning fall back.
func discoveryFieldTerms(question string) []string {
	seen := map[string]bool{}
	var terms []string
	for _, token := range strings.FieldsFunc(question, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_'
	}) {
		identifier := strings.Contains(token, "_")
		var previous rune
		for _, r := range token {
			identifier = identifier || (unicode.IsLower(previous) && unicode.IsUpper(r))
			previous = r
		}
		if !identifier {
			continue
		}
		if len(token) > 128 {
			return nil
		}
		key := strings.ToLower(token)
		if !seen[key] {
			seen[key] = true
			terms = append(terms, token)
		}
		if len(terms) > 5 {
			return nil
		}
	}
	return terms
}

func (s *Server) prepareDiscoveryFields(ctx context.Context, tenant string, in QuestionRequest, known map[string]int64) (_ *preparedQuestion, err error) {
	start := time.Now()
	defer func() { s.recordPreparation("fields", start, err, 0) }()
	terms := discoveryFieldTerms(in.Question)
	if len(terms) == 0 {
		return nil, preparationFallback("no_literal_terms")
	}
	if len(known) == 0 || len(known) > discoveryPreparationCandidates {
		return nil, preparationFallback("candidate_budget")
	}
	if len(terms)*len(known) > 20 {
		if _, ok := s.catalog.(FieldTermLookup); !ok {
			return nil, preparationFallback("search_product")
		}
	}
	ids := make([]string, 0, len(known))
	for id := range known {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	in.Scope = nil
	for _, id := range ids {
		in.Scope = append(in.Scope, QuestionScope{Collection: id})
	}
	bound := *s
	bound.catalog = discoveryCatalog{Catalog: s.catalog, generations: known}
	noExamples := func(jsonprofile.Collection, string) bool { return false }
	p, err := bound.prepareQuestionMetadata(ctx, tenant, in, noExamples, true)
	if err != nil {
		return nil, err
	}
	// Do not suppress competing interpretations hidden in unread field notes.
	if p.metadata.DescriptionNavigation != nil {
		return nil, preparationFallback("incomplete_notes")
	}
	trace := &QuestionFieldNavigation{Searches: []QuestionFieldSearch{}, EmptySearchesRemaining: questionFieldEmptySearches}
	if len(terms)*len(known) > 20 {
		lookup := s.catalog.(FieldTermLookup)
		matched := map[string]bool{}
		for _, id := range ids {
			page, err := lookup.FieldsAnyText(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: id}, p.schemas[id].Generation, terms, questionFieldPageSize)
			if err != nil {
				return nil, err
			}
			if page.NextPath != "" {
				return nil, preparationFallback("field_continuation")
			}
			for _, field := range page.Fields {
				valid := false
				for _, term := range terms {
					if strings.Contains(strings.ToLower(field.Path), strings.ToLower(term)) {
						matched[term], valid = true, true
					}
				}
				if !valid {
					return nil, ErrConflict
				}
			}
			if err := bound.admitQuestionFieldPage(ctx, tenant, p, QuestionFieldLookup{Collection: id}, trace, noExamples, page, 0); err != nil {
				return nil, err
			}
			trace.Searches[len(trace.Searches)-1].AnyText = slices.Clone(terms)
			p.fieldEvidence[len(p.fieldEvidence)-1].anyText = slices.Clone(terms)
		}
		if len(matched) != len(terms) {
			return nil, preparationFallback("unmatched_term")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.prefetchedFields = trace
		return p, nil
	}
	for _, term := range terms {
		matched := false
		for _, id := range ids {
			if err := bound.loadQuestionFields(ctx, tenant, p, QuestionFieldLookup{Collection: id, Text: term}, trace, noExamples); err != nil {
				return nil, err
			}
			page := trace.Searches[len(trace.Searches)-1]
			if page.NextPath != "" {
				return nil, preparationFallback("field_continuation")
			}
			matched = matched || len(page.FieldIDs) > 0
		}
		if !matched {
			return nil, preparationFallback("unmatched_term")
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.prefetchedFields = trace
	return p, nil
}

// Partial field context never claims complete semantic coverage. The model can
// bypass a separate handoff only when all requested conditions are grounded.
const discoveryWideQueryInstructions = `The server prefetched complete literal identifier-search pages, not a full schema.
field_navigation records these searches, including empty matches in other candidates.
any_text, when present, means a complete OR-union of those literal path terms;
empty text on such an entry is not an enumeration. All term alternatives remain evidence.
fields_partial means absent fields may still exist. The hints do not select scope,
resolve competing meanings or prove that every requested predicate is grounded.
If the retrieved fields and scoped notes ground ALL requested conditions, return
action:"query" with collections and plan directly, or the explicitly offered
action:"aggregate" for a qualifying additive source count. Otherwise use select_fields
with collections and field_searches:[{collection,text,after_path:""}] to hand off
additional path retrieval, or select_descriptions with description_searches for
opaque concepts when offered. Do not drop any condition to use the fast path.
All searches belong to selected collections. Field text is literal path substring,
not value or prose search. A supplied field description_id can replace text;
use text:"",after_path:"" for that lookup. No guessed identifier authorizes execution.

` + discoveryQueryInstructions

func discoveryWideQuerySchema(base, query map[string]any) map[string]any {
	decision := base["properties"].(map[string]any)["decision"].(map[string]any)
	for _, branch := range query["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any) {
		props := branch.(map[string]any)["properties"].(map[string]any)
		action := props["action"].(map[string]any)["enum"].([]string)[0]
		if action == "query" || action == "aggregate" {
			decision["anyOf"] = append(decision["anyOf"].([]any), branch)
		}
	}
	return base
}
