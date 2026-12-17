package collectionapi

import (
	"context"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Literal hints only: no domain vocabulary, stemming, ranking or guessed scope.
// Short words are omitted to avoid unselective sub-trigram scans. Too many terms
// fall back rather than arbitrarily keeping the first concepts in a question.
func discoveryDescriptionTerms(question string) []string {
	var terms []string
	seen := map[string]bool{}
	for _, token := range strings.FieldsFunc(strings.ToLower(question), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' }) {
		if utf8.RuneCountInString(token) < 3 {
			continue
		}
		if !seen[token] {
			seen[token] = true
			terms = append(terms, token)
		}
	}
	if !schemacatalog.ValidDescriptionTerms(terms) {
		return nil
	}
	return terms
}

func matchesDescriptionTerms(text string, terms []string) bool {
	text = strings.ToLower(text)
	for _, term := range terms {
		if strings.Contains(text, strings.ToLower(term)) {
			return true
		}
	}
	return false
}

// Optional atomic staging inside the existing discovery preparation deadline.
// Every match is kept. Any continuation, incomplete hydration or budget failure
// discards this fast path; normal model-directed navigation remains available.
func (s *Server) prepareDiscoveryDescriptions(ctx context.Context, tenant string, in QuestionRequest, known map[string]int64) (_ *preparedQuestion, err error) {
	start := time.Now()
	defer func() { s.recordPreparation("descriptions", start, err, 0) }()
	reader, ok := s.options.Meaning.(schemacatalog.DescriptionTermReader)
	terms := discoveryDescriptionTerms(in.Question)
	if !ok || len(terms) == 0 || len(known) == 0 || len(known) > discoveryPreparationCandidates {
		return nil, preparationFallback("terms_or_capability")
	}
	lookup, ok := s.catalog.(FieldLookup)
	if !ok {
		return nil, preparationFallback("no_field_lookup")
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
	bound.catalog = struct {
		Catalog
		FieldLookup
	}{discoveryCatalog{Catalog: s.catalog, generations: known}, lookup}
	noExamples := func(jsonprofile.Collection, string) bool { return false }
	p, err := bound.prepareQuestionMetadata(ctx, tenant, in, noExamples, true)
	if err != nil {
		return nil, err
	}
	nav := p.metadata.DescriptionNavigation
	if nav == nil || p.descriptionRevision == nil {
		return nil, preparationFallback("no_partial_notes")
	}
	trace := &QuestionFieldNavigation{Searches: []QuestionFieldSearch{}, EmptySearchesRemaining: questionFieldEmptySearches}
	for _, id := range ids {
		if !partialDescriptionCollection(p, id) {
			continue // Its complete notes were already loaded.
		}
		page, err := reader.SearchDescriptionTerms(ctx, tenant, schemacatalog.DescriptionSearch{Collection: id, IncludeFields: true, Revision: nav.Revision, Limit: questionDescriptionPage}, terms)
		if err != nil {
			return nil, err
		}
		if page.NextID != "" || len(page.Descriptions) > questionDescriptionPage {
			return nil, preparationFallback("note_continuation")
		}
		search := QuestionDescriptionSearch{QuestionDescriptionLookup: QuestionDescriptionLookup{Collection: id}, AnyText: append([]string(nil), terms...), DescriptionIDs: []string{}}
		previous := ""
		for _, d := range page.Descriptions {
			if d.ID <= previous || !matchesDescriptionTerms(d.Text, terms) {
				return nil, ErrConflict
			}
			previous = d.ID
			search.DescriptionIDs = append(search.DescriptionIDs, d.ID)
		}
		if err := mergeQuestionDescriptions(p, id, page); err != nil {
			return nil, err
		}
		nav.Searches = append(nav.Searches, search)
	}
	// Complete small note sets may also ground fields in non-partial candidates.
	// Hydration closes over all notes for each matched field, even nonmatching ones.
	notes := append([]QuestionDescription(nil), p.metadata.Descriptions...)
	for _, note := range notes {
		if note.Scope.Field == "" || len(note.Scope.Collections) != 1 || !matchesDescriptionTerms(note.Text, terms) {
			continue
		}
		id := note.Scope.Collections[0]
		if _, ok := p.scopes[id]; !ok || p.fields[id][note.Scope.Field] {
			continue
		}
		if len(trace.Searches) >= 20 {
			return nil, errQuestionMetadataBudget
		}
		if err := bound.loadQuestionFields(ctx, tenant, p, QuestionFieldLookup{Collection: id, DescriptionID: note.ID}, trace, noExamples); err != nil {
			return nil, err
		}
		if len(trace.Searches[len(trace.Searches)-1].FieldIDs) != 1 {
			return nil, preparationFallback("missing_described_field")
		}
	}
	if len(trace.Searches) == 0 || !descriptionSearchesComplete(p) {
		return nil, preparationFallback("incomplete_description_evidence")
	}
	if err := bound.checkFieldMetadata(ctx, tenant, p); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.prefetchedFields = trace
	return p, nil
}

const discoveryDescriptionQueryInstructions = `The server prefetched scoped description matches using literal OR words from the question.
query_metadata.description_navigation records these any_text terms and matching note IDs;
field_navigation records the exact inferred fields loaded from those notes. All notes on each
retrieved field are included, even conflicting notes with different wording. No fields are ranked away.
This is partial retrieval, NOT semantic recall or proof that another field/interpretation is absent.
Do not infer types or array correlation from prose; use the inferred field metadata.
If these fields, descriptions and approved mappings ground ALL requested conditions, return
action:"query" with collections and plan directly, or the explicitly offered
action:"aggregate" for a qualifying additive source count. Do not spend another call just selecting fields
already present. If context is missing or ambiguous, use select_fields/select_descriptions when offered,
continue discovery, or clarify. Never drop a predicate, guess a mapping or let prose authorize a join.

` + discoveryQueryInstructions
