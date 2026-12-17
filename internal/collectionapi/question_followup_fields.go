package collectionapi

import (
	"context"

	"jsonstorage/internal/jsonprofile"
)

// Reuse literal identifier hints, not domain-specific meanings. This optional
// look-ahead admits at most four complete pages across ALL resolved collections.
// Partial pages/misses fall back to ordinary model navigation. Admitted searches
// are loaded again by the ordinary evidence/description guards; hints never choose
// predicates or assert that a question's requested conditions were satisfied.
func (s *Server) followUpLiteralFields(ctx context.Context, tenant string, in QuestionRequest, p *preparedQuestion) ([]QuestionFieldLookup, error) {
	terms := discoveryFieldTerms(in.Question)
	if len(terms) == 0 || len(in.Scope) == 0 || len(terms)*len(in.Scope) > 4 {
		return nil, nil
	}
	loaded := 0
	for _, col := range p.metadata.Collections {
		loaded += len(col.Fields)
	}
	lookups := []QuestionFieldLookup{}
	for _, term := range terms {
		matched := false
		for _, col := range in.Scope {
			header := p.schemas[col.Collection]
			page, err := s.questionFields(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: col.Collection}, FieldSearch{Generation: header.Generation, Limit: questionFieldPageSize, Text: term})
			if err != nil {
				return nil, err
			}
			if page.Generation != header.Generation || page.Source != header.Source || !page.CoverageComplete {
				return nil, ErrConflict
			}
			loaded += len(page.Fields)
			if page.NextPath != "" || loaded > questionFieldTotal {
				return nil, nil
			}
			matched = matched || len(page.Fields) > 0
			lookups = append(lookups, QuestionFieldLookup{Collection: col.Collection, Text: term})
		}
		if !matched {
			return nil, nil
		}
	}
	return lookups, nil
}
