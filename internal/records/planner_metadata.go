package records

import (
	"context"
	"strings"
	"unicode/utf8"
)

// SearchPlannerFields is intentionally not exposed as a new HTTP endpoint.
// Caller-bound description seeds never change ordinary catalog BM25 behavior.
func (s *Store) SearchPlannerFields(ctx context.Context, in CatalogRequest, version string, seeds []string) (Catalog, error) {
	if version == "" {
		return Catalog{}, problem("invalid_request", "catalog version required for description retrieval")
	}
	in.Limit = 64
	return s.SearchScopedPlannerFields(ctx, in, Scope{}, version, seeds)
}

// SearchScopedPlannerFields applies caller scope BEFORE ranking, truncation and
// ancestor/sibling expansion. Out-of-scope schemas must not consume the model's
// candidate budget. This is not authorization or automatic collection discovery.
// The legacy catalog loader still reads tenant metadata; no sublinear-work claim.
func (s *Store) SearchScopedPlannerFields(ctx context.Context, in CatalogRequest, scope Scope, version string, seeds []string) (Catalog, error) {
	if !validID(in.TenantID) || len(in.Query) > 2048 || !utf8.ValidString(in.Query) || len(seeds) > 32 || in.Limit < 0 || in.Limit > 64 || len(scope.Collections) > 32 || len(scope.CohortIDs) > 32 {
		return Catalog{}, problem("invalid_request", "invalid planner field seeds")
	}
	for _, list := range [][]string{scope.Collections, scope.CohortIDs} {
		for _, v := range list {
			if len(v) > 2048 || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
				return Catalog{}, problem("invalid_request", "invalid planner scope")
			}
		}
	}
	if err := s.mu.Foreground(ctx); err != nil {
		return Catalog{}, err
	}
	defer s.mu.Unlock()
	cat, err := s.catalogLocked(ctx, in.TenantID)
	if err != nil {
		return cat, err
	}
	if version != "" && cat.CatalogVersion != version {
		return Catalog{}, problem("stale_snapshot", "catalog changed during description retrieval")
	}
	cohorts := map[string]bool{}
	for _, id := range scope.CohortIDs {
		cohorts[id] = true
	}
	var membership map[string]bool
	if len(scope.Collections) > 0 {
		cells, complete, err := s.descriptionSummariesLocked(ctx, in.TenantID, scope)
		if err != nil {
			return Catalog{}, err
		}
		if !complete {
			return Catalog{}, problem("catalog_incomplete", "scoped planner membership is unavailable")
		}
		membership = map[string]bool{}
		cat.RecordCount = 0
		for _, cell := range cells {
			cat.RecordCount += cell.Records
			cat.Complete = cat.Complete && cell.Truncated == 0
			for id, count := range cell.Fields {
				if count > 0 {
					membership[id] = true
				}
			}
		}
	}
	selected := make([]Field, 0, len(cat.Fields))
	for _, f := range cat.Fields {
		if len(cohorts) > 0 && !cohorts[f.CohortID] {
			continue
		}
		if membership != nil && !membership[f.FieldID] {
			continue
		}
		selected = append(selected, f)
	}
	cat.Fields = selected
	limit := in.Limit
	if limit == 0 {
		limit = 20
	}
	return retrieveSeededFields(ctx, cat, in.Query, limit, seeds)
}

// DescriptionMatchesQuery is a cheap retrieval signal, not semantic confidence.
// Reuse catalog token boundaries and ignore common question/description words.
func DescriptionMatchesQuery(question, text string) bool {
	stop := map[string]bool{}
	for _, w := range strings.Fields("a an and are as at be by data describe description do does field for from have how i in is it many me my of on or records show that the their these this to user value values what which with would") {
		stop[w] = true
	}
	terms := map[string]bool{}
	for _, w := range lexicalTokens(question) {
		if !stop[w] {
			terms[w] = true
		}
	}
	for _, w := range lexicalTokens(text) {
		if terms[w] {
			return true
		}
	}
	return false
}
