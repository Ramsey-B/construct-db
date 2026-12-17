package collectionapi

import (
	"context"
	"maps"
	"sort"

	"jsonstorage/internal/schemacatalog"
)

// A small complete description-search page is useful only with its meanings.
// Inspect every match, not a ranked/first-match subset, and optionally one full
// neighbor frontier. These are metadata work bounds, never execution-scope or
// stored-collection limits. The caller admits all staging atomically under the
// existing context caps; ordinary explicit navigation is always the fallback.
func (s *Server) prefetchDiscoveryMatches(ctx context.Context, tenant string, page schemacatalog.CollectionPage, known map[string]int64, inspected map[string]bool, priorInspections int) []discoveryInspection {
	const workLimit = 8
	const candidateLimit = discoveryPreparationCandidates
	remaining := s.questionPolicy().DiscoveryCalls + s.questionPolicy().MaxCollections - 1 - priorInspections
	if s.options.Meaning == nil || len(page.Collections) < 2 || len(page.Collections) > workLimit || page.NextCollection != "" || len(known) > candidateLimit || remaining < len(page.Collections) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, discoveryPrefetchTimeout)
	defer cancel()
	next, done := maps.Clone(known), maps.Clone(inspected)
	if done == nil {
		done = map[string]bool{}
	}
	var staged []discoveryInspection
	read := func(id string) bool {
		inspection, err := s.readDiscoveryInspection(ctx, tenant, id, next)
		if err != nil || ctx.Err() != nil {
			return false
		}
		for _, entry := range inspection.RelatedCollections {
			next[entry.Collection] = entry.Generation
		}
		if len(next) > candidateLimit {
			return false
		}
		staged = append(staged, inspection)
		done[id] = true
		return true
	}
	for _, entry := range page.Collections {
		if !done[entry.Collection] && !read(entry.Collection) {
			return nil
		}
	}
	// Only neighbors exposed by this batch, not arbitrary earlier search results.
	var frontier []string
	for id := range next {
		if _, wasKnown := known[id]; !wasKnown && !done[id] {
			frontier = append(frontier, id)
		}
	}
	if len(staged)+len(frontier) <= min(workLimit, remaining) {
		sort.Strings(frontier)
		for _, id := range frontier {
			if !read(id) {
				return nil
			}
		}
	}
	return staged
}
