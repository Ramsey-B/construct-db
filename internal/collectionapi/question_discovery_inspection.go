package collectionapi

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"sort"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const (
	requirementRelationPageSize  = 8
	requirementRelationMinPages  = 2
	requirementRelationMaxPages  = 8
	requirementRelationPageReads = 16
)

// readDiscoveryInspection stages bounded metadata without changing model-visible
// state. Prefetch may discard it; explicit inspection uses the same checks.
func (s *Server) readDiscoveryInspection(ctx context.Context, tenant, collection string, known map[string]int64) (discoveryInspection, error) {
	return s.readDiscoveryInspectionRelations(ctx, tenant, collection, known, nil)
}

func (s *Server) readRequirementRelations(ctx context.Context, tenant, collection string, peers, terms []string, pages int) (schemacatalog.RelationPage, error) {
	if pages < requirementRelationMinPages || pages > requirementRelationMaxPages {
		return schemacatalog.RelationPage{}, ErrConflict
	}
	preferred := []string{}
	for _, peer := range peers {
		if peer != collection {
			preferred = append(preferred, peer)
		}
	}
	page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
	excluded := []string{}
	seen := map[string]schemacatalog.DeclaredRelation{}
	for attempt := 0; attempt < pages; attempt++ {
		part, err := s.options.Meaning.Relations(ctx, tenant, schemacatalog.RelationSearch{Collection: collection, State: "approved", Limit: requirementRelationPageSize, PreferredPeers: preferred, RelevantTerms: terms, ExcludedIDs: excluded})
		if err != nil {
			return schemacatalog.RelationPage{}, err
		}
		if len(part.Relations) > requirementRelationPageSize {
			return schemacatalog.RelationPage{}, ErrConflict
		}
		added := 0
		for _, relation := range part.Relations {
			if prior, ok := seen[relation.ID]; ok {
				if !reflect.DeepEqual(prior, relation) {
					return schemacatalog.RelationPage{}, ErrConflict
				}
				continue
			}
			seen[relation.ID] = relation
			excluded = append(excluded, relation.ID)
			page.Relations = append(page.Relations, relation)
			added++
		}
		page.NextID = part.NextID
		// Direct repository ranking has already searched the complete indexed
		// adjacency. When its first full page is a lexical tie of policy-compatible
		// inferred edges with a strictly stronger measured tier, additional
		// exclusion pages can only return equally worded weaker associations. Keep
		// the normal continuation path for mixed wording, explicit relationships,
		// and flat scores. This avoids spending the optional graph-warmup deadline
		// rereading dozens of low-strength neighbors after the differentiated top-k
		// is already present.
		if attempt == 0 && dominantMeasuredAssociationPage(part.Relations, terms) {
			break
		}
		if part.NextID == "" || added == 0 {
			break
		}
	}
	page.Relations = rankRequirementRelations(page.Relations, preferred, terms)
	if len(page.Relations) > requirementRelationPageSize {
		page.NextID = "ranked-continuation-remains"
	}
	return page, nil
}

func dominantMeasuredAssociationPage(relations []schemacatalog.DeclaredRelation, terms []string) bool {
	if len(relations) < 2 || len(terms) == 0 {
		return false
	}
	relevance := -1
	minimum, maximum := 2.0, -1.0
	policy := ""
	for _, relation := range relations {
		if relation.State != schemacatalog.AutomaticInferredState || relation.Inference == nil || !relation.Inference.Valid() {
			return false
		}
		if policy == "" {
			policy = relation.Inference.PolicyDigest
		} else if policy != relation.Inference.PolicyDigest {
			return false
		}
		raw, _ := json.Marshal(relation)
		text := strings.ToLower(string(raw))
		current := 0
		for _, term := range terms {
			term = strings.ToLower(strings.TrimSpace(term))
			if term != "" && strings.Contains(text, term) {
				current += len(term) + 1
			}
		}
		if relevance < 0 {
			relevance = current
		} else if relevance != current {
			return false
		}
		minimum = min(minimum, relation.Inference.Score)
		maximum = max(maximum, relation.Inference.Score)
	}
	return relevance > 0 && maximum > minimum
}

// Continuation reads do not enlarge model context. They let question vocabulary
// and already nominated peer collections compete over a larger, still bounded
// adjacency window before retaining the original eight-edge working set.
func rankRequirementRelations(relations []schemacatalog.DeclaredRelation, peers, terms []string) []schemacatalog.DeclaredRelation {
	peer := map[string]bool{}
	for _, collection := range peers {
		peer[collection] = true
	}
	type ranked struct {
		relation schemacatalog.DeclaredRelation
		score    int
	}
	items := make([]ranked, 0, len(relations))
	for _, relation := range relations {
		score := 0
		if peer[relation.Definition.Left.Collection] {
			score += 1 << 20
		}
		if peer[relation.Definition.Right.Collection] {
			score += 1 << 20
		}
		raw, _ := json.Marshal(relation)
		text := strings.ToLower(string(raw))
		for _, term := range terms {
			term = strings.ToLower(strings.TrimSpace(term))
			if term != "" && strings.Contains(text, term) {
				score += len(term) + 1
			}
		}
		items = append(items, ranked{relation: relation, score: score})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].score > items[j].score })
	out := make([]schemacatalog.DeclaredRelation, 0, len(items))
	for _, item := range items {
		out = append(out, item.relation)
	}
	return out
}

// A replay validates the originally observed edges by identity, not their rank
// in a live page. New background discoveries may move old edges off that page.
// Descriptions and previously missing published endpoints are still rechecked.
func (s *Server) replayDiscoveryInspection(ctx context.Context, tenant string, prior discoveryInspection) (discoveryInspection, error) {
	page := schemacatalog.RelationPage{}
	if prior.MoreRelations {
		page.NextID = "observed-partial-page"
	}
	for _, expected := range prior.Relations {
		actual, err := s.observedDiscoveryRelation(ctx, tenant, expected)
		if err != nil {
			return discoveryInspection{}, err
		}
		page.Relations = append(page.Relations, actual)
	}
	return s.readDiscoveryInspectionRelations(ctx, tenant, prior.Collection, prior.knownBefore, &page)
}

func (s *Server) observedDiscoveryRelation(ctx context.Context, tenant string, expected QuestionRelation) (schemacatalog.DeclaredRelation, error) {
	actual, err := s.options.Meaning.Relation(ctx, tenant, expected.ID)
	if err != nil {
		return schemacatalog.DeclaredRelation{}, err
	}
	if !schemacatalog.ExecutableRelationState(actual.State) || !reflect.DeepEqual(questionRelation(actual), expected) && !compatibleInferredRelation(expected, actual) {
		return schemacatalog.DeclaredRelation{}, ErrConflict
	}
	return actual, nil
}

func (s *Server) readDiscoveryInspectionRelations(ctx context.Context, tenant, collection string, known map[string]int64, observed *schemacatalog.RelationPage) (discoveryInspection, error) {
	known = maps.Clone(known)
	inspection := discoveryInspection{Collection: collection, Descriptions: []QuestionDescription{}, Relations: []QuestionRelation{}, RelatedCollections: []schemacatalog.CollectionEntry{}}
	inspection.knownBefore = maps.Clone(known)
	if s.options.Meaning != nil {
		dp, err := s.options.Meaning.Descriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: collection, IncludeFields: true, Limit: 8})
		if err != nil {
			return discoveryInspection{}, err
		}
		var rp schemacatalog.RelationPage
		if observed != nil {
			rp = *observed
		} else {
			rp, err = s.options.Meaning.Relations(ctx, tenant, schemacatalog.RelationSearch{Collection: collection, State: "approved", Limit: 8})
			if err != nil {
				return discoveryInspection{}, err
			}
		}
		if len(dp.Descriptions) > 8 || len(rp.Relations) > requirementRelationPageSize {
			return discoveryInspection{}, ErrConflict
		}
		inspection.MoreDescriptions = dp.NextID != ""
		inspection.MoreRelations = rp.NextID != ""
		// Field notes can fill the first page and hide collection/subset meaning.
		// Preserve that page and its incompleteness, adding a separate bounded
		// broad-scope page. Replay uses both reads, with the same revision fence.
		if dp.NextID != "" {
			broad, err := s.options.Meaning.Descriptions(ctx, tenant, schemacatalog.DescriptionSearch{Collection: collection, Limit: 8})
			if err != nil {
				return discoveryInspection{}, err
			}
			if len(broad.Descriptions) > 8 {
				return discoveryInspection{}, ErrConflict
			}
			for _, d := range broad.Descriptions {
				duplicate := false
				for _, prior := range dp.Descriptions {
					if prior.ID == d.ID {
						if !reflect.DeepEqual(prior, d) {
							return discoveryInspection{}, ErrConflict
						}
						duplicate = true
					}
				}
				if !duplicate {
					dp.Descriptions = append(dp.Descriptions, d)
				}
			}
		}
		for _, d := range dp.Descriptions {
			if d.Deleted || d.Revision < 1 {
				return discoveryInspection{}, ErrConflict
			}
			inspection.Descriptions = append(inspection.Descriptions, QuestionDescription{ID: d.ID, Revision: d.Revision, Scope: d.Scope, Text: d.Text, Aliases: d.Aliases, Generated: d.Generated})
		}
		for _, r := range rp.Relations {
			if !schemacatalog.ExecutableRelationState(r.State) || r.Revision < 1 {
				return discoveryInspection{}, ErrConflict
			}
			inspection.Relations = append(inspection.Relations, questionRelation(r))
			// Follow one bounded approved edge using catalog metadata, not
			// another model call. An endpoint name alone isn't discovered:
			// require an exact tenant-scoped published entry before selection.
			neighbor := r.Definition.Right.Collection
			if r.Definition.Right.Collection == collection {
				neighbor = r.Definition.Left.Collection
			} else if r.Definition.Left.Collection != collection {
				return discoveryInspection{}, ErrConflict
			}
			if _, ok := known[neighbor]; ok {
				continue
			}
			if (jsonprofile.Collection{TenantID: tenant, CollectionID: neighbor}).Validate() != nil {
				return discoveryInspection{}, ErrConflict
			}
			page, err := s.options.Collections.Collections(ctx, tenant, schemacatalog.CollectionSearch{Limit: 1, ExactCollection: neighbor})
			if err != nil {
				return discoveryInspection{}, err
			}
			if page.Coverage != "published_schemas_only" || page.Freshness != "unchecked" || len(page.Collections) > 1 || page.NextCollection != "" {
				return discoveryInspection{}, ErrConflict
			}
			for _, entry := range page.Collections {
				if entry.Collection != neighbor {
					return discoveryInspection{}, ErrConflict
				}
				if entry.Generation < 1 {
					return discoveryInspection{}, ErrConflict
				}
				known[neighbor] = entry.Generation
				inspection.RelatedCollections = append(inspection.RelatedCollections, entry)
				break
			}
		}
	}
	return inspection, nil
}
