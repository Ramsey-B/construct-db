package planner

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strconv"

	"jsonstorage/internal/records"
)

const MaxDescriptions = 16
const MaxDescriptionContextBytes = 8 * 1024

// All admitted annotations cover the entire declared query scope, not merely
// all currently observed records. Opaque metadata IDs and tenant IDs stay out.
type DescriptionContext struct {
	Reference       string   `json:"reference"`
	Revision        int64    `json:"revision"`
	ScopeRevision   int64    `json:"scope_revision,omitempty"`
	Text            string   `json:"text"`
	FieldPath       string   `json:"field_path,omitempty"`
	FieldIDs        []string `json:"field_ids"`
	BindingStatus   string   `json:"binding_status"`
	MatchingRecords int64    `json:"matching_records"`
	FieldRecords    int64    `json:"field_records"`
}

func scopeContains(outer, inner records.Scope) bool {
	subset := func(a, b []string) bool {
		if len(a) == 0 {
			return true
		}
		if len(b) == 0 {
			return false
		}
		for _, v := range b {
			if !slices.Contains(a, v) {
				return false
			}
		}
		return true
	}
	return subset(outer.Collections, inner.Collections) && subset(outer.CohortIDs, inner.CohortIDs)
}

func descriptionPath(f *records.FieldTarget) string {
	if f == nil {
		return ""
	}
	out := "$"
	for _, seg := range f.Segments {
		if seg.Array {
			out += "[*]"
		} else {
			key, _ := json.Marshal(seg.Key)
			out += "[" + string(key) + "]"
		}
	}
	return out
}

// Return an abstention reason if relevant scoped context cannot be safely
// admitted. Do not silently drop required meaning, infer overrides, or widen scope.
func selectDescriptions(in Request, cat records.Catalog, resolved records.DescriptionResolution) ([]DescriptionContext, []string, string) {
	base := map[string]bool{}
	for _, f := range cat.Fields {
		base[f.FieldID] = true
	}
	selected := map[int]bool{}
	paths := map[string]bool{}
	for i, d := range resolved.Descriptions {
		body := d.Entry.Description
		path := descriptionPath(body.Field)
		relevant := records.DescriptionMatchesQuery(in.Question, body.Text) || records.DescriptionMatchesQuery(in.Question, path)
		for _, id := range d.FieldIDs {
			relevant = relevant || base[id]
		}
		// Whole-scope general context is intentionally included regardless of
		// lexical overlap; subset-only general context must first be relevant.
		relevant = relevant || (body.Field == nil && scopeContains(d.Selector, in.Scope))
		if relevant {
			selected[i] = true
			if path != "" {
				paths[path] = true
			}
		}
	}
	// Once a field meaning is relevant, include competing definitions of that
	// path even when their prose does not match the question lexically.
	for i, d := range resolved.Descriptions {
		if paths[descriptionPath(d.Entry.Description.Field)] {
			selected[i] = true
		}
	}
	contexts := []DescriptionContext{}
	seedSet := map[string]bool{}
	definitions := map[string]string{}
	for i, d := range resolved.Descriptions {
		if !selected[i] {
			continue
		}
		if !scopeContains(d.Selector, in.Scope) {
			return nil, nil, "ambiguous_request"
		}
		path := descriptionPath(d.Entry.Description.Field)
		if path != "" {
			if d.BindingStatus != "observed" && d.BindingStatus != "partially_observed" {
				return nil, nil, "insufficient_context"
			}
			if prior, ok := definitions[path]; ok && prior != d.Entry.Description.Text {
				return nil, nil, "ambiguous_request"
			}
			definitions[path] = d.Entry.Description.Text
		}
		for _, id := range d.FieldIDs {
			seedSet[id] = true
		}
		contexts = append(contexts, DescriptionContext{Reference: referenceID(len(contexts)), Revision: d.Entry.Revision, ScopeRevision: d.ScopeRevision, Text: d.Entry.Description.Text, FieldPath: path, FieldIDs: slices.Clone(d.FieldIDs), BindingStatus: d.BindingStatus, MatchingRecords: d.MatchingRecords, FieldRecords: d.FieldRecords})
	}
	seeds := []string{}
	for id := range seedSet {
		seeds = append(seeds, id)
	}
	sort.Strings(seeds)
	raw, _ := json.Marshal(contexts)
	if len(contexts) > MaxDescriptions || len(raw) > MaxDescriptionContextBytes || len(seeds) > 32 {
		return nil, nil, "insufficient_context"
	}
	return contexts, seeds, ""
}

func referenceID(n int) string {
	return "d" + strconv.Itoa(n+1)
}

func (s *Service) describedContext(ctx context.Context, in Request, cat records.Catalog) (Context, string, error) {
	input, err := makeContext(in, cat)
	if err != nil {
		return input, "", err
	}
	// Avoid the profile-resolution scan entirely for tenants without descriptions.
	list, err := s.store.ListCatalogMetadata(ctx, "description", records.CatalogListRequest{TenantID: in.TenantID, Limit: 1, CatalogVersion: cat.CatalogVersion})
	if err != nil {
		return input, "", err
	}
	if len(list.Entries) == 0 {
		return input, "", nil
	}
	resolved, err := s.store.ResolveDescriptions(ctx, records.DescriptionResolveRequest{TenantID: in.TenantID, Scope: in.Scope, SnapshotID: cat.SnapshotID, CatalogVersion: cat.CatalogVersion})
	if err != nil {
		return input, "", err
	}
	descriptions, seeds, reason := selectDescriptions(in, cat, resolved)
	if reason != "" {
		return input, reason, nil
	}
	if len(seeds) > 0 {
		cat, err = s.store.SearchScopedPlannerFields(ctx, records.CatalogRequest{TenantID: in.TenantID, Query: in.Question, Limit: 64}, in.Scope, cat.CatalogVersion, seeds)
		if err != nil {
			return input, "", err
		}
		input, err = makeContext(in, cat)
		if err != nil {
			return input, "", err
		}
	}
	allowed := map[string]bool{}
	for _, f := range input.Fields {
		allowed[f.FieldID] = true
	}
	for _, id := range seeds {
		if !allowed[id] {
			return input, "insufficient_context", nil
		}
	}
	input.Descriptions = descriptions
	input.CoverageComplete = input.CoverageComplete && resolved.CoverageComplete
	raw, _ := json.Marshal(input)
	if len(raw) > MaxContextBytes {
		return Context{}, "", failure("too_large", "described planner context exceeds 64 KiB; narrow the scope")
	}
	return input, "", nil
}
