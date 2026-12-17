package collectionapi

import (
	"encoding/json"
	"net/http"
	"reflect"
	"sort"

	"jsonstorage/internal/schemacatalog"
)

// A bounded hypothesis set, supplied by a caller or generated when Discover is true.
// Components are typed tuples, never concatenated strings or executable prose.
// Each extension is compared independently with Base, not with earlier entries.
type RelationshipRefinementRequest struct {
	Base       RelationshipValidationRequest  `json:"base"`
	Extensions [][]schemacatalog.RelationPair `json:"extensions"`
	Discover   bool                           `json:"discover,omitempty"`
}
type RelationshipRefinementCandidate struct {
	Validation RelationshipValidation             `json:"validation"`
	Comparison schemacatalog.RefinementComparison `json:"comparison"`
}
type RelationshipRefinement struct {
	Coverage   string                             `json:"coverage"`
	Baseline   RelationshipValidation             `json:"baseline"`
	Candidates []RelationshipRefinementCandidate  `json:"candidates"`
	Discovery  *schemacatalog.CompoundSuggestions `json:"discovery,omitempty"`
}

func (s *Server) refineRelationship(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in RelationshipRefinementRequest
	if !decode(w, r, &in) {
		return
	}
	base := in.Base
	if base.Definition.Validate(c.TenantID) != nil || base.Definition.Left.Collection != c.CollectionID || len(base.After) > 64 || len(base.RightAfter) > 64 || (!in.Discover && len(in.Extensions) < 1) || len(in.Extensions) > 8 || (in.Discover && len(in.Extensions) > 0) {
		fail(w, ErrInvalid)
		return
	}
	var discovery *schemacatalog.CompoundSuggestions
	if in.Discover {
		reader, ok := s.options.Relationships.(schemacatalog.CompoundReader)
		if !ok {
			fail(w, ErrUnsupported)
			return
		}
		page, err := reader.CompoundSuggestions(r.Context(), c, base.Definition)
		if err != nil {
			fail(w, err)
			return
		}
		if len(page.Extensions) > 8 || page.LeftSource == "" || page.RightSource == "" {
			fail(w, ErrNotReady)
			return
		}
		discovery = &page
		in.Extensions = page.Extensions
	}
	// Validate the entire hypothesis budget/shape before exact scans. Canonicalize only
	// for duplicate detection; the supplied tuple component order is preserved.
	definitions := []schemacatalog.RelationDefinition{base.Definition}
	seen := map[string]bool{}
	for _, extension := range in.Extensions {
		d := base.Definition
		d.Pairs = append(append([]schemacatalog.RelationPair{}, d.Pairs...), extension...)
		if len(extension) == 0 || d.Validate(c.TenantID) != nil {
			fail(w, ErrInvalid)
			return
		}
		keys := make([]string, len(extension))
		for i, p := range extension {
			b, _ := json.Marshal(p)
			keys[i] = string(b)
		}
		sort.Strings(keys)
		b, _ := json.Marshal(keys)
		if seen[string(b)] {
			fail(w, ErrInvalid)
			return
		}
		seen[string(b)] = true
		definitions = append(definitions, d)
	}
	if s.options.RelationshipValidation == nil {
		fail(w, ErrUnsupported)
		return
	}
	out := RelationshipRefinement{Coverage: "supplied_hypotheses_only_not_exhaustive", Candidates: []RelationshipRefinementCandidate{}, Discovery: discovery}
	if discovery != nil {
		out.Coverage = "metadata_generated_hypotheses_not_exhaustive"
	}
	for i, d := range definitions {
		if err := r.Context().Err(); err != nil {
			fail(w, err)
			return
		}
		req := base
		req.Definition = d
		v, err := s.options.RelationshipValidation.ValidateRelationship(r.Context(), c, req)
		if err == nil {
			err = r.Context().Err()
		}
		if err != nil {
			fail(w, err)
			return
		}
		if !v.Complete || !v.Evidence.Valid() || !reflect.DeepEqual(v.Definition, d) || v.LeftSource == "" || v.RightSource == "" {
			fail(w, ErrNotReady)
			return
		}
		if i == 0 {
			if discovery != nil && (v.LeftSource != discovery.LeftSource || v.RightSource != discovery.RightSource) {
				fail(w, ErrConflict)
				return
			}
			out.Baseline = v
			continue
		}
		if v.LeftSource != out.Baseline.LeftSource || v.RightSource != out.Baseline.RightSource || v.Evidence.Algorithm != out.Baseline.Evidence.Algorithm || v.Evidence.Left.Records != out.Baseline.Evidence.Left.Records || v.Evidence.Right.Records != out.Baseline.Evidence.Right.Records {
			fail(w, ErrConflict)
			return
		}
		out.Candidates = append(out.Candidates, RelationshipRefinementCandidate{Validation: v, Comparison: schemacatalog.CompareRefinement(out.Baseline.Evidence, v.Evidence)})
	}
	// No write, approval, automatic query or partial response occurs here.
	send(w, http.StatusOK, out)
}

// Metadata-only option: inspect hypotheses before spending an exact-scan budget.
func (s *Server) suggestRelationships(w http.ResponseWriter, r *http.Request) {
	c, ok := s.scope(w, r)
	if !ok {
		return
	}
	var in struct {
		Definition schemacatalog.RelationDefinition `json:"definition"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.Definition.Validate(c.TenantID) != nil || in.Definition.Left.Collection != c.CollectionID {
		fail(w, ErrInvalid)
		return
	}
	reader, ok := s.options.Relationships.(schemacatalog.CompoundReader)
	if !ok {
		fail(w, ErrUnsupported)
		return
	}
	out, err := reader.CompoundSuggestions(r.Context(), c, in.Definition)
	if err != nil {
		fail(w, err)
		return
	}
	send(w, http.StatusOK, out)
}
