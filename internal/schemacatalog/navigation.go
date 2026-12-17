package schemacatalog

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"
)

type NavigationSearch struct {
	Terms []string `json:"terms"`
	Limit int      `json:"limit"`
}

func (s NavigationSearch) Validate() error {
	if len(s.Terms) < 1 || len(s.Terms) > 8 || s.Limit < 1 || s.Limit > 20 {
		return errors.New("invalid navigation search")
	}
	seen := map[string]bool{}
	for _, term := range s.Terms {
		key := strings.ToLower(strings.TrimSpace(term))
		if len(key) < 2 || len(key) > 128 || !utf8.ValidString(key) || strings.ContainsRune(key, 0) || seen[key] {
			return errors.New("invalid navigation term")
		}
		seen[key] = true
	}
	return nil
}

type NavigationMatch struct {
	Kind     string   `json:"kind"`
	Text     string   `json:"text"`
	FieldID  string   `json:"field_id,omitempty"`
	FieldIDs []string `json:"field_ids,omitempty"`
	Path     string   `json:"path,omitempty"`
}

type CollectionCard struct {
	Collection string            `json:"collection"`
	Generation int64             `json:"generation"`
	Score      float64           `json:"score"`
	Matches    []NavigationMatch `json:"matches"`
}

type NavigationPage struct {
	Cards            []CollectionCard `json:"cards"`
	Coverage         string           `json:"coverage"`
	SemanticCoverage string           `json:"semantic_coverage"`
}

// NavigationReader returns bounded retrieval evidence, never execution
// authority or a complete tenant inventory.
type NavigationReader interface {
	NavigationCandidates(context.Context, string, NavigationSearch) (NavigationPage, error)
}

// NavigationBatchReader reads every retrieval window from one catalog cut.
// Callers fall back to NavigationReader for compatible adapters, but production
// stores should implement this so concurrent publication cannot manufacture a
// mixed-generation candidate set before planning begins.
type NavigationBatchReader interface {
	NavigationCandidatesBatch(context.Context, string, []NavigationSearch) ([]NavigationPage, error)
}
