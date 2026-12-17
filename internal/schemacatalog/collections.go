package schemacatalog

import (
	"context"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// CollectionReader discovers published catalog entries, not all stored or
// pending collections. A page is a current metadata read, not an execution cut.
// Callers must check schema readiness before using its generation for a query.
type CollectionReader interface {
	Collections(context.Context, string, CollectionSearch) (CollectionPage, error)
}

// Text, FieldText and DescriptionText are literal case-insensitive substrings,
// combined with AND. DescriptionText matches live notes explicitly scoped to a
// collection (including subset/field scopes), not tenant-wide notes or values.
// FieldText matches inferred paths, never raw values or private value sketches.
// Keep filters unchanged when continuing with AfterCollection. Concurrent entries
// inserted before the cursor require a fresh traversal; pages are not a snapshot.
type CollectionSearch struct {
	// ExactCollection is a case-sensitive identity lookup, exclusive with all
	// substring filters and cursors. A miss is not evidence of absent records.
	ExactCollection string `json:"exact_collection,omitempty"`
	AfterCollection string `json:"after_collection,omitempty"`
	Limit           int    `json:"limit"`
	Text            string `json:"text,omitempty"`
	FieldText       string `json:"field_text,omitempty"`
	DescriptionText string `json:"description_text,omitempty"`
	// Tags requires every normalized label; other filters still combine with AND.
	Tags []string `json:"tags,omitempty"`
}

type CollectionEntry struct {
	Collection   string   `json:"collection"`
	Generation   int64    `json:"generation"`
	Tags         []string `json:"tags,omitempty"`
	TagsRevision int64    `json:"tags_revision,omitempty"`
}

type CollectionPage struct {
	Collections    []CollectionEntry `json:"collections"`
	NextCollection string            `json:"next_collection,omitempty"`
	Coverage       string            `json:"coverage"`
	Freshness      string            `json:"freshness"`
}

func (s CollectionSearch) Validate(tenant string) error {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: "catalog"}).Validate() != nil || s.Limit < 1 || s.Limit > 100 {
		return ErrSearch
	}
	if _, err := NormalizeCollectionTags(s.Tags); err != nil {
		return ErrSearch
	}
	if s.ExactCollection != "" && ((jsonprofile.Collection{TenantID: tenant, CollectionID: s.ExactCollection}).Validate() != nil || s.Text != "" || s.FieldText != "" || s.DescriptionText != "" || s.AfterCollection != "" || len(s.Tags) > 0) {
		return ErrSearch
	}
	if s.AfterCollection != "" && (jsonprofile.Collection{TenantID: tenant, CollectionID: s.AfterCollection}).Validate() != nil {
		return ErrSearch
	}
	for _, text := range []string{s.Text, s.FieldText, s.DescriptionText} {
		if len(text) > 256 || !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
			return ErrSearch
		}
	}
	return nil
}
