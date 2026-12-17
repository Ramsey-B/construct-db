package schemacatalog

import (
	"context"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// CollectionTags are caller-owned semantic labels, not identity namespaces,
// access-control scopes or relationship approval. They outlive schema versions.
type CollectionTags struct {
	Revision int64    `json:"revision"`
	Tags     []string `json:"tags"`
}

type CollectionTagsWrite struct {
	ExpectedRevision int64    `json:"expected_revision"`
	Tags             []string `json:"tags"`
}

type CollectionTagStore interface {
	GetCollectionTags(context.Context, jsonprofile.Collection) (CollectionTags, error)
	PutCollectionTags(context.Context, jsonprofile.Collection, string, CollectionTagsWrite) (CollectionTags, error)
}

// NormalizeCollectionTags gives labels set semantics and stable wire ordering.
// Bounds apply to metadata only, never collection fields or record population.
func NormalizeCollectionTags(tags []string) ([]string, error) {
	if len(tags) > 64 {
		return nil, ErrSearch
	}
	seen := map[string]bool{}
	out := []string{}
	for _, tag := range tags {
		if !utf8.ValidString(tag) || len(tag) > 256 || strings.IndexFunc(tag, unicode.IsControl) >= 0 {
			return nil, ErrSearch
		}
		tag = strings.ToLower(strings.TrimSpace(tag))
		if tag == "" || len(tag) > 64 {
			return nil, ErrSearch
		}
		if !seen[tag] {
			out = append(out, tag)
			seen[tag] = true
		}
	}
	sort.Strings(out)
	return out, nil
}
