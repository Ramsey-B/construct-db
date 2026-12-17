package schemacatalog

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

// Reader is a trusted internal metadata port, not a model/public API. Fields may
// contain sensitive Examples; outward consumers MUST strip them unless explicit
// tenant/collection/field/audience policy authorizes exposure. HTTP field search
// always strips values; its dedicated example endpoint owns that authorization.
// Reader returns bounded metadata, never an implicitly truncated full schema.
// Header omits fields. Lookup requires complete current-version evidence and
// returns only requested fields, failing if any ID is absent. Search is a
// byte-ordered path page. Each call sees ONE atomic generation;
// revision=0 is allowed only for Lookup and means capture the current generation.
// Search requires current-version evidence (incomplete populations stay visible).
// Search text is a literal case-insensitive substring, not SQL or a wildcard.
type Reader interface {
	Header(context.Context, jsonprofile.Collection) (Generation, error)
	Search(context.Context, jsonprofile.Collection, Search) (Page, error)
	Lookup(context.Context, jsonprofile.Collection, int64, []string) (Generation, error)
}

// CurrentSearchReader atomically captures the current header and one bounded
// ordered field page. It is separate from generation-pinned Search so public
// continuation semantics cannot accidentally drift to a newer generation.
type CurrentSearchReader interface {
	SearchCurrent(context.Context, jsonprofile.Collection, Search) (Page, error)
}

type Catalog interface {
	Repository
	Reader
}

type Search struct {
	Revision  int64
	AfterPath string
	Limit     int
	Text      string
	// AnyText is a bounded OR of literal path substrings, exclusive with Text.
	AnyText []string
	Type    string
}

type Page struct {
	Header   Generation
	Fields   []jsonprofile.Field
	NextPath string
}

var ErrSearch = errors.New("invalid schema lookup")

func (s Search) Validate() error {
	if len(s.AnyText) > 5 || (len(s.AnyText) > 0 && s.Text != "") {
		return ErrSearch
	}
	for _, term := range s.AnyText {
		if term == "" || len(term) > 128 || !utf8.ValidString(term) || strings.ContainsRune(term, 0) {
			return ErrSearch
		}
	}
	if s.Revision < 1 || s.Limit < 1 || s.Limit > 100 || len(s.AfterPath) > 4096 || len(s.Text) > 256 || !utf8.ValidString(s.AfterPath) || !utf8.ValidString(s.Text) || strings.ContainsRune(s.AfterPath+s.Text, 0) {
		return ErrSearch
	}
	switch s.Type {
	case "", "string", "number", "boolean", "null", "object", "array":
		return nil
	default:
		return ErrSearch
	}
}

func ValidateLookup(revision int64, ids []string) error {
	if revision < 0 || len(ids) > 32 {
		return ErrSearch
	}
	for _, id := range ids {
		if len(id) == 0 || len(id) > 128 || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
			return ErrSearch
		}
	}
	return nil
}
