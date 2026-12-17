package schemacatalog

import (
	"context"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

type ChildSearch struct {
	Revision  int64
	Parent    string
	AfterPath string
	Limit     int
}

func (s ChildSearch) Validate() error {
	if s.Revision < 1 || s.Parent == "" || len(s.Parent) > 4096 || len(s.AfterPath) > 4096 || s.Limit < 1 || s.Limit > 100 || !utf8.ValidString(s.Parent+s.AfterPath) || strings.ContainsRune(s.Parent+s.AfterPath, 0) {
		return ErrSearch
	}
	return nil
}

type FieldNode struct {
	FieldID        string           `json:"field_id,omitempty"`
	Path           string           `json:"path"`
	Parent         string           `json:"parent,omitempty"`
	Label          string           `json:"label"`
	Depth          int              `json:"depth"`
	ChildCount     int              `json:"child_count"`
	Array          bool             `json:"array"`
	Leaf           bool             `json:"leaf"`
	Nullable       bool             `json:"nullable,omitempty"`
	Repeated       bool             `json:"repeated,omitempty"`
	Cardinality    string           `json:"cardinality_class,omitempty"`
	Types          map[string]int64 `json:"types,omitempty"`
	Formats        map[string]int64 `json:"formats,omitempty"`
	ArrayAncestors []string         `json:"array_ancestors,omitempty"`
}

type ChildPage struct {
	Header   Generation  `json:"header"`
	Nodes    []FieldNode `json:"nodes"`
	NextPath string      `json:"next_path,omitempty"`
}

type FieldTreeReader interface {
	Children(context.Context, jsonprofile.Collection, ChildSearch) (ChildPage, error)
}
