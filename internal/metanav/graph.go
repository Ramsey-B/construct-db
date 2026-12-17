package metanav

import (
	"errors"
	"slices"
	"sort"

	"jsonstorage/internal/jsonprofile"
)

// BuildFieldCards creates one node per structural prefix. A wide schema can be
// traversed by immediate children without copying every leaf into model context.
func BuildFieldCards(fields []jsonprofile.Field) ([]FieldCard, error) {
	type node struct {
		card     FieldCard
		children map[string]bool
	}
	nodes := map[string]*node{}
	for _, f := range fields {
		if f.ID == "" || f.Path == "" {
			return nil, errors.New("invalid field")
		}
		// Profiler summaries include the document root. It anchors top-level
		// children but is not itself a useful selectable navigation node.
		if f.Path == "$" {
			continue
		}
		segments, err := pathSegments(f.Path)
		if err != nil || len(segments) == 0 {
			return nil, errors.New("invalid field path")
		}
		parent := "$"
		for depth, segment := range segments {
			path := f.Path[:segment.end]
			n := nodes[path]
			if n == nil {
				n = &node{card: FieldCard{
					Path: path, Parent: parent, Label: segment.label,
					Depth: depth + 1, Array: segment.array,
				}, children: map[string]bool{}}
				nodes[path] = n
			} else if n.card.Parent != parent || n.card.Label != segment.label || n.card.Array != segment.array {
				return nil, errors.New("conflicting field tree")
			}
			if parent != "$" {
				nodes[parent].children[path] = true
			}
			parent = path
		}
		leaf := nodes[f.Path]
		if leaf == nil || (leaf.card.FieldID != "" && leaf.card.FieldID != f.ID) {
			return nil, errors.New("conflicting field leaf")
		}
		leaf.card.FieldID = f.ID
		leaf.card.Leaf = true
		leaf.card.Nullable = f.Types["null"] > 0
		leaf.card.Repeated = f.Occurrences > f.Documents
		leaf.card.Cardinality = cardinalityClass(f)
		leaf.card.Types = presentKinds(f.Types)
		leaf.card.Formats = presentKinds(f.Formats)
		leaf.card.ArrayAncestors = slices.Clone(f.ArrayAncestors)
	}
	out := make([]FieldCard, 0, len(nodes))
	for _, n := range nodes {
		n.card.ChildCount = len(n.children)
		out = append(out, n.card)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

func presentKinds(values map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(values))
	for value, count := range values {
		if count > 0 {
			out[value] = 1
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cardinalityClass(f jsonprofile.Field) string {
	eligible := f.Types["string"] + f.Types["number"] + f.Types["boolean"]
	if eligible == 0 || f.Cardinality.Coverage == "not_applicable" {
		return ""
	}
	if f.Cardinality.Coverage != "complete" {
		return "unknown"
	}
	if f.DistinctEstimate <= 32 {
		return "low"
	}
	if f.DistinctEstimate >= float64(eligible)*0.95 {
		return "near_unique"
	}
	return "high"
}

// Children returns a bounded structural page. Cursor is the last returned path
// and is valid only for the same parent and immutable graph generation.
func Children(cards []FieldCard, parent, cursor string, limit int) ([]FieldCard, string, error) {
	if parent == "" || limit < 1 || limit > 100 {
		return nil, "", errors.New("invalid tree search")
	}
	var matches []FieldCard
	for _, card := range cards {
		if card.Parent == parent && card.Path > cursor {
			matches = append(matches, card)
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].Path < matches[j].Path })
	if len(matches) <= limit {
		return matches, "", nil
	}
	next := matches[limit-1].Path
	return matches[:limit], next, nil
}
