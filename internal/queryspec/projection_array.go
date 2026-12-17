package queryspec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
)

const TypedArtifactVersion = "typed-projection-artifact-v2"

// TypedProjectionNode describes ordinary Parquet STRUCT/LIST columns. Field
// indexes refer to the immutable projection registry, never caller field names.
// Every list member carries its zero-based ordinal; nesting preserves the full
// ancestor ordinal chain without crossing sibling arrays. Each field/container
// retains a state (1 missing, 2 null, 4 present), including empty lists.
type TypedProjectionNode struct {
	Alias    string
	Path     []string
	Fields   []int
	Children []*TypedProjectionNode
}

func TypedProjectionTree(p Projection) (*TypedProjectionNode, error) {
	if p.Type != CompactSubtreeProjection || !ValidSubtreeFields(p.Fields) {
		return nil, ErrPlan
	}
	root := &TypedProjectionNode{}
	for i, f := range p.Fields {
		chain, err := f.ArrayChain()
		if err != nil {
			return nil, err
		}
		n := root
		for _, path := range chain {
			child := n.Child(path)
			if child == nil {
				child = &TypedProjectionNode{Alias: fmt.Sprintf("a%d", len(n.Children)), Path: slices.Clone(path)}
				n.Children = append(n.Children, child)
			}
			n = child
		}
		n.Fields = append(n.Fields, i)
	}
	return root, nil
}

func (n *TypedProjectionNode) Child(path []string) *TypedProjectionNode {
	for _, c := range n.Children {
		if slices.Equal(c.Path, path) {
			return c
		}
	}
	return nil
}

// The v2 digest includes array paths/types as well as scalars. A v1 digest
// deliberately does not: old scalar-only files remain readable, not reinterpreted.
func ArtifactLayoutHash(version string, layout []Projection) string {
	if version == ScalarArtifactVersion {
		return ScalarLayoutHash(layout)
	}
	if version != TypedArtifactVersion {
		return ""
	}
	wire, _ := json.Marshal(layout)
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:])
}

func ArtifactVersionFor(layout []Projection) string {
	for _, p := range layout {
		if p.Type == CompactSubtreeProjection {
			return TypedArtifactVersion
		}
	}
	return ScalarArtifactVersion
}
