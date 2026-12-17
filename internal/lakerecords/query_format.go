package lakerecords

import (
	"fmt"

	"jsonstorage/internal/queryspec"
)

func (q *querySQL) formatMismatch(value string, f QueryField) (string, error) {
	pattern, err := queryspec.FormatPattern(f.Format)
	if err != nil || f.Type != "string" {
		return "", ErrQueryPlan
	}
	return "(" + value + " IS NOT NULL AND NOT regexp_full_match(" + value + "," + q.param(pattern) + "))", nil
}

// Walk every member independently of the query witness. A good matching member
// cannot conceal format drift in another member or in another array branch.
func (q *querySQL) typedFormatMismatch(p scalarProjection, f QueryField, base string) (string, error) {
	node, err := queryspec.TypedProjectionTree(p)
	if err != nil {
		return "", err
	}
	index := -1
	for i, pf := range p.Fields {
		if queryspec.SameProjectionField(f, pf) {
			index = i
			break
		}
	}
	if index < 0 {
		return "", ErrQueryPlan
	}
	chain, err := f.ArrayChain()
	if err != nil {
		return "", err
	}
	var descend func(*queryspec.TypedProjectionNode, string, int) (string, error)
	descend = func(node *queryspec.TypedProjectionNode, base string, depth int) (string, error) {
		if depth == len(chain) {
			return q.formatMismatch(fmt.Sprintf("%s.f%d_v", base, index), f)
		}
		child := node.Child(chain[depth])
		if child == nil {
			return "", ErrQueryPlan
		}
		member := fmt.Sprintf("format_member%d", depth)
		bad, err := descend(child, member, depth+1)
		if err != nil {
			return "", err
		}
		return "coalesce(list_contains(list_transform(" + base + "." + child.Alias + ".items," + member + " -> " + bad + "),true),false)", nil
	}
	return descend(node, base, 0)
}
