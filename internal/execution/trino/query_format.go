package trino

import (
	"fmt"

	"jsonstorage/internal/queryspec"
)

func (q *queryExpressions) formatValid(value string, f queryspec.Field) (string, error) {
	pattern, err := queryspec.FormatPattern(f.Format)
	if err != nil || f.Type != "string" {
		return "", queryspec.ErrPlan
	}
	return "regexp_like(" + value + "," + q.param(pattern) + ")", nil
}

func (q *queryExpressions) typedFormatMismatch(p queryspec.Projection, f queryspec.Field, base string) (string, error) {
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
		return "", queryspec.ErrPlan
	}
	chain, err := f.ArrayChain()
	if err != nil {
		return "", err
	}
	var descend func(*queryspec.TypedProjectionNode, string, int) (string, error)
	descend = func(node *queryspec.TypedProjectionNode, base string, depth int) (string, error) {
		if depth == len(chain) {
			value := fmt.Sprintf("%s.f%d_v", base, index)
			valid, err := q.formatValid(value, f)
			return "(" + value + " IS NOT NULL AND NOT " + valid + ")", err
		}
		child := node.Child(chain[depth])
		if child == nil {
			return "", queryspec.ErrPlan
		}
		member := fmt.Sprintf("format_member%d", depth)
		bad, err := descend(child, member, depth+1)
		if err != nil {
			return "", err
		}
		return "coalesce(any_match(" + base + "." + child.Alias + ".items," + member + " -> " + bad + "),false)", nil
	}
	return descend(node, base, 0)
}
