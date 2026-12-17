package queryspec

import (
	"fmt"
	"testing"
)

func TestGraphBudgetIndependentOfOutput(t *testing.T) {
	for _, tc := range []struct {
		nodes, branches int
		shape, budget   bool
	}{{8, 8, true, true}, {12, 5, true, true}, {12, 6, true, false}, {16, 4, true, true}, {16, 5, true, false}, {17, 1, false, true}} {
		p := Plan{Version: JoinTreeV1, Collection: "root", Output: "root", Mode: "count"}
		for i := 1; i < tc.nodes; i++ {
			p.Relations = append(p.Relations, fmt.Sprintf("r%d", i))
		}
		for i := 0; i < tc.branches; i++ {
			p.AnyOf = append(p.AnyOf, FilterBranch{Predicates: []Predicate{{Side: "root", Field: "field", Op: "eq", Value: []byte(`true`)}}})
		}
		if (p.ValidateShape() == nil) != tc.shape || p.WithinGraphBudget() != tc.budget {
			t.Fatal(tc, p.ValidateShape(), p.WithinGraphBudget())
		}
	}
}
