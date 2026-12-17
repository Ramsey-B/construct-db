package schemacatalog

import "slices"

// ElementTupleV1 compares non-null key tuples drawn from one correlated array
// ancestry per side. Scalars/ancestor fields broadcast within that ancestry.
// Results are distinct parent records, never element or joined-pair counts.
const ElementTupleV1 = "element_tuple_v1"

// CorrelatedArrayChain refuses sibling branches rather than manufacturing a
// Cartesian product. Empty member paths mean root arrays, not absent scopes.
func CorrelatedArrayChain(chains ...[][]string) ([][]string, error) {
	var longest [][]string
	for _, chain := range chains {
		if len(chain) > 4 {
			return nil, ErrField
		}
		for i := 0; i < len(chain) && i < len(longest); i++ {
			if !slices.Equal(chain[i], longest[i]) {
				return nil, ErrField
			}
		}
		if len(chain) > len(longest) {
			longest = chain
		}
	}
	return longest, nil
}
