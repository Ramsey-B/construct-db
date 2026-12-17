package jsonprofile

import (
	"strconv"
	"strings"
)

// Classify lexical JSON numbers without float conversion or exponent expansion.
// Decimal/exponent spellings remain distinct even when mathematically integral:
// the current exact executor accepts signed-int64 integer tokens only.
func numberKind(s string, budget int) string {
	if len(s) > budget {
		return "uninspected"
	}
	if strings.ContainsAny(s, "eE") {
		return "exponent"
	}
	if strings.Contains(s, ".") {
		return "decimal"
	}
	if _, err := strconv.ParseInt(s, 10, 64); err != nil {
		return "integer_out_of_range"
	}
	return "int64"
}

// ExactInt64 certifies the entire observed numeric population, not a sample.
// Missing legacy evidence, overflow, decimals and mixed types cannot authorize a
// cast. Null/missing handling still depends on the requested query operator.
func (f Field) ExactInt64() bool {
	for kind, count := range f.Types {
		if count > 0 && kind != "number" && kind != "null" {
			return false
		}
	}
	return f.Types["number"] > 0 && f.NumberKinds["int64"] == f.Types["number"] && len(f.NumberKinds) == 1
}
