package trino

import (
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestQueryDeepContractExpressionBounded(t *testing.T) {
	for _, tc := range querytest.CoverageCases() {
		if tc.Name != "deep-unrelated-duplicates" {
			continue
		}
		var q queryExpressions
		expr, err := q.fieldContract("b.j", tc.Field)
		if err != nil {
			t.Fatal(err)
		}
		sql, err := q.statement("SELECT " + expr + " FROM source b CROSS JOIN query_parameters p")
		if err != nil {
			t.Fatal(err)
		}
		if len(sql) > 8192 || strings.Count(expr, "reduce(") != 1 {
			t.Fatalf("deep contract expanded: bytes=%d", len(sql))
		}
		t.Logf("16-component type contract: %d SQL bytes", len(sql))
	}
	for _, f := range []queryspec.Field{{Path: make([]string, 17)}, {Array: []string{"bad\x00"}}, {Nested: [][]string{{"x"}}}} {
		var q queryExpressions
		if _, err := q.fieldCoverage("j", f); err == nil {
			t.Fatal("invalid coverage path accepted")
		}
	}
}
