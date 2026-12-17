package schemapg

import (
	"reflect"
	"testing"
)

func TestNavigationLexicalVariants(t *testing.T) {
	for _, tc := range []struct {
		term string
		want []string
	}{
		{"identity", []string{"identity", "identities"}},
		{"identities", []string{"identities", "identity"}},
		{"policy", []string{"policy", "policies"}},
		{"policies", []string{"policies", "policy"}},
		{"assay", []string{"assay"}},
		{"key", []string{"key"}},
	} {
		if got := navigationLexicalVariants(tc.term); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%q: got %v want %v", tc.term, got, tc.want)
		}
	}
}
