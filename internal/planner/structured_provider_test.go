package planner

import (
	"context"
	"strings"
	"testing"
)

func TestStructuredProposalBoundsBeforeTransport(t *testing.T) {
	// Nil transport proves these inputs fail before any network access.
	p := &HTTPProvider{}
	for _, tc := range []struct {
		instructions string
		body         []byte
		schema       map[string]any
	}{
		{"", []byte("not JSON"), map[string]any{}},
		{"", []byte(`{}`), nil},
		{strings.Repeat("x", MaxContextBytes+1), []byte(`{}`), map[string]any{}},
		{"", []byte(`"` + strings.Repeat("x", MaxContextBytes) + `"`), map[string]any{}},
		{"", []byte(`{}`), map[string]any{"description": strings.Repeat("x", 5*MaxContextBytes)}},
	} {
		if _, err := p.ProposeStructured(context.Background(), tc.instructions, tc.body, tc.schema); err == nil {
			t.Fatal("invalid structured request accepted")
		}
	}
}
