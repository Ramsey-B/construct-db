package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestDiscoveryHintComponents(t *testing.T) {
	for _, tc := range []struct {
		hint string
		want []string
	}{
		{"orderLine.sku", []string{"line", "order", "sku"}},
		{`$["orderLine"][]["productSKU"]`, []string{"line", "order", "product", "sku"}},
		{"softwareVersion", []string{"software", "version"}},
		{"HTTPServer.ownerID", []string{"http", "id", "owner", "server"}},
		{"résumé_名", []string{"résumé", "名"}},
		{"sku.sku", []string{"sku"}},
	} {
		t.Run(tc.hint, func(t *testing.T) {
			groups, terms, err := discoveryHintTerms([]string{tc.hint})
			if err != nil || !reflect.DeepEqual(terms, tc.want) || !reflect.DeepEqual(groups, [][]string{tc.want}) {
				t.Fatal(groups, terms, err)
			}
			indexed := catalogSearchTokens(tc.hint)
			for _, component := range terms {
				found := false
				for _, term := range indexed {
					found = found || term == component
				}
				if !found {
					t.Fatal("hint component not indexed", component)
				}
			}
		})
	}
	var limit, overflow []string
	for i := 0; i < 8; i++ {
		limit = append(limit, fmt.Sprintf("a%d.b%d.c%d.d%d", i, i, i, i))
		overflow = append(overflow, fmt.Sprintf("a%d.b%d.c%d.d%d.e%d", i, i, i, i, i))
	}
	if _, terms, err := discoveryHintTerms(limit); err != nil || len(terms) != 32 {
		t.Fatal(terms, err)
	}
	for _, hints := range [][]string{nil, {""}, {"..."}, {"\xff"}, {strings.Repeat("a", 65)}, {"a.b.c.d.e.f.g.h.i"}, overflow} {
		if _, _, err := discoveryHintTerms(hints); !errors.Is(err, ErrCatalogPage) {
			t.Fatal("invalid hints accepted", hints, err)
		}
		// Validation must happen before touching a database.
		if _, err := (&Plane{}).groundDiscoveryHints(context.Background(), "fp_1", "tenant", strings.Repeat("a", 64), hints); !errors.Is(err, ErrCatalogPage) {
			t.Fatal(err)
		}
	}
}

// Replays retained hosted mistakes; the refinement/provider remains scripted,
// so this qualifies server behavior, not live-model accuracy.
func qualifyGroundedDiscovery(l *live, ns string, cases []relationalCase, relations []CollectionRelation, execute func(string, *DiscoveredCollectionPlan, relationalCase)) {
	p, ctx := l.p, l.ctx
	observed := [][]string{
		{"orderLine.sku", "orderLine.batch", "customerRecord"},
		{"orderItem", "orderLine", "productSku", "batchCode", "orderDetail", "itemBatch", "lineItem", "productBatch"},
	}
	for i, hints := range observed {
		calls := 0
		provider := discoveryTestProvider{
			probe: func(_ context.Context, _ string, feedback []DiscoveryFeedback) ([]byte, error) {
				calls++
				if calls == 1 {
					return json.Marshal(DiscoveryProbe{Status: "search", Terms: hints})
				}
				want := []string{"batch", "sku"}
				if i == 0 {
					want = []string{"batch", "customer", "sku"}
				}
				if calls != 2 || len(feedback) != 1 || !reflect.DeepEqual(feedback[0].IndexedTerms, want) {
					l.t.Fatal("ungrounded refinement", feedback)
				}
				return json.Marshal(DiscoveryProbe{Status: "search", Terms: feedback[0].IndexedTerms})
			},
			plan: func(_ context.Context, _ string, c RelationalContext) ([]byte, error) {
				if c.Relation != cases[5].Context.Relation {
					l.t.Fatal("wrong grounded relation", c.Relation)
				}
				return json.Marshal(cases[5].Proposal)
			},
		}
		plan, err := p.PlanDiscoveredCollection(ctx, ns, "a", cases[5].Question, relations, provider)
		l.must(err)
		if plan.ProbeCalls != 2 || plan.PlanCalls != 1 || plan.GroundingChecks < 1 || plan.GroundingChecks > 32 {
			l.t.Fatal(plan)
		}
		execute(fmt.Sprintf("grounded-commerce-%d", i), plan, cases[5])
	}
	l.check("retained_commerce_hints_ground_to_index_then_execute_exact_raw_customer_twice_no_model")
	// Matching components are feedback only: no automatic dropping of compound
	// terms, no join authority, and no fabricated answer for unsupported synonyms.
	for _, hints := range [][]string{observed[0], {"merchandisePurchasers"}, {"software", "sku"}} {
		planCalls := 0
		provider := discoveryTestProvider{
			probe: func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
				return json.Marshal(DiscoveryProbe{Status: "search", Terms: hints})
			},
			plan: func(context.Context, string, RelationalContext) ([]byte, error) { planCalls++; return nil, nil },
		}
		_, err := p.PlanDiscoveredCollection(ctx, ns, "a", "Unresolved question", relations, provider)
		want := ErrDiscoveryBudget
		if hints[0] == "software" {
			want = ErrDiscoveryAmbiguous
		}
		if !errors.Is(err, want) || planCalls != 0 {
			l.t.Fatal("unsafe grounded selection", hints, err, planCalls)
		}
	}
	// Feedback has nested slices: a provider must not mutate retained evidence.
	calls := 0
	provider := discoveryTestProvider{
		probe: func(_ context.Context, _ string, feedback []DiscoveryFeedback) ([]byte, error) {
			calls++
			if calls == 2 {
				feedback[0].IndexedTerms[0] = "provider-mutation"
			}
			if calls == 3 && feedback[0].IndexedTerms[0] != "batch" {
				l.t.Fatal("provider changed retained evidence")
			}
			return json.Marshal(DiscoveryProbe{Status: "search", Terms: observed[0]})
		},
		plan: func(context.Context, string, RelationalContext) ([]byte, error) {
			l.t.Fatal("unresolved hints admitted")
			return nil, nil
		},
	}
	if _, err := p.PlanDiscoveredCollection(ctx, ns, "a", "Unresolved question", relations, provider); !errors.Is(err, ErrDiscoveryBudget) {
		l.t.Fatal(err)
	}
	l.check("grounding_never_weakens_predicates_selects_ambiguous_scope_or_grants_relationship_authority")
}
