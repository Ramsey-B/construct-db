package modelwire

import (
	"context"
	"errors"
	"testing"
)

func TestBudgetCountsIncompleteAndRetryAttempts(t *testing.T) {
	provider, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "test", MaxOutputTokens: 128})
	if err != nil {
		t.Fatal(err)
	}
	transport := &responseSequenceTransport{}
	provider.client.Transport = transport
	ctx, budget := WithBudget(context.Background(), BudgetLimits{Calls: 1, OutputTokens: 256, Effort: "default"})
	_, _, err = provider.ProposeStructuredWithUsage(ctx, "instructions", []byte(`{}`), map[string]any{"type": "object"})
	if !errors.Is(err, ErrBudget) || transport.calls != 1 || !budget.Report().Exhausted {
		t.Fatalf("retry exceeded cap: %v %+v", err, budget.Report())
	}
	if budget.Report().Attempts[0].Reported {
		t.Fatal("missing usage treated as reported")
	}
}
func TestBudgetReportedUsageAndOutputReservations(t *testing.T) {
	provider, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "test", MaxOutputTokens: 256})
	if err != nil {
		t.Fatal(err)
	}
	provider.client.Transport = &discoveryUsageTransport{}
	ctx, budget := WithBudget(t.Context(), BudgetLimits{Calls: 4, OutputTokens: 256, Effort: "fast"})
	_, _, err = provider.ProposeStructuredWithUsage(ctx, "instructions", []byte(`{}`), map[string]any{"type": "object"})
	if err != nil {
		t.Fatal(err)
	}
	report := budget.Report()
	if len(report.Attempts) != 1 || !report.Attempts[0].Reported || report.Attempts[0].PromptTokens != 17 {
		t.Fatal(report)
	}
	_, _, err = provider.ProposeStructuredWithUsage(ctx, "instructions", []byte(`{}`), map[string]any{"type": "object"})
	if !errors.Is(err, ErrBudget) {
		t.Fatal("aggregate output reservation bypassed")
	}
	if budget.Effort("high") != "low" || budget.Effort("") != "" || budget.Effort("none") != "none" {
		t.Fatal("effort ceiling violated")
	}
}

func TestRepeatRequiresFullReservation(t *testing.T) {
	for _, tc := range []struct {
		calls, tokens int
		want          bool
	}{{1, 4096, false}, {2, 4095, false}, {2, 4096, true}} {
		_, b := WithBudget(t.Context(), BudgetLimits{Calls: tc.calls, OutputTokens: tc.tokens, Effort: "default"})
		if _, _, err := b.Reserve("model", 2048); err != nil {
			t.Fatal(err)
		}
		if b.CanRepeat(2048) != tc.want || len(b.Report().Attempts) != 1 || b.Report().Exhausted {
			t.Fatal("retry planning changed budget", tc, b.Report())
		}
	}
}
