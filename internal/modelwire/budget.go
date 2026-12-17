package modelwire

import (
	"context"
	"encoding/json"
	"jsonstorage/internal/queryspec"
)

// Shared pure contracts keep query semantics independent of the HTTP adapter.
type BudgetLimits = queryspec.BudgetLimits
type UsageAttempt = queryspec.UsageAttempt
type BudgetReport = queryspec.BudgetReport
type Budget = queryspec.Budget

var ErrBudget = queryspec.ErrBudget

func WithBudget(ctx context.Context, limits BudgetLimits) (context.Context, *Budget) {
	return queryspec.WithBudget(ctx, limits)
}
func BudgetFromContext(ctx context.Context) *Budget { return queryspec.BudgetFromContext(ctx) }
func observeBudget(b *Budget, index int, backend string, raw []byte) {
	var envelope struct {
		Usage map[string]json.RawMessage `json:"usage"`
	}
	if json.Unmarshal(raw, &envelope) != nil {
		return
	}
	in, out := "prompt_tokens", "completion_tokens"
	if backend == "openai" {
		in, out = "input_tokens", "output_tokens"
	}
	var input, output int64
	if json.Unmarshal(envelope.Usage[in], &input) != nil || json.Unmarshal(envelope.Usage[out], &output) != nil {
		return
	}
	b.RecordUsage(index, input, output)
}
