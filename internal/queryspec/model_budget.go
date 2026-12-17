package queryspec

import (
	"context"
	"errors"
	"sync"
)

// BudgetLimits only lower deployment limits. OutputTokens is the aggregate
// maximum output reserved across wire attempts, including retries. Input bytes
// remain subject to the transport's context limit; tokens are reported, not estimated.
type BudgetLimits struct {
	Calls        int    `json:"calls"`
	OutputTokens int    `json:"output_tokens"`
	Effort       string `json:"effort"`
}

func (l BudgetLimits) Valid() bool {
	return l.Calls >= 1 && l.Calls <= 12 && l.OutputTokens >= 128 && l.OutputTokens <= 24576 && (l.Effort == "fast" || l.Effort == "default" || l.Effort == "high")
}

type UsageAttempt struct {
	Model            string `json:"model"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	Reported         bool   `json:"reported"`
}
type BudgetReport struct {
	Attempts  []UsageAttempt `json:"attempts"`
	Exhausted bool           `json:"exhausted"`
}
type Budget struct {
	mu       sync.Mutex
	limits   BudgetLimits
	reserved int
	report   BudgetReport
}
type budgetKey struct{}

var ErrBudget = errors.New("model call or output-token budget exhausted")

func WithBudget(ctx context.Context, limits BudgetLimits) (context.Context, *Budget) {
	b := &Budget{limits: limits, report: BudgetReport{Attempts: []UsageAttempt{}}}
	return context.WithValue(ctx, budgetKey{}, b), b
}
func BudgetFromContext(ctx context.Context) *Budget {
	b, _ := ctx.Value(budgetKey{}).(*Budget)
	return b
}
func (b *Budget) Report() BudgetReport {
	b.mu.Lock()
	defer b.mu.Unlock()
	return BudgetReport{Attempts: append([]UsageAttempt{}, b.report.Attempts...), Exhausted: b.report.Exhausted}
}
func (b *Budget) Reserve(model string, requested int) (int, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remaining := b.limits.OutputTokens - b.reserved
	if !b.limits.Valid() || len(b.report.Attempts) >= b.limits.Calls || remaining < 128 {
		b.report.Exhausted = true
		return 0, 0, ErrBudget
	}
	cap := min(requested, remaining)
	b.reserved += cap
	b.report.Attempts = append(b.report.Attempts, UsageAttempt{Model: model})
	return cap, len(b.report.Attempts) - 1, nil
}

// CanRepeat reports whether another attempt with the same output cap fits.
// It is a scheduling hint only. Reserve still charges every wire attempt.
func (b *Budget) CanRepeat(tokens int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return tokens >= 128 && len(b.report.Attempts) < b.limits.Calls && tokens <= b.limits.OutputTokens-b.reserved
}

func (b *Budget) RecordUsage(index int, input, output int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if index < 0 || index >= len(b.report.Attempts) || input < 0 || output < 0 {
		return
	}
	b.report.Attempts[index].PromptTokens, b.report.Attempts[index].CompletionTokens, b.report.Attempts[index].Reported = input, output, true
}
func (b *Budget) Effort(configured string) string {
	if configured == "" {
		return ""
	} // Do not add reasoning to models that don't support it.
	ranks := map[string]int{"none": 0, "minimal": 1, "low": 2, "medium": 3, "high": 4, "xhigh": 5}
	ceiling := map[string]string{"fast": "low", "default": "medium", "high": "high"}[b.limits.Effort]
	if ranks[configured] > ranks[ceiling] {
		return ceiling
	}
	return configured
}
