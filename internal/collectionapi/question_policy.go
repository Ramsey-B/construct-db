package collectionapi

import (
	"errors"

	"jsonstorage/internal/queryspec"
)

// Deployment policy, never model-supplied authority. The current join-tree
// capability supports up to sixteen collections. Default discovery remains eight;
// wider planning is an explicit deployment choice, not model-supplied authority.
type QuestionPolicy struct {
	MaxCollections int
	DiscoveryCalls int
	DefaultRows    int
	DefaultBytes   int
	MaxRows        int
	MaxBytes       int
}

func (p QuestionPolicy) Normalize() (QuestionPolicy, error) {
	if p.MaxCollections == 0 {
		p.MaxCollections = 8
	}
	if p.DiscoveryCalls == 0 {
		p.DiscoveryCalls = discoveryCalls
	}
	if p.DefaultRows == 0 {
		p.DefaultRows = 100
	}
	if p.DefaultBytes == 0 {
		p.DefaultBytes = 1 << 20
	}
	if p.MaxRows == 0 {
		p.MaxRows = 1000
	}
	if p.MaxBytes == 0 {
		p.MaxBytes = 8 << 20
	}
	if p.MaxCollections < 1 || p.MaxCollections > queryspec.MaxTreeCollections || p.DiscoveryCalls < 2 || p.DiscoveryCalls > 32 || p.DefaultRows < 1 || p.DefaultRows > p.MaxRows || p.MaxRows > 1000 || p.DefaultBytes < 1 || p.DefaultBytes > p.MaxBytes || p.MaxBytes > 8<<20 {
		return p, errors.New("invalid question policy or unsupported executor capability")
	}
	return p, nil
}

// Pointer fields distinguish omitted budgets from explicitly invalid zero.
type questionInput struct {
	AgentBudget             *queryspec.BudgetLimits          `json:"agent_budget,omitempty"`
	RetainSnapshot          bool                             `json:"retain_snapshot,omitempty"`
	FollowUp                *QuestionFollowUp                `json:"follow_up,omitempty"`
	ClarificationResolution *QuestionClarificationResolution `json:"clarification_resolution,omitempty"`
	Discover                *bool                            `json:"discover,omitempty"`
	Question                string                           `json:"question"`
	Scope                   []QuestionScope                  `json:"scope,omitempty"`
	Limits                  *struct {
		Rows  *int `json:"rows,omitempty"`
		Bytes *int `json:"bytes,omitempty"`
	} `json:"limits,omitempty"`
}

func (s *Server) questionPolicy() QuestionPolicy {
	p, _ := s.options.Questions.Normalize() // validated by NewWithOptions
	return p
}

func (s *Server) normalizeQuestion(in questionInput) (QuestionRequest, error) {
	p := s.questionPolicy()
	if in.AgentBudget != nil && !in.AgentBudget.Valid() {
		return QuestionRequest{}, ErrInvalid
	}
	out := QuestionRequest{RetainSnapshot: in.RetainSnapshot, Question: in.Question, Scope: in.Scope, FollowUp: in.FollowUp, ClarificationResolution: in.ClarificationResolution, Discover: len(in.Scope) == 0, Limits: queryspec.Limits{Rows: p.DefaultRows, Bytes: p.DefaultBytes}}
	if in.Discover != nil {
		out.Discover = *in.Discover
	}
	if in.Limits != nil {
		if in.Limits.Rows != nil {
			out.Limits.Rows = *in.Limits.Rows
		}
		if in.Limits.Bytes != nil {
			out.Limits.Bytes = *in.Limits.Bytes
		}
	}
	resolving := out.ClarificationResolution != nil && len(out.Scope) == 0
	if (!out.Discover && len(out.Scope) == 0 && !resolving) || (out.Discover && len(out.Scope) != 0) || len(out.Scope) > p.MaxCollections || out.Limits.Rows < 1 || out.Limits.Rows > p.MaxRows || out.Limits.Bytes < 1 || out.Limits.Bytes > p.MaxBytes {
		return out, ErrInvalid
	}
	return out, nil
}

// All discovery modes share the same deployment cap, including field/prose
// handoffs and combined plans. Lookup batch sizes are separate metadata budgets.
func (s *Server) boundDiscoverySchema(schema map[string]any) {
	decision := schema["properties"].(map[string]any)["decision"].(map[string]any)
	for _, branch := range decision["anyOf"].([]any) {
		props := branch.(map[string]any)["properties"].(map[string]any)
		if collections, ok := props["collections"].(map[string]any); ok {
			collections["maxItems"] = s.questionPolicy().MaxCollections
		}
	}
}
