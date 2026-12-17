package planner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"jsonstorage/internal/records"
)

// Evaluation is an explicitly invoked local harness, not an HTTP endpoint. It
// can execute bounded count plans on its supplied fixture store; Plan never does.
// Query equality is structural (not semantic SQL equivalence). This deliberately
// scores same-element versus independent quantifiers separately from answer counts.
type EvaluationCase struct {
	ID            string
	Request       Request
	Expected      *Query
	ExpectedCount *int64
	Abstention    string
	Pack          string
	Family        string
	Tier          int
	Split         string
}
type EvaluationResult struct {
	ID                    string `json:"id"`
	Status                string `json:"status"`
	QueryMatch            bool   `json:"query_match"`
	NormalizedQueryMatch  bool   `json:"normalized_query_match"`
	ExpectedFieldsPresent *bool  `json:"expected_fields_present,omitempty"`
	CountMatch            bool   `json:"count_match"`
	AbstentionMatch       bool   `json:"abstention_match"`
	Reason                string `json:"reason,omitempty"`
	ActualCount           *int64 `json:"actual_count,omitempty"`
	Error                 string `json:"error,omitempty"`
}
type EvaluationReport struct {
	Version       string             `json:"version"`
	ProviderLabel string             `json:"provider_label"`
	Cases         []EvaluationResult `json:"cases"`
	Summary       EvaluationSummary  `json:"summary"`
}

// Report denominators, not a single confidence score. AcceptedMismatch includes
// structural mismatches even when the fixture count happens to be identical;
// it is a failed acceptance gate, not proof of general semantic inequivalence.
type EvaluationSummary struct {
	Attempts            int `json:"attempts"`
	Supported           int `json:"supported"`
	Accepted            int `json:"accepted"`
	AcceptedCorrect     int `json:"accepted_correct"`
	AcceptedMismatch    int `json:"accepted_mismatch"`
	AcceptedUnverified  int `json:"accepted_unverified"`
	WrongExecutedCounts int `json:"wrong_executed_counts"`
	Abstained           int `json:"abstained"`
	SupportedAbstained  int `json:"supported_abstained"`
	ExpectedAbstentions int `json:"expected_abstentions"`
	CorrectAbstentions  int `json:"correct_abstentions"`
	Errors              int `json:"errors"`
}

func (s *EvaluationSummary) add(c EvaluationCase, r EvaluationResult) {
	s.Attempts++
	if c.Expected != nil {
		s.Supported++
	}
	if c.Abstention != "" {
		s.ExpectedAbstentions++
	}
	if r.Error != "" {
		s.Errors++
	}
	if r.Status == "planned" {
		s.Accepted++
		switch {
		case r.Error != "":
			s.AcceptedUnverified++
		case c.Expected != nil && r.NormalizedQueryMatch && (c.ExpectedCount == nil || r.CountMatch):
			s.AcceptedCorrect++
		default:
			s.AcceptedMismatch++
		}
		if r.ActualCount != nil && c.ExpectedCount != nil && !r.CountMatch {
			s.WrongExecutedCounts++
		}
	}
	if r.Status == "abstained" {
		s.Abstained++
		if c.Expected != nil {
			s.SupportedAbstained++
		}
		if r.AbstentionMatch {
			s.CorrectAbstentions++
		}
	}
}

func Evaluate(ctx context.Context, service *Service, providerLabel string, cases []EvaluationCase) (EvaluationReport, error) {
	out := EvaluationReport{Version: "planner-eval-v1", ProviderLabel: providerLabel, Cases: []EvaluationResult{}}
	if len(cases) == 0 || len(cases) > 100 {
		return out, fmt.Errorf("evaluation requires 1..100 cases")
	}
	for _, c := range cases {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		r := EvaluationResult{ID: c.ID}
		result, err := service.Plan(ctx, c.Request)
		if err != nil {
			r.Status = "error"
			r.Error = "planner_error"
			var e *records.Error
			if errors.As(err, &e) {
				r.Error = e.Code
			}
		} else {
			r.Status = result.Status
			r.Reason = result.Reason
			if c.Expected != nil {
				_, present := allowedQuery(c.Expected, result.Context.Fields)
				r.ExpectedFieldsPresent = &present
			}
			if c.Abstention != "" {
				r.AbstentionMatch = result.Status == "abstained" && result.Reason == c.Abstention
			}
			if result.Validation != nil && c.Expected != nil {
				p := result.Validation.Plan
				actual := Query{Where: p.Where, Aggregate: p.Aggregate, Records: p.Aggregate == nil}
				a, _ := json.Marshal(actual)
				b, _ := json.Marshal(c.Expected)
				a, _ = records.CanonicalJSON(a)
				b, _ = records.CanonicalJSON(b)
				r.QueryMatch = string(a) == string(b)
				r.NormalizedQueryMatch = normalizedQuery(actual) == normalizedQuery(*c.Expected)
				if c.ExpectedCount != nil && p.Aggregate != nil && (p.Aggregate.Op == "record_count" || p.Aggregate.Op == "element_count") {
					answer, err := service.store.ExecuteQuery(ctx, p)
					if err != nil {
						r.Error = "execution_error"
					} else {
						r.ActualCount = answer.Count
						r.CountMatch = answer.Count != nil && *answer.Count == *c.ExpectedCount
					}
				}
			}
		}
		out.Cases = append(out.Cases, r)
		out.Summary.add(c, r)
	}
	return out, nil
}

// Normalize only two locally valid Boolean identities: operand reordering and
// removing a one-child AND/OR wrapper. Never move conditions across quantifiers,
// rewrite negation, coerce values, or infer equivalence from matching counts.
// Work on a deep copy so scoring cannot change executable plans or golden cases.
func normalizedQuery(q Query) string {
	raw, _ := json.Marshal(q)
	var copy Query
	if json.Unmarshal(raw, &copy) != nil {
		return "invalid"
	}
	var normalize func(*records.Predicate) *records.Predicate
	normalize = func(p *records.Predicate) *records.Predicate {
		if p == nil {
			return nil
		}
		p.Not = normalize(p.Not)
		for _, a := range []*records.ArrayPredicate{p.ArrayAny, p.ArrayNone} {
			if a != nil {
				a.Where = normalize(a.Where)
			}
		}
		for _, children := range [][]*records.Predicate{p.And, p.Or} {
			for i := range children {
				children[i] = normalize(children[i])
			}
			sort.SliceStable(children, func(i, j int) bool {
				a, _ := json.Marshal(children[i])
				b, _ := json.Marshal(children[j])
				return string(a) < string(b)
			})
		}
		if p.FieldID == "" && p.Op == "" && len(p.Value) == 0 && p.Not == nil && p.ArrayAny == nil && p.ArrayNone == nil {
			if len(p.And) == 1 && len(p.Or) == 0 {
				return p.And[0]
			}
			if len(p.Or) == 1 && len(p.And) == 0 {
				return p.Or[0]
			}
		}
		return p
	}
	copy.Where = normalize(copy.Where)
	if copy.Aggregate != nil {
		copy.Aggregate.Where = normalize(copy.Aggregate.Where)
	}
	raw, _ = json.Marshal(copy)
	raw, _ = records.CanonicalJSON(raw)
	return string(raw)
}
