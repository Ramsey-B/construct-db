package planner

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"jsonstorage/internal/records"
)

func TestMentionedNumbers(t *testing.T) {
	for _, tc := range []struct {
		text string
		want []string
	}{
		{"exactly 0.123456789123456782?", []string{"123456789123456782e-18"}},
		{"-2, 3.0 and 1e2.", []string{"-2", "3", "1e2"}},
		{"one element and zero matches", []string{"0", "1"}},
		{"ten elements", []string{"1e1"}},
		{"IDs D-2 C-17 ABC123 t3.small; version 8.6.4; date 2026-09-08; 1,000; 50%", nil},
		{"value 20. Next sentence.", []string{"2e1"}},
		{"label abc１２ and x123; threshold +4 or .5 is not JSON number notation", nil},
	} {
		want := map[string]bool{}
		for _, n := range tc.want {
			want[n] = true
		}
		if got := mentionedNumbers(tc.text); !reflect.DeepEqual(got, want) {
			t.Errorf("%q: got %v want %v", tc.text, got, want)
		}
	}
}

func TestGroundedNumbersTraversalAndScope(t *testing.T) {
	leaf := func(value string) *records.Predicate {
		return &records.Predicate{FieldID: "a", Op: "gte", Value: json.RawMessage(value)}
	}
	in := Context{Question: "threshold 0.123456789123456782", Descriptions: []DescriptionContext{{FieldPath: `$["a"]`, FieldIDs: []string{"a"}, Text: "active means 20"}, {FieldPath: `$["b"]`, FieldIDs: []string{"b"}, Text: "value 30"}}}
	for _, tc := range []struct {
		value string
		ok    bool
	}{
		{"0.123456789123456782", true}, {"123456789123456782e-18", true},
		{"0.12345678912345678", false}, {"20.0", true}, {"30", false},
		{`"30"`, true}, {"true", true}, {"1e100000", false},
	} {
		p := leaf(tc.value)
		for _, q := range []*Query{
			{Where: p}, {Where: &records.Predicate{Not: p}},
			{Where: &records.Predicate{Or: []*records.Predicate{p}}},
			{Where: &records.Predicate{And: []*records.Predicate{p}}},
			{Where: &records.Predicate{ArrayAny: &records.ArrayPredicate{Where: p}}},
			{Where: &records.Predicate{ArrayNone: &records.ArrayPredicate{Where: p}}},
			{Aggregate: &records.Aggregate{Where: p}},
		} {
			if got := groundedNumbers(q, in); got != tc.ok {
				t.Fatalf("%s: got %t want %t", tc.value, got, tc.ok)
			}
		}
	}
}

func TestCountCueAndSchema(t *testing.T) {
	for _, tc := range []struct {
		question string
		count    bool
	}{
		{"How many orders have status active?", true}, {"  COUNT products by color", true},
		{"List records with count greater than 1", false}, {"Countess details", false},
		{"Show how many orders there are", false}, {"Combien de commandes?", false},
	} {
		if countQuestion(tc.question) != tc.count {
			t.Fatal(tc)
		}
		in := Context{RequireAggregate: tc.count}
		schema := schemaForContext(in)
		branches := schema["$defs"].(map[string]any)["query"].(map[string]any)["anyOf"].([]any)
		if tc.count && len(branches) != 1 || !tc.count && len(branches) != 2 {
			t.Fatal("schema did not enforce count cue")
		}
	}
}

func TestPlannerRejectsKnownSemanticFailures(t *testing.T) {
	s, cases, _ := modelEvaluationFixture(t)
	for _, c := range cases {
		if c.ID != "exact-decimal" && c.ID != "independent-elements" {
			continue
		}
		t.Run(c.ID, func(t *testing.T) {
			q := *c.Expected
			reason := "result_domain_mismatch"
			if c.ID == "exact-decimal" {
				p := *q.Where
				p.Value = json.RawMessage(`0.12345678912345678`)
				q.Where = &p
				reason = "ungrounded_number"
			} else {
				q.Aggregate, q.Records = nil, true
			}
			service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
				// A custom provider can ignore schema/context. The server still
				// rejects the known bad proposal using its original context.
				in.RequireAggregate = false
				in.Question = "threshold 0.12345678912345678"
				return queryProposal(q), nil
			}))
			out, err := service.Plan(context.Background(), c.Request)
			if err != nil || out.Status != "abstained" || out.Reason != reason || out.Validation != nil {
				t.Fatal(out, err)
			}
		})
	}
	// Keep the frozen supported goldens working, without supplying an answer
	// contract or golden information to the real provider.
	for _, c := range cases {
		if c.Expected == nil {
			continue
		}
		service := New(s, providerFunc(func(context.Context, Context) ([]byte, error) { return queryProposal(*c.Expected), nil }))
		out, err := service.Plan(context.Background(), c.Request)
		if err != nil || out.Status != "planned" {
			t.Fatalf("%s: golden rejected: %v %v", c.ID, out, err)
		}
	}
}

func TestEvaluationSummaryDoesNotRewardUniversalAbstention(t *testing.T) {
	var s EvaluationSummary
	c := EvaluationCase{Expected: &Query{Records: true}}
	s.add(c, EvaluationResult{Status: "abstained"})
	s.add(c, EvaluationResult{Status: "planned", CountMatch: true}) // Coincidentally right count, wrong query.
	s.add(c, EvaluationResult{Status: "planned", NormalizedQueryMatch: true})
	s.add(c, EvaluationResult{Status: "planned", Error: "execution_error"})
	s.add(EvaluationCase{Abstention: "unsupported_request"}, EvaluationResult{Status: "abstained", AbstentionMatch: true})
	if s.Attempts != 5 || s.Supported != 4 || s.Accepted != 3 || s.AcceptedCorrect != 1 || s.AcceptedMismatch != 1 || s.AcceptedUnverified != 1 || s.SupportedAbstained != 1 || s.CorrectAbstentions != 1 || s.Errors != 1 {
		t.Fatal(s)
	}
}
