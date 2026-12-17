package planner

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"jsonstorage/internal/records"
)

// Grow competing meanings, not copies of the queried records. Goldens are the
// existing independent exact-query fixtures, never supplied to the live provider.
func schemaPressureFixture(t *testing.T, distractors int) (*records.Store, []EvaluationCase, []Candidate, any) {
	t.Helper()
	if distractors < 0 || distractors > 128 {
		t.Fatal("schema distractors must be 0..128")
	}
	s, cases, fields := modelEvaluationFixture(t)
	cohort := fields[0].CohortID
	for _, f := range fields {
		if f.CohortID != cohort {
			t.Fatal("target fixture must have one cohort")
		}
	}
	inputs := []records.Input{}
	for i := 0; i < distractors; i++ {
		raw := fmt.Sprintf(`{"enabled":true,"platform":"Windows","amount":0.123456789123456781,"groups":[{"name":"Finance","role":"Admin"}],"shape_%03d":{"a":1,"b":1,"c":1,"d":1}}`, i)
		for copy := 0; copy < 4; copy++ {
			inputs = append(inputs, records.Input{RecordID: fmt.Sprintf("noise-%03d-%d", i, copy), Data: json.RawMessage(raw), Metadata: json.RawMessage(fmt.Sprintf(`{"collection":"unrelated-%03d"}`, i))})
		}
	}
	if len(inputs) > 0 {
		if _, err := s.Write(context.Background(), "tenant", inputs, false, ""); err != nil {
			t.Fatal(err)
		}
	}
	for i := range cases {
		cases[i].Request.Scope.CohortIDs = []string{cohort}
		cases[i].Pack = fmt.Sprintf("schema-pressure/%d-distractor-cohorts", distractors)
		cases[i].Family = "schema-pressure-v1/" + cases[i].ID
		cases[i].Split = "development"
	}
	fixtureData := struct {
		Version           string
		Targets           []string
		Distractors       []records.Input
		DistractorCohorts int
	}{"schema-pressure-v1", modelFixtureRecords, inputs, distractors}
	return s, cases, fields, fixtureData
}

func TestSchemaPressureAccuracyLadder(t *testing.T) {
	for _, n := range []int{0, 24, 96} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			s, cases, fields, _ := schemaPressureFixture(t, n)
			cohort := fields[0].CohortID
			// Counterfactual reproduces the old global-top-k bug without switching the
			// implementation back or making paid model calls with a known bad context.
			legacy, err := s.SearchFields(context.Background(), records.CatalogRequest{TenantID: "tenant", Query: cases[3].Request.Question, Limit: 20})
			if err != nil {
				t.Fatal(err)
			}
			legacyContext, err := makeContext(cases[3].Request, legacy)
			if err != nil {
				t.Fatal(err)
			}
			_, legacyRecall := allowedQuery(cases[3].Expected, legacyContext.Fields)
			if n >= 24 && legacyRecall {
				t.Fatal("fixture no longer reproduces global candidate crowding")
			}
			byQuestion := map[string]EvaluationCase{}
			for _, c := range cases {
				byQuestion[c.Request.Question] = c
			}
			maxBytes, maxFields := 0, 0
			service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
				for _, f := range in.Fields {
					if f.CohortID != cohort {
						t.Fatal("unrelated schema entered provider context")
					}
				}
				b, _ := json.Marshal(in)
				if len(b) > maxBytes {
					maxBytes = len(b)
				}
				if len(in.Fields) > maxFields {
					maxFields = len(in.Fields)
				}
				c := byQuestion[in.Question]
				if c.Expected != nil {
					return queryProposal(*c.Expected), nil
				}
				return encoded(Proposal{Status: "abstained", Reason: c.Abstention}), nil
			}))
			report, err := Evaluate(context.Background(), service, "deterministic-golden-not-llm", cases)
			if err != nil {
				t.Fatal(err)
			}
			if report.Summary.AcceptedCorrect != 9 || report.Summary.CorrectAbstentions != 3 || report.Summary.AcceptedMismatch != 0 || report.Summary.Errors != 0 || report.Summary.SupportedAbstained != 0 {
				t.Fatalf("unexpected score: %+v", report.Summary)
			}
			if maxBytes > 8192 || maxFields > 16 {
				t.Fatalf("context grew with distractors: bytes=%d fields=%d", maxBytes, maxFields)
			}
			t.Logf("distractor_cohorts=%d legacy_same_element_recall=%t supported_correct=%d correct_abstentions=%d max_context_bytes=%d max_context_fields=%d", n, legacyRecall, report.Summary.AcceptedCorrect, report.Summary.CorrectAbstentions, maxBytes, maxFields)
		})
	}
}

// Replay the observed live-model failure without another paid call. Rejecting a
// wrong field is safe, but it is NOT a successful model abstention in the score.
func TestSchemaPressureWrongFieldIsNotCorrectAbstention(t *testing.T) {
	s, cases, fields, _ := schemaPressureFixture(t, 0)
	var amount string
	for _, f := range fields {
		if f.Path == `$["amount"]` {
			amount = f.FieldID
		}
	}
	if amount == "" {
		t.Fatal("missing golden amount field")
	}
	var missing EvaluationCase
	for _, c := range cases {
		if c.ID == "missing-field" {
			missing = c
		}
	}
	service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
		return queryProposal(Query{Where: &records.Predicate{FieldID: amount, Op: "eq", Value: json.RawMessage(`"ABC123"`)}, Aggregate: &records.Aggregate{Op: "record_count"}}), nil
	}))
	report, err := Evaluate(context.Background(), service, "replayed-invalid-field-not-llm", []EvaluationCase{missing})
	if err != nil {
		t.Fatal(err)
	}
	r := report.Cases[0]
	if r.Status != "abstained" || r.Reason != "invalid_proposal" || r.ActualCount != nil || report.Summary.Accepted != 0 || report.Summary.CorrectAbstentions != 0 {
		t.Fatalf("unsafe or inflated evaluation: %+v", report)
	}
}
