package lakecontract

import (
	"encoding/json"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

// A plausible count alone must not make a wrong answer pass the live gate.
func TestQuestionsHoldoutGraderRejectsWrongAnswers(t *testing.T) {
	f := loadHoldout(t)
	for _, tc := range []struct {
		name, question string
		mutate         func(*collectionapi.QuestionResult)
	}{
		{"partial", "all-parents", func(o *collectionapi.QuestionResult) { o.Result.Complete = false }},
		{"no-plan", "all-parents", func(o *collectionapi.QuestionResult) { o.Plan = nil }},
		{"wrong-mode", "empty-records", func(o *collectionapi.QuestionResult) { o.Plan.Mode = "count" }},
		{"wrong-collection", "all-parents", func(o *collectionapi.QuestionResult) { o.Plan.Collection = "carriers" }},
		{"wrong-output", "all-parents", func(o *collectionapi.QuestionResult) { o.Plan.Output = "carriers" }},
		{"count-without-records", "array-tuple", func(o *collectionapi.QuestionResult) { o.Result.Records = nil }},
		{"duplicate-parent", "array-tuple", func(o *collectionapi.QuestionResult) { o.Result.Records[1] = o.Result.Records[0] }},
		{"invented-record", "empty-records", func(o *collectionapi.QuestionResult) {
			o.Result.Records = []collectionapi.QueryRecord{{ID: "invented", Raw: `{}`}}
		}},
		{"lost-sum", "exact-sum", func(o *collectionapi.QuestionResult) { o.Result.Sum = nil }},
		{"rounded-sum", "exact-sum", func(o *collectionapi.QuestionResult) { s := "9007199254741000"; o.Result.Sum = &s }},
		{"lost-group-shape", "group-missing-null", func(o *collectionapi.QuestionResult) { o.Plan.GroupBy = nil }},
		{"lost-groups", "group-missing-null", func(o *collectionapi.QuestionResult) { o.Result.Groups = nil }},
		{"null-missing-merged", "group-missing-null", func(o *collectionapi.QuestionResult) {
			o.Result.Groups = json.RawMessage(`[{"keys":[{"type":"string","state":"value","value":"west"}],"count":2},{"keys":[{"type":"string","state":"value","value":"east"}],"count":1},{"keys":[{"type":"string","state":"null","value":null}],"count":2}]`)
		}},
		{"unexpected-groups", "all-parents", func(o *collectionapi.QuestionResult) { o.Result.Groups = json.RawMessage(`[]`) }},
		{"supported-refusal", "array-tuple", func(o *collectionapi.QuestionResult) {
			o.Status, o.Reason, o.Plan, o.Result = "abstained", "ambiguous_request", nil, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c holdoutCase
			for _, candidate := range f.Cases {
				if candidate.Name == tc.question {
					c = candidate
				}
			}
			if c.Name == "" {
				t.Fatal("missing case")
			}
			want, err := holdoutOracle(f, c)
			if err != nil {
				t.Fatal(err)
			}
			plan := &queryspec.Plan{Collection: c.Collection, Output: c.Collection, Mode: c.Mode}
			if c.GroupField != "" {
				plan.GroupBy = []string{c.GroupField}
			}
			out := collectionapi.QuestionResult{Status: "answered", Plan: plan, Result: &want}
			tc.mutate(&out)
			if gradeHoldout(f, c, out) == nil {
				t.Fatal("grader accepted a deliberately wrong answer")
			}
		})
	}
}

func TestQuestionsHoldoutGraderRefusals(t *testing.T) {
	f := loadHoldout(t)
	for _, c := range f.Cases {
		if c.Refusal == "" {
			continue
		}
		out := collectionapi.QuestionResult{Status: "abstained", Reason: c.Refusal}
		if err := gradeHoldout(f, c, out); err != nil {
			t.Fatal(err)
		}
		out.Reason = "provider_unavailable"
		if gradeHoldout(f, c, out) == nil {
			t.Fatal("provider outage counted as correct refusal")
		}
		out.Reason = c.Refusal
		out.Result = &collectionapi.Result{}
		if gradeHoldout(f, c, out) == nil {
			t.Fatal("refusal leaking data accepted")
		}
		out.Result = nil
		out.Plan = &queryspec.Plan{}
		if gradeHoldout(f, c, out) == nil {
			t.Fatal("refusal leaking executable plan accepted")
		}
	}
}

func TestQuestionsHoldoutEmptySumContract(t *testing.T) {
	f := holdoutFixture{Records: map[string]map[string]string{"values": {"zero": `{"n":0}`}}}
	c := holdoutCase{Collection: "values", Mode: "sum", SumField: "n"}
	for _, ids := range [][]string{nil, {"zero"}} {
		c.IDs = ids
		want, err := holdoutOracle(f, c)
		if err != nil {
			t.Fatal(err)
		}
		if (want.Sum == nil) != (len(ids) == 0) {
			t.Fatalf("empty/zero conflated: %+v", want)
		}
		out := collectionapi.QuestionResult{Status: "answered", Plan: &queryspec.Plan{Collection: c.Collection, Output: c.Collection, Mode: "sum"}, Result: &want}
		if err := gradeHoldout(f, c, out); err != nil {
			t.Fatal(err)
		}
		if len(ids) == 0 {
			zero := "0"
			want.Sum = &zero
		} else {
			want.Sum = nil
		}
		if gradeHoldout(f, c, out) == nil {
			t.Fatal("accepted wrong empty/zero sum")
		}
	}
}
