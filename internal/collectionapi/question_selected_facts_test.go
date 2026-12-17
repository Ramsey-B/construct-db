package collectionapi

import (
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSelectedFieldFactsRequireCompleteAuthorizedEvidence(t *testing.T) {
	minimum, maximum := int64(-7), int64(42)
	field := QuestionField{
		ExactInt64: true,
		Examples: &jsonprofile.ValueExamples{
			Coverage: "complete", JSON: []string{"-7", "42"},
			ExactInt64Minimum: &minimum, ExactInt64Maximum: &maximum,
		},
	}
	hydrateSelectedFieldFacts(&field, &jsonprofile.ValueDomain{
		Algorithm: jsonprofile.DomainAlgorithm, Kind: "integer", Coverage: "complete", JSON: []string{"-7", "42"},
	})
	if field.Int64Range == nil || field.Int64Range.Minimum != -7 || field.Int64Range.Maximum != 42 ||
		!reflect.DeepEqual(field.ExactDomain, []string{"-7", "42"}) {
		t.Fatal(field)
	}

	sampled := QuestionField{ExactInt64: true, Examples: &jsonprofile.ValueExamples{
		Coverage: "complete", Truncated: true, JSON: []string{"1", "2", "3"},
		ExactInt64Minimum: &minimum, ExactInt64Maximum: &maximum,
	}}
	hydrateSelectedFieldFacts(&sampled)
	if sampled.Int64Range == nil || sampled.ExactDomain != nil {
		t.Fatal("sample promoted to exact domain", sampled)
	}

	unauthorized := QuestionField{ExactInt64: true}
	hydrateSelectedFieldFacts(&unauthorized)
	if unauthorized.Int64Range != nil || unauthorized.ExactDomain != nil {
		t.Fatal("facts exposed without private evidence", unauthorized)
	}
}
