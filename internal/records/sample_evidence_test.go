package records

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func sample(id, raw string) SampleRecord { return SampleRecord{id, 1, json.RawMessage(raw)} }

func TestInferSampleMetadata(t *testing.T) {
	docs := []SampleRecord{sample("a", `{"measurements":[null,{"value":0.123456789123456781},{"value":null}],"private":"do-not-emit"}`), sample("b", `{"measurements":[{"value":"7"},{"value":1e-19}]}`)}
	cat, err := InferSample(context.Background(), docs)
	if err != nil || !cat.Complete || cat.Records != 2 {
		t.Fatal(cat, err)
	}
	var found bool
	for _, f := range cat.Fields {
		if f.Path == `$["measurements"][*]["value"]` {
			found = true
			if f.ArrayDepth != 1 || f.RecordCount != 2 || f.Occurrences != 4 || f.Types["number"] != 2 || f.Types["null"] != 1 || f.Types["string"] != 1 || f.UnsafeNumbers != 1 {
				t.Fatal(f)
			}
		}
	}
	if !found {
		t.Fatal("missing inferred nested field")
	}
	b, _ := json.Marshal(cat)
	if strings.Contains(string(b), "do-not-emit") || strings.Contains(string(b), "0.123456") {
		t.Fatal("raw value leaked into metadata")
	}
	reverse, err := InferSample(context.Background(), []SampleRecord{docs[1], docs[0]})
	if err != nil || !reflect.DeepEqual(cat, reverse) {
		t.Fatal("inference depends on input order", err)
	}
	if _, err := InferSample(context.Background(), []SampleRecord{docs[0], docs[0]}); err == nil {
		t.Fatal("duplicate sample identity inflated support")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := InferSample(ctx, docs); err == nil {
		t.Fatal("ignored cancellation")
	}
}

func TestRelationshipEvidenceCompoundAndAmbiguity(t *testing.T) {
	left, right := []SampleRecord{}, []SampleRecord{}
	for i := 0; i < 8; i++ {
		left = append(left, sample(fmt.Sprint(i), fmt.Sprintf(`{"account":"a%d","owner":"p%d","status":"active","enabled":true}`, i/4, i%4)))
		right = append(right, sample(fmt.Sprint(i), fmt.Sprintf(`{"account":"a%d","id":"p%d","status":"active","enabled":true}`, i/4, i%4)))
	}
	id := KeyPair{[]Segment{{Key: "owner"}}, []Segment{{Key: "id"}}}
	e, err := AssessRelationship(context.Background(), left, right, []KeyPair{id})
	if err != nil || e.Status != "ambiguous" || e.MaxTargetFanout != 2 || e.Executable {
		t.Fatal(e, err)
	}
	account := KeyPair{[]Segment{{Key: "account"}}, []Segment{{Key: "account"}}}
	e, err = AssessRelationship(context.Background(), left, right, []KeyPair{account, id})
	if err != nil || e.Status != "candidate" || e.MatchedDistinct != 8 || e.MatchedRecords != 8 || e.MaxTargetFanout != 1 || e.Executable {
		t.Fatal(e, err)
	}
	for _, name := range []string{"status", "enabled"} {
		e, err = AssessRelationship(context.Background(), left, right, []KeyPair{{[]Segment{{Key: name}}, []Segment{{Key: name}}}})
		if err != nil || e.Status == "candidate" || e.Executable {
			t.Fatal("attribute promoted", name, e, err)
		}
	}
	// A fourth shared key is necessary but never sufficient to authorize a join.
	e, err = AssessRelationship(context.Background(), left[:3], right[:3], []KeyPair{id})
	if err != nil || e.Status != "insufficient_evidence" {
		t.Fatal("tiny sample overstated", e, err)
	}
	if _, err = AssessRelationship(context.Background(), left, right, []KeyPair{{[]Segment{{Array: true}}, nil}}); err == nil {
		t.Fatal("array relationship guessed without ancestry contract")
	}
}

func TestRelationshipEvidenceTypesAndMissing(t *testing.T) {
	left, right := []SampleRecord{}, []SampleRecord{}
	for i := 1; i <= 5; i++ {
		left = append(left, sample(fmt.Sprint(i), fmt.Sprintf(`{"id":%d}`, i)))
		right = append(right, sample(fmt.Sprint(i), fmt.Sprintf(`{"id":"%d"}`, i)))
	}
	pairs := []KeyPair{{[]Segment{{Key: "id"}}, []Segment{{Key: "id"}}}}
	e, err := AssessRelationship(context.Background(), left, right, pairs)
	if err != nil || e.MatchedRecords != 0 || e.Status == "candidate" {
		t.Fatal("coerced key types", e, err)
	}
	right = append([]SampleRecord{}, left...)
	right[4] = sample("5", `{}`)
	e, err = AssessRelationship(context.Background(), left, right, pairs)
	if err != nil || e.Status != "insufficient_evidence" || e.Reason != "missing_or_non_key_values" || e.RightKeys != 4 {
		t.Fatal(e, err)
	}
	// An unreferenced duplicate in the target must still invalidate uniqueness.
	right = append([]SampleRecord{}, left...)
	right = append(right, sample("extra1", `{"id":99}`), sample("extra2", `{"id":99}`))
	e, err = AssessRelationship(context.Background(), left, right, pairs)
	if err != nil || e.Status != "ambiguous" || e.MaxTargetFanout != 2 {
		t.Fatal(e, err)
	}
}
