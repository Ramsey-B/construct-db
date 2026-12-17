package schemacatalog

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
)

func TestFrequencyInferredPolicy(t *testing.T) {
	b, err := os.ReadFile("testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var old InferredPolicy
	if err = json.Unmarshal(b, &old); err != nil {
		t.Fatal(err)
	}
	policy := old
	policy.Version = FrequencyInferredRelationshipVersion
	// Hold the old operating point fixed. These new regression diagnostics do
	// not select a production cutoff or constitute family-separated calibration.
	wide := func(prefix string) []any {
		out := []any{}
		for i := 0; i < 256; i++ {
			out = append(out, fmt.Sprintf("%s:%d", prefix, i))
		}
		return out
	}
	left, right := wide("left"), wide("right")
	for i := 0; i < 1024; i++ {
		left = append(left, "unknown")
		right = append(right, "unknown")
	}
	trap := inferenceFixture(t, left, right, false)
	if trap.Features.KnownNoiseShare != nil {
		t.Fatal("fixture accidentally uses small domains")
	}
	if d, _ := old.Assess("tenant", trap); d.Outcome != AutomaticUse {
		t.Fatal("lost v1 failure control", d)
	}
	if d, _ := policy.Assess("tenant", trap); d.Outcome == AutomaticUse {
		t.Fatal("frequency noise admitted", d)
	}
	noisy := wide("same")
	for i := 0; i < 4096; i++ {
		noisy = append(noisy, "active")
	}
	cases := []LabeledAssociation{
		{Evidence: trap, Useful: false},
		{Evidence: inferenceFixture(t, noisy, noisy, false), Useful: false},
		{Evidence: inferenceFixture(t, wide("same"), wide("same"), false), Useful: true},
		{Evidence: inferenceFixture(t, []any{"owner", "owner", "owner"}, []any{"owner"}, false), Useful: true},
		{Evidence: inferenceFixture(t, []any{"east", "east", "west"}, []any{"west", "east"}, false), Useful: true},
		{Evidence: inferenceFixture(t, []any{[]any{"pdf", "pdf", "png"}}, []any{[]any{"pdf", "png"}}, true), Useful: true},
		// Exact equal-value evidence still cannot distinguish an unannotated
		// copied namespace. Retain this false positive rather than hiding it.
		{Evidence: inferenceFixture(t, wide("copied"), wide("copied"), false), Useful: false},
	}
	got := EvaluateInferredPolicy("tenant", policy, cases)
	if got != (AssociationEvaluation{TruePositive: 4, TrueNegative: 2, FalsePositive: 1}) {
		t.Fatal(got)
	}
	t.Logf("fixed v1 weights/boundary; frequency diagnostics=%+v, copied namespace remains false positive", got)
	clean := cases[2].Evidence
	_, support := policy.Assess("tenant", clean)
	if support == nil || !support.Valid() {
		t.Fatal(support)
	}
	clean.Features.PopulationNoise = nil
	if d, _ := policy.Assess("tenant", clean); d.Outcome == AutomaticUse {
		t.Fatal("missing measured frequency treated as clean")
	}
	if d, _ := old.Assess("tenant", clean); d.Outcome != AutomaticUse {
		t.Fatal("legacy policy changed")
	}
	if policy.Digest() == old.Digest() {
		t.Fatal("policy cache identity unchanged")
	}
}

func TestRelationshipNoiseEvidenceValidation(t *testing.T) {
	e := inferenceFixture(t, []any{"unknown", "unknown", "valid"}, []any{"unknown", "valid"}, false).Exact
	if !e.Valid() {
		t.Fatal(e)
	}
	for _, mutate := range []func(*RelationshipNoiseCounts){
		func(n *RelationshipNoiseCounts) { n.DistinctKeys = -1 },
		func(n *RelationshipNoiseCounts) { n.LeftMemberships = 4 },
		func(n *RelationshipNoiseCounts) { n.JoinPairs = "02" },
		func(n *RelationshipNoiseCounts) { n.JoinPairs = "0" },
		func(n *RelationshipNoiseCounts) { n.DistinctKeys = 0 },
		func(n *RelationshipNoiseCounts) { n.Version = "guessed" },
	} {
		copy := e
		noise := *e.KnownNoise
		copy.KnownNoise = &noise
		mutate(&noise)
		if copy.Valid() {
			t.Fatal(noise)
		}
	}
}
