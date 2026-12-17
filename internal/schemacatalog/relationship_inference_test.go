package schemacatalog

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

// Full generated populations, not sampled examples. These synthetic diagnostics
// do not substitute for external discovery data or a live question holdout.
func inferenceFixture(t *testing.T, l, r []any, array bool) AutomaticRelationshipEvidence {
	evidence, _ := inferenceFixtureWithNomination(t, l, r, array)
	return evidence
}

// inferenceFixtureWithNomination keeps the policy oracle separate from actual
// profiler nomination. The returned candidate bit is produced by the same
// discovery signatures, eligibility rules and overlap comparison used by the
// background discovery lane; it is not copied from the usefulness label.
func inferenceFixtureWithNomination(t *testing.T, l, r []any, array bool) (AutomaticRelationshipEvidence, bool) {
	t.Helper()
	gens := []Generation{}
	fields := []jsonprofile.Field{}
	signatures := []jsonprofile.DiscoverySignature{}
	counts := []map[string]map[int]bool{}
	pops := []ExactKeyPopulation{}
	for side, rows := range [][]any{l, r} {
		col := []string{"left", "right"}[side]
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: col}, Slice: "s", Snapshot: col + "-cut"}, jsonprofile.DefaultLimits())
		keys := map[string]map[int]bool{}
		pop := ExactKeyPopulation{Records: int64(len(rows))}
		for parent, v := range rows {
			b, _ := json.Marshal(map[string]any{"q": v})
			if err := p.Observe(b); err != nil {
				t.Fatal(err)
			}
			values := []any{v}
			if array {
				values = v.([]any)
			}
			seen := map[string]bool{}
			for _, v := range values {
				if v == nil {
					continue
				}
				b, _ := json.Marshal(v)
				key := string(b)
				seen[key] = true
				if keys[key] == nil {
					keys[key] = map[int]bool{}
				}
				keys[key][parent] = true
			}
			if len(seen) > 0 {
				pop.KeyedRecords++
			}
		}
		s := p.SummaryWithExamples()
		g := Generation{Revision: 1, Profile: s}
		gens = append(gens, g)
		for _, f := range s.Fields {
			if f.Path == `$["q"]` && !array || f.Path == `$["q"][]` && array {
				fields = append(fields, f)
				for _, signature := range p.DiscoverySignatures() {
					if signature.FieldID == f.ID {
						signatures = append(signatures, signature)
					}
				}
			}
		}
		pop.DistinctKeys = int64(len(keys))
		for _, parents := range keys {
			n := int64(len(parents))
			pop.KeyMemberships += n
			if n > 1 {
				pop.DuplicateKeys++
			}
			pop.MaxMultiplicity = max(pop.MaxMultiplicity, n)
		}
		counts = append(counts, keys)
		pops = append(pops, pop)
	}
	if len(fields) != 2 {
		t.Fatal("fixture field count", len(fields))
	}
	typ := "string"
	if fields[0].Types["number"] > 0 {
		typ = "integer"
	}
	if fields[0].Types["boolean"] > 0 {
		typ = "boolean"
	}
	d := RelationDefinition{Left: RelationEndpoint{Collection: "left", Generation: 1}, Right: RelationEndpoint{Collection: "right", Generation: 1}, Pairs: []RelationPair{{Left: fields[0].ID, Right: fields[1].ID, Type: typ}}}
	e := ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: pops[0], Right: pops[1]}
	if typ == "string" {
		e.KnownNoise = &RelationshipNoiseCounts{Version: RelationshipNoiseVersion, JoinPairs: "0"}
	}
	if array {
		d.KeyMode = ElementTupleV1
		e.Algorithm = "exact_parent_key_memberships_v1"
	}
	lm, rm := map[int]bool{}, map[int]bool{}
	var pairs, largest int64
	for key, parents := range counts[0] {
		opposite := counts[1][key]
		if len(opposite) == 0 {
			continue
		}
		n, m := int64(len(parents)), int64(len(opposite))
		e.MatchedDistinctKeys++
		e.Left.MatchedKeyMemberships += n
		e.Right.MatchedKeyMemberships += m
		pairs += n * m
		var text string
		if e.KnownNoise != nil && json.Unmarshal([]byte(key), &text) == nil && KnownRelationshipNoise(text) {
			e.KnownNoise.DistinctKeys++
			e.KnownNoise.LeftMemberships += n
			e.KnownNoise.RightMemberships += m
			var prior int64
			fmt.Sscan(e.KnownNoise.JoinPairs, &prior)
			e.KnownNoise.JoinPairs = fmt.Sprint(prior + n*m)
		}
		largest = max(largest, n*m)
		e.MaxMatchesPerLeft = max(e.MaxMatchesPerLeft, m)
		e.MaxMatchesPerRight = max(e.MaxMatchesPerRight, n)
		for p := range parents {
			lm[p] = true
		}
		for p := range opposite {
			rm[p] = true
		}
	}
	e.Left.MatchedRecords = int64(len(lm))
	e.Right.MatchedRecords = int64(len(rm))
	e.JoinPairs = fmt.Sprint(pairs)
	e.MaxKeyJoinPairs = fmt.Sprint(largest)
	if !array {
		e.Left.KeyMemberships = 0
		e.Right.KeyMemberships = 0
		e.Left.MatchedKeyMemberships = 0
		e.Right.MatchedKeyMemberships = 0
	}
	features, err := BuildInferredFeatures(d, e, gens[0], gens[1])
	if err != nil {
		t.Fatal(err, e)
	}
	m, err := MeasureExactRelationship(e, "left-cut", "right-cut")
	if err != nil {
		t.Fatal(err)
	}
	out := AutomaticRelationshipEvidence{Kind: AutomaticDirect, Definition: d, Exact: e, Features: &features, Measurement: &m, SemanticStatus: "unknown", Current: true}
	candidate := false
	if len(signatures) == 2 {
		overlap, compareErr := CompareDiscovery(signatures[0], signatures[1])
		candidate = compareErr == nil && overlap.Matched > 0 &&
			(signatures[0].ProbeEligible() && signatures[1].GlobalEligible() || signatures[1].ProbeEligible() && signatures[0].GlobalEligible())
	}
	return out, candidate
}

func TestInferredRelationshipCalibration(t *testing.T) {
	values := func(prefix string, n int) []any {
		v := make([]any, n)
		for i := range v {
			v[i] = fmt.Sprintf("%s%04d", prefix, i)
		}
		return v
	}
	var development, holdout []LabeledAssociation
	add := func(dst *[]LabeledAssociation, label bool, l, r []any, array bool) {
		*dst = append(*dst, LabeledAssociation{Evidence: inferenceFixture(t, l, r, array), Useful: label})
	}
	for _, coverage := range []int{60, 80, 97} {
		add(&development, true, values("opaque:", 100), append(values("opaque:", coverage), values("absent:", 100-coverage)...), false)
	}
	add(&development, true, []any{"c11a2c5e-45ad-4b1b-8429-6f63e43adb17", "c11a2c5e-45ad-4b1b-8429-6f63e43adb17"}, []any{"c11a2c5e-45ad-4b1b-8429-6f63e43adb17"}, false)
	add(&development, true, []any{"east", "east", "west"}, []any{"west", "east", "east", "west"}, false)
	add(&development, true, []any{[]any{"pdf", "png", "png"}, []any{"pdf", "unmatched"}}, []any{[]any{"png", "pdf"}}, true)
	for _, noise := range []any{"active", "true", "2026-01-01", "00000000-0000-0000-0000-000000000000", true} {
		add(&development, false, []any{noise, noise}, []any{noise}, false)
	}
	add(&development, false, values("same:", 100), append(values("same:", 1), values("different:", 99)...), false)
	add(&development, false, []any{1, 2, 3}, []any{1, 2, 3}, false)
	// An indistinguishable wrong-namespace control is retained, not relabeled.
	add(&development, false, values("copied:", 100), values("copied:", 100), false)
	p, dev, err := CalibrateInferredPolicy("tenant", "synthetic-association-dev-v1", development, 1)
	if err != nil {
		t.Fatal(err)
	}
	// Freeze the selected artifact before evaluating new semantic/value families.
	frozen, err := os.ReadFile("testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var artifact InferredPolicy
	if json.Unmarshal(frozen, &artifact) != nil || artifact != p {
		t.Fatal("development changed the frozen policy; do not tune against holdout", p)
	}
	b, _ := json.Marshal(p)
	t.Logf("selected_policy=%s development=%+v", b, dev)
	for _, coverage := range []int{63, 91} {
		add(&holdout, true, values("serial/", 100), append(values("serial/", coverage), values("missing/", 100-coverage)...), false)
	}
	add(&holdout, true, []any{"a@example.test", "a@example.test"}, []any{"a@example.test"}, false)
	add(&holdout, true, []any{"Northwind", "Northwind", "Contoso"}, []any{"Contoso", "Northwind", "Northwind"}, false)
	add(&holdout, true, []any{[]any{"application/pdf", "image/png"}, []any{"image/png", "video/mp4"}}, []any{[]any{"application/pdf", "image/png"}}, true)
	for _, noise := range []any{"disabled", "unknown", "2026-02-01T03:04:05Z", false} {
		add(&holdout, false, []any{noise, noise}, []any{noise}, false)
	}
	add(&holdout, false, values("small/", 100), append(values("small/", 2), values("large/", 98)...), false)
	add(&holdout, false, []any{51, 52, 53}, []any{51, 52, 53}, false)
	add(&holdout, false, values("unrelated-code/", 100), values("unrelated-code/", 100), false)
	got := EvaluateInferredPolicy("tenant", p, holdout)
	strict, overlap := AssociationEvaluation{}, AssociationEvaluation{}
	for _, row := range holdout {
		update := func(out *AssociationEvaluation, yes bool) {
			switch {
			case yes && row.Useful:
				out.TruePositive++
			case yes:
				out.FalsePositive++
			case row.Useful:
				out.FalseNegative++
			default:
				out.TrueNegative++
			}
		}
		update(&strict, AssessAutomaticRelationship("tenant", row.Evidence).Outcome == AutomaticUse)
		update(&overlap, row.Evidence.Exact.MatchedDistinctKeys > 0)
	}
	t.Logf("holdout weighted=%+v strict=%+v any_overlap=%+v", got, strict, overlap)
	if got.TruePositive != 5 || got.FalsePositive != 1 || got.TrueNegative != 6 || got.FalseNegative != 0 {
		t.Fatal("changed frozen diagnostic behavior", got)
	}
	// Runtime scoring has no field-name feature. Renaming every endpoint keeps it.
	rename := holdout[0].Evidence
	rename.Definition.Left.Collection = "renamed"
	rename.Definition.Right.Collection = "another"
	a, _ := p.Assess("tenant", holdout[0].Evidence)
	c, _ := p.Assess("tenant", rename)
	if !reflect.DeepEqual(a, c) {
		t.Fatal("name dependence")
	}
	for _, mutate := range []func(*AutomaticRelationshipEvidence){func(e *AutomaticRelationshipEvidence) { e.Current = false }, func(e *AutomaticRelationshipEvidence) { e.SemanticStatus = "conflict" }, func(e *AutomaticRelationshipEvidence) { e.Competing = 1 }} {
		e := holdout[0].Evidence
		mutate(&e)
		if d, _ := p.Assess("tenant", e); d.Outcome == AutomaticUse {
			t.Fatal("ignored guard", d)
		}
	}
	bad := p
	bad.Weights[0] = math.NaN()
	if bad.Validate() == nil {
		t.Fatal("NaN policy")
	}
	if p.Digest() == bad.Digest() {
		t.Fatal("policy identity did not change")
	}
	_, support := p.Assess("tenant", holdout[0].Evidence)
	d := DeclaredRelation{ID: "test", Revision: 1, State: AutomaticInferredState, Definition: holdout[0].Evidence.Definition, Bindings: []RelationBinding{{}}, Actor: "system", Inference: support}
	if d.Validate("tenant") == nil || d.ValidateRetrieved("tenant") != nil {
		t.Fatal("caller could write inferred state or trusted metadata rejected")
	}
	d.State = "approved"
	if d.Validate("tenant") == nil {
		t.Fatal("caller could attach system evidence")
	}
}
