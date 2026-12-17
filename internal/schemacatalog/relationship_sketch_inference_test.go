package schemacatalog

import (
	"encoding/json"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

const (
	sketchLeftID  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	sketchRightID = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func sketchPolicy() InferredPolicy {
	return InferredPolicy{ID: "sketch-test-v1", Version: SketchInferredRelationshipVersion, Weights: [4]float64{0.5, 0.25, 0.15, 0.1}, MinimumScore: 0.55}
}

func sketchContext(status string) RelationshipIdentityContext {
	c := RelationshipIdentityContext{Status: status, Source: "host_identity_scopes_v1", LeftScopes: []string{}, RightScopes: []string{}}
	if status == "compatible" {
		c.LeftScopes, c.RightScopes = []string{"account.asset"}, []string{"account.asset"}
	}
	return c
}

func sketchSource(status string) RelationshipSourceContext {
	c := RelationshipSourceContext{Status: status, Source: RelationshipSourceContextVersion, CompatibleKeys: []string{}, ConflictKeys: []string{}}
	switch status {
	case "compatible":
		c.CompatibleKeys = []string{"account"}
	case "conflict":
		c.ConflictKeys = []string{"account"}
	}
	return c
}

func sketchCandidate(t *testing.T, typ string, matched, leftDistinct, rightDistinct int, leftEstimate, rightEstimate float64, sampled bool) RelationshipCandidate {
	t.Helper()
	leftKind, rightKind := typ, typ
	if typ == "integer" {
		leftKind, rightKind = "number", "number"
	}
	leftField := jsonprofile.Field{ID: sketchLeftID, Path: `$["owner"]`, Documents: 100, Occurrences: 100, Types: map[string]int64{leftKind: 100}, DistinctEstimate: leftEstimate, DistinctApproximate: true, Cardinality: jsonprofile.Cardinality{Algorithm: "theta-kmv-v1", EligibleOccurrences: 100, InspectedOccurrences: 100, Retained: min(leftDistinct, 128), Coverage: "complete", Sampled: sampled}}
	rightField := jsonprofile.Field{ID: sketchRightID, Path: `$["id"]`, Documents: 100, Occurrences: 100, Types: map[string]int64{rightKind: 100}, DistinctEstimate: rightEstimate, DistinctApproximate: true, Cardinality: jsonprofile.Cardinality{Algorithm: "theta-kmv-v1", EligibleOccurrences: 100, InspectedOccurrences: 100, Retained: min(rightDistinct, 128), Coverage: "complete", Sampled: sampled}}
	if typ == "integer" {
		leftField.NumberKinds, rightField.NumberKinds = map[string]int64{"integer": 100}, map[string]int64{"integer": 100}
	}
	left := jsonprofile.Summary{Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}, Slice: "current", Snapshot: "left-source"}, RecordsProfiled: 100}
	right := jsonprofile.Summary{Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "users"}, Slice: "current", Snapshot: "right-source"}, RecordsProfiled: 100}
	o := Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", Sampled: sampled, LeftDistinct: leftDistinct, RightDistinct: rightDistinct, Matched: matched}
	if leftDistinct > 0 {
		o.LeftContainment = float64(matched) / float64(leftDistinct)
	}
	if rightDistinct > 0 {
		o.RightContainment = float64(matched) / float64(rightDistinct)
	}
	o.EnoughSupport = leftDistinct >= jsonprofile.DiscoveryMinimum && rightDistinct >= jsonprofile.DiscoveryMinimum && matched >= jsonprofile.DiscoveryMinimum
	w, err := WeightDiscovery(o)
	if err != nil {
		t.Fatal(err)
	}
	signals, err := DescribeRelationship(left, leftField, right, rightField, o)
	if err != nil {
		t.Fatal(err)
	}
	return RelationshipCandidate{State: "proposed", Left: relationshipTestField("devices", "left-source", leftField), Right: relationshipTestField("users", "right-source", rightField), Evidence: o, Weight: w, Signals: &signals}
}

func relationshipTestField(collection, source string, f jsonprofile.Field) RelationshipField {
	return RelationshipField{Collection: collection, FieldID: f.ID, Path: f.Path, Generation: 1, Source: source, ArrayAncestors: f.ArrayAncestors, Cardinality: f.Cardinality, DistinctEstimate: f.DistinctEstimate, Types: f.Types, NumberKinds: f.NumberKinds, Formats: f.Formats}
}

func sketchDefinition(c RelationshipCandidate, typ string) RelationDefinition {
	return RelationDefinition{Left: RelationEndpoint{Collection: c.Left.Collection, Generation: 1}, Right: RelationEndpoint{Collection: c.Right.Collection, Generation: 1}, Pairs: []RelationPair{{Left: c.Left.FieldID, Right: c.Right.FieldID, Type: typ}}}
}

func TestSketchInferenceOperatingRules(t *testing.T) {
	policy := sketchPolicy()
	unknownIdentity, unknownSource := sketchContext("unknown"), sketchSource("unknown")

	strong := sketchCandidate(t, "string", 128, 128, 128, 10000, 10000, true)
	evidence, err := SketchEvidence(strong)
	if err != nil {
		t.Fatal(err)
	}
	decision, support := policy.AssessSketchInference("tenant", sketchDefinition(strong, "string"), "", "unknown", 0, *evidence, unknownIdentity, unknownSource)
	if decision.Outcome != AutomaticUse || support == nil || !support.Valid() || support.Version != SketchInferredRelationshipVersion {
		t.Fatalf("strong differently-named strings not inferred: %+v %+v", decision, support)
	}
	raw, err := json.Marshal(support)
	if err != nil {
		t.Fatal(err)
	}
	var restored InferredSupport
	if err = json.Unmarshal(raw, &restored); err != nil || !restored.Valid() {
		t.Fatalf("persisted statistical support is invalid: %v %+v", err, restored)
	}
	restored.Features.Values[0] = 0
	if restored.Valid() {
		t.Fatal("tampered derived feature accepted")
	}
	bindings, err := BindSketchCandidate(strong, sketchDefinition(strong, "string"))
	if err != nil || len(bindings) != 1 || bindings[0].Left.Path[0] != "owner" || bindings[0].Right.Path[0] != "id" {
		t.Fatalf("literal binding failed: %+v %v", bindings, err)
	}

	category := sketchCandidate(t, "string", 3, 3, 3, 3, 3, false)
	evidence, _ = SketchEvidence(category)
	decision, _ = policy.AssessSketchInference("tenant", sketchDefinition(category, "string"), "", "unknown", 0, *evidence, unknownIdentity, unknownSource)
	if decision.Outcome != AutomaticInternal {
		t.Fatal("low-cardinality category became executable", decision)
	}

	uuid := sketchCandidate(t, "string", 1, 1, 1, 1, 1, false)
	uuid.Left.Formats, uuid.Right.Formats = map[string]int64{"uuid-shaped": 100}, map[string]int64{"uuid-shaped": 100}
	uuid.Signals.Left.UUIDOccurrences, uuid.Signals.Right.UUIDOccurrences = 100, 100
	evidence, _ = SketchEvidence(uuid)
	decision, support = policy.AssessSketchInference("tenant", sketchDefinition(uuid, "string"), "uuid", "unknown", 0, *evidence, unknownIdentity, unknownSource)
	if decision.Outcome != AutomaticUse || support == nil || !support.Valid() {
		t.Fatal("small complete UUID relationship was not inferred", decision)
	}

	integer := sketchCandidate(t, "integer", 96, 96, 96, 100, 100, true)
	evidence, _ = SketchEvidence(integer)
	decision, _ = policy.AssessSketchInference("tenant", sketchDefinition(integer, "integer"), "", "unknown", 0, *evidence, unknownIdentity, unknownSource)
	if decision.Outcome != AutomaticInternal {
		t.Fatal("unscoped integer became executable", decision)
	}
	decision, support = policy.AssessSketchInference("tenant", sketchDefinition(integer, "integer"), "", "unknown", 0, *evidence, sketchContext("compatible"), unknownSource)
	if decision.Outcome != AutomaticUse || support == nil || !support.Valid() {
		t.Fatal("scoped high-support integer was not inferred", decision)
	}

	decision, _ = policy.AssessSketchInference("tenant", sketchDefinition(strong, "string"), "", "unknown", 0, *mustSketch(t, strong), unknownIdentity, sketchSource("conflict"))
	if decision.Outcome != AutomaticInternal {
		t.Fatal("source-scope conflict did not veto inference", decision)
	}
}

func TestSketchEvidenceAcceptsNullableRelationshipPopulation(t *testing.T) {
	candidate := sketchCandidate(t, "string", 64, 64, 64, 100, 100, true)
	// Documents includes the explicit-null record while scalar/cardinality
	// evidence intentionally does not. A nullable owner/reference field remains
	// valid relationship evidence when its non-null population is complete.
	candidate.Signals.Left.InspectedScalars = 99
	candidate.Signals.Left.StringOccurrences = 99
	evidence, err := SketchEvidence(candidate)
	if err != nil || !evidence.Valid() {
		t.Fatalf("nullable relationship evidence rejected: evidence=%+v err=%v", evidence, err)
	}
	evidence.Signals.Left.InspectedScalars = 0
	if evidence.Valid() {
		t.Fatal("relationship evidence without any inspected scalar accepted")
	}
}

func mustSketch(t *testing.T, c RelationshipCandidate) *SketchRelationshipEvidence {
	t.Helper()
	e, err := SketchEvidence(c)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestSketchInferenceArraysReverseAndTamper(t *testing.T) {
	c := sketchCandidate(t, "string", 64, 64, 64, 100, 100, true)
	c.Left.Path, c.Left.ArrayAncestors = `$["members"][]["id"]`, []string{`$["members"]`}
	c.Signals.Left.ArrayValued = true
	d := sketchDefinition(c, "string")
	d.KeyMode = ElementTupleV1
	bindings, err := BindSketchCandidate(ReverseRelationshipCandidate(c), d)
	if err != nil || len(bindings) != 1 || len(bindings[0].Left.ArrayPaths) != 1 {
		t.Fatalf("reversed array candidate did not retain binding: %+v %v", bindings, err)
	}
	e := mustSketch(t, c)
	e.Weight.Score = 1
	if e.Valid() {
		t.Fatal("tampered ranking weight accepted as inference evidence")
	}
}
