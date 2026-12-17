package schemacatalog

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
)

func familyValues(prefix string, n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%04d", prefix, i)
	}
	return out
}

func frozenFrequencyPolicy(t *testing.T) InferredPolicy {
	t.Helper()
	b, err := os.ReadFile("testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var p InferredPolicy
	if err := json.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	p.Version = FrequencyInferredRelationshipVersion
	return p
}

func scopedIntegerEvidence(t *testing.T, status string) AutomaticRelationshipEvidence {
	t.Helper()
	e := inferenceFixture(t, []any{101, 102, 103, 104, 105, 106, 107, 108}, []any{101, 102, 103, 104, 105, 106, 107, 108}, false)
	scopes := &RelationshipIdentityContext{Status: status, Source: "host_identity_scopes_v1"}
	switch status {
	case "compatible":
		scopes.LeftScopes, scopes.RightScopes = []string{"account.asset"}, []string{"account.asset"}
	case "conflict":
		scopes.LeftScopes, scopes.RightScopes = []string{"account.asset"}, []string{"account.user"}
	default:
		t.Fatal("unsupported identity status", status)
	}
	e.Features.IdentityContext = scopes
	return e
}

func strictCompoundEvidence() AutomaticRelationshipEvidence {
	d := automaticDefinition()
	d.Pairs = append(d.Pairs, RelationPair{Left: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", Right: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd", Type: "integer"})
	return AutomaticRelationshipEvidence{Kind: AutomaticDirect, Definition: d, Exact: automaticEvidence(), SemanticStatus: "compatible", Current: true, OperatorInputsBound: true}
}

func strictConstructedEvidence(bound bool) AutomaticRelationshipEvidence {
	e := AutomaticRelationshipEvidence{Kind: AutomaticConstructed, Definition: automaticDefinition(), Exact: automaticEvidence(), SemanticStatus: "compatible", Current: true, OperatorInputsBound: bound}
	e.Definition.Pairs[0].Left = ""
	e.Definition.Pairs[0].LeftTransform = &KeyTransform{
		Operator: SegmentKeyV1,
		Fields: []string{
			"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		},
		Separator: ":",
		Prefix:    "cpe:",
	}
	return e
}

// associationOnlySelection is deliberately not the query planner. It records a
// diagnostic chosen edge when only the current association score is available,
// so the evaluator can show why query semantics and ambiguity handling matter.
func associationOnlySelection(tenant string, p InferredPolicy, rows []RelationshipEvaluationCase) {
	best := map[string]int{}
	score := map[string]float64{}
	for i := range rows {
		row := &rows[i]
		if row.SelectionSet == "" || !row.Candidate {
			continue
		}
		decision, support := p.Assess(tenant, row.Evidence)
		if decision.Outcome != AutomaticUse || support == nil {
			continue
		}
		prior, ok := best[row.SelectionSet]
		if !ok || support.Score > score[row.SelectionSet] || support.Score == score[row.SelectionSet] && row.ID < rows[prior].ID {
			best[row.SelectionSet] = i
			score[row.SelectionSet] = support.Score
		}
	}
	for _, i := range best {
		rows[i].Selected = true
	}
}

// This is the broader frozen holdout that the first policy artifact did not see.
// Families are deliberately separated and copied namespaces are retained as hard
// negatives. Candidate flags are explicit inputs; discovery recall must also pass
// its own bucket-backed fixtures and cannot be inferred from these policy rows.
func TestRelationshipFamilySeparatedHoldout(t *testing.T) {
	p := frozenFrequencyPolicy(t)
	rows := []RelationshipEvaluationCase{}
	add := func(id, family string, useful bool, evidence AutomaticRelationshipEvidence) {
		rows = append(rows, RelationshipEvaluationCase{ID: id, Family: family, Candidate: true, Useful: useful, Evidence: evidence})
	}

	// Partial references, differently-shaped identifiers and arrays.
	add("reference.serial.63", "reference_string", true, inferenceFixture(t, familyValues("serial/", 100), append(familyValues("serial/", 63), familyValues("missing/", 37)...), false))
	add("reference.serial.91", "reference_string", true, inferenceFixture(t, familyValues("asset-", 100), append(familyValues("asset-", 91), familyValues("other-", 9)...), false))
	add("reference.uuid.singleton", "reference_string", true, inferenceFixture(t, []any{"c11a2c5e-45ad-4b1b-8429-6f63e43adb17", "c11a2c5e-45ad-4b1b-8429-6f63e43adb17"}, []any{"c11a2c5e-45ad-4b1b-8429-6f63e43adb17"}, false))
	add("reference.email", "reference_string", true, inferenceFixture(t, []any{"a@example.test", "a@example.test", "b@example.test"}, []any{"a@example.test", "b@example.test"}, false))
	add("membership.array", "array_membership", true, inferenceFixture(t, []any{[]any{"u-1", "u-2", "u-2"}, []any{"u-3", "absent"}}, []any{[]any{"u-1", "u-2", "u-3"}}, true))
	add("membership.category", "category_membership", true, inferenceFixture(t, []any{"east", "east", "west", "north"}, []any{"west", "east", "north", "north"}, false))
	add("membership.publisher", "category_membership", true, inferenceFixture(t, []any{"Acme", "Acme", "Northwind"}, []any{"Northwind", "Acme", "Acme"}, false))

	// Native low-information and temporal domains must not become joins.
	for i, value := range []any{"active", "disabled", "unknown", "true", "2026-02-01", "2026-02-01T03:04:05Z", "00000000-0000-0000-0000-000000000000", true, false} {
		add(fmt.Sprintf("noise.%02d", i), "hard_negative_domain", false, inferenceFixture(t, []any{value, value}, []any{value}, false))
	}
	add("noise.low.overlap", "hard_negative_domain", false, inferenceFixture(t, familyValues("shared/", 100), append(familyValues("shared/", 2), familyValues("different/", 98)...), false))

	// Exact equal-value statistics alone cannot distinguish copied namespaces.
	add("copied.asset.ids", "copied_namespace", false, inferenceFixture(t, familyValues("copied-asset/", 100), familyValues("copied-asset/", 100), false))
	add("copied.order.codes", "copied_namespace", false, inferenceFixture(t, familyValues("order-code/", 40), familyValues("order-code/", 40), false))
	add("copied.region.catalog", "copied_namespace", false, inferenceFixture(t, []any{"east", "west", "north"}, []any{"east", "west", "north"}, false))

	add("integer.scoped", "scoped_integer", true, scopedIntegerEvidence(t, "compatible"))
	add("integer.unknown", "scoped_integer", false, inferenceFixture(t, []any{101, 102, 103, 104, 105, 106, 107, 108}, []any{101, 102, 103, 104, 105, 106, 107, 108}, false))
	add("integer.conflict", "scoped_integer", false, scopedIntegerEvidence(t, "conflict"))

	add("compound.two.part", "compound_constructed", true, strictCompoundEvidence())
	add("constructed.cpe", "compound_constructed", true, strictConstructedEvidence(true))
	add("constructed.unbound", "compound_constructed", false, strictConstructedEvidence(false))

	// Additional provider-shaped families are frozen after the initial artifact:
	// nested Entra group membership, a useful non-ID AWS zone association, and
	// an exact two-part provider-local key. The compound pair stays on the strict
	// verified lane; the policy is not retuned against these rows.
	add("provider.entra.group.members", "provider_array", true, inferenceFixture(t, []any{[]any{"user-ramsey", "user-other"}, []any{"user-other"}}, []any{[]any{"user-ramsey"}, []any{"user-other"}}, true))
	add("provider.aws.availability.zone", "provider_non_id", true, inferenceFixture(t, []any{"us-east-1a", "us-east-1b"}, []any{"us-east-1a", "us-east-1b"}, false))
	add("provider.aws.scoped.asset", "provider_compound", true, strictCompoundEvidence())

	// Question sets make a stronger useful edge compete with a merely plausible
	// association and with an exact copied namespace. Authorization and final
	// selection are reported independently.
	rows = append(rows,
		RelationshipEvaluationCase{ID: "select.owner.preferred", Family: "selection", SelectionSet: "question.owner", Candidate: true, Useful: true, Preferred: true, Evidence: inferenceFixture(t, familyValues("owner/", 100), append(familyValues("owner/", 94), familyValues("none/", 6)...), false)},
		RelationshipEvaluationCase{ID: "select.owner.category", Family: "selection", SelectionSet: "question.owner", Candidate: true, Useful: true, Evidence: inferenceFixture(t, []any{"east", "east", "west"}, []any{"east", "west", "west"}, false)},
		RelationshipEvaluationCase{ID: "select.owner.copied", Family: "selection", SelectionSet: "question.owner", Candidate: true, Useful: false, Evidence: inferenceFixture(t, familyValues("copied/", 100), familyValues("copied/", 100), false)},
		RelationshipEvaluationCase{ID: "select.software.preferred", Family: "selection", SelectionSet: "question.software", Candidate: true, Useful: true, Preferred: true, Evidence: inferenceFixture(t, []any{[]any{"pkg-1", "pkg-2"}, []any{"pkg-3"}}, []any{[]any{"pkg-1", "pkg-2", "pkg-3"}}, true)},
		RelationshipEvaluationCase{ID: "select.software.noise", Family: "selection", SelectionSet: "question.software", Candidate: true, Useful: false, Evidence: inferenceFixture(t, []any{"active", "active"}, []any{"active"}, false)},
		RelationshipEvaluationCase{ID: "select.provider.group.preferred", Family: "provider_selection", SelectionSet: "question.provider.group", Candidate: true, Useful: true, Preferred: true, Evidence: inferenceFixture(t, []any{[]any{"user-ramsey", "user-other"}, []any{"user-other"}}, []any{[]any{"user-ramsey"}, []any{"user-other"}}, true)},
		RelationshipEvaluationCase{ID: "select.provider.group.copied", Family: "provider_selection", SelectionSet: "question.provider.group", Candidate: true, Useful: false, Evidence: inferenceFixture(t, familyValues("copied-user/", 20), familyValues("copied-user/", 20), false)},
		RelationshipEvaluationCase{ID: "select.provider.compound.preferred", Family: "provider_selection", SelectionSet: "question.provider.compound", Candidate: true, Useful: true, Preferred: true, Evidence: strictCompoundEvidence()},
		RelationshipEvaluationCase{ID: "select.provider.compound.local-key", Family: "provider_selection", SelectionSet: "question.provider.compound", Candidate: true, Useful: false, Evidence: inferenceFixture(t, []any{"asset-a", "asset-a", "asset-b", "asset-b"}, []any{"asset-a", "asset-a", "asset-b", "asset-b"}, false)},
		RelationshipEvaluationCase{ID: "select.provider.compound.region", Family: "provider_selection", SelectionSet: "question.provider.compound", Candidate: true, Useful: false, Evidence: inferenceFixture(t, []any{"us-east-1", "us-west-2", "us-east-1", "us-west-2"}, []any{"us-east-1", "us-west-2", "us-east-1", "us-west-2"}, false)},
	)
	associationOnlySelection("tenant", p, rows)

	got, err := EvaluateRelationshipPipeline("tenant", p, rows)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("family-separated holdout=%+v", got)
	if got.Cases != len(rows) {
		t.Fatal("lost rows", got.Cases, len(rows))
	}
	// Freeze failures as evidence instead of relabeling them: copied namespaces
	// and partial compound components remain false positive authorizations and
	// association-only ranking misses both new provider questions. The separate
	// question-grounded path regression must select those provider edges.
	if got.Cases != 39 || got.Candidate.FalseNegative != 0 || got.Authorization.FalseNegative != 0 || got.Authorization.FalsePositive != 7 || got.Selection.TruePositive != 1 || got.Selection.FalsePositive != 3 || got.Selection.TrueNegative != 3 || got.Selection.FalseNegative != 3 {
		t.Fatal("changed family holdout behavior", got)
	}
	if copied := got.Families["copied_namespace"].Authorization; copied.FalsePositive != 3 {
		t.Fatal("copied namespace failure disappeared", copied)
	}
	for _, family := range []string{"provider_array", "provider_non_id", "provider_compound"} {
		if stage := got.Families[family]; stage.Authorization.TruePositive != 1 || stage.Authorization.FalseNegative != 0 {
			t.Fatal("provider family authorization regressed", family, stage)
		}
	}
	if stage := got.Families["provider_selection"]; stage.Authorization.FalsePositive != 3 || stage.Selection.TruePositive != 0 || stage.Selection.FalsePositive != 2 || stage.Selection.FalseNegative != 2 {
		t.Fatal("provider association-only diagnostic changed", stage)
	}
}

func TestRelationshipPipelineEvaluationRejectsInvalidSelectionSet(t *testing.T) {
	p := frozenFrequencyPolicy(t)
	e := inferenceFixture(t, familyValues("id/", 16), familyValues("id/", 16), false)
	for _, rows := range [][]RelationshipEvaluationCase{
		{},
		{{ID: "a", Family: "f", Candidate: true, Useful: true, SelectionSet: "q", Preferred: true, Evidence: e}},
		{{ID: "a", Family: "f", Candidate: true, Useful: true, SelectionSet: "q", Preferred: true, Evidence: e}, {ID: "b", Family: "f", Candidate: true, Useful: true, SelectionSet: "q", Preferred: true, Evidence: e}},
		{{ID: "a", Family: "f", Candidate: true, Useful: true, SelectionSet: "q", Preferred: true, Selected: true, Evidence: e}, {ID: "b", Family: "f", Candidate: true, Useful: false, SelectionSet: "q", Selected: true, Evidence: e}},
		{{ID: "a", Family: "f", Candidate: true, Useful: true, Evidence: e}, {ID: "a", Family: "f", Candidate: true, Useful: false, Evidence: e}},
		{{ID: "a", Family: "f", Candidate: true, Useful: true, Selected: true, Evidence: e}},
		{{ID: "bad id", Family: "f", Candidate: true, Useful: true, Evidence: e}},
	} {
		if _, err := EvaluateRelationshipPipeline("tenant", p, rows); err == nil {
			t.Fatal("invalid evaluation accepted", rows)
		}
	}
}
