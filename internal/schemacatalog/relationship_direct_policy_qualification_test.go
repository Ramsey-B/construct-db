package schemacatalog

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
)

func policyDomain(prefix string, n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%04d", prefix, i)
	}
	return out
}

func policyPartial(prefix string, total, matched int) ([]any, []any) {
	left := policyDomain(prefix, total)
	right := append([]any(nil), left[:matched]...)
	right = append(right, policyDomain("missing-"+prefix, total-matched)...)
	return left, right
}

func policyArrays(prefix string, parents, matched int) ([]any, []any) {
	left, right := make([]any, parents), make([]any, parents)
	for i := 0; i < parents; i++ {
		left[i] = []any{fmt.Sprintf("%s%03d", prefix, i), fmt.Sprintf("%s%03d", prefix, (i+1)%parents)}
		if i < matched {
			right[i] = []any{fmt.Sprintf("%s%03d", prefix, i)}
		} else {
			right[i] = []any{fmt.Sprintf("other-%s%03d", prefix, i)}
		}
	}
	return left, right
}

func policyCategories(prefix string, width, records int) ([]any, []any) {
	left, right := make([]any, records), make([]any, records)
	for i := 0; i < records; i++ {
		left[i] = fmt.Sprintf("%s%d", prefix, i%width)
		right[i] = fmt.Sprintf("%s%d", prefix, (i*3+1)%width)
	}
	return left, right
}

func policyIntegers(offset, n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = offset + i
	}
	return out
}

func policyConcentrated(prefix string, records, dominant, sharedTail int) ([]any, []any) {
	left, right := make([]any, 0, records), make([]any, 0, records)
	for i := 0; i < dominant; i++ {
		left = append(left, "global")
		right = append(right, "global")
	}
	for i := 0; i < sharedTail; i++ {
		value := fmt.Sprintf("%s-shared-%d", prefix, i)
		left, right = append(left, value), append(right, value)
	}
	for len(left) < records {
		left = append(left, fmt.Sprintf("%s-left-%d", prefix, len(left)))
		right = append(right, fmt.Sprintf("%s-right-%d", prefix, len(right)))
	}
	return left, right
}

func withPolicyIdentity(e AutomaticRelationshipEvidence, status, domain string) AutomaticRelationshipEvidence {
	context := &RelationshipIdentityContext{Status: status, Source: "host_identity_scopes_v1", LeftScopes: []string{}, RightScopes: []string{}}
	if status == "compatible" {
		context.LeftScopes, context.RightScopes = []string{domain}, []string{domain}
	} else if status == "conflict" {
		context.LeftScopes, context.RightScopes = []string{domain + ".left"}, []string{domain + ".right"}
	}
	e.Features.IdentityContext = context
	return e
}

func withPolicySourceConflict(e AutomaticRelationshipEvidence, concept string) AutomaticRelationshipEvidence {
	e.Features.SourceContext = &RelationshipSourceContext{Status: "conflict", Source: RelationshipSourceContextVersion, CompatibleKeys: []string{}, ConflictKeys: []string{concept}}
	return e
}

// directPolicyCalibration is development data. The independently authored
// holdout below is never passed to calibration. Copied namespaces are retained
// as unavoidable statistical false positives: identical observed populations
// cannot be separated without source/user/question context.
func directPolicyCalibration(t *testing.T) []LabeledAssociation {
	t.Helper()
	rows := []LabeledAssociation{}
	add := func(useful bool, evidence AutomaticRelationshipEvidence) {
		rows = append(rows, LabeledAssociation{Useful: useful, Evidence: evidence})
	}
	for i, coverage := range []int{35, 45, 55, 65, 75, 85, 95, 100} {
		left, right := policyPartial(fmt.Sprintf("cal-ref-%d-", i), 100, coverage)
		add(true, inferenceFixture(t, left, right, false))
	}
	for i, matched := range []int{3, 4, 5, 6, 7, 8} {
		left, right := policyArrays(fmt.Sprintf("cal-array-%d-", i), 8, matched)
		add(true, inferenceFixture(t, left, right, true))
	}
	for i, width := range []int{2, 3, 4, 5, 6, 7} {
		left, right := policyCategories(fmt.Sprintf("cal-category-%d-", i), width, 24+i)
		add(true, inferenceFixture(t, left, right, false))
	}
	for i, value := range []string{
		"11111111-1111-4111-8111-111111111111",
		"22222222-2222-4222-8222-222222222222",
		"33333333-3333-4333-8333-333333333333",
		"44444444-4444-4444-8444-444444444444",
	} {
		add(true, inferenceFixture(t, []any{value, value}, []any{value}, false))
		_ = i
	}
	for i := 0; i < 4; i++ {
		values := policyIntegers(1000+i*100, 16+i)
		add(true, withPolicyIdentity(inferenceFixture(t, values, values, false), "compatible", fmt.Sprintf("cal.integer.%d", i)))
	}
	for i, overlap := range []int{1, 2, 3, 5, 8, 10, 12, 15} {
		left, right := policyPartial(fmt.Sprintf("cal-weak-%d-", i), 100, overlap)
		add(false, inferenceFixture(t, left, right, false))
	}
	for _, noise := range []string{"active", "inactive", "enabled", "disabled", "unknown", "none", "true", "false"} {
		add(false, inferenceFixture(t, []any{noise, noise, noise}, []any{noise, noise}, false))
	}
	for i := 0; i < 4; i++ {
		values := policyIntegers(3000+i*100, 16)
		add(false, inferenceFixture(t, values, values, false))
		add(false, withPolicyIdentity(inferenceFixture(t, values, values, false), "conflict", fmt.Sprintf("cal.conflict.%d", i)))
	}
	for i := 0; i < 2; i++ {
		values := policyDomain(fmt.Sprintf("cal-copy-%d-", i), 32)
		add(false, inferenceFixture(t, values, values, false))
	}
	for i := 0; i < 6; i++ {
		left, right := policyConcentrated(fmt.Sprintf("cal-trap-%d", i), 100, 88+i, 4)
		add(false, inferenceFixture(t, left, right, false))
	}
	return rows
}

func directPolicyHoldout(t *testing.T) []RelationshipEvaluationCase {
	t.Helper()
	rows := []RelationshipEvaluationCase{}
	add := func(id, family string, useful bool, evidence AutomaticRelationshipEvidence, candidate bool) {
		rows = append(rows, RelationshipEvaluationCase{ID: id, Family: family, Candidate: candidate, Useful: useful, Evidence: evidence})
	}
	observed := func(id, family string, useful bool, left, right []any, array bool, decorate func(AutomaticRelationshipEvidence) AutomaticRelationshipEvidence) {
		evidence, candidate := inferenceFixtureWithNomination(t, left, right, array)
		if decorate != nil {
			evidence = decorate(evidence)
		}
		add(id, family, useful, evidence, candidate)
	}

	// These schema families and values do not occur in directPolicyCalibration.
	// Variants are deterministic family clusters, not independent random rows.
	for i, coverage := range []int{42, 48, 54, 60, 66, 72, 78, 84, 90, 96, 57, 87} {
		left, right := policyPartial(fmt.Sprintf("fleet-assignee-%d-", i), 100, coverage)
		observed(fmt.Sprintf("fleet.scalar.%02d", i), "fleet_scalar", true, left, right, false, nil)
	}
	for i, coverage := range []int{44, 50, 56, 62, 68, 74, 80, 86, 92, 98, 59, 89} {
		left, right := policyPartial(fmt.Sprintf("shipment-port-%d-", i), 100, coverage)
		observed(fmt.Sprintf("logistics.scalar.%02d", i), "logistics_scalar", true, left, right, false, nil)
	}
	for i, matched := range []int{3, 4, 5, 6, 7, 8, 4, 5, 6, 7, 8, 5} {
		left, right := policyArrays(fmt.Sprintf("study-specimen-%d-", i), 8, matched)
		observed(fmt.Sprintf("research.array.%02d", i), "research_array", true, left, right, true, nil)
	}
	for i, width := range []int{2, 3, 4, 5, 6, 7, 3, 4, 5, 6, 7, 4} {
		left, right := policyCategories(fmt.Sprintf("material-grade-%d-", i), width, 25+i)
		observed(fmt.Sprintf("operations.category.%02d", i), "operations_category", true, left, right, false, nil)
	}
	for i := 0; i < 12; i++ {
		values := policyIntegers(5000+i*100, 16+i%4)
		observed(fmt.Sprintf("commerce.integer.%02d", i), "commerce_scoped_integer", true, values, values, false, func(e AutomaticRelationshipEvidence) AutomaticRelationshipEvidence {
			return withPolicyIdentity(e, "compatible", fmt.Sprintf("commerce.order.%d", i))
		})
	}
	for i, value := range []string{
		"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1",
		"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2",
		"cccccccc-cccc-4ccc-8ccc-ccccccccccc3",
	} {
		observed(fmt.Sprintf("identity.uuid.%02d", i), "identity_uuid_singleton", true, []any{value, value, value}, []any{value}, false, nil)
	}

	for i, overlap := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14} {
		left, right := policyPartial(fmt.Sprintf("incidental-%d-", i), 100, overlap)
		observed(fmt.Sprintf("negative.weak.%02d", i), "negative_low_overlap", false, left, right, false, nil)
	}
	noise := []string{"active", "inactive", "enabled", "disabled", "unknown", "none", "true", "false", "null", "n/a", "", "00000000-0000-0000-0000-000000000000"}
	for i, value := range noise {
		observed(fmt.Sprintf("negative.noise.%02d", i), "negative_noise", false, []any{value, value, value}, []any{value, value}, false, nil)
	}
	for i := 0; i < 9; i++ {
		values := policyIntegers(8000+i*100, 16)
		observed(fmt.Sprintf("negative.integer.unknown.%02d", i), "negative_integer_unknown", false, values, values, false, nil)
	}
	for i := 0; i < 6; i++ {
		values := policyIntegers(10000+i*100, 16)
		observed(fmt.Sprintf("negative.integer.conflict.%02d", i), "negative_integer_conflict", false, values, values, false, func(e AutomaticRelationshipEvidence) AutomaticRelationshipEvidence {
			return withPolicyIdentity(e, "conflict", fmt.Sprintf("holdout.integer.%d", i))
		})
	}
	for i := 0; i < 3; i++ {
		values := policyDomain(fmt.Sprintf("sealed-copy-%d-", i), 48)
		observed(fmt.Sprintf("negative.copied.%02d", i), "negative_copied_namespace", false, values, values, false, nil)
	}
	for i := 0; i < 6; i++ {
		values := policyDomain(fmt.Sprintf("cross-source-%d-", i), 32)
		observed(fmt.Sprintf("negative.source.%02d", i), "negative_source_conflict", false, values, values, false, func(e AutomaticRelationshipEvidence) AutomaticRelationshipEvidence {
			return withPolicySourceConflict(e, "account")
		})
	}
	for i := 0; i < 6; i++ {
		left, right := policyConcentrated(fmt.Sprintf("holdout-trap-%d", i), 100, 86+i, 5)
		observed(fmt.Sprintf("negative.concentrated.%02d", i), "negative_concentrated", false, left, right, false, nil)
	}
	return rows
}

func TestDirectInferredPolicySelectionAndSealedFamilyHoldout(t *testing.T) {
	selected, development, err := CalibrateInferredPolicyVersion("tenant", "direct-association-v1", DirectInferredRelationshipVersion, directPolicyCalibration(t), 2)
	if err != nil {
		t.Fatal(err)
	}
	artifactBytes, err := os.ReadFile("policies/direct-association-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var artifact InferredPolicy
	if json.Unmarshal(artifactBytes, &artifact) != nil || !reflect.DeepEqual(selected, artifact) {
		b, _ := json.Marshal(selected)
		t.Fatalf("calibration changed frozen direct policy: selected=%s development=%+v", b, development)
	}

	rows := directPolicyHoldout(t)
	got, err := EvaluateRelationshipPipeline("tenant", artifact, rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 117 || got.Cases != 117 {
		t.Fatal("sealed holdout size changed", len(rows), got.Cases)
	}
	if got.Candidate.TruePositive != 63 || got.Candidate.FalseNegative != 0 || got.Candidate.FalsePositive != 50 || got.Candidate.TrueNegative != 4 {
		t.Fatal("nomination operating point changed", got.Candidate)
	}
	if got.Authorization.TruePositive != 63 || got.Authorization.FalseNegative != 0 || got.Authorization.FalsePositive != 3 || got.Authorization.TrueNegative != 47 {
		t.Fatal("authorization operating point changed", got.Authorization)
	}
	for _, family := range []string{"fleet_scalar", "logistics_scalar", "research_array", "operations_category", "commerce_scoped_integer"} {
		stage := got.Families[family]
		if stage.Candidate.FalseNegative != 0 || stage.Authorization.FalseNegative != 0 {
			t.Fatal("useful family recall changed", family, stage)
		}
	}
	if copied := got.Families["negative_copied_namespace"].Authorization; copied.FalsePositive != 3 {
		t.Fatal("statistically indistinguishable copied boundary hidden", copied)
	}
	t.Logf("direct policy=%+v development=%+v sealed=%+v", artifact, development, got)
}

func TestDirectPolicyRequiresTrustedIdentityScopeForNonUUIDConstant(t *testing.T) {
	v1Raw, err := os.ReadFile("policies/direct-association-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var v1 InferredPolicy
	if json.Unmarshal(v1Raw, &v1) != nil {
		t.Fatal("policy")
	}
	constant := inferenceFixture(t, []any{"machine-1", "machine-1", "machine-1"}, []any{"machine-1"}, false)
	decision, _ := v1.Assess("tenant", constant)
	if decision.Outcome != AutomaticInternal || len(decision.Reasons) != 1 || decision.Reasons[0] != "low_information_constant" {
		t.Fatalf("unscoped constant became executable: %+v", decision)
	}
	constant = withPolicyIdentity(constant, "compatible", "provider.machine")
	decision, _ = v1.Assess("tenant", constant)
	if decision.Outcome != AutomaticInternal || len(decision.Reasons) != 1 || decision.Reasons[0] != "low_information_constant" {
		t.Fatalf("frozen v1 policy semantics changed: %+v", decision)
	}

	v2Raw, err := os.ReadFile("policies/direct-association-v2.json")
	if err != nil {
		t.Fatal(err)
	}
	var v2 InferredPolicy
	if json.Unmarshal(v2Raw, &v2) != nil || v2.Validate() != nil {
		t.Fatal("policy v2")
	}
	selected, _, err := CalibrateInferredPolicyVersion("tenant", "direct-association-v2", ScopedDirectInferredRelationshipVersion, directPolicyCalibration(t), 2)
	if err != nil || !reflect.DeepEqual(selected, v2) {
		t.Fatalf("scoped singleton policy calibration changed: selected=%+v artifact=%+v err=%v", selected, v2, err)
	}
	decision, support := v2.Assess("tenant", constant)
	if decision.Outcome != AutomaticUse || support == nil || !support.Valid() {
		t.Fatalf("trusted identity-scoped constant was rejected: decision=%+v support=%+v", decision, support)
	}
}

func TestDefaultInferredPolicyMatchesQualifiedArtifact(t *testing.T) {
	raw, err := os.ReadFile("policies/direct-association-v2.json")
	if err != nil {
		t.Fatal(err)
	}
	var artifact InferredPolicy
	if json.Unmarshal(raw, &artifact) != nil || artifact.Validate() != nil || artifact != DefaultInferredPolicy() {
		t.Fatalf("default policy drifted from qualified artifact: default=%+v artifact=%+v", DefaultInferredPolicy(), artifact)
	}
}
