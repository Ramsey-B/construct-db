package schemacatalog

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"testing"
)

// releasePairLabel is evaluator-only adjudication. It is deliberately not an
// input to nomination, feature construction, policy scoring, or runtime query
// selection. Ambiguous means the observed populations cannot establish whether
// the association has business meaning; those rows are reported but excluded
// from precision/recall rather than being silently forced into either class.
type releasePairLabel string

const (
	releaseUseful    releasePairLabel = "useful"
	releaseUnrelated releasePairLabel = "unrelated"
	releaseAmbiguous releasePairLabel = "ambiguous"
)

type releasePairCase struct {
	id        string
	domain    string
	family    string
	label     releasePairLabel
	candidate bool
	evidence  AutomaticRelationshipEvidence
}

type releaseSlice struct {
	Cases         int                   `json:"cases"`
	Candidate     AssociationEvaluation `json:"candidate"`
	Authorization AssociationEvaluation `json:"authorization"`
}

type releasePairReport struct {
	PolicyDigest               string                  `json:"policy_digest"`
	LabeledCases               int                     `json:"labeled_cases"`
	AmbiguousCases             int                     `json:"ambiguous_cases"`
	UsefulCases                int                     `json:"useful_cases"`
	UnrelatedCases             int                     `json:"unrelated_cases"`
	Candidate                  AssociationEvaluation   `json:"candidate"`
	Authorization              AssociationEvaluation   `json:"authorization"`
	AuthorizationPrecision     float64                 `json:"authorization_precision"`
	AuthorizationRecall        float64                 `json:"authorization_recall"`
	PrecisionWilson95          [2]float64              `json:"precision_wilson_95"`
	RecallWilson95             [2]float64              `json:"recall_wilson_95"`
	AutomaticallyUsedNoise     int                     `json:"automatically_used_exclusion_cases"`
	AmbiguousAutomaticallyUsed int                     `json:"ambiguous_automatically_used"`
	Domains                    map[string]releaseSlice `json:"domains"`
	Families                   map[string]releaseSlice `json:"families"`
}

func releaseWilson95(success, total int) [2]float64 {
	if total == 0 {
		return [2]float64{}
	}
	const z = 1.959963984540054
	n := float64(total)
	p := float64(success) / n
	den := 1 + z*z/n
	center := (p + z*z/(2*n)) / den
	half := z * math.Sqrt((p*(1-p)+z*z/(4*n))/n) / den
	return [2]float64{center - half, center + half}
}

func releasePartial(prefix string, total, matched int) ([]any, []any) {
	left := policyDomain(prefix, total)
	right := append([]any(nil), left[:matched]...)
	right = append(right, policyDomain("absent-"+prefix, total-matched)...)
	return left, right
}

func releaseUUID(seed, n int) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x", seed, seed&0xffff, i&0xfff, (seed+i)&0xfff, seed*4096+i)
	}
	return out
}

func releaseScopedInteger(t *testing.T, seed, n int, status string) AutomaticRelationshipEvidence {
	t.Helper()
	values := policyIntegers(seed, n)
	e := inferenceFixture(t, values, values, false)
	e.Features.IdentityContext = &RelationshipIdentityContext{
		Status:      status,
		Source:      "host_identity_scopes_v1",
		LeftScopes:  []string{fmt.Sprintf("release.%d.left", seed)},
		RightScopes: []string{fmt.Sprintf("release.%d.right", seed)},
	}
	if status == "compatible" {
		e.Features.IdentityContext.LeftScopes = []string{fmt.Sprintf("release.%d", seed)}
		e.Features.IdentityContext.RightScopes = []string{fmt.Sprintf("release.%d", seed)}
	}
	return e
}

// ReleaseReviewCases exposes the existing blinded review labels to the
// external test package, which can exercise the real provider adapter.
type ReleaseReviewCase struct {
	Domain, Family, Label string
}

func ReleaseReviewCases(t *testing.T) []ReleaseReviewCase {
	t.Helper()
	rows := releaseRelationshipCorpus(t)
	cases := make([]ReleaseReviewCase, 0, len(rows))
	for _, row := range rows {
		cases = append(cases, ReleaseReviewCase{Domain: row.domain, Family: row.family, Label: string(row.label)})
	}
	return cases
}

// releaseRelationshipCorpus is a fresh, deterministic corpus for evaluating an
// already-frozen policy. It does not calibrate or select thresholds. Direct rows
// obtain Candidate from real jsonprofile discovery signatures. Strict compound
// and constructed rows exercise their separately versioned authorization lanes;
// their nomination is covered by dedicated compound/exploration tests.
func releaseRelationshipCorpus(t *testing.T) []releasePairCase {
	t.Helper()
	rows := make([]releasePairCase, 0, 228)
	addObserved := func(id, domain, family string, label releasePairLabel, left, right []any, array bool, decorate func(AutomaticRelationshipEvidence) AutomaticRelationshipEvidence) {
		e, candidate := inferenceFixtureWithNomination(t, left, right, array)
		if decorate != nil {
			e = decorate(e)
		}
		rows = append(rows, releasePairCase{id: id, domain: domain, family: family, label: label, candidate: candidate, evidence: e})
	}
	addStrict := func(id, domain, family string, label releasePairLabel, e AutomaticRelationshipEvidence, candidate bool) {
		rows = append(rows, releasePairCase{id: id, domain: domain, family: family, label: label, candidate: candidate, evidence: e})
	}

	// Positive direct references: independent domains, vocabularies and overlap
	// distributions. Field names are intentionally absent from scoring.
	for i, matched := range []int{39, 47, 56, 64, 73, 81, 90, 98, 52, 68, 76, 87} {
		left, right := releasePartial(fmt.Sprintf("principal/%02d/", i), 100, matched)
		addObserved(fmt.Sprintf("identity.principal.%02d", i), "identity", "partial_string_reference", releaseUseful, left, right, false, nil)
	}
	for i, matched := range []int{41, 49, 58, 66, 74, 82, 91, 99, 54, 69, 78, 88} {
		left, right := releasePartial(fmt.Sprintf("eni-%02d-", i), 100, matched)
		addObserved(fmt.Sprintf("cloud.network.%02d", i), "cloud", "partial_string_reference", releaseUseful, left, right, false, nil)
	}
	for i, matched := range []int{43, 51, 60, 67, 75, 83, 92, 97, 55, 70, 79, 89} {
		left, right := releasePartial(fmt.Sprintf("shipment:%02d:", i), 100, matched)
		addObserved(fmt.Sprintf("commerce.shipment.%02d", i), "commerce", "partial_string_reference", releaseUseful, left, right, false, nil)
	}
	for i, matched := range []int{3, 4, 5, 6, 7, 8, 4, 6, 8, 5, 7, 6} {
		left, right := policyArrays(fmt.Sprintf("specimen-%02d-", i), 8, matched)
		addObserved(fmt.Sprintf("research.specimen.%02d", i), "research", "array_membership", releaseUseful, left, right, true, nil)
	}
	for i, width := range []int{2, 3, 4, 5, 6, 7, 8, 3, 5, 7, 4, 6} {
		left, right := policyCategories(fmt.Sprintf("grade-%02d-", i), width, 25+i)
		addObserved(fmt.Sprintf("operations.grade.%02d", i), "operations", "category_association", releaseUseful, left, right, false, nil)
	}
	for i := 0; i < 8; i++ {
		values := releaseUUID(0xa110000+i, 1+i%3)
		left := append(append([]any(nil), values...), values[0])
		addObserved(fmt.Sprintf("identity.uuid.%02d", i), "identity", "small_uuid_reference", releaseUseful, left, values, false, nil)
	}
	for i := 0; i < 12; i++ {
		e := releaseScopedInteger(t, 21000+i*100, 16+i%5, "compatible")
		addStrict(fmt.Sprintf("commerce.integer.%02d", i), "commerce", "scoped_integer_reference", releaseUseful, e, true)
	}
	for i := 0; i < 8; i++ {
		e := strictCompoundEvidence()
		addStrict(fmt.Sprintf("cloud.compound.%02d", i), "cloud", "compound_identity", releaseUseful, e, true)
	}
	for i := 0; i < 8; i++ {
		e := strictConstructedEvidence(true)
		addStrict(fmt.Sprintf("software.constructed.%02d", i), "software", "constructed_identity", releaseUseful, e, true)
	}

	// Hard negatives are designed to be tempting on overlap alone. The exclusion
	// set must never authorize booleans, temporal values, numeric noise, or known
	// status constants.
	for i, value := range []any{"active", "inactive", "enabled", "disabled", "unknown", "none", "true", "false", "null", "n/a", "global", "default"} {
		addObserved(fmt.Sprintf("negative.noise.%02d", i), "cross_domain", "known_noise", releaseUnrelated, []any{value, value, value}, []any{value, value}, false, nil)
	}
	for i := 0; i < 12; i++ {
		value := fmt.Sprintf("2026-%02d-%02d", i%12+1, i%27+1)
		addObserved(fmt.Sprintf("negative.date.%02d", i), "cross_domain", "temporal", releaseUnrelated, []any{value, value}, []any{value}, false, nil)
	}
	for i := 0; i < 12; i++ {
		value := i%2 == 0
		addObserved(fmt.Sprintf("negative.boolean.%02d", i), "cross_domain", "boolean", releaseUnrelated, []any{value, value, value}, []any{value}, false, nil)
	}
	for i := 0; i < 12; i++ {
		value := json.Number(fmt.Sprintf("%d.%02d", 10+i, i))
		addObserved(fmt.Sprintf("negative.float.%02d", i), "cross_domain", "float", releaseUnrelated, []any{value, value}, []any{value}, false, nil)
	}
	for i, matched := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14} {
		left, right := releasePartial(fmt.Sprintf("incidental-%02d-", i), 100, matched)
		addObserved(fmt.Sprintf("negative.weak.%02d", i), "cross_domain", "low_overlap", releaseUnrelated, left, right, false, nil)
	}
	for i := 0; i < 12; i++ {
		values := policyIntegers(31000+i*100, 16+i%4)
		addObserved(fmt.Sprintf("negative.integer.unknown.%02d", i), "cross_domain", "unscoped_integer", releaseUnrelated, values, values, false, nil)
	}
	for i := 0; i < 12; i++ {
		e := releaseScopedInteger(t, 41000+i*100, 16+i%4, "conflict")
		addStrict(fmt.Sprintf("negative.integer.conflict.%02d", i), "cross_domain", "conflicting_integer_scope", releaseUnrelated, e, true)
	}
	for i := 0; i < 12; i++ {
		left, right := policyConcentrated(fmt.Sprintf("dominant-%02d", i), 100, 84+i%7, 4+i%3)
		addObserved(fmt.Sprintf("negative.concentrated.%02d", i), "cross_domain", "concentrated_overlap", releaseUnrelated, left, right, false, nil)
	}
	for i := 0; i < 8; i++ {
		values := policyDomain(fmt.Sprintf("scope-conflict-%02d-", i), 32)
		addObserved(fmt.Sprintf("negative.source.%02d", i), "cross_domain", "source_conflict", releaseUnrelated, values, values, false, func(e AutomaticRelationshipEvidence) AutomaticRelationshipEvidence {
			return withPolicySourceConflict(e, "tenant")
		})
	}
	for i := 0; i < 8; i++ {
		addStrict(fmt.Sprintf("negative.transform.%02d", i), "software", "unbound_transform", releaseUnrelated, strictConstructedEvidence(false), true)
	}

	// Exact copied namespaces cannot be distinguished from real references by
	// value statistics alone. Preserve that uncertainty explicitly and measure how
	// often the policy exposes them as hypotheses; question grounding must choose.
	for i := 0; i < 12; i++ {
		values := policyDomain(fmt.Sprintf("copied-ledger-%02d-", i), 40+i)
		addObserved(fmt.Sprintf("ambiguous.copied.%02d", i), "cross_domain", "copied_namespace", releaseAmbiguous, values, values, false, nil)
	}
	return rows
}

func releaseAssess(policy InferredPolicy, row releasePairCase) bool {
	if !row.candidate {
		return false
	}
	direct := row.evidence.Kind == AutomaticDirect && len(row.evidence.Definition.Pairs) == 1 && row.evidence.Definition.Pairs[0].LeftTransform == nil && row.evidence.Definition.Pairs[0].RightTransform == nil
	if direct {
		decision, _ := policy.Assess("tenant", row.evidence)
		return decision.Outcome == AutomaticUse
	}
	if row.evidence.Refinement != nil {
		decision, _ := DefaultCompoundRefinementPolicy().Assess("tenant", row.evidence)
		return decision.Outcome == AutomaticUse
	}
	decision := AssessAutomaticRelationship("tenant", row.evidence)
	return decision.Outcome == AutomaticUse
}

func releaseUpdateSlice(s releaseSlice, actual, candidate, authorized bool) releaseSlice {
	s.Cases++
	updateAssociation(&s.Candidate, actual, candidate)
	if candidate {
		updateAssociation(&s.Authorization, actual, authorized)
	}
	return s
}

func evaluateReleasePairs(policy InferredPolicy, rows []releasePairCase) releasePairReport {
	out := releasePairReport{PolicyDigest: policy.Digest(), Domains: map[string]releaseSlice{}, Families: map[string]releaseSlice{}}
	for _, row := range rows {
		authorized := releaseAssess(policy, row)
		if row.label == releaseAmbiguous {
			out.AmbiguousCases++
			if authorized {
				out.AmbiguousAutomaticallyUsed++
			}
			continue
		}
		actual := row.label == releaseUseful
		out.LabeledCases++
		if actual {
			out.UsefulCases++
		} else {
			out.UnrelatedCases++
		}
		updateAssociation(&out.Candidate, actual, row.candidate)
		if row.candidate {
			updateAssociation(&out.Authorization, actual, authorized)
		}
		out.Domains[row.domain] = releaseUpdateSlice(out.Domains[row.domain], actual, row.candidate, authorized)
		out.Families[row.family] = releaseUpdateSlice(out.Families[row.family], actual, row.candidate, authorized)
		if !actual && authorized && (row.family == "known_noise" || row.family == "temporal" || row.family == "boolean" || row.family == "float") {
			out.AutomaticallyUsedNoise++
		}
	}
	predicted := out.Authorization.TruePositive + out.Authorization.FalsePositive
	actual := out.Authorization.TruePositive + out.Authorization.FalseNegative
	if predicted > 0 {
		out.AuthorizationPrecision = float64(out.Authorization.TruePositive) / float64(predicted)
		out.PrecisionWilson95 = releaseWilson95(out.Authorization.TruePositive, predicted)
	}
	if actual > 0 {
		out.AuthorizationRecall = float64(out.Authorization.TruePositive) / float64(actual)
		out.RecallWilson95 = releaseWilson95(out.Authorization.TruePositive, actual)
	}
	return out
}

func TestReleaseRelationshipPairCorpus(t *testing.T) {
	testReleaseRelationshipPairCorpus(t, "policies/direct-association-v1.json")
}

func TestScopedReleaseRelationshipPairCorpus(t *testing.T) {
	testReleaseRelationshipPairCorpus(t, "policies/direct-association-v2.json")
}

func testReleaseRelationshipPairCorpus(t *testing.T, policyPath string) {
	t.Helper()
	b, err := os.ReadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	var policy InferredPolicy
	if err := json.Unmarshal(b, &policy); err != nil || policy.Validate() != nil {
		t.Fatal("invalid frozen policy", err)
	}
	rows := releaseRelationshipCorpus(t)
	ids := map[string]bool{}
	for _, row := range rows {
		if !ValidMeaningID(row.id) || !ValidMeaningID(row.domain) || !ValidMeaningID(row.family) || ids[row.id] {
			t.Fatal("invalid or duplicate release row", row.id)
		}
		ids[row.id] = true
	}
	report := evaluateReleasePairs(policy, rows)
	encoded, _ := json.Marshal(report)
	t.Logf("RELEASE_RELATIONSHIP_PAIR_RESULT %s", encoded)

	if report.LabeledCases < 200 || report.AmbiguousCases == 0 {
		t.Fatal("release corpus is too small or hides ambiguity", report.LabeledCases, report.AmbiguousCases)
	}
	if report.Candidate.FalseNegative != 0 {
		t.Fatal("nomination missed useful relationships", report.Candidate)
	}
	if report.AuthorizationRecall < 0.95 || report.AuthorizationPrecision < 0.90 {
		t.Fatal("frozen policy misses release operating point", report.Authorization)
	}
	if report.AutomaticallyUsedNoise != 0 {
		t.Fatal("standalone exclusion family was automatically authorized", report.AutomaticallyUsedNoise)
	}
	// Each positive family must retain at least 95% recall; aggregate success may
	// not hide a failed relationship type. Negative-only families are reported via
	// precision and the explicit exclusion checks above.
	families := make([]string, 0, len(report.Families))
	for family := range report.Families {
		families = append(families, family)
	}
	sort.Strings(families)
	for _, family := range families {
		s := report.Families[family]
		positive := s.Authorization.TruePositive + s.Authorization.FalseNegative
		if positive > 0 && float64(s.Authorization.TruePositive)/float64(positive) < 0.95 {
			t.Fatal("positive family recall below release target", family, s.Authorization)
		}
	}
}
