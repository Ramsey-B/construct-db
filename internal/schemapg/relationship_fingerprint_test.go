package schemapg

import (
	"testing"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
)

func TestRelationshipFingerprintTracksPublishedDataCutsAndEligibility(t *testing.T) {
	summary := jsonprofile.Summary{
		Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "orders"}, Snapshot: "cut-1"},
		Fields: []jsonprofile.Field{{
			ID: "field", Path: `$["customer_id"]`, Types: map[string]int64{"number": 7},
			NumberKinds: map[string]int64{"int64": 7},
		}},
	}
	signature := jsonprofile.DiscoverySignature{FieldID: "field", Kind: "integer", Hashes: []uint64{1, 2, 3, 4, 5, 6, 7}}
	before, err := relationshipFingerprint(summary, []jsonprofile.DiscoverySignature{signature})
	if err != nil {
		t.Fatal(err)
	}
	summary.Fields[0].Documents = 1_000_000
	summary.Fields[0].DistinctEstimate = 900_000
	signature.Hashes = []uint64{10, 20, 30, 40, 50, 60, 70}
	churned, err := relationshipFingerprint(summary, []jsonprofile.DiscoverySignature{signature})
	if err != nil || churned != before {
		t.Fatal("unpublished sketch churn scheduled relationship work", before, churned, err)
	}
	summary.Source.Snapshot = "cut-2"
	newCut, err := relationshipFingerprint(summary, []jsonprofile.DiscoverySignature{signature})
	if err != nil || newCut == before {
		t.Fatal("new published data cut did not schedule relationship work", before, newCut, err)
	}
	signature.Hashes = append(signature.Hashes, 80)
	eligible, err := relationshipFingerprint(summary, []jsonprofile.DiscoverySignature{signature})
	if err != nil || eligible == newCut {
		t.Fatal("eligibility transition did not schedule relationship work", newCut, eligible, err)
	}
}

func TestRelationshipFingerprintIncludesProbeEligibility(t *testing.T) {
	p := jsonprofile.Summary{Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}}}
	s := jsonprofile.DiscoverySignature{FieldID: "f", Kind: "string", Hashes: []uint64{1}, StandaloneExclusion: "placeholder"}
	a, err := relationshipFingerprint(p, []jsonprofile.DiscoverySignature{s})
	if err != nil {
		t.Fatal(err)
	}
	s.StandaloneExclusion = ""
	b, err := relationshipFingerprint(p, []jsonprofile.DiscoverySignature{s})
	if err != nil || a == b {
		t.Fatal("probe eligibility lost", err)
	}
	s.Format = "uuid"
	c, err := relationshipFingerprint(p, []jsonprofile.DiscoverySignature{s})
	if err != nil || b != c {
		t.Fatal("UUID-only index enrollment was restored", err)
	}
}

func TestRelationshipCandidateLaneUsesOnlyBoundedStructuralSignals(t *testing.T) {
	tests := []struct {
		name       string
		signatures []jsonprofile.DiscoverySignature
		want       string
	}{
		{"empty", nil, "relationship_candidates"},
		{"ordinary-singleton", []jsonprofile.DiscoverySignature{{FieldID: "f", Kind: "string", Hashes: []uint64{1}}}, "relationship_candidates"},
		{"excluded-domain", []jsonprofile.DiscoverySignature{{FieldID: "f", Kind: "string", Hashes: []uint64{1, 2}, StandaloneExclusion: "date_time"}}, "relationship_candidates"},
		{"uuid-singleton", []jsonprofile.DiscoverySignature{{FieldID: "f", Kind: "string", Hashes: []uint64{1}, Format: "uuid"}}, "relationship_candidates_signal"},
		{"multi-value-string", []jsonprofile.DiscoverySignature{{FieldID: "f", Kind: "string", Hashes: []uint64{1, 2}}}, "relationship_candidates_signal"},
		{"multi-value-integer", []jsonprofile.DiscoverySignature{{FieldID: "f", Kind: "integer", Hashes: []uint64{1, 2}}}, "relationship_candidates_signal"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := relationshipCandidateLane(test.signatures); got != test.want {
				t.Fatalf("lane=%s want %s", got, test.want)
			}
		})
	}
}

func TestRelationshipCandidateSpecBindsCoverageRevision(t *testing.T) {
	profile := jsonprofile.Summary{Source: jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}}}
	signatures := []jsonprofile.DiscoverySignature{{FieldID: "owner", Kind: "string", Hashes: []uint64{1, 2}}}
	base := relationshipCandidateSpec(profile, signatures, "schema")
	covered := relationshipCandidateSpec(profile, signatures, "schema", backgroundwork.Revision{Name: "field_value", Value: "coverage"})
	baseID, baseErr := base.ID()
	coveredID, coveredErr := covered.ID()
	if baseErr != nil || coveredErr != nil || baseID == coveredID || len(covered.Inputs) != 2 ||
		covered.Inputs[1].Name != "field_value" || covered.Inputs[1].Value != "coverage" || covered.Kind != "relationship_candidates_signal" {
		t.Fatal(baseID, coveredID, baseErr, coveredErr, covered)
	}
}
