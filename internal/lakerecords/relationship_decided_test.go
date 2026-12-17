package lakerecords

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type decidedRelationshipRepository struct {
	schemacatalog.Catalog
	schemacatalog.AutomaticRelationshipStore
	backgroundwork.Queue
	candidate   schemacatalog.RelationshipCandidate
	record      schemacatalog.AutomaticRelationshipRecord
	enqueues    int
	limit       int
	searchLimit int
	fail        error
	lastSpec    backgroundwork.JobSpec
	priority    int
}

func (r *decidedRelationshipRepository) HasDeclaration(context.Context, string, string, string) (bool, error) {
	return false, nil
}

func TestDirectPolicyRechecksIdentityScopeAtExecution(t *testing.T) {
	policy := schemacatalog.InferredPolicy{ID: "direct-association-v1", Version: schemacatalog.DirectInferredRelationshipVersion, Weights: [4]float64{0.4, 0.2, 0, 0.4}, MinimumScore: 0.55}
	definition := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: "left", Generation: 1},
		Right: schemacatalog.RelationEndpoint{Collection: "right", Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Right: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Type: "integer"}},
	}
	binding := schemacatalog.RelationBinding{
		Left:  schemacatalog.Reference{Path: []string{"local"}, Type: "integer"},
		Right: schemacatalog.Reference{Path: []string{"remote"}, Type: "integer"},
	}
	relation := schemacatalog.DeclaredRelation{
		State:      schemacatalog.AutomaticInferredState,
		Definition: definition,
		Bindings:   []schemacatalog.RelationBinding{binding},
		Inference: &schemacatalog.InferredSupport{
			Policy: policy.ID, PolicyDigest: policy.Digest(), Version: policy.Version,
			Score: 0.8, MinimumScore: policy.MinimumScore,
			Features: schemacatalog.InferredFeatures{
				Version: "weighted-association-v1", Values: [4]float64{1, 1, 0.5, 1}, KeyType: "integer", MatchedKeys: 8,
				IdentityContext: &schemacatalog.RelationshipIdentityContext{Status: "compatible", Source: "host_identity_scopes_v1", LeftScopes: []string{"account.asset"}, RightScopes: []string{"account.asset"}},
			},
			Measurement: schemacatalog.RelationshipMeasurement{LeftSource: "left-source", RightSource: "right-source"},
			Meaning:     "statistical_association_not_identity_guarantee",
		},
	}
	repo := &decidedRelationshipRepository{}
	api := &CollectionAPI{repo: repo, inferredPolicy: &policy}
	if err := api.checkInferredDeclaration(context.Background(), "tenant", relation); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("withdrawn v3 identity scope remained executable", err)
	}
	api.automaticScopes = []schemacatalog.IdentityScope{{Tenant: "tenant", ID: "account.asset", Members: []schemacatalog.IdentityMember{
		{Collection: "left", Path: []string{"local"}, Type: "integer"},
		{Collection: "right", Path: []string{"remote"}, Type: "integer"},
	}}}
	if err := api.checkInferredDeclaration(context.Background(), "tenant", relation); err != nil {
		t.Fatal("unchanged v3 identity scope rejected", err)
	}
}

func TestSketchPolicyRechecksIdentityScopeAtExecution(t *testing.T) {
	policy := schemacatalog.InferredPolicy{ID: "sketch-association-v1", Version: schemacatalog.SketchInferredRelationshipVersion, Weights: [4]float64{0.5, 0.25, 0.15, 0.1}, MinimumScore: 0.55}
	definition := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: "left", Generation: 1},
		Right: schemacatalog.RelationEndpoint{Collection: "right", Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Right: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Type: "integer"}},
	}
	binding := schemacatalog.RelationBinding{
		Left:  schemacatalog.Reference{Path: []string{"local"}, Type: "integer"},
		Right: schemacatalog.Reference{Path: []string{"remote"}, Type: "integer"},
	}
	overlap := schemacatalog.Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", LeftDistinct: 64, RightDistinct: 64, Matched: 64, LeftContainment: 1, RightContainment: 1, EnoughSupport: true}
	weight, err := schemacatalog.WeightDiscovery(overlap)
	if err != nil {
		t.Fatal(err)
	}
	containment := 1.0
	population := schemacatalog.RelationshipPopulation{RecordsProfiled: 100, Documents: 100, Occurrences: 100, InspectedScalars: 100, DistinctEstimate: 100, Coverage: "complete"}
	candidate := schemacatalog.RelationshipCandidate{
		State:    "proposed",
		Left:     schemacatalog.RelationshipField{Collection: "left", Source: "left-source"},
		Right:    schemacatalog.RelationshipField{Collection: "right", Source: "right-source"},
		Evidence: overlap, Weight: weight,
		Signals: &schemacatalog.RelationshipSignals{Version: "relationship-signals-v1", Left: population, Right: population, OverlapBasis: "complete_signature_sets", MatchedDistinct: 64, LeftContainment: &containment, RightContainment: &containment},
	}
	statistical, err := schemacatalog.SketchEvidence(candidate)
	if err != nil {
		t.Fatal(err)
	}
	identity := schemacatalog.RelationshipIdentityContext{Status: "compatible", Source: "host_identity_scopes_v1", LeftScopes: []string{"account.asset"}, RightScopes: []string{"account.asset"}}
	source := schemacatalog.RelationshipSourceContext{Status: "unknown", Source: schemacatalog.RelationshipSourceContextVersion, CompatibleKeys: []string{}, ConflictKeys: []string{}}
	decision, support := policy.AssessSketchInference("tenant", definition, "", "unknown", 0, *statistical, identity, source)
	if decision.Outcome != schemacatalog.AutomaticUse || support == nil || !support.Valid() {
		t.Fatal("fixture did not produce a valid statistical relationship", decision, support)
	}
	relation := schemacatalog.DeclaredRelation{State: schemacatalog.AutomaticInferredState, Definition: definition, Bindings: []schemacatalog.RelationBinding{binding}, Inference: support}
	repo := &decidedRelationshipRepository{}
	api := &CollectionAPI{repo: repo, inferredPolicy: &policy}
	if err = api.checkInferredDeclaration(context.Background(), "tenant", relation); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("withdrawn sketch identity scope remained executable", err)
	}
	api.automaticScopes = []schemacatalog.IdentityScope{{Tenant: "tenant", ID: "account.asset", Members: []schemacatalog.IdentityMember{
		{Collection: "left", Path: []string{"local"}, Type: "integer"},
		{Collection: "right", Path: []string{"remote"}, Type: "integer"},
	}}}
	if err = api.checkInferredDeclaration(context.Background(), "tenant", relation); err != nil {
		t.Fatal("unchanged sketch identity scope rejected", err)
	}
}

func TestRelationshipPolicyRevisionHashesAllSemantics(t *testing.T) {
	a := CollectionAPI{inferredPolicy: &schemacatalog.InferredPolicy{ID: "policy", Version: schemacatalog.FrequencyInferredRelationshipVersion, Weights: [4]float64{0.25, 0.25, 0.25, 0.25}, MinimumScore: 0.5}}
	base := a.relationshipPolicyRevision()
	if len(base) != len("automatic-relationships-v3:")+64 {
		t.Fatal(base)
	}
	a.automaticScopes = []schemacatalog.IdentityScope{{Tenant: "t", ID: "scope", Members: []schemacatalog.IdentityMember{{Collection: "left", Path: []string{"id"}, Type: "string"}, {Collection: "right", Path: []string{"owner"}, Type: "string"}}}}
	if scoped := a.relationshipPolicyRevision(); scoped == base {
		t.Fatal("identity scopes missing from policy revision")
	}
	compound := schemacatalog.DefaultCompoundRefinementPolicy()
	a.compoundPolicy = &compound
	if got := a.relationshipPolicyRevision(); got == base {
		t.Fatal("compound policy missing from policy revision")
	}
}

func (r *decidedRelationshipRepository) Header(context.Context, jsonprofile.Collection) (schemacatalog.Generation, error) {
	return schemacatalog.Generation{Revision: 1}, nil
}
func (r *decidedRelationshipRepository) Search(_ context.Context, _ jsonprofile.Collection, in schemacatalog.Search) (schemacatalog.Page, error) {
	r.searchLimit = in.Limit
	return schemacatalog.Page{Fields: []jsonprofile.Field{{ID: "key"}}}, nil
}
func (r *decidedRelationshipRepository) Relationships(_ context.Context, _ jsonprofile.Collection, _ string, in schemacatalog.RelationshipSearch) (schemacatalog.RelationshipPage, error) {
	r.limit = in.Limit
	return schemacatalog.RelationshipPage{Candidates: []schemacatalog.RelationshipCandidate{r.candidate}}, nil
}
func (r *decidedRelationshipRepository) UpsertAutomaticCandidate(_ context.Context, _ string, in schemacatalog.AutomaticRelationshipRecord) (schemacatalog.AutomaticRelationshipRecord, bool, error) {
	changed := r.record.ID == "" || r.record.InputRevision != in.InputRevision
	if changed {
		r.record = in
		r.record.State = "candidate"
	}
	return r.record, changed, nil
}
func (r *decidedRelationshipRepository) Enqueue(_ context.Context, spec backgroundwork.JobSpec, priority int, _ time.Time) (backgroundwork.EnqueueResult, error) {
	r.enqueues++
	r.lastSpec, r.priority = spec, priority
	return backgroundwork.EnqueueResult{}, r.fail
}

func TestRelationshipDecisionsAvoidDuplicateEnqueue(t *testing.T) {
	for _, lane := range []string{"seed", "explorer"} {
		for _, state := range []string{schemacatalog.AutomaticInferredState, schemacatalog.AutomaticVerifiedState, "internal_only", "clarify_when_queried"} {
			t.Run(lane+"/"+state, func(t *testing.T) {
				r := &decidedRelationshipRepository{candidate: schemacatalog.RelationshipCandidate{
					Left:  schemacatalog.RelationshipField{Collection: "left", FieldID: "key", Generation: 1, Source: "l1", Types: map[string]int64{"string": 1}},
					Right: schemacatalog.RelationshipField{Collection: "right", FieldID: "key", Generation: 1, Source: "r1", Types: map[string]int64{"string": 1}},
				}}
				api := &CollectionAPI{repo: r}
				run := func() error {
					if lane == "seed" {
						_, _, err := (relationshipCandidateHandler{api: api, queue: r}).Step(context.Background(), backgroundwork.Claim{Spec: backgroundwork.JobSpec{Tenant: "t", Target: "left", Inputs: []backgroundwork.Revision{{Name: "fingerprint", Value: "present"}}}}, backgroundwork.Budget{})
						return err
					}
					record, err := automaticCandidate("t", r.candidate)
					if err != nil {
						return err
					}
					_, err = api.ScheduleAutomaticRelationship(context.Background(), "t", record.InputRevision, record.Evidence)
					return err
				}
				// Candidate persistence succeeds, then scheduling fails. An unchanged
				// candidate MUST still retry enqueue; "changed=false" is not enough.
				r.fail = errors.New("queue unavailable")
				if err := run(); !errors.Is(err, r.fail) || r.enqueues != 1 || lane == "seed" &&
					(r.limit != relationshipNominationLimit || r.searchLimit != relationshipCandidateFieldsPerStep) {
					t.Fatal("missing failure or bounded nomination coverage", err, r.enqueues, r.limit, r.searchLimit)
				}
				wantPriority := 1
				if lane == "explorer" {
					wantPriority = 2
				}
				if r.lastSpec.Kind != relationshipValidateKind || r.lastSpec.ServiceWeight != relationshipValidationServiceWeight || r.priority != wantPriority {
					t.Fatal("validation lost critical-path scheduler share", r.lastSpec.Kind, r.lastSpec.ServiceWeight, r.priority)
				}
				if err := r.lastSpec.Validate(); err != nil {
					t.Fatal("validation scheduler share produced an invalid durable job", err)
				}
				r.fail = nil
				if err := run(); err != nil || r.enqueues != 2 {
					t.Fatal("lost candidate repair", err, r.enqueues)
				}
				r.record.State = state
				if err := run(); err != nil || r.enqueues != 2 || r.record.State != state {
					t.Fatal("requeued decided inputs", err, r.enqueues, r.record.State)
				}
				// A new source revision revokes the shortcut regardless of outcome.
				r.candidate.Right.Generation++
				r.candidate.Right.Source = "r2"
				if err := run(); err != nil || r.enqueues != 3 || r.record.State != "candidate" {
					t.Fatal("changed inputs skipped", err, r.enqueues, r.record.State)
				}
				r.record.State = state
				api.inferredPolicy = &schemacatalog.InferredPolicy{Version: "new-policy"}
				if err := run(); err != nil || r.enqueues != 4 || r.record.State != "candidate" {
					t.Fatal("policy change skipped", err, r.enqueues, r.record.State)
				}
			})
		}
	}
}
