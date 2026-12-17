package schemapg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

func strengtheningPGFixture(t *testing.T, tenant string, matched int64) (schemacatalog.AutomaticRelationshipRecord, schemacatalog.AutomaticRelationshipRecord) {
	t.Helper()
	policy := schemacatalog.InferredPolicy{ID: "strengthening-test-v1", Version: schemacatalog.SketchInferredRelationshipVersion, Weights: [4]float64{0.5, 0.25, 0.15, 0.1}, MinimumScore: 0.55}
	leftID := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	rightID := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	definition := schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "devices", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "users", Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: leftID, Right: rightID, Type: "string"}},
	}
	overlap := schemacatalog.Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", Sampled: true, LeftDistinct: 128, RightDistinct: 128, Matched: 128, LeftContainment: 1, RightContainment: 1, EnoughSupport: true}
	weight, err := schemacatalog.WeightDiscovery(overlap)
	if err != nil {
		t.Fatal(err)
	}
	one := 1.0
	population := schemacatalog.RelationshipPopulation{RecordsProfiled: 10000, Documents: 10000, Occurrences: 10000, InspectedScalars: 10000, DistinctEstimate: 10000, DistinctApproximate: true, Coverage: "complete", StringOccurrences: 10000}
	statistical := &schemacatalog.SketchRelationshipEvidence{
		Version: "relationship-overlap-sketch-v1", LeftSource: "left-source", RightSource: "right-source", Overlap: overlap, Weight: weight,
		Signals: schemacatalog.RelationshipSignals{Version: "relationship-signals-v1", Left: population, Right: population, OverlapBasis: "common_sketch_sample", MatchedDistinct: 128, LeftContainment: &one, RightContainment: &one},
	}
	identity := schemacatalog.RelationshipIdentityContext{Status: "unknown", Source: "host_identity_scopes_v1", LeftScopes: []string{}, RightScopes: []string{}}
	source := schemacatalog.RelationshipSourceContext{Status: "unknown", Source: schemacatalog.RelationshipSourceContextVersion, CompatibleKeys: []string{}, ConflictKeys: []string{}}
	decision, support := policy.AssessSketchInference(tenant, definition, "", "unknown", 0, *statistical, identity, source)
	if decision.Outcome != schemacatalog.AutomaticUse || support == nil {
		t.Fatal("invalid inferred fixture", decision)
	}
	evidence := schemacatalog.AutomaticRelationshipEvidence{Kind: schemacatalog.AutomaticDirect, Definition: definition, Statistical: statistical, SemanticStatus: "unknown"}
	id, err := schemacatalog.AutomaticRelationshipID(tenant, evidence)
	if err != nil {
		t.Fatal(err)
	}
	candidate := schemacatalog.AutomaticRelationshipRecord{ID: id, State: "candidate", InputRevision: "left-source:1|right-source:1|policy:" + policy.Digest(), Evidence: evidence}
	current := candidate
	current.State, current.Decision = schemacatalog.AutomaticInferredState, decision
	current.Evidence.Current, current.Evidence.OperatorInputsBound, current.Evidence.Inference = true, true, support
	current.Bindings = []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"owner"}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}}}

	exact := schemacatalog.ExactRelationshipEvidence{
		Algorithm:           "exact_grouped_keys_v1",
		Left:                schemacatalog.ExactKeyPopulation{Records: 100, KeyedRecords: 100, DistinctKeys: 100, MaxMultiplicity: 1, MatchedRecords: matched},
		Right:               schemacatalog.ExactKeyPopulation{Records: 100, KeyedRecords: 100, DistinctKeys: 100, MaxMultiplicity: 1, MatchedRecords: matched},
		MatchedDistinctKeys: matched, JoinPairs: fmt.Sprint(matched), MaxKeyJoinPairs: "1", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 1,
		KnownNoise: &schemacatalog.RelationshipNoiseCounts{Version: schemacatalog.RelationshipNoiseVersion, JoinPairs: "0"},
	}
	measurement, err := schemacatalog.MeasureExactRelationship(exact, "left-source", "right-source")
	if err != nil {
		t.Fatal(err)
	}
	features := schemacatalog.InferredFeatures{
		Version: schemacatalog.InferredRelationshipVersion, KeyType: "string", MatchedKeys: matched,
		IdentityContext: support.Features.IdentityContext, SourceContext: support.Features.SourceContext,
		PopulationNoise: &schemacatalog.RelationshipNoiseShares{Version: schemacatalog.RelationshipNoiseVersion},
		Values:          [4]float64{float64(matched) / 100, float64(matched) / 100, 1 - 1/float64(matched), 1},
	}
	strengthening, strengthenedDecision, err := schemacatalog.AssessExactSketchStrengthening(tenant, definition, "", policy, exact,
		measurement.LeftSource, measurement.RightSource, features, *support)
	if err != nil {
		t.Fatal(err)
	}
	strengthened := current
	strengthened.Decision, strengthened.Evidence.Strengthening = strengthenedDecision, &strengthening
	if strengthening.Outcome == schemacatalog.ExactStrengtheningVetoed {
		strengthened.State, strengthened.Bindings = schemacatalog.AutomaticInternal, nil
	}
	return candidate, strengthened
}

func TestAutomaticRelationshipStrengtheningPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set SCHEMA_TEST_POSTGRES_DSN to an isolated test PostgreSQL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	namespace := fmt.Sprintf("relationship-strengthening-%d", time.Now().UnixNano())
	repo, _ := New(db, namespace)
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), "DELETE FROM json_schema.automatic_relationships WHERE namespace=$1", namespace)

	install := func(tenant string, matched int64) (schemacatalog.AutomaticRelationshipRecord, schemacatalog.AutomaticRelationshipRecord) {
		candidate, strengthened := strengtheningPGFixture(t, tenant, matched)
		inserted, changed, installErr := repo.UpsertAutomaticCandidate(ctx, tenant, candidate)
		if installErr != nil || !changed {
			t.Fatal("candidate install", changed, installErr)
		}
		current := candidate
		current.Revision = inserted.Revision
		current.State, current.Decision = strengthened.State, strengthened.Decision
		current.Evidence.Current, current.Evidence.OperatorInputsBound, current.Evidence.Inference = true, true, strengthened.Evidence.Inference
		current.Evidence.Strengthening = nil
		if current.State == schemacatalog.AutomaticInferredState {
			current.Decision = schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_overlap_sketch"}}
			current.Bindings = strengthened.Bindings
		} else {
			// Every fixture is initially executable; the exact decision is applied later.
			current.State = schemacatalog.AutomaticInferredState
			current.Decision = schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_overlap_sketch"}}
			current.Bindings = []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"owner"}, Type: "string"}, Right: schemacatalog.Reference{Path: []string{"id"}, Type: "string"}}}
		}
		current, installErr = repo.SaveAutomaticDecision(ctx, tenant, inserted.Revision, current)
		if installErr != nil {
			t.Fatal("initial decision", installErr)
		}
		strengthened.Revision, strengthened.InputRevision = current.Revision, current.InputRevision
		return current, strengthened
	}

	current, confirmed := install("tenant-confirm", 100)
	visible, err := repo.GetAutomaticRelationships(ctx, "tenant-confirm", []string{current.ID})
	if err != nil || len(visible) != 1 || visible[0].State != schemacatalog.AutomaticInferredState || visible[0].Evidence.Strengthening != nil {
		t.Fatal("queued strengthening withdrew usable edge", visible, err)
	}
	confirmed, err = repo.SaveAutomaticStrengthening(ctx, "tenant-confirm", current.Revision, current.InputRevision, confirmed)
	if err != nil || confirmed.State != schemacatalog.AutomaticInferredState || confirmed.Evidence.Strengthening == nil || confirmed.Evidence.Strengthening.Outcome != schemacatalog.ExactStrengtheningConfirmed {
		t.Fatal("confirmation CAS", confirmed, err)
	}
	if _, err = repo.SaveAutomaticStrengthening(ctx, "tenant-confirm", current.Revision, current.InputRevision, confirmed); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale strengthening overwrote newer decision", err)
	}

	pending := current
	pending.Revision, pending.State, pending.Decision, pending.Bindings = 0, "candidate", schemacatalog.AutomaticRelationshipDecision{}, nil
	pending.InputRevision = "left-source-2:2|right-source:1|policy:changed"
	pending.Evidence.Current, pending.Evidence.OperatorInputsBound, pending.Evidence.Inference, pending.Evidence.Strengthening = false, false, nil, nil
	statisticalCopy := *pending.Evidence.Statistical
	pending.Evidence.Statistical = &statisticalCopy
	pending.Evidence.Statistical.LeftSource = "left-source-2"
	if _, pendingChanged, pendingErr := repo.UpsertAutomaticCandidate(ctx, "tenant-confirm", pending); pendingErr != nil || !pendingChanged {
		t.Fatal("pending source refresh", pendingChanged, pendingErr)
	}
	visible, err = repo.GetAutomaticRelationships(ctx, "tenant-confirm", []string{current.ID})
	if err != nil || len(visible) != 1 || visible[0].Revision != confirmed.Revision || visible[0].State != schemacatalog.AutomaticInferredState {
		t.Fatal("pending source refresh hid current edge", visible, err)
	}
	if _, err = repo.SaveAutomaticStrengthening(ctx, "tenant-confirm", confirmed.Revision, confirmed.InputRevision, confirmed); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("old exact evidence overwrote pending source refresh", err)
	}

	vetoCurrent, veto := install("tenant-veto", 8)
	veto, err = repo.SaveAutomaticStrengthening(ctx, "tenant-veto", vetoCurrent.Revision, vetoCurrent.InputRevision, veto)
	if err != nil || veto.State != schemacatalog.AutomaticInternal || veto.Evidence.Strengthening == nil || veto.Evidence.Strengthening.Outcome != schemacatalog.ExactStrengtheningVetoed {
		t.Fatal("false edge was not revoked", veto, err)
	}
	page, err := repo.ListAutomaticRelationships(ctx, "tenant-veto", "devices", "", 8)
	if err != nil || len(page.Relations) != 0 {
		t.Fatal("revoked edge remained executable", page, err)
	}
}

func TestAutomaticRelationshipConcurrentCandidatePostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set SCHEMA_TEST_POSTGRES_DSN to an isolated test PostgreSQL")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	namespace := fmt.Sprintf("relationship-candidate-race-%d", time.Now().UnixNano())
	repo, _ := New(db, namespace)
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), "DELETE FROM json_schema.automatic_relationships WHERE namespace=$1", namespace)
	candidate, _ := strengtheningPGFixture(t, "tenant-race", 100)

	type result struct {
		record  schemacatalog.AutomaticRelationshipRecord
		changed bool
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	for range 2 {
		go func() {
			ready.Done()
			<-start
			record, changed, callErr := repo.UpsertAutomaticCandidate(ctx, "tenant-race", candidate)
			results <- result{record: record, changed: changed, err: callErr}
		}()
	}
	ready.Wait()
	close(start)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.record.ID != candidate.ID || second.record.ID != candidate.ID ||
		first.record.Revision != 1 || second.record.Revision != 1 || first.changed == second.changed {
		t.Fatalf("concurrent deterministic insert was not idempotent: first=%+v second=%+v", first, second)
	}
}
