package lakerecords

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type postingNominationReader struct {
	fieldvalue.Reader
	result fieldvalue.NominationResult
	err    error
}

func (r postingNominationReader) Nominate(context.Context, fieldvalue.NominationRequest) (fieldvalue.NominationResult, error) {
	return r.result, r.err
}

type batchPostingNominationReader struct {
	fieldvalue.Reader
	result  *fieldvalue.BatchNominationResult
	calls   *int
	request *fieldvalue.BatchNominationRequest
}

func (r batchPostingNominationReader) NominateBatch(_ context.Context, request fieldvalue.BatchNominationRequest) (fieldvalue.BatchNominationResult, error) {
	*r.calls++
	if r.request != nil {
		*r.request = request
	}
	if len(request.References) != len(r.result.Results) {
		return fieldvalue.BatchNominationResult{}, fieldvalue.ErrInvalid
	}
	return *r.result, nil
}

type postingNominationCatalog struct {
	generations map[string]schemacatalog.Generation
}

type postingNominationPeerCatalog struct {
	postingNominationCatalog
	entries []schemacatalog.CollectionEntry
}

func (r postingNominationPeerCatalog) Collections(_ context.Context, _ string, search schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
	if search.Limit != 2 {
		return schemacatalog.CollectionPage{}, schemacatalog.ErrSearch
	}
	return schemacatalog.CollectionPage{Collections: r.entries}, nil
}

func (r postingNominationCatalog) Header(_ context.Context, collection jsonprofile.Collection) (schemacatalog.Generation, error) {
	return r.generations[collection.CollectionID], nil
}

func (postingNominationCatalog) Search(context.Context, jsonprofile.Collection, schemacatalog.Search) (schemacatalog.Page, error) {
	return schemacatalog.Page{}, nil
}

func (r postingNominationCatalog) Lookup(_ context.Context, collection jsonprofile.Collection, _ int64, ids []string) (schemacatalog.Generation, error) {
	g, ok := r.generations[collection.CollectionID]
	if !ok {
		return schemacatalog.Generation{}, schemacatalog.ErrNotFound
	}
	wanted := map[string]bool{}
	for _, id := range ids {
		wanted[id] = true
	}
	fields := g.Profile.Fields[:0:0]
	for _, field := range g.Profile.Fields {
		if wanted[field.ID] {
			fields = append(fields, field)
			delete(wanted, field.ID)
		}
	}
	if len(wanted) > 0 {
		return schemacatalog.Generation{}, schemacatalog.ErrField
	}
	g.Profile.Fields = fields
	return g, nil
}

func postingTestGeneration(tenant, collection, uuid, snapshot string, revision int64, fields ...jsonprofile.Field) (schemacatalog.Generation, fieldvalue.Coverage) {
	id := jsonprofile.Collection{TenantID: tenant, CollectionID: collection}
	cut := fieldvalue.SourceCut{TableUUID: uuid, Snapshot: snapshot}
	n, _ := strconv.ParseInt(snapshot, 10, 64)
	g := schemacatalog.Generation{Revision: revision, Profile: jsonprofile.Summary{Version: jsonprofile.Version,
		Source: schemaSnapshotIdentity(id, TableSnapshot{TableUUID: uuid, SnapshotID: n}), Complete: true,
		RecordsSeen: 3, RecordsProfiled: 3, Fields: fields}}
	coverage := fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: tenant, Namespace: "test", Collection: collection},
		Source: cut, Status: "complete", ExpectedRecords: 3, IndexedRecords: 3,
		Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"}
	return g, coverage
}

func TestPostingNominationHydratesCurrentTypedFieldsAndRejectsTemporalNoise(t *testing.T) {
	reference := jsonprofile.Field{ID: "opaque-owner", Path: `$["opaque_owner"]`, Types: map[string]int64{"string": 3},
		ArrayAncestors: []string{`$["owners"]`}}
	target := jsonprofile.Field{ID: "principal", Path: `$["principal"]`, Types: map[string]int64{"string": 3}}
	date := jsonprofile.Field{ID: "created", Path: `$["created"]`, Types: map[string]int64{"string": 3},
		Formats: map[string]int64{"rfc3339-date-time": 3}}
	left, leftCoverage := postingTestGeneration("tenant", "devices", "left-uuid", "11", 7, reference)
	right, rightCoverage := postingTestGeneration("tenant", "users", "right-uuid", "22", 9, target, date)
	reader := postingNominationReader{result: fieldvalue.NominationResult{Method: "exact_digest_postings_v1", Status: "sampled",
		ObservedDistinct: 1000000, ExaminedDistinct: 4096, ReferenceSource: leftCoverage,
		Candidates: []fieldvalue.NominationCandidate{
			{Field: fieldvalue.FieldRef{Scope: rightCoverage.Scope, FieldID: target.ID, Type: fieldvalue.TypeString}, SharedDistinctValues: 100, Source: rightCoverage},
			{Field: fieldvalue.FieldRef{Scope: rightCoverage.Scope, FieldID: date.ID, Type: fieldvalue.TypeString}, SharedDistinctValues: 10, Source: rightCoverage},
		}}}
	handler := relationshipCandidateHandler{api: &CollectionAPI{admission: &Admission{namespace: "test"}, fieldValues: reader}}
	candidates, reads, err := handler.postingRelationshipCandidates(context.Background(),
		postingNominationCatalog{generations: map[string]schemacatalog.Generation{"devices": left, "users": right}},
		"tenant", left, reference)
	if err != nil || reads != 1 || len(candidates) != 1 {
		t.Fatal("posting candidates were not bounded and hydrated", candidates, reads, err)
	}
	candidate := candidates[0]
	if candidate.State != "posting" || candidate.Left.FieldID != reference.ID || candidate.Right.FieldID != target.ID ||
		candidate.Left.Generation != 7 || candidate.Right.Generation != 9 || len(candidate.Left.ArrayAncestors) != 1 {
		t.Fatal("posting candidate lost current typed catalog evidence", candidate)
	}
}

func TestPostingNominationBatchesSourceFieldsAndTargetHydration(t *testing.T) {
	owner := jsonprofile.Field{ID: "owner", Path: `$["owner"]`, Types: map[string]int64{"string": 3}}
	manager := jsonprofile.Field{ID: "manager", Path: `$["manager"]`, Types: map[string]int64{"string": 3}}
	userID := jsonprofile.Field{ID: "user-id", Path: `$["id"]`, Types: map[string]int64{"string": 3}}
	email := jsonprofile.Field{ID: "email", Path: `$["email"]`, Types: map[string]int64{"string": 3}}
	left, leftCoverage := postingTestGeneration("tenant", "devices", "left-uuid", "11", 7, owner, manager)
	right, rightCoverage := postingTestGeneration("tenant", "users", "right-uuid", "22", 9, userID, email)
	result := fieldvalue.BatchNominationResult{Results: []fieldvalue.NominationResult{
		{ReferenceSource: leftCoverage, Candidates: []fieldvalue.NominationCandidate{{Field: fieldvalue.FieldRef{
			Scope: rightCoverage.Scope, FieldID: userID.ID, Type: fieldvalue.TypeString}, SharedDistinctValues: 3, Source: rightCoverage}}},
		{ReferenceSource: leftCoverage, Candidates: []fieldvalue.NominationCandidate{{Field: fieldvalue.FieldRef{
			Scope: rightCoverage.Scope, FieldID: email.ID, Type: fieldvalue.TypeString}, SharedDistinctValues: 2, Source: rightCoverage}}},
	}}
	calls := 0
	var request fieldvalue.BatchNominationRequest
	reader := batchPostingNominationReader{result: &result, calls: &calls, request: &request}
	handler := relationshipCandidateHandler{api: &CollectionAPI{admission: &Admission{namespace: "test"}, fieldValues: reader}}
	catalog := postingNominationPeerCatalog{
		postingNominationCatalog: postingNominationCatalog{generations: map[string]schemacatalog.Generation{"devices": left, "users": right}},
		entries:                  []schemacatalog.CollectionEntry{{Collection: "devices", Generation: left.Revision}},
	}
	candidates, reads, used, err := handler.postingRelationshipCandidateBatch(context.Background(),
		catalog, "tenant", left, []jsonprofile.Field{owner, manager})
	if err != nil || !used || calls != 0 || reads != 1 || len(candidates) != 0 {
		t.Fatal("source domain was scanned without a peer collection", calls, reads, used, candidates, err)
	}
	catalog.entries = append(catalog.entries, schemacatalog.CollectionEntry{Collection: "users", Generation: right.Revision})
	candidates, reads, used, err = handler.postingRelationshipCandidateBatch(context.Background(),
		catalog, "tenant", left, []jsonprofile.Field{owner, manager})
	if err != nil || !used || calls != 1 || reads != 2 || len(candidates[owner.ID]) != 1 || len(candidates[manager.ID]) != 1 {
		t.Fatal("source fields were not nominated and hydrated as one bounded batch", calls, reads, used, candidates, err)
	}
	if request.MaxValues != jsonprofile.DiscoveryCapacity {
		t.Fatalf("posting nomination probe is not bounded to discovery evidence capacity: %d", request.MaxValues)
	}
	if request.ExpectedSchema != left.Profile.Source {
		t.Fatal("background nomination omitted its schema constraint")
	}
	if candidates[owner.ID][0].Right.FieldID != userID.ID || candidates[manager.ID][0].Right.FieldID != email.ID {
		t.Fatal("batch hydration crossed source-field identities", candidates)
	}
}

func TestRelationshipStrengtheningJobIsBoundAndLowerPriority(t *testing.T) {
	record := schemacatalog.AutomaticRelationshipRecord{
		ID: "auto." + strings.Repeat("a", 64), Revision: 7, State: schemacatalog.AutomaticInferredState, InputRevision: "left:3|right:4",
		Evidence: schemacatalog.AutomaticRelationshipEvidence{
			Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "devices"}},
			Inference:  &schemacatalog.InferredSupport{Version: schemacatalog.SketchInferredRelationshipVersion, PolicyDigest: strings.Repeat("b", 64)},
		},
	}
	if !needsExactStrengthening(record) {
		t.Fatal("usable unstrengthened sketch edge was not scheduled")
	}
	spec := relationshipStrengtheningSpec(record, "tenant")
	if spec.Kind != relationshipStrengthenKind || spec.ServiceWeight != relationshipStrengtheningServiceWeight ||
		spec.ServiceWeight >= relationshipValidationServiceWeight || claimInput(backgroundwork.Claim{Spec: spec}, "decision") != strengtheningDecisionRevision(record) {
		t.Fatal("strengthening job lost bounded decision identity or scheduler class", spec)
	}
	if err := spec.Validate(); err != nil {
		t.Fatal(err)
	}
	record.Evidence.Strengthening = &schemacatalog.ExactRelationshipStrengthening{}
	if needsExactStrengthening(record) {
		t.Fatal("already decided edge requeued")
	}
}

func TestAutomaticCandidateKeepsAuthoritySeparateFromRanking(t *testing.T) {
	field := func(collection, id, source string) schemacatalog.RelationshipField {
		return schemacatalog.RelationshipField{
			Collection: collection, FieldID: id, Generation: 3, Source: source,
			Types: map[string]int64{"string": 100}, Formats: map[string]int64{"uuid-shaped": 100},
		}
	}
	record, err := automaticCandidate("tenant", schemacatalog.RelationshipCandidate{
		Left:   field("orders", "customer_id", "left-snapshot"),
		Right:  field("customers", "id", "right-snapshot"),
		Weight: schemacatalog.RelationshipWeight{Score: 999},
	})
	if err != nil {
		t.Fatal(err)
	}
	if record.State != "candidate" || record.Evidence.Format != "uuid" ||
		record.Evidence.SemanticStatus != "unknown" || record.Evidence.Current ||
		record.Decision.Outcome != "" || len(record.Bindings) != 0 {
		t.Fatalf("proposal was prematurely authorized: %#v", record)
	}
	if record.Evidence.Definition.Pairs[0].Type != "string" ||
		record.Evidence.Definition.Left.Collection != "customers" ||
		record.Evidence.Definition.Right.Collection != "orders" ||
		record.InputRevision != "right-snapshot:3|left-snapshot:3" {
		t.Fatalf("candidate identity lost typed source evidence: %#v", record)
	}
	reversed, err := automaticCandidate("tenant", schemacatalog.RelationshipCandidate{
		Left: field("customers", "id", "right-snapshot"), Right: field("orders", "customer_id", "left-snapshot"),
	})
	if err != nil || reversed.ID != record.ID || reversed.InputRevision != record.InputRevision {
		t.Fatalf("direct overlap created two identities: %#v %#v %v", record, reversed, err)
	}
	mixedLeft, mixedRight := field("left", "foreign", "mixed-left"), field("right", "primary", "mixed-right")
	mixedLeft.Formats["uuid-shaped"], mixedRight.Formats["uuid-shaped"] = 1, 1
	mixed, err := automaticCandidate("tenant", schemacatalog.RelationshipCandidate{Left: mixedLeft, Right: mixedRight})
	if err != nil || mixed.Evidence.Format != "" {
		t.Fatalf("a UUID-shaped minority mislabeled an opaque string domain: %#v %v", mixed, err)
	}
}

func TestAutomaticCandidateRejectsIncompatibleScalarTypes(t *testing.T) {
	_, err := automaticCandidate("tenant", schemacatalog.RelationshipCandidate{
		Left: schemacatalog.RelationshipField{
			Collection: "left", FieldID: "id", Generation: 1, Source: "left",
			Types: map[string]int64{"integer": 10},
		},
		Right: schemacatalog.RelationshipField{
			Collection: "right", FieldID: "id", Generation: 1, Source: "right",
			Types: map[string]int64{"string": 10},
		},
	})
	if err == nil {
		t.Fatal("incompatible candidate accepted")
	}
}

func TestAutomaticCandidateRetainsArrayAndExactIntegerBindings(t *testing.T) {
	c := schemacatalog.RelationshipCandidate{Left: schemacatalog.RelationshipField{Collection: "a", FieldID: "a", Generation: 1, Source: "a", Types: map[string]int64{"number": 1}, NumberKinds: map[string]int64{"int64": 1}, ArrayAncestors: []string{`$["owners"]`}}, Right: schemacatalog.RelationshipField{Collection: "b", FieldID: "b", Generation: 1, Source: "b", Types: map[string]int64{"number": 1}, NumberKinds: map[string]int64{"int64": 1}}}
	r, err := automaticCandidate("t", c)
	if err != nil || r.Evidence.Definition.KeyMode != schemacatalog.ElementTupleV1 || r.Evidence.Definition.Pairs[0].Type != "integer" {
		t.Fatal(r, err)
	}
	c.Right.NumberKinds = map[string]int64{"decimal": 1}
	if _, err = automaticCandidate("t", c); err == nil {
		t.Fatal("decimal silently cast")
	}
}
