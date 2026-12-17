package lakerecords

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type fieldValueReaderFixture struct {
	measurement         fieldvalue.PairMeasurement
	compoundMeasurement fieldvalue.PairMeasurement
	err                 error
	calls               int
	compoundCalls       int
	last                fieldvalue.PairRequest
	lastCompound        fieldvalue.CompoundRequest
}

func TestPostingNominationSkipsOnlyCompleteIndexedStringDomains(t *testing.T) {
	exact := jsonprofile.Field{ValueCoverageComplete: true, Domain: &jsonprofile.ValueDomain{
		Algorithm: jsonprofile.DomainAlgorithm, Coverage: "complete", Kind: "string", JSON: []string{`"a"`, `"b"`}}}
	if postingNominationAddsEvidence(exact, fieldvalue.TypeString) {
		t.Fatal("complete string domain redundantly requested posting nomination")
	}
	exact.Domain.Kind = "integer"
	if !postingNominationAddsEvidence(exact, fieldvalue.TypeInteger) {
		t.Fatal("small integer domain lost posting-only discovery")
	}
	exact.Domain.Kind = "string"
	exact.ValueCoverageComplete = false
	if !postingNominationAddsEvidence(exact, fieldvalue.TypeString) {
		t.Fatal("incomplete string domain lost posting discovery")
	}
}

func TestFieldValuePostingMeasurementRequiresCompleteNoiseFreeDomain(t *testing.T) {
	profile := func(value string) schemacatalog.Generation {
		profiler, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{
			TenantID: "tenant", CollectionID: "events"}, Slice: "slice", Snapshot: "snapshot"}, jsonprofile.DefaultLimits())
		if err != nil || profiler.Observe([]byte(`{"state":"`+value+`"}`)) != nil {
			t.Fatal("profile fixture", err)
		}
		return schemacatalog.Generation{Revision: 1, Profile: profiler.SummaryWithExamples()}
	}
	healthy := profile("healthy")
	fieldID := ""
	for _, field := range healthy.Profile.Fields {
		if field.Path == `$["state"]` {
			fieldID = field.ID
		}
	}
	if !fieldValuePostingComplete(healthy, fieldID, fieldvalue.TypeString) {
		t.Fatal("complete noise-free string domain did not admit compact measurement")
	}
	active := profile("active")
	activeID := ""
	for _, field := range active.Profile.Fields {
		if field.Path == `$["state"]` {
			activeID = field.ID
		}
	}
	if fieldValuePostingComplete(active, activeID, fieldvalue.TypeString) {
		t.Fatal("placeholder domain incorrectly admitted compact measurement")
	}
	if !fieldValuePostingComplete(schemacatalog.Generation{}, "integer-field", fieldvalue.TypeInteger) {
		t.Fatal("integer posting population is complete by construction")
	}
	if fieldValuePostingComplete(healthy, "missing", fieldvalue.TypeString) {
		t.Fatal("missing field admitted compact measurement")
	}
}

func (r *fieldValueReaderFixture) Coverage(context.Context, fieldvalue.Scope) (fieldvalue.Coverage, error) {
	return fieldvalue.Coverage{}, errors.New("unused")
}
func (r *fieldValueReaderFixture) Statistics(context.Context, fieldvalue.FieldRef) (fieldvalue.FieldStatistics, error) {
	return fieldvalue.FieldStatistics{}, errors.New("unused")
}
func (r *fieldValueReaderFixture) Probe(context.Context, fieldvalue.ProbeRequest) (fieldvalue.ProbeResult, error) {
	return fieldvalue.ProbeResult{}, errors.New("unused")
}
func (r *fieldValueReaderFixture) Measure(_ context.Context, request fieldvalue.PairRequest) (fieldvalue.PairMeasurement, error) {
	r.calls++
	r.last = request
	return r.measurement, r.err
}
func (r *fieldValueReaderFixture) MeasureCompound(_ context.Context, request fieldvalue.CompoundRequest) (fieldvalue.PairMeasurement, error) {
	r.compoundCalls++
	r.lastCompound = request
	return r.compoundMeasurement, r.err
}

func TestFieldValueRelationshipEvidencePreferredAndFallback(t *testing.T) {
	tenant, namespace := "tenant", "namespace"
	leftCollection := jsonprofile.Collection{TenantID: tenant, CollectionID: "devices"}
	rightCollection := jsonprofile.Collection{TenantID: tenant, CollectionID: "users"}
	coverage := func(collection jsonprofile.Collection, uuid, snapshot string, records int64) fieldvalue.Coverage {
		return fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: tenant, Namespace: namespace, Collection: collection.CollectionID},
			Source: fieldvalue.SourceCut{TableUUID: uuid, Snapshot: snapshot}, Status: "complete",
			ExpectedRecords: records, IndexedRecords: records, Extraction: fieldvalue.ExtractionVersion,
			Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"}
	}
	leftCoverage := coverage(leftCollection, "11111111-1111-1111-1111-111111111111", "11", 8)
	rightCoverage := coverage(rightCollection, "22222222-2222-2222-2222-222222222222", "22", 8)
	generation := func(collection jsonprofile.Collection, c fieldvalue.Coverage) schemacatalog.Generation {
		snapshot := int64(11)
		if collection == rightCollection {
			snapshot = 22
		}
		return schemacatalog.Generation{Revision: 1, Profile: jsonprofile.Summary{Source: schemaSnapshotIdentity(collection,
			TableSnapshot{TableUUID: c.Source.TableUUID, SnapshotID: snapshot})}}
	}
	left, right := generation(leftCollection, leftCoverage), generation(rightCollection, rightCoverage)
	measurement := fieldvalue.PairMeasurement{Method: "exact_digest_v1",
		Left:                  fieldvalue.Population{TotalRecords: 8, KeyedRecords: 8, Occurrences: 8, Memberships: 8, DistinctValues: 8, MatchedRecords: 8, MatchedMemberships: 8, MaxMultiplicity: 1},
		Right:                 fieldvalue.Population{TotalRecords: 8, KeyedRecords: 8, Occurrences: 8, Memberships: 8, DistinctValues: 8, MatchedRecords: 8, MatchedMemberships: 8, MaxMultiplicity: 1},
		MatchedDistinctValues: 8, JoinPairs: "8", MaxKeyJoinPairs: "1", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 1,
		KnownNoise: &fieldvalue.NoiseMeasurement{Version: fieldvalue.NoiseVersion, JoinPairs: "0"},
		LeftSource: leftCoverage, RightSource: rightCoverage}
	reader := &fieldValueReaderFixture{measurement: measurement}
	api := &CollectionAPI{admission: &Admission{namespace: namespace}, fieldValues: reader}
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: leftCollection.CollectionID, Generation: 1},
		Right: schemacatalog.RelationEndpoint{Collection: rightCollection.CollectionID, Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: "owner-field", Right: "user-field", Type: "string"}}}
	evidence, handled, err := api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right)
	if err != nil || !handled || reader.calls != 1 || !evidence.Valid() || evidence.MatchedDistinctKeys != 8 ||
		evidence.KnownNoise == nil || evidence.KnownNoise.DistinctKeys != 0 || reader.last.Left.Type != fieldvalue.TypeString {
		t.Fatal("compatible index was not preferred", handled, reader.calls, evidence, err)
	}
	d.Pairs[0].Type = "integer"
	if _, handled, err = api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right); err != nil || !handled || reader.last.Left.Type != fieldvalue.TypeInteger {
		t.Fatal("exact int64 index was not preferred", handled, reader.last, err)
	}
	d.Pairs[0].Type = "string"

	reader.measurement.LeftSource.Source.Snapshot = "12"
	if _, handled, err = api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right); err != nil || handled {
		t.Fatal("stale index did not fall back", handled, err)
	}
	reader.err = fieldvalue.ErrIncompleteCoverage
	if _, handled, err = api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right); err != nil || handled {
		t.Fatal("incomplete index did not fall back", handled, err)
	}
	reader.err = errors.New("object store unavailable")
	if _, handled, err = api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right); !handled || err == nil {
		t.Fatal("unexpected index failure was hidden", handled, err)
	}
}

func TestFieldValueCompoundRelationshipEvidencePreferred(t *testing.T) {
	tenant, namespace := "tenant", "namespace"
	leftCollection := jsonprofile.Collection{TenantID: tenant, CollectionID: "assets"}
	rightCollection := jsonprofile.Collection{TenantID: tenant, CollectionID: "directory"}
	coverage := func(collection jsonprofile.Collection, uuid, snapshot string) fieldvalue.Coverage {
		return fieldvalue.Coverage{Scope: fieldvalue.Scope{Tenant: tenant, Namespace: namespace, Collection: collection.CollectionID},
			Source: fieldvalue.SourceCut{TableUUID: uuid, Snapshot: snapshot}, Status: "complete", ExpectedRecords: 8, IndexedRecords: 8,
			Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"}
	}
	leftCoverage := coverage(leftCollection, "11111111-1111-1111-1111-111111111111", "11")
	rightCoverage := coverage(rightCollection, "22222222-2222-2222-2222-222222222222", "22")
	generation := func(collection jsonprofile.Collection, source fieldvalue.Coverage, fields ...jsonprofile.Field) schemacatalog.Generation {
		snapshot, _ := strconv.ParseInt(source.Source.Snapshot, 10, 64)
		profileSource := schemaSnapshotIdentity(collection, TableSnapshot{TableUUID: source.Source.TableUUID, SnapshotID: snapshot})
		return schemacatalog.Generation{Revision: 1, Profile: jsonprofile.Summary{Version: jsonprofile.Version, Source: profileSource,
			Limits: jsonprofile.DefaultLimits(), RecordsSeen: 8, RecordsProfiled: 8, Complete: true, Fields: fields}}
	}
	field := func(id string) jsonprofile.Field {
		return jsonprofile.Field{ID: id, Path: `$["` + id + `"]`, Documents: 8, Occurrences: 8, Types: map[string]int64{"string": 8}}
	}
	left := generation(leftCollection, leftCoverage, field("left-a"), field("left-b"))
	right := generation(rightCollection, rightCoverage, field("right-a"), field("right-b"))
	measurement := fieldvalue.PairMeasurement{Method: "exact_compound_digest_v1",
		Left: fieldvalue.Population{TotalRecords: 8, KeyedRecords: 8, Occurrences: 8, Memberships: 8, DistinctValues: 8,
			MatchedRecords: 8, MatchedMemberships: 8, MaxMultiplicity: 1},
		Right: fieldvalue.Population{TotalRecords: 8, KeyedRecords: 8, Occurrences: 8, Memberships: 8, DistinctValues: 8,
			MatchedRecords: 8, MatchedMemberships: 8, MaxMultiplicity: 1},
		MatchedDistinctValues: 8, JoinPairs: "8", MaxKeyJoinPairs: "1", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 1,
		LeftSource: leftCoverage, RightSource: rightCoverage}
	reader := &fieldValueReaderFixture{compoundMeasurement: measurement}
	api := &CollectionAPI{admission: &Admission{namespace: namespace}, fieldValues: reader}
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: leftCollection.CollectionID, Generation: 1},
		Right: schemacatalog.RelationEndpoint{Collection: rightCollection.CollectionID, Generation: 1},
		Pairs: []schemacatalog.RelationPair{{Left: "left-a", Right: "right-a", Type: "string"}, {Left: "left-b", Right: "right-b", Type: "string"}}}
	evidence, handled, err := api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right)
	if err != nil || !handled || reader.calls != 0 || reader.compoundCalls != 1 || !evidence.Valid() ||
		evidence.Algorithm != "exact_grouped_keys_v1" || evidence.MatchedDistinctKeys != 8 ||
		len(reader.lastCompound.Left) != 2 || reader.lastCompound.Left[1].FieldID != "left-b" {
		t.Fatal("compound index was not preferred", handled, reader.calls, reader.compoundCalls, evidence, err)
	}
	d.Pairs[1].LeftTransform = &schemacatalog.KeyTransform{}
	if _, handled, err = api.fieldValueRelationshipEvidence(context.Background(), tenant, d, left, right); err != nil || handled {
		t.Fatal("transformed compound did not fall back", handled, err)
	}
}
