package collectionhost

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/lakerecords"
)

type membershipQualificationRef struct {
	FieldID string `json:"field_id"`
	Type    string `json:"type"`
}

type compactMeasurementQualificationRef struct {
	Collection string `json:"collection"`
	FieldID    string `json:"field_id"`
	Type       string `json:"type"`
}

type membershipQualificationCandidate struct {
	Collection string `json:"collection"`
	FieldID    string `json:"field_id"`
	Type       string `json:"type"`
	Shared     int64  `json:"shared_distinct_values"`
}

type membershipQualificationResult struct {
	Status              string                             `json:"status"`
	Observed            int64                              `json:"observed_distinct"`
	Examined            int64                              `json:"examined_distinct"`
	TruncatedGroups     int64                              `json:"truncated_value_groups"`
	CandidatesTruncated bool                               `json:"candidates_truncated"`
	Candidates          []membershipQualificationCandidate `json:"candidates"`
}

func normalizeMembershipQualification(in fieldvalue.BatchNominationResult) []membershipQualificationResult {
	out := make([]membershipQualificationResult, len(in.Results))
	for index, result := range in.Results {
		item := membershipQualificationResult{Status: result.Status, Observed: result.ObservedDistinct,
			Examined: result.ExaminedDistinct, TruncatedGroups: result.TruncatedValueGroups,
			CandidatesTruncated: result.CandidatesTruncated, Candidates: []membershipQualificationCandidate{}}
		for _, candidate := range result.Candidates {
			item.Candidates = append(item.Candidates, membershipQualificationCandidate{Collection: candidate.Field.Collection,
				FieldID: candidate.Field.FieldID, Type: candidate.Field.Type, Shared: candidate.SharedDistinctValues})
		}
		sort.Slice(item.Candidates, func(i, j int) bool {
			left, right := item.Candidates[i], item.Candidates[j]
			if left.Shared != right.Shared {
				return left.Shared > right.Shared
			}
			if left.Collection != right.Collection {
				return left.Collection < right.Collection
			}
			if left.FieldID != right.FieldID {
				return left.FieldID < right.FieldID
			}
			return left.Type < right.Type
		})
		out[index] = item
	}
	return out
}

// TestMembershipProjectionVolumeOracle is an explicit, finite operator gate.
// It is skipped by every ordinary test run. The independent arm reads raw
// memberships for the same source-domain batch and performs fanout suppression,
// shared-value counting and ranking in Go rather than the production SQL pipeline.
func TestMembershipProjectionVolumeOracle(t *testing.T) {
	if os.Getenv("MEMBERSHIP_PROJECTION_QUALIFY") != "1" {
		t.Skip("explicit membership projection volume qualification")
	}
	collection := os.Getenv("MEMBERSHIP_PROJECTION_COLLECTION")
	var refs []membershipQualificationRef
	if collection == "" || json.Unmarshal([]byte(os.Getenv("MEMBERSHIP_PROJECTION_REFS")), &refs) != nil || len(refs) == 0 || len(refs) > fieldvalue.MaxNominationBatch {
		t.Fatal("invalid membership projection qualification inputs")
	}
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	db, admission, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lakerecords.NewFieldValueLakeReader(admission, c.opener(), load, min(c.FieldValueBuckets*2, 1024))
	if err != nil {
		t.Fatal(err)
	}
	request := fieldvalue.BatchNominationRequest{MaxValues: 128, MaxFieldsPerValue: 16, MaxCandidates: 64}
	for _, ref := range refs {
		request.References = append(request.References, fieldvalue.FieldRef{Scope: fieldvalue.Scope{Tenant: c.Tenant,
			Namespace: c.Warehouse, Collection: collection}, FieldID: ref.FieldID, Type: ref.Type})
	}
	projectionStart := time.Now()
	projected, err := reader.NominateBatch(ctx, request)
	if err != nil {
		t.Fatal("projection nomination", err)
	}
	projectionElapsed := time.Since(projectionStart)
	oracleStart := time.Now()
	oracle, err := reader.NominateBatchProjectionOracle(ctx, request)
	if err != nil {
		t.Fatal("physical membership oracle nomination", err)
	}
	oracleElapsed := time.Since(oracleStart)
	projectedResults, oracleResults := normalizeMembershipQualification(projected), normalizeMembershipQualification(oracle)
	if !reflect.DeepEqual(projectedResults, oracleResults) {
		projectedJSON, _ := json.Marshal(projectedResults)
		oracleJSON, _ := json.Marshal(oracleResults)
		t.Fatalf("projection candidate output differs from protected posting oracle\nprojection=%s\noracle=%s", projectedJSON, oracleJSON)
	}
	candidates := 0
	for _, result := range projectedResults {
		candidates += len(result.Candidates)
	}
	t.Logf("MEMBERSHIP_PROJECTION_VOLUME_ORACLE collection=%s references=%d candidates=%d projection_ms=%d physical_set_oracle_ms=%d exact=true model_calls=0",
		collection, len(refs), candidates, projectionElapsed.Milliseconds(), oracleElapsed.Milliseconds())
}

// TestCompactRelationshipMeasurementVolume is an explicit operator gate for
// the exact validator's compact posting path. It is skipped by ordinary tests
// and returns counts only; tenant-keyed digests and raw values never leave the
// engine.
func TestCompactRelationshipMeasurementVolume(t *testing.T) {
	if os.Getenv("COMPACT_MEASUREMENT_QUALIFY") != "1" {
		t.Skip("explicit compact relationship measurement qualification")
	}
	var left, right compactMeasurementQualificationRef
	if json.Unmarshal([]byte(os.Getenv("COMPACT_MEASUREMENT_LEFT")), &left) != nil ||
		json.Unmarshal([]byte(os.Getenv("COMPACT_MEASUREMENT_RIGHT")), &right) != nil ||
		left.Collection == "" || left.FieldID == "" || left.Type == "" || right.Collection == "" ||
		right.FieldID == "" || right.Type == "" || left.Type != right.Type {
		t.Fatal("invalid compact measurement qualification inputs")
	}
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	db, admission, _, err := c.openAdmission(ctx, "", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lakerecords.NewFieldValueLakeReader(admission, c.opener(), load, min(c.FieldValueBuckets*2, 1024))
	if err != nil {
		t.Fatal(err)
	}
	request := fieldvalue.PairRequest{
		Left: fieldvalue.FieldRef{Scope: fieldvalue.Scope{Tenant: c.Tenant, Namespace: c.Warehouse,
			Collection: left.Collection}, FieldID: left.FieldID, Type: left.Type},
		Right: fieldvalue.FieldRef{Scope: fieldvalue.Scope{Tenant: c.Tenant, Namespace: c.Warehouse,
			Collection: right.Collection}, FieldID: right.FieldID, Type: right.Type},
	}
	started := time.Now()
	measurement, err := reader.Measure(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if measurement.Validate() != nil {
		t.Fatal("invalid compact measurement")
	}
	t.Logf("COMPACT_MEASUREMENT_VOLUME left=%s right=%s type=%s left_memberships=%d right_memberships=%d matched=%d join_pairs=%s elapsed_ms=%d exact=true model_calls=0",
		left.Collection, right.Collection, left.Type, measurement.Left.Memberships, measurement.Right.Memberships,
		measurement.MatchedDistinctValues, measurement.JoinPairs, time.Since(started).Milliseconds())
}
