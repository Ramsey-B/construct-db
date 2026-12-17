package fieldvalue

import (
	"context"
	"errors"
	"testing"
)

func replace(scope Scope, source SourceCut, id string, revision int64, raw string) Mutation {
	return Mutation{Operation: OperationReplace, Record: Record{Scope: scope, ID: id, Revision: revision, ContentProof: proof(raw), Source: source, JSON: []byte(raw)}}
}

func remove(scope Scope, source SourceCut, id string, revision int64) Mutation {
	return Mutation{Operation: OperationDelete, Record: Record{Scope: scope, ID: id, Revision: revision, Source: source}}
}

func TestOracleExactStatisticsOverlapAndMutationLifecycle(t *testing.T) {
	ctx := context.Background()
	usersJSON := []string{`{"userId":"u1"}`, `{"userId":"u2"}`, `{"userId":"u3"}`}
	devicesJSON := []string{`{"owners":["u1","u2","u2"]}`, `{"owners":["u3"]}`, `{"owners":null}`, `{"name":"missing-owner"}`}
	users := testCatalog(t, "default", "tenant", "users", "schema-users", usersJSON...)
	devices := testCatalog(t, "default", "tenant", "devices", "schema-devices", append(devicesJSON, `{"owners":["u1","u4"]}`)...)
	oracle, err := NewOracle(testExtractor(true))
	if err != nil {
		t.Fatal(err)
	}
	if err = oracle.RegisterCatalog(users); err != nil {
		t.Fatal(err)
	}
	if err = oracle.RegisterCatalog(devices); err != nil {
		t.Fatal(err)
	}
	userCut := SourceCut{TableUUID: "users-table", Snapshot: "users-1"}
	deviceCut := SourceCut{TableUUID: "devices-table", Snapshot: "devices-1"}
	for i, raw := range usersJSON {
		if err = oracle.Apply(replace(users.Scope, userCut, "user-"+string(rune('1'+i)), 1, raw)); err != nil {
			t.Fatal(err)
		}
	}
	for i, raw := range devicesJSON {
		if err = oracle.Apply(replace(devices.Scope, deviceCut, "device-"+string(rune('1'+i)), 1, raw)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = oracle.Publish(users.Scope, userCut, 3); err != nil {
		t.Fatal(err)
	}
	if _, err = oracle.Publish(devices.Scope, deviceCut, 4); err != nil {
		t.Fatal(err)
	}
	left := FieldRef{Scope: devices.Scope, FieldID: fieldID(t, devices, `$["owners"][]`), Type: TypeString}
	right := FieldRef{Scope: users.Scope, FieldID: fieldID(t, users, `$["userId"]`), Type: TypeString}
	stats, err := oracle.Statistics(ctx, left)
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalRecords != 4 || stats.KeyedRecords != 2 || stats.Occurrences != 4 || stats.Memberships != 3 || stats.DistinctValues != 3 || stats.MaxMultiplicity != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	measurement, err := oracle.Measure(ctx, PairRequest{Left: left, Right: right})
	if err != nil || measurement.Validate() != nil {
		t.Fatal(measurement, err)
	}
	if measurement.Method != "exact_value_v1" || measurement.MatchedDistinctValues != 3 || measurement.Left.MatchedRecords != 2 || measurement.Left.MatchedMemberships != 3 || measurement.Right.MatchedRecords != 3 || measurement.JoinPairs != "3" {
		t.Fatalf("unexpected measurement: %+v", measurement)
	}
	probe, err := oracle.Probe(ctx, ProbeRequest{Reference: left, Target: right, MaxValues: 2})
	if err != nil || probe.Status != "domain_limit_exceeded" || probe.ReferenceDistinct != nil || probe.MatchedDistinct != nil {
		t.Fatal(probe, err)
	}
	probe, err = oracle.Probe(ctx, ProbeRequest{Reference: left, Target: right, MaxValues: 8})
	if err != nil || probe.Status != "exact" || probe.ReferenceDistinct == nil || *probe.ReferenceDistinct != 3 || probe.MatchedDistinct == nil || *probe.MatchedDistinct != 3 {
		t.Fatal(probe, err)
	}

	deviceCut2 := SourceCut{TableUUID: "devices-table", Snapshot: "devices-2"}
	if err = oracle.Apply(replace(devices.Scope, deviceCut2, "device-1", 2, `{"owners":["u1","u4"]}`)); err != nil {
		t.Fatal(err)
	}
	if _, err = oracle.Measure(ctx, PairRequest{Left: left, Right: right}); !errors.Is(err, ErrIncompleteCoverage) {
		t.Fatalf("unpublished replacement returned exact evidence: %v", err)
	}
	coverage, err := oracle.Publish(devices.Scope, deviceCut2, 5)
	if err != nil || coverage.Complete() || coverage.IncompleteReasons[0] != "record_count_mismatch" {
		t.Fatal("mismatched population was not explicit", coverage, err)
	}
	if _, err = oracle.Measure(ctx, PairRequest{Left: left, Right: right}); !errors.Is(err, ErrIncompleteCoverage) {
		t.Fatalf("incomplete population returned exact evidence: %v", err)
	}
	coverage, err = oracle.Publish(devices.Scope, deviceCut2, 4)
	if err != nil || !coverage.Complete() {
		t.Fatal(coverage, err)
	}
	measurement, err = oracle.Measure(ctx, PairRequest{Left: left, Right: right})
	if err != nil || measurement.MatchedDistinctValues != 2 || measurement.Left.DistinctValues != 3 || measurement.Left.MatchedRecords != 2 {
		t.Fatal(measurement, err)
	}

	deviceCut3 := SourceCut{TableUUID: "devices-table", Snapshot: "devices-3"}
	if err = oracle.Apply(remove(devices.Scope, deviceCut3, "device-2", 2)); err != nil {
		t.Fatal(err)
	}
	if _, err = oracle.Publish(devices.Scope, deviceCut3, 3); err != nil {
		t.Fatal(err)
	}
	measurement, err = oracle.Measure(ctx, PairRequest{Left: left, Right: right})
	if err != nil || measurement.MatchedDistinctValues != 1 || measurement.Left.MatchedRecords != 1 {
		t.Fatal(measurement, err)
	}
	if err = oracle.Apply(remove(devices.Scope, deviceCut3, "device-2", 2)); !errors.Is(err, ErrStaleMutation) {
		t.Fatalf("stale delete=%v", err)
	}

	deviceCut4 := SourceCut{TableUUID: "devices-table", Snapshot: "devices-4"}
	if err = oracle.Apply(replace(devices.Scope, deviceCut4, "device-2", 3, `{"owners":["u2"]}`)); err != nil {
		t.Fatal(err)
	}
	if _, err = oracle.Publish(devices.Scope, deviceCut4, 4); err != nil {
		t.Fatal(err)
	}
	measurement, err = oracle.Measure(ctx, PairRequest{Left: left, Right: right})
	if err != nil || measurement.MatchedDistinctValues != 2 || measurement.Left.MatchedRecords != 2 {
		t.Fatal("record recreation", measurement, err)
	}
}

func TestOracleDigestOnlyAndTypedSeparation(t *testing.T) {
	ctx := context.Background()
	leftCatalog := testCatalog(t, "default", "tenant", "left", "left-schema", `{"key":"1","mixed":1}`)
	rightCatalog := testCatalog(t, "default", "tenant", "right", "right-schema", `{"key":"1","mixed":"1"}`)
	oracle, err := NewOracle(testExtractor(false))
	if err != nil {
		t.Fatal(err)
	}
	_ = oracle.RegisterCatalog(leftCatalog)
	_ = oracle.RegisterCatalog(rightCatalog)
	leftCut, rightCut := SourceCut{TableUUID: "left-table", Snapshot: "1"}, SourceCut{TableUUID: "right-table", Snapshot: "1"}
	if err = oracle.Apply(replace(leftCatalog.Scope, leftCut, "l", 1, `{"key":"1","mixed":1}`)); err != nil {
		t.Fatal(err)
	}
	if err = oracle.Apply(replace(rightCatalog.Scope, rightCut, "r", 1, `{"key":"1","mixed":"1"}`)); err != nil {
		t.Fatal(err)
	}
	_, _ = oracle.Publish(leftCatalog.Scope, leftCut, 1)
	_, _ = oracle.Publish(rightCatalog.Scope, rightCut, 1)
	stringsPair, err := oracle.Measure(ctx, PairRequest{
		Left:  FieldRef{Scope: leftCatalog.Scope, FieldID: fieldID(t, leftCatalog, `$["key"]`), Type: TypeString},
		Right: FieldRef{Scope: rightCatalog.Scope, FieldID: fieldID(t, rightCatalog, `$["key"]`), Type: TypeString},
	})
	if err != nil || stringsPair.Method != "exact_digest_v1" || stringsPair.MatchedDistinctValues != 1 {
		t.Fatal(stringsPair, err)
	}
	if _, err = oracle.Measure(ctx, PairRequest{
		Left:  FieldRef{Scope: leftCatalog.Scope, FieldID: fieldID(t, leftCatalog, `$["mixed"]`), Type: TypeInteger},
		Right: FieldRef{Scope: rightCatalog.Scope, FieldID: fieldID(t, rightCatalog, `$["mixed"]`), Type: TypeString},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("implicit typed coercion: %v", err)
	}
}

func TestOracleExactCompoundTupleMeasurement(t *testing.T) {
	ctx := context.Background()
	leftJSON := []string{`{"region":"us","account":1}`, `{"region":"us","account":2}`, `{"region":"us"}`}
	rightJSON := []string{`{"zone":"us","principal":1}`, `{"zone":"us","principal":3}`}
	leftCatalog := testCatalog(t, "default", "tenant", "left-compound", "left-schema", leftJSON...)
	rightCatalog := testCatalog(t, "default", "tenant", "right-compound", "right-schema", rightJSON...)
	oracle, err := NewOracle(testExtractor(false))
	if err != nil {
		t.Fatal(err)
	}
	if err = oracle.RegisterCatalog(leftCatalog); err != nil {
		t.Fatal(err)
	}
	if err = oracle.RegisterCatalog(rightCatalog); err != nil {
		t.Fatal(err)
	}
	leftCut := SourceCut{TableUUID: "left-compound-table", Snapshot: "1"}
	rightCut := SourceCut{TableUUID: "right-compound-table", Snapshot: "1"}
	for i, raw := range leftJSON {
		if err = oracle.Apply(replace(leftCatalog.Scope, leftCut, string(rune('a'+i)), 1, raw)); err != nil {
			t.Fatal(err)
		}
	}
	for i, raw := range rightJSON {
		if err = oracle.Apply(replace(rightCatalog.Scope, rightCut, string(rune('a'+i)), 1, raw)); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = oracle.Publish(leftCatalog.Scope, leftCut, int64(len(leftJSON)))
	_, _ = oracle.Publish(rightCatalog.Scope, rightCut, int64(len(rightJSON)))
	request := CompoundRequest{Left: []FieldRef{
		{Scope: leftCatalog.Scope, FieldID: fieldID(t, leftCatalog, `$["region"]`), Type: TypeString},
		{Scope: leftCatalog.Scope, FieldID: fieldID(t, leftCatalog, `$["account"]`), Type: TypeInteger},
	}, Right: []FieldRef{
		{Scope: rightCatalog.Scope, FieldID: fieldID(t, rightCatalog, `$["zone"]`), Type: TypeString},
		{Scope: rightCatalog.Scope, FieldID: fieldID(t, rightCatalog, `$["principal"]`), Type: TypeInteger},
	}}
	measurement, err := oracle.MeasureCompound(ctx, request)
	if err != nil || measurement.Method != "exact_compound_digest_v1" || measurement.Left.TotalRecords != 3 ||
		measurement.Left.KeyedRecords != 2 || measurement.Left.DistinctValues != 2 || measurement.Left.MatchedRecords != 1 ||
		measurement.Right.TotalRecords != 2 || measurement.Right.KeyedRecords != 2 || measurement.Right.DistinctValues != 2 ||
		measurement.Right.MatchedRecords != 1 || measurement.MatchedDistinctValues != 1 || measurement.JoinPairs != "1" ||
		measurement.MaxKeyJoinPairs != "1" || measurement.KnownNoise != nil {
		t.Fatal("unexpected compound oracle measurement", measurement, err)
	}
	request.Right[1].Type = TypeString
	if _, err = oracle.MeasureCompound(ctx, request); !errors.Is(err, ErrInvalid) {
		t.Fatal("compound oracle allowed positional type coercion", err)
	}
}
