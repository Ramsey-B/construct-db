package schemacatalog

import (
	"jsonstorage/internal/jsonprofile"
	"testing"
)

func TestRelationshipContextKeys(t *testing.T) {
	f := jsonprofile.Field{Path: `$["owner_id"]`, Types: map[string]int64{"string": 1}}
	key := RelationshipContextKey(f)
	if len(key) != 64 {
		t.Fatal(key)
	}
	for _, p := range []string{`$["nested"][]["owner_id"]`, `$["OWNER_ID"]`, `$["owner_id"][]`} {
		f.Path = p
		if RelationshipContextKey(f) != key {
			t.Fatal(p)
		}
	}
	for _, p := range []string{`$["id"]`, `$["name"]`, `$["state"]`, `$`, `$[]`, `bad`} {
		f.Path = p
		if RelationshipContextKey(f) != "" {
			t.Fatal(p)
		}
	}
	f.Path = `$["owner_id"]`
	f.Types["number"] = 1
	if RelationshipContextKey(f) != "" {
		t.Fatal("mixed types")
	}
	f.Types = map[string]int64{"boolean": 1}
	if RelationshipContextKey(f) != "" {
		t.Fatal("boolean")
	}
	f.Types = map[string]int64{"string": 1}
	f.Path = `$["nested.owner_id"]`
	if RelationshipContextKey(f) == key {
		t.Fatal("literal key conflated with nested path")
	}
}

func TestExactMeasurementDistinguishesDistinctAndRows(t *testing.T) {
	e := ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: ExactKeyPopulation{Records: 101, KeyedRecords: 101, DistinctKeys: 2, DuplicateKeys: 1, MaxMultiplicity: 100, MatchedRecords: 100}, Right: ExactKeyPopulation{Records: 1, KeyedRecords: 1, DistinctKeys: 1, MaxMultiplicity: 1, MatchedRecords: 1}, MatchedDistinctKeys: 1, JoinPairs: "100", MaxMatchesPerLeft: 1, MaxMatchesPerRight: 100}
	m, err := MeasureExactRelationship(e, "left", "right")
	if err != nil || *m.LeftDistinctContainment != 0.5 || *m.LeftKeyedRecordCoverage != 100.0/101 || m.Status != "exact" {
		t.Fatal(m, err)
	}
	e = ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", JoinPairs: "0"}
	m, err = MeasureExactRelationship(e, "left", "right")
	if err != nil || m.LeftDistinctContainment != nil || m.LeftKeyedRecordCoverage != nil {
		t.Fatal(m, err)
	}
	e.MatchedDistinctKeys = 1
	if _, err = MeasureExactRelationship(e, "left", "right"); err == nil {
		t.Fatal("invalid evidence")
	}
}
