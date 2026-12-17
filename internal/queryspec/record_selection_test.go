package queryspec

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestRecordSelectionBinding(t *testing.T) {
	f := Field{Array: []string{"owners"}, Path: []string{"id"}, Type: "string"}
	pred := Predicate{Side: "devices", Field: "owner", Op: OpEqual, Value: []byte(`"u1"`)}
	plan := Plan{Predicates: []Predicate{pred}}
	fields := map[string]Field{"owner": f}
	input := []string{"b", "a", "b"}
	s, err := NewRecordSelection("t", "devices", "uuid", 7, pred, f, input)
	if err != nil {
		t.Fatal(err)
	}
	input[0] = "changed"
	ids, ok := s.Records("t", "devices", "uuid", 7, plan, fields)
	if !ok || !reflect.DeepEqual(ids, []string{"a", "b"}) {
		t.Fatal(ids, ok)
	}
	ids[0] = "changed"
	for _, tc := range []struct {
		name, tenant, collection, uuid string
		snapshot                       int64
		plan                           Plan
		fields                         map[string]Field
	}{
		{"tenant", "other", "devices", "uuid", 7, plan, fields},
		{"collection", "t", "other", "uuid", 7, plan, fields},
		{"table", "t", "devices", "other", 7, plan, fields},
		{"replacement", "t", "devices", "uuid", 8, plan, fields},
		{"no-filter", "t", "devices", "uuid", 7, Plan{}, fields},
		{"or-only", "t", "devices", "uuid", 7, Plan{AnyOf: []FilterBranch{{Predicates: []Predicate{pred}}, {}}}, fields},
		{"field-change", "t", "devices", "uuid", 7, plan, map[string]Field{"owner": {Path: []string{"id"}, Type: "string"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := s.Records(tc.tenant, tc.collection, tc.uuid, tc.snapshot, tc.plan, tc.fields); ok {
				t.Fatal("rebound invalid selection")
			}
		})
	}
	b, _ := json.Marshal(s)
	var restored RecordSelection
	if err := json.Unmarshal(b, &restored); err != nil {
		t.Fatal(err)
	}
	if _, ok := restored.Records("t", "devices", "uuid", 7, plan, fields); ok {
		t.Fatal("serialized authority")
	}
	empty, err := NewRecordSelection("t", "devices", "uuid", 7, pred, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ids, ok := empty.Records("t", "devices", "uuid", 7, plan, fields); !ok || ids == nil || len(ids) != 0 {
		t.Fatal("empty selection lost", ids, ok)
	}
	for _, ids := range [][]string{{""}, {strings.Repeat("x", MaxSelectionBytes+1)}, make([]string, MaxSelectionRecords+1)} {
		if _, err := NewRecordSelection("t", "devices", "uuid", 7, pred, f, ids); err == nil {
			t.Fatal("invalid/broad selection accepted")
		}
	}
}
