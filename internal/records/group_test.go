package records

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

func groupPlan(t *testing.T, s *Store, p Plan, want map[string]int64) QueryResult {
	t.Helper()
	out, err := s.ExecuteQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, g := range out.Groups {
		got[g.Key.Type+":"+string(g.Key.Value)] = g.Count
	}
	if !reflect.DeepEqual(got, want) || !out.Exact || out.Truncated || out.Count != nil {
		t.Fatalf("groups %+v, want %+v (result %+v)", got, want, out)
	}
	return out
}

func groupFields(t *testing.T, s *Store, path string) (Field, Field) {
	t.Helper()
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t", Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range cat.Fields {
		if f.Path != path {
			continue
		}
		if f.ParentArrayID == "" {
			return f, Field{}
		}
		for _, parent := range cat.Fields {
			if parent.FieldID == f.ParentArrayID {
				return f, parent
			}
		}
	}
	t.Fatalf("missing field/parent %s", path)
	return Field{}, Field{}
}

func TestRecordGroupingTypesAndExactNumbers(t *testing.T) {
	s := newStore(t)
	values := []string{`1`, `1.00`, `"1"`, `null`, `true`, `false`, `0.123456789123456781`, `0.123456789123456782`, `1e10000`, `"x' OR true --\n雪"`}
	want := map[string]int64{"missing:": 1}
	for i, value := range values {
		put(t, s, "t", fmt.Sprint(i), `{"value":`+value+`}`)
		kind := "number"
		switch value[0] {
		case '"':
			kind = "string"
		case 'n':
			kind = "null"
		case 't', 'f':
			kind = "boolean"
		}
		canonical, _ := CanonicalJSON([]byte(value))
		want[kind+":"+string(canonical)]++
	}
	put(t, s, "t", "missing", `{}`)
	put(t, s, "other", "hidden", `{"value":1}`)
	f, _ := groupFields(t, s, `$["value"]`)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: f.FieldID}
	first := groupPlan(t, s, p, want)
	second := groupPlan(t, s, p, want)
	if !reflect.DeepEqual(first.Groups, second.Groups) || first.Groups[0].Count != 2 {
		t.Fatal("group order must be deterministic, highest count first")
	}
	if first.EstimatedArrayElements != 0 {
		t.Fatal("scalar grouping must not expand arrays")
	}
	put(t, s, "t", "0", `{"value":"1"}`)
	want["number:1"]--
	want[`string:"1"`]++
	groupPlan(t, s, p, want)
	_, err := s.ExecuteQuery(context.Background(), first.Plan)
	assertCode(t, err, "stale_snapshot")
	_, err = s.Write(context.Background(), "t", []Input{{RecordID: "1"}}, true, "")
	if err != nil {
		t.Fatal(err)
	}
	delete(want, "number:1")
	groupPlan(t, s, p, want)
}

func TestArrayGroupingDomainsAndFilters(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "a", `{"groups":[{"name":"Finance","role":"Admin"},{"name":"Finance","role":"Admin"},{"name":"Other","role":"User"},{"name":"Finance"},{"name":"Finance","role":null}]}`)
	put(t, s, "t", "b", `{"groups":[{"name":"Finance","role":"User"},{"name":"Other","role":"Admin"}]}`)
	put(t, s, "t", "empty", `{"groups":[]}`)
	put(t, s, "t", "null", `{"groups":null}`)
	put(t, s, "t", "wrong-type", `{"groups":{"name":"Finance","role":"Admin"}}`)
	put(t, s, "t", "missing", `{}`)
	role, parent := groupFields(t, s, `$["groups"][*]["role"]`)
	nameID := fieldID("t", role.CohortID, `$["groups"][*]["name"]`)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "group_array_elements", ArrayFieldID: parent.FieldID, GroupFieldID: role.FieldID, Where: &Predicate{FieldID: nameID, Op: "eq", Value: json.RawMessage(`"Finance"`)}}
	out := groupPlan(t, s, p, map[string]int64{`string:"Admin"`: 2, `string:"User"`: 1, "missing:": 1, "null:null": 1})
	if out.EstimatedArrayElements != 7 {
		t.Fatalf("expected seven input elements, got %d", out.EstimatedArrayElements)
	}
	// A parent predicate selects parents, not the elements counted by the aggregate.
	p.Where = &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: leaf(role, "eq", `"User"`)}}
	groupPlan(t, s, p, map[string]int64{`string:"Admin"`: 2, `string:"User"`: 1, "missing:": 1, "null:null": 1})
	p.Where = &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: leaf(role, "is_null", "")}}
	groupPlan(t, s, p, map[string]int64{`string:"Admin"`: 2, "missing:": 1, "null:null": 1})
	p.Where = nil
	p.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: role.FieldID}
	_, err := s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "invalid_array_scope")
}

func TestPrimitiveArrayGroupingExactOrdinalsAndEscapedPaths(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"a/b~c":[0.123456789123456781,"same",null,0.123456789123456782,true,1.0,1,1e10000]}`)
	f, parent := groupFields(t, s, `$["a/b~c"][*]`)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "group_array_elements", ArrayFieldID: parent.FieldID, GroupFieldID: f.FieldID}
	groupPlan(t, s, p, map[string]int64{"number:123456789123456781e-18": 1, "number:123456789123456782e-18": 1, `string:"same"`: 1, "null:null": 1, "boolean:true": 1, "number:1": 2, "number:1e10000": 1})
	put(t, s, "t", "r", `{"a/b~c":[]}`)
	// The child card disappears when no records contain an element; a stale ID is rejected.
	_, err := s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "unknown_field")
}

func TestArrayLengthFilters(t *testing.T) {
	s := newStore(t)
	for i, data := range []string{`{"a":[]}`, `{"a":[1]}`, `{"a":[1,1,null]}`, `{"a":null}`, `{}`, `{"a":{}}`, `{"a":"x"}`} {
		put(t, s, "t", fmt.Sprint(i), data)
	}
	f, _ := groupFields(t, s, `$["a"]`)
	for _, tc := range []struct {
		op, value string
		want      int64
	}{
		{"eq", "0", 1}, {"eq", "1.0", 1}, {"ne", "0", 2}, {"gt", "1", 1}, {"gte", "1e0", 2}, {"lt", "3", 2}, {"lte", "3", 3}, {"eq", "9223372036854775807", 0},
	} {
		p := planCount(leaf(f, "array_length_"+tc.op, tc.value))
		countPlan(t, s, p, tc.want)
		v, err := s.ValidateQuery(context.Background(), p)
		if err != nil || v.EstimatedArrayElements != 0 {
			t.Fatalf("length checks should not expand arrays: %+v %v", v, err)
		}
	}
	for _, raw := range []string{"", "-1", "0.5", "1e10000", "9223372036854775808", `"1"`, "true", "null", "{}"} {
		_, err := s.ValidateQuery(context.Background(), planCount(leaf(f, "array_length_eq", raw)))
		assertCode(t, err, "invalid_plan")
	}
}

func TestGroupingAndArrayBudgets(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "a", `{"value":"a","tags":[1,2,3]}`)
	put(t, s, "t", "b", `{"value":"b","tags":[4,5]}`)
	f, _ := groupFields(t, s, `$["value"]`)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: f.FieldID}
	p.Limits.MaxGroups = 1
	_, err := s.ExecuteQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	p.Limits.MaxGroups = 2
	groupPlan(t, s, p, map[string]int64{`string:"a"`: 1, `string:"b"`: 1})
	tag, parent := groupFields(t, s, `$["tags"][*]`)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: parent.FieldID, Where: leaf(tag, "gt", "100")}
	p.Limits.MaxArrayElements = 4
	_, err = s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	p.Limits.MaxArrayElements = 5
	countPlan(t, s, p, 0)
	p.Where = &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: parent.FieldID, Where: leaf(tag, "gt", "100")}}
	_, err = s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded") // quantifier + aggregate = ten, even if no row matches
	p.Limits.MaxArrayElements = 10
	countPlan(t, s, p, 0)
	p.Limits.MaxGroups = 1001
	_, err = s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "invalid_plan")
	p.Limits.MaxGroups = 1
	p.Limits.MaxArrayElements = 1000001
	_, err = s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "invalid_plan")
}

func TestGroupingScopeEmptyResultsAndResponseSize(t *testing.T) {
	s := newStore(t)
	for i, collection := range []string{"devices", "policies"} {
		_, err := s.Write(context.Background(), "t", []Input{{RecordID: fmt.Sprint(i), Data: json.RawMessage(fmt.Sprintf(`{"v":%d,"a":[1,2]}`, i)), Metadata: json.RawMessage(fmt.Sprintf(`{"collection":%q}`, collection))}}, false, "")
		if err != nil {
			t.Fatal(err)
		}
	}
	v, _ := groupFields(t, s, `$["v"]`)
	child, parent := groupFields(t, s, `$["a"][*]`)
	p := planCount(nil)
	p.Scope.Collections = []string{"devices"}
	p.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: v.FieldID}
	groupPlan(t, s, p, map[string]int64{"number:0": 1})
	p.Aggregate = &Aggregate{Op: "group_array_elements", GroupFieldID: child.FieldID, ArrayFieldID: parent.FieldID}
	p.Limits.MaxArrayElements = 2
	groupPlan(t, s, p, map[string]int64{"number:1": 1, "number:2": 1})
	p.Scope.Collections = []string{"absent"}
	groupPlan(t, s, p, map[string]int64{})
	// Large distinct keys must not bypass the independent response-byte budget.
	for i := 0; i < 6; i++ {
		put(t, s, "large", fmt.Sprint(i), `{"v":"`+strings.Repeat("x", 750000)+fmt.Sprint(i)+`"}`)
	}
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "large", Query: `v`})
	if err != nil {
		t.Fatal(err)
	}
	p = Plan{PlanVersion: 1, TenantID: "large", Aggregate: &Aggregate{Op: "group_records", GroupFieldID: cat.Fields[0].FieldID}}
	_, err = s.ExecuteQuery(context.Background(), p)
	assertCode(t, err, "result_too_large")
}

func TestGroupingRejectsUnsupportedTypesAndOptions(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"v":1,"a":[{"v":1}],"b":[{"v":2}],"obj":{}}`)
	v, _ := groupFields(t, s, `$["v"]`)
	child, parent := groupFields(t, s, `$["a"][*]["v"]`)
	other, _ := groupFields(t, s, `$["b"][*]["v"]`)
	obj, _ := groupFields(t, s, `$["obj"]`)
	for _, tc := range []struct {
		a    Aggregate
		code string
	}{
		{Aggregate{Op: "record_count", GroupFieldID: v.FieldID}, "invalid_plan"},
		{Aggregate{Op: "element_count", ArrayFieldID: parent.FieldID, GroupFieldID: child.FieldID}, "invalid_plan"},
		{Aggregate{Op: "group_records", GroupFieldID: v.FieldID, ArrayFieldID: parent.FieldID}, "invalid_plan"},
		{Aggregate{Op: "group_records", GroupFieldID: v.FieldID, Where: leaf(v, "eq", "1")}, "invalid_plan"},
		{Aggregate{Op: "group_array_elements", ArrayFieldID: parent.FieldID, GroupFieldID: v.FieldID}, "invalid_array_scope"},
		{Aggregate{Op: "group_array_elements", ArrayFieldID: parent.FieldID, GroupFieldID: other.FieldID}, "invalid_array_scope"},
		{Aggregate{Op: "group_records", GroupFieldID: obj.FieldID}, "invalid_type"},
		{Aggregate{Op: "group_records", GroupFieldID: parent.FieldID}, "invalid_type"},
		{Aggregate{Op: "group_records"}, "unknown_field"},
	} {
		p := planCount(nil)
		p.Aggregate = &tc.a
		_, err := s.ValidateQuery(context.Background(), p)
		assertCode(t, err, tc.code)
	}
	put(t, s, "t", "wide", `{"`+strings.Repeat("x", maxProfilePathBytes)+`":1}`)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: v.FieldID}
	_, err := s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "catalog_incomplete")
}

// Independent Go ground truth for a seeded mixed integration-style workload.
// Re-evaluate after replacements, deletes, retries, and resurrection.
func TestGroupedWorkloadGroundTruth(t *testing.T) {
	type membership struct {
		Name string `json:"name"`
		Role string `json:"role"`
	}
	type device struct {
		OS     string       `json:"os"`
		Groups []membership `json:"groups"`
	}
	s := newStore(t)
	rng := rand.New(rand.NewSource(42))
	current := map[string]device{}
	write := func(id string, d device) {
		data, _ := json.Marshal(d)
		put(t, s, "t", id, string(data))
		current[id] = d
	}
	for i := 0; i < 80; i++ {
		d := device{OS: []string{"Linux", "Windows", "macOS"}[rng.Intn(3)], Groups: []membership{}}
		for j := 0; j < rng.Intn(5); j++ {
			d.Groups = append(d.Groups, membership{Name: []string{"Finance", "Other"}[rng.Intn(2)], Role: []string{"Admin", "User"}[rng.Intn(2)]})
		}
		write(fmt.Sprint(i), d)
	}
	check := func() {
		osCounts, roleCounts := map[string]int64{}, map[string]int64{}
		for _, d := range current {
			key, _ := json.Marshal(d.OS)
			osCounts["string:"+string(key)]++
			for _, g := range d.Groups {
				if g.Name == "Finance" {
					key, _ = json.Marshal(g.Role)
					roleCounts["string:"+string(key)]++
				}
			}
		}
		os, _ := groupFields(t, s, `$["os"]`)
		role, parent := groupFields(t, s, `$["groups"][*]["role"]`)
		p := planCount(nil)
		p.Aggregate = &Aggregate{Op: "group_records", GroupFieldID: os.FieldID}
		groupPlan(t, s, p, osCounts)
		p.Aggregate = &Aggregate{Op: "group_array_elements", ArrayFieldID: parent.FieldID, GroupFieldID: role.FieldID, Where: &Predicate{FieldID: fieldID("t", role.CohortID, `$["groups"][*]["name"]`), Op: "eq", Value: json.RawMessage(`"Finance"`)}}
		groupPlan(t, s, p, roleCounts)
	}
	check()
	for i := 0; i < 20; i++ {
		id := fmt.Sprint(i)
		write(id, device{OS: "Linux", Groups: []membership{{Name: "Finance", Role: "Admin"}, {Name: "Finance", Role: "Admin"}}})
		write(id, current[id])
	}
	for i := 20; i < 40; i++ {
		id := fmt.Sprint(i)
		_, err := s.Write(context.Background(), "t", []Input{{RecordID: id}}, true, "delete-"+id)
		if err != nil {
			t.Fatal(err)
		}
		delete(current, id)
	}
	write("20", device{OS: "macOS", Groups: []membership{}})
	check()
}
