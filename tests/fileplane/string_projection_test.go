package fileplane

import (
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestSelectedStringProjection(t *testing.T) {
	d := StringProjection{jsonprofile.Collection{TenantID: "a", CollectionID: "c"}, []string{`$["owner"]`, `$["items"][]["name"]`, `$["items"][]["version"]`}, `$["items"]`}
	project := func(body string, budget int) []map[string]any {
		return d.rows(CollectionMutation{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: body}, "slice", budget)
	}
	rows := project(`{"owner":"u1","items":[{"name":"A","version":"1"},null,{"name":"B","version":"2"}]}`, 128<<10)
	if len(rows) != 4 || rows[0]["ordinal"] != -1 || rows[0]["s0"] != "u1" || rows[0]["s1"] != nil || rows[1]["s1"] != "A" || rows[1]["s2"] != "1" || rows[2]["ordinal"] != 1 || rows[2]["s1"] != nil || rows[3]["s2"] != "2" || rows[3]["s0"] != "u1" {
		t.Fatal(rows)
	}
	for _, body := range []string{`{}`, `null`, `{"owner":null,"items":[]}`, `{"items":null}`} {
		rows := project(body, 128<<10)
		if len(rows) != 1 || rows[0]["complete"] != true {
			t.Fatal(body, rows)
		}
	}
	for _, body := range []string{`{"owner":1}`, `{"items":"not array"}`, `{"items":[42]}`, `{"owner":"a","owner":"b"}`, `{"owner":"\ud800"}`, `{"items":[` + strings.TrimSuffix(strings.Repeat(`{"name":"n"},`, 65), ",") + `]}`, `{"owner":"` + strings.Repeat("x", 4097) + `"}`} {
		rows := project(body, 128<<10)
		if len(rows) != 1 || rows[0]["complete"] != false || rows[0]["s0"] != nil {
			t.Fatal("partial projection", body, rows)
		}
	}
	rows = project(`{"owner":"x"}`, 1)
	if rows[0]["complete"] != false {
		t.Fatal("byte budget", rows)
	}
	for _, path := range []string{`$["a.b[odd]'雪"]`, `$["quote\"slash\\"]`, `$["line\nbreak"]`} {
		keys, e := projectionKeys(path)
		if e != nil || len(keys) != 1 {
			t.Fatal(path, keys, e)
		}
	}
	for _, change := range []func(*StringProjection){
		func(d *StringProjection) { d.Paths = append(d.Paths, d.Paths[0]) },
		func(d *StringProjection) { d.Paths[0] = `$["other"][]["x"]` },
		func(d *StringProjection) { d.Array = `$["other"]` },
		func(d *StringProjection) { d.Paths = make([]string, 9) },
	} {
		bad := d
		bad.Paths = append([]string{}, d.Paths...)
		change(&bad)
		if bad.validate() == nil {
			t.Fatal("bad definition", bad)
		}
	}
	if isCollectionSchema(collectionSchema("items"), "items") != true || collectionSchema("items").Equals(projectedCollectionSchema("items")) {
		t.Fatal("legacy layout reinterpreted")
	}
	// Schema uses fixed field IDs independent of collection count/path names.
	if len(projectedCollectionSchema("items").Fields()) != 17 {
		t.Fatal("projection schema")
	}
	split := SplitPlan{Tenant: "a"}
	sql := split.projectionSchema(projectedCollectionSchema("items"), "route_key")
	if !strings.HasPrefix(sql, `"tenant","id","revision","collection","route_key",CASE`) || !strings.Contains(sql, ` END,"projection","ordinal","complete","s0"`) {
		t.Fatal("positional split schema", sql)
	}
}

func TestProjectedCompiler(t *testing.T) {
	left := StringProjection{jsonprofile.Collection{TenantID: "a", CollectionID: "left"}, []string{`$["owner"]`, `$["items"][]["name"]`, `$["items"][]["version"]`}, `$["items"]`}
	right := StringProjection{jsonprofile.Collection{TenantID: "a", CollectionID: "right"}, []string{`$["id"]`}, ""}
	c := RelationalContext{Relation: CollectionRelation{ID: "declared", Left: "left", Right: "right"}, Fields: map[string][]jsonprofile.Field{}}
	for _, d := range []StringProjection{left, right} {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: d.Scope, Slice: "s", Snapshot: "1"}, catalogLimits())
		if e := p.Observe([]byte(`{"id":"u1","owner":"u1","items":[{"name":"a","version":"1"}]}`)); e != nil {
			t.Fatal(e)
		}
		c.Fields[d.Scope.CollectionID] = p.Summary().Fields
	}
	id := func(col, path string) string {
		for _, f := range c.Fields[col] {
			if f.Path == path {
				return f.ID
			}
		}
		t.Fatal(path)
		return ""
	}
	c.Relation.LeftField = id("left", left.Paths[0])
	c.Relation.RightField = id("right", right.Paths[0])
	pair := RoutedPublication{MaintenancePublication: MaintenancePublication{RawSnapshot: 1, ItemsSnapshot: 2}, RouteVersion: 1}
	for _, result := range []string{"left_count", "right_count", "left_records", "right_records"} {
		proposal := CollectionQueryProposal{"ready", "declared", result, []CollectionPredicate{{id("left", left.Paths[1]), "a' OR true --"}, {id("left", left.Paths[2]), "1"}}}
		sql, coverage, col, e := projectedRelationalSQL("fp_1", "a", pair, []string{"slice"}, c, proposal, left, right)
		if e != nil || strings.Contains(sql, "json_extract") || !strings.Contains(sql, "l.ordinal>=0") || !strings.Contains(sql, "a'' OR true --") || !strings.Contains(coverage, "NOT complete") || !strings.Contains(coverage, left.fingerprint()) || col == "" {
			t.Fatal(sql, coverage, col, e)
		}
		if strings.Contains(sql, ".raw ") {
			t.Fatal("raw scan during projection selection", sql)
		}
		if strings.HasSuffix(result, "_records") && !strings.Contains(sql, "SELECT id FROM selected ORDER BY id LIMIT 65") {
			t.Fatal("unbounded ID selection", sql)
		}
		prunedSQL, _, _, e := projectedRelationalSQLSlices("fp_1", "a", pair, []string{"slice"}, c, proposal, left, right, &projectedSlices{Left: []string{"slice"}})
		if e != nil || !strings.Contains(prunedSQL, "AND false AND collection='right'") {
			t.Fatal("empty right slice set", prunedSQL, e)
		}
		for _, bad := range []projectedSlices{{Left: []string{"foreign"}}, {Left: []string{"slice", "slice"}}, {Right: []string{"foreign"}}} {
			if _, _, _, e := projectedRelationalSQLSlices("fp_1", "a", pair, []string{"slice"}, c, proposal, left, right, &bad); e == nil {
				t.Fatal("unbound physical scope")
			}
		}
		bad := left
		bad.Paths = left.Paths[:1]
		if _, _, _, e = projectedRelationalSQL("fp_1", "a", pair, []string{"slice"}, c, proposal, bad, right); e == nil {
			t.Fatal("uncovered field")
		}
		bad = left
		bad.Scope.TenantID = "b"
		if _, _, _, e = projectedRelationalSQL("fp_1", "a", pair, []string{"slice"}, c, proposal, bad, right); e == nil {
			t.Fatal("foreign projection")
		}
	}
	// Equal values in unrelated array groups cannot become an ordinal join.
	bad := left
	bad.Paths = []string{left.Paths[0], `$["other"][]["name"]`}
	bad.Array = `$["other"]`
	proposal := CollectionQueryProposal{"ready", "declared", "left_count", []CollectionPredicate{{id("left", left.Paths[1]), "a"}}}
	if _, _, _, e := projectedRelationalSQL("fp_1", "a", pair, []string{"slice"}, c, proposal, bad, right); e == nil {
		t.Fatal("wrong array")
	}
}

func FuzzSelectedStringProjection(f *testing.F) {
	for _, body := range []string{`null`, `{}`, `{"owner":"x","items":[null,{"name":"n","version":"1"}]}`, `{"owner":1}`, `{"items":[1,2]}`, `{"owner":"x","owner":"y"}`} {
		f.Add(body, 128<<10)
	}
	f.Fuzz(func(t *testing.T, body string, budget int) {
		d := StringProjection{jsonprofile.Collection{TenantID: "a", CollectionID: "c"}, []string{`$["owner"]`, `$["items"][]["name"]`, `$["items"][]["version"]`}, `$["items"]`}
		budget = min(budget, 128<<10)
		rows := d.rows(CollectionMutation{Tenant: "a", Collection: "c", ID: "id", Revision: 1, Body: body}, "slice", budget)
		if len(rows) < 1 || len(rows) > 65 || rows[0]["ordinal"] != -1 {
			t.Fatal("row envelope", rows)
		}
		if rows[0]["complete"] == false {
			if len(rows) != 1 || rows[0]["s0"] != nil || rows[0]["s1"] != nil {
				t.Fatal("partial refusal", rows)
			}
			return
		}
		b, _ := json.Marshal(rows)
		if len(b) > budget {
			t.Fatal("output bytes", len(b), budget)
		}
		for i, row := range rows {
			if row["ordinal"] != i-1 || row["complete"] != true || row["projection"] != d.fingerprint() {
				t.Fatal("unbound row", row)
			}
			if i > 0 && row["s0"] != rows[0]["s0"] {
				t.Fatal("root value changed", row)
			}
			for _, key := range []string{"s0", "s1", "s2"} {
				if v := row[key]; v != nil {
					if s, ok := v.(string); !ok || len(s) > 4096 {
						t.Fatal("coerced or overlong scalar", row)
					}
				}
			}
		}
	})
}
