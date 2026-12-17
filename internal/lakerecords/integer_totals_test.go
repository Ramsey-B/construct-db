package lakerecords

import (
	"context"
	"path/filepath"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestIntegerTotalsProjection(t *testing.T) {
	db := stageTestDB(t)
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"v"}, Type: "integer"}}
	measure := func(docs ...string) *projectionFieldEvidence {
		t.Helper()
		_, _, src := projectionExecutionFixture(t, db, layout, docs, 1, "c")
		var out projectionFieldEvidence
		rows := int64(len(docs))
		binding := projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Rows: &rows, Fields: &out}
		if _, err := writeScalarArtifact(context.Background(), db, src, nil, filepath.Join(t.TempDir(), "out.parquet"), layout, binding); err != nil {
			t.Fatal(err)
		}
		return &out
	}
	unit := measure(`{"v":9223372036854775807}`, "")
	var merged *projectionFieldEvidence
	for range 2 {
		if err := mergeProjectionFields(&merged, unit); err != nil {
			t.Fatal(err)
		}
	}
	if merged.Fields[0].ExactSum != "18446744073709551614" || merged.Live != 2 {
		t.Fatal(merged)
	}
	old := *unit
	old.Fields = append([]projectionFieldCount(nil), unit.Fields...)
	old.Fields[0].ExactSum = ""
	if err := mergeProjectionFields(&merged, &old); err != nil || merged.Fields[0].ExactSum != "" {
		t.Fatal("partial unit accepted", err)
	}
}

func TestIntegerTotalsScopeAndChanges(t *testing.T) {
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	k := jsonprofile.RecordKey{Collection: c, RecordID: "r"}
	base := integerTotals{Namespace: "ns", Scope: scopeKey(c), UUID: "uuid", Snapshot: 12, Live: 1, Fields: []integerTotal{{[]string{"v"}, "7"}}}
	heads := map[string]Record{"r": {Key: k, Revision: 1, Raw: []byte(`{"v":7}`), Profile: jsonprofile.Summary{Complete: true}}}
	edit := Mutation{Key: k, ExpectedRevision: 1, Raw: []byte(`{"v":-9}`)}
	buf := base.advance(context.Background(), 3, 1, heads, []Mutation{edit})
	proof := decodeIntegerTotals(buf, "ns", base.Scope, "uuid", 12, 3, 1)
	if proof == nil || proof.Fields[0].Sum != "-9" {
		t.Fatal(proof)
	}
	if decodeIntegerTotals(buf, "ns", base.Scope, "uuid", 13, 3, 1) != nil || decodeIntegerTotals(buf, "ns", base.Scope, "uuid", 12, 0, 1) != nil || decodeIntegerTotals(buf, "other", base.Scope, "uuid", 12, 3, 1) != nil {
		t.Fatal("accepted wrong generation")
	}
	buf[len(buf)-2] ^= 1
	if decodeIntegerTotals(buf, "ns", base.Scope, "uuid", 12, 3, 1) != nil {
		t.Fatal("accepted corrupt totals")
	}
	for _, doc := range []string{`{}`, `{"v":null}`, `{"v":7.2}`, `{"v":"9"}`, `{"v":4,"v":8}`, `{"v":9223372036854775808}`} {
		edit.Raw = []byte(doc)
		if base.advance(context.Background(), 3, 1, heads, []Mutation{edit}) != nil {
			t.Fatal("kept incomplete proof", doc)
		}
	}
}

func TestIntegerTotalEligibility(t *testing.T) {
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	proof := integerTotals{Namespace: "ns", Scope: scopeKey(c), UUID: "uuid", Snapshot: 12, Live: 1, Fields: []integerTotal{{[]string{"v"}, "7"}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {rawIdentityVerified: true, SnapshotID: 12, TableUUID: "uuid", integerTotals: &proof}}}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{"value": {Path: []string{"v"}, Type: "integer"}}}}}
	p := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "sum", SumField: "value"}
	check := func(want bool) {
		t.Helper()
		q, err := compileLakeQuery(cut, cat, p, QueryLimits{100, 4096})
		if err != nil || (q.strategy == "pinned_integer_total") != want {
			t.Fatal(q.strategy, err)
		}
	}
	check(true)
	p.Predicates = []QueryPredicate{{Side: "c", Field: "value", Op: "eq", Value: []byte("1")}}
	check(false)
	p.Predicates = nil
	proof.Snapshot++
	check(false)
}

func TestIntegerTotalRestoredPublication(t *testing.T) {
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"v"}, Type: "integer"}}
	a := projectionArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7, Location: "s3://bucket/test.parquet", LayoutHash: queryspec.ArtifactLayoutHash(queryspec.ScalarArtifactVersion, layout), RowCount: 2}
	state := recordCursorState{Scope: c, Tables: map[string]cursorTable{"c": {Snapshot: TableSnapshot{SnapshotID: a.SnapshotID, TableUUID: a.TableUUID}, Projections: layout, Artifact: &a}}}
	s := state.cut(&QueryReader{publishedFieldContracts: true}).tables["c"]
	field := layout[0].Field()
	e := &projectionFieldEvidence{Live: 2, Fields: []projectionFieldCount{{Field: field, ExactSum: "42"}}}
	s.integerTotals = projectionIntegerTotals("ns", scopeKey(c), a, e)
	if _, ok := s.exactIntegerSum("t", "c", field); ok {
		t.Fatal("missing publication proof accepted")
	}
	var err error
	s.publication, err = queryspec.NewPreparedPublication(a, layout, "t", "c")
	if err != nil {
		t.Fatal(err)
	}
	if q, ok := s.exactIntegerSum("t", "c", field); !ok || q.args[1] != "42" {
		t.Fatal(q, ok)
	}
	s.SnapshotID++
	if _, ok := s.exactIntegerSum("t", "c", field); ok {
		t.Fatal("wrong snapshot accepted")
	}
}
