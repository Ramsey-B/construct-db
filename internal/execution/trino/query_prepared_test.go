package trino

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestPreparedRecordSelection(t *testing.T) {
	f := queryspec.Field{Path: []string{"owner"}, Type: "string"}
	layout := []queryspec.Projection{{Alias: "p_0001", Path: f.Path, Type: f.Type}}
	a := queryspec.ScalarArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: "raw", SnapshotID: 17, Location: "s3://bucket/typed.parquet", LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: 10}
	pub, err := queryspec.NewPreparedPublication(a, layout, "t", "c")
	if err != nil {
		t.Fatal(err)
	}
	fields, err := queryspec.NewPreparedFieldContracts(a, layout, []queryspec.FieldWitness{{Projection: "p_0001", Field: f}})
	if err != nil {
		t.Fatal(err)
	}
	pred := queryspec.Predicate{Side: "c", Field: "owner", Op: "eq", Value: []byte(`"u1"`)}
	plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "count", Predicates: []queryspec.Predicate{pred}}
	cat := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"c": {Fields: map[string]queryspec.Field{"owner": f}}}}
	for _, tc := range []struct {
		name     string
		ids      []string
		snapshot int64
		trusted  bool
		want     string
	}{
		{"selected", []string{"a'--", "z"}, 17, true, "record_id IN ("},
		{"wide", []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}, 17, true, "record_id IN ("},
		{"empty", nil, 17, true, " AND FALSE"},
		{"stale", []string{"a"}, 16, true, ""},
		{"guarded", []string{"a"}, 17, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selection, err := queryspec.NewRecordSelection("t", "c", "raw", tc.snapshot, pred, f, tc.ids)
			if err != nil {
				t.Fatal(err)
			}
			prepared := &PreparedQuerySource{Table: TableName{"lake", "test", "typed"}, SnapshotID: 23, Artifact: a, Layout: layout, FieldContracts: fields}
			ids := append([]string{}, tc.ids...)
			var files []queryspec.SelectedArtifactFile
			for i, id := range ids {
				files = append(files, queryspec.SelectedArtifactFile{Location: fmt.Sprintf("s3://bucket/file'%d.parquet", i), IDs: []string{id}})
			}
			prepared.FileSelection, err = queryspec.NewPreparedFileSelection(pub, ids, files)
			if err != nil {
				t.Fatal(err)
			}
			if tc.trusted {
				prepared.Publication = pub
			}
			p, err := CompileQuery(QueryInput{Catalog: cat, Sources: map[string]QuerySource{"c": {Table: TableName{"lake", "test", "raw"}, TableUUID: "raw", SnapshotID: 17, Prepared: prepared, Selection: selection}}}, plan, queryspec.Limits{Rows: 10, Bytes: 4096})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want != "" && !strings.Contains(p.Summary, tc.want) {
				t.Fatal("missing selection", p.Summary)
			}
			if tc.want == "" && (strings.Contains(p.Summary, "record_id IN (") || strings.Contains(p.Summary, " AND FALSE")) {
				t.Fatal("unauthorized selection")
			}
			if strings.Contains(p.Summary, `"$path"`) != (tc.name == "selected" || tc.name == "wide") {
				t.Fatal("file routing lost or escaped its authority", tc.name, p.Summary)
			}
			if strings.Contains(p.Summary, "s3://bucket/file") {
				t.Fatal("path entered SQL without binding")
			}
			if tc.name == "selected" && (!strings.Contains(p.Summary, " UNION ALL ") || strings.Contains(p.Summary, `"$path" IN (`)) {
				t.Fatal("file-local scan domains not separated")
			}
			if tc.name == "wide" && (strings.Contains(p.Summary, " UNION ALL ") || !strings.Contains(p.Summary, `"$path" IN (`)) {
				t.Fatal("wider selection must retain bounded exact fallback")
			}
			for _, guard := range append(p.Integrity, p.Coverage...) {
				if strings.Contains(guard, "record_id IN (") || strings.Contains(guard, `"$path"`) {
					t.Fatal("selection hid whole-source guard")
				}
			}
		})
	}
}

func TestPreparedJoinedRecordSelection(t *testing.T) {
	f := queryspec.Field{Path: []string{"owner"}, Type: "string"}
	layout := []queryspec.Projection{{Alias: "p_0001", Path: f.Path, Type: f.Type}}
	cat := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{}, Relations: map[string]queryspec.Relation{
		"ab": {Left: "a", Right: "b", Pairs: []queryspec.Pair{{Left: "owner", Right: "owner"}}},
	}}
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
	cuts := map[string]queryspec.SelectionCut{}
	for _, name := range []string{"a", "b"} {
		cat.Collections[name] = queryspec.Collection{Fields: map[string]queryspec.Field{"owner": f}}
		a := queryspec.ScalarArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: name, SnapshotID: 17, Location: "s3://bucket/" + name + ".parquet", LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: 10}
		pub, err := queryspec.NewPreparedPublication(a, layout, "t", name)
		if err != nil {
			t.Fatal(err)
		}
		fields, err := queryspec.NewPreparedFieldContracts(a, layout, []queryspec.FieldWitness{{Projection: "p_0001", Field: f}})
		if err != nil {
			t.Fatal(err)
		}
		in.Sources[name] = QuerySource{Table: TableName{"lake", "test", name}, TableUUID: name, SnapshotID: 17, Prepared: &PreparedQuerySource{
			Table: TableName{"lake", "test", "typed_" + name}, SnapshotID: 23, Artifact: a, Layout: layout, FieldContracts: fields, Publication: pub,
		}}
		cuts[name] = queryspec.SelectionCut{UUID: name, Snapshot: 17}
	}
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "count", Relations: []string{"ab"}}
	for _, stale := range []bool{false, true} {
		bound := map[string]queryspec.SelectionCut{"a": cuts["a"], "b": cuts["b"]}
		if stale {
			bound["a"] = queryspec.SelectionCut{UUID: "a", Snapshot: 16}
		}
		selection, err := queryspec.NewQueryRecordSelection("t", "b", p, cat, bound, []string{"b1"})
		if err != nil {
			t.Fatal(err)
		}
		s := in.Sources["b"]
		s.Selection = selection
		in.Sources["b"] = s
		program, err := CompileQuery(in, p, queryspec.Limits{Rows: 10, Bytes: 4096})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(program.Summary, "record_id IN (") == stale {
			t.Fatal("join selection lost its upstream cut binding", stale, program.Summary)
		}
	}
}

func TestPreparedQuerySelectionAndBinding(t *testing.T) {
	layout := []queryspec.Projection{{Alias: "p_0001", Path: []string{"cost"}, Type: "integer"}}
	artifact := queryspec.ScalarArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: "raw-uuid", SnapshotID: 17, Location: "s3://bucket/artifact.parquet", LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: 10}
	prepared := PreparedQuerySource{Table: TableName{"lake", "test", "prepared"}, SnapshotID: 23, Artifact: artifact, Layout: layout}
	source := QuerySource{Table: TableName{"lake", "test", "raw"}, SnapshotID: 17, TableUUID: "raw-uuid", Prepared: &prepared}
	cat := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"c": {ValidateTypes: true, Fields: map[string]queryspec.Field{"cost": {Path: []string{"cost"}, Type: "integer"}, "same": {Path: []string{"cost"}, Type: "integer"}, "other": {Path: []string{"other"}, Type: "string"}}}}}
	in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{"c": source}}
	plan := queryspec.Plan{Collection: "c", Output: "left", Mode: "sum", SumField: "cost", Predicates: []queryspec.Predicate{{Side: "left", Field: "same", Op: "gt", Value: []byte("0")}}}
	limits := queryspec.Limits{Rows: 10, Bytes: 4096}
	program, err := CompileQuery(in, plan, limits)
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(append(append(append([]string{program.Summary}, program.Integrity...), program.Coverage...), program.Contracts...), "\n")
	if strings.Contains(all, `"test"."raw"`) || strings.Contains(all, "json_extract(") || !strings.Contains(all, "FOR VERSION AS OF 23") || !strings.Contains(all, "abs(count(*)-10)") {
		t.Fatal("covered query used raw or lost guards", all)
	}
	if strings.Contains(all, "p_0001,p_0001_s,p_0001,p_0001_s") {
		t.Fatal("duplicate physical selection")
	}
	for _, mutate := range []func(*QuerySource){
		func(s *QuerySource) { s.TableUUID = "wrong" }, func(s *QuerySource) { s.SnapshotID++ },
		func(s *QuerySource) { s.Prepared.SnapshotID = 0 }, func(s *QuerySource) { s.Prepared.Artifact.LayoutHash = strings.Repeat("0", 64) },
		func(s *QuerySource) { s.Prepared.Artifact.FileCount = 2 }, func(s *QuerySource) { s.Prepared.Layout[0].Alias = "unsafe SQL" },
	} {
		copy := source
		p := prepared
		p.Layout = queryspec.CloneProjectionLayout(layout)
		copy.Prepared = &p
		mutate(&copy)
		in.Sources["c"] = copy
		if _, err := CompileQuery(in, plan, limits); err == nil {
			t.Fatal("unbound prepared source accepted")
		}
	}
	in.Sources["c"] = source
	for _, fallback := range []queryspec.Plan{
		{Collection: "c", Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: "other", Op: "not_null"}}},
	} {
		p, e := CompileQuery(in, fallback, limits)
		if e != nil || !strings.Contains(p.Summary, `"test"."raw"`) || strings.Contains(p.Summary, `"test"."prepared"`) {
			t.Fatal("unsupported query lost raw fallback", p.Summary, e)
		}
	}
}

func TestPreparedConstructedKeysKeepWholeSourceGuards(t *testing.T) {
	for _, typed := range []bool{false, true} {
		fields := map[string]queryspec.Field{"a": {Path: []string{"part"}, Type: "string"}, "b": {Path: []string{"tail"}, Type: "string"}}
		layout := []queryspec.Projection{{Alias: "p_0001", Path: fields["a"].Path, Type: "string"}, {Alias: "p_0002", Path: fields["b"].Path, Type: "string"}}
		version := queryspec.ScalarArtifactVersion
		if typed {
			version = queryspec.TypedArtifactVersion
			layout = []queryspec.Projection{{Alias: "p_0001", Path: []string{}, Type: queryspec.CompactSubtreeProjection, Fields: []queryspec.Field{fields["a"], fields["b"], {Array: []string{"aliases"}, Path: []string{}, Type: "string"}}}}
		}
		cat := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{}, Relations: map[string]queryspec.Relation{"r": {
			Left: "c", Right: "d", Pairs: []queryspec.Pair{{LeftTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{"a", "b"}, Separator: ":", Prefix: "literal'--"}, RightTransform: &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"a"}, Separator: "-"}}},
		}}}
		in := QueryInput{Catalog: cat, Sources: map[string]QuerySource{}}
		for _, name := range []string{"c", "d"} {
			cat.Collections[name] = queryspec.Collection{Fields: fields, ValidateTypes: true}
			in.Sources[name] = QuerySource{Table: TableName{"lake", "test", "raw_" + name}, SnapshotID: 1, TableUUID: name, Prepared: &PreparedQuerySource{
				Table: TableName{"lake", "test", "prepared_" + name}, SnapshotID: 2, Layout: layout,
				Artifact: queryspec.ScalarArtifact{Version: version, TableUUID: name, SnapshotID: 1, Location: "s3://bucket/" + name + ".parquet", LayoutHash: queryspec.ArtifactLayoutHash(version, layout), RowCount: 2},
			}}
		}
		plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "count", Relations: []string{"r"}, Predicates: []queryspec.Predicate{{Side: "c", Field: "a", Op: "eq", Value: []byte(`"no-match"`)}}}
		p, err := CompileQuery(in, plan, queryspec.Limits{Rows: 10, Bytes: 4096})
		if err != nil {
			t.Fatal(err)
		}
		if len(p.PreparedCollections) != 2 || len(p.Transforms) != 2 {
			t.Fatalf("typed=%t prepared=%v transforms=%d", typed, p.PreparedCollections, len(p.Transforms))
		}
		for _, phase := range [][]string{{p.Summary}, p.Integrity, p.Coverage, p.Contracts, p.Transforms} {
			for _, sql := range phase {
				if strings.Contains(sql, `"raw_`) || strings.Contains(sql, "json_extract(") || strings.Contains(sql, "json_parse") {
					t.Fatal("constructed prepared query reparses raw data", sql)
				}
			}
		}
		for _, sql := range p.Transforms {
			if !strings.Contains(sql, "WHERE NOT deleted") || !strings.Contains(sql, "4096") || strings.Contains(sql, "_keyed") {
				t.Fatal("transform guard lost whole-source input validation", sql)
			}
		}
		for _, source := range in.Sources {
			var witnesses []queryspec.FieldWitness
			for _, projection := range layout {
				members := []queryspec.Field{projection.Field()}
				if typed {
					members = projection.Fields
				}
				for _, field := range members {
					witnesses = append(witnesses, queryspec.FieldWitness{Projection: projection.Alias, Field: field})
				}
			}
			source.Prepared.FieldContracts, err = queryspec.NewPreparedFieldContracts(source.Prepared.Artifact, layout, witnesses)
			if err != nil {
				t.Fatal(err)
			}
		}
		admitted, err := CompileQuery(in, plan, queryspec.Limits{Rows: 10, Bytes: 4096})
		if err != nil || len(admitted.Contracts) != 0 || !reflect.DeepEqual(p.Transforms, admitted.Transforms) || !reflect.DeepEqual(p.Integrity, admitted.Integrity) {
			t.Fatal("field compatibility changed constructed-key or integrity guards", err)
		}
	}
}
