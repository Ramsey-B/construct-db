package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Production stager -> v2 Parquet -> real query compiler/executor. Only object
// transport is localized. No API publication/retention qualification is implied.
func typedArrayFixture(t *testing.T, db *sql.DB, p scalarProjection, raw []string, revision int64, collection string) (TableSnapshot, string, string) {
	t.Helper()
	return projectionExecutionFixture(t, db, []scalarProjection{p}, raw, revision, collection)
}

func projectionExecutionFixture(t *testing.T, db *sql.DB, layout []scalarProjection, raw []string, revision int64, collection string) (TableSnapshot, string, string) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.Exec(`DROP TABLE IF EXISTS lake_batch_projected; DROP TABLE IF EXISTS lake_projection_values; DROP TABLE IF EXISTS lake_batch_input; CREATE TEMP TABLE lake_batch_input AS SELECT * FROM input WHERE FALSE`); err != nil {
		t.Fatal(err)
	}
	var mutations []Mutation
	summaries := map[string]jsonprofile.Summary{}
	for i, doc := range raw {
		id := fmt.Sprint(i)
		m := Mutation{Key: jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: collection}, RecordID: id}, OperationID: fmt.Sprintf("%d-%d", i, revision), ExpectedRevision: revision - 1, Raw: []byte(doc), Delete: doc == ""}
		mutations = append(mutations, m)
		profile := []byte{}
		if !m.Delete {
			profiler, err := jsonprofile.New(jsonprofile.Source{Collection: m.Key.Collection, Slice: id, Snapshot: fmt.Sprint(revision)}, jsonprofile.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			if err = profiler.Observe([]byte(doc)); err != nil {
				t.Fatal(err)
			}
			summaries[id] = profiler.Summary()
			profile, _ = json.Marshal(summaries[id])
		}
		if _, err := db.Exec(`INSERT INTO lake_batch_input VALUES ('t',?,?,?,?,?,encode(?),sha256(encode(?)),?,false)`, collection, id, revision, m.OperationID, m.Delete, doc, doc, profile); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := stageProjections(ctx, tx, layout, mutations, summaries)
	if err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	source := fmt.Sprintf("typed_source_%d", queryStageSequence.Add(1))
	if _, err = db.Exec("CREATE TEMP TABLE " + source + " AS SELECT * FROM " + stage); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "typed's.parquet")
	writer := writeScalarArtifact
	if queryspec.ArtifactVersionFor(layout) == queryspec.TypedArtifactVersion {
		writer = writeTypedArtifact
	}
	rows, err := writer(ctx, db, source, nil, file, layout)
	if err != nil || rows != int64(len(raw)) {
		t.Fatal("write typed artifact", rows, err)
	}
	snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: revision, MetadataLocation: "s3://bucket/raw/metadata/not-accessible.metadata.json", projections: layout}
	artifact, err := projectionArtifactPlan(snapshot)
	if err != nil || artifact.Version != queryspec.ArtifactVersionFor(layout) {
		t.Fatal("artifact not planned", artifact, err)
	}
	artifact.RowCount = rows
	snapshot.projectionArtifact = &artifact
	return snapshot, file, source
}

func TestTypedArrayArtifactFallbackAndBuildRejection(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	p := subtreeLayout(t)
	snapshot, file, source := typedArrayFixture(t, db, p, []string{`{"n":7,"a":[{"x":"yes"}]}`, `{"n":11,"a":[{"x":17}]}`}, 1, "c")
	probe := projectionProbe{side: "left", snapshot: snapshot, columns: []scalarProjection{p}}
	statement, args := projectionCoverageQuery(probe)
	if !strings.Contains(statement, "read_parquet") || len(args) != 1 || args[0] != snapshot.projectionArtifact.Location {
		t.Fatal("wrong preflight", statement, args)
	}
	var missing int64
	if err := db.QueryRow(statement, file).Scan(&missing); err != nil || missing != 1 {
		t.Fatal("incomplete population promoted", missing, err)
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{"x": p.Fields[0], "n": p.Fields[1]}}}}
	plan := QueryPlan{Collection: "c", Output: "left", Mode: "sum", SumField: "n", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}}}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": snapshot}, projectedReady: map[string]bool{"left": false}}
	for _, validate := range []bool{false, true} {
		col := cat.Collections["c"]
		col.ValidateTypes = validate
		cat.Collections["c"] = col
		q, err := compileLakeQuery(cut, cat, plan, QueryLimits{10, 4096})
		if err != nil || q.arrayArtifactProjected {
			t.Fatal("partial coverage did not fall back", err)
		}
		scan := regexp.MustCompile(`iceberg_scan\(\$[0-9]+,snapshot_from_id:=\$[0-9]+\)`)
		q.text = scan.ReplaceAllString(q.text, source)
		for i := range q.checks {
			q.checks[i].text = scan.ReplaceAllString(q.checks[i].text, source)
			bound, err := bindQueryStatement(q.checks[i].text, q.checks[i].args)
			if err != nil {
				t.Fatal(err)
			}
			q.checks[i].text, q.checks[i].args = bound.text, bound.args
		}
		out, err := executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{10, 4096})
		if cleanupErr := q.cleanupStages(db); cleanupErr != nil {
			t.Fatal(cleanupErr)
		}
		if validate {
			if !errors.Is(err, ErrQuerySchemaChanged) || out.Complete {
				t.Fatal("drift hidden by artifact fallback", out, err)
			}
		} else if err != nil || !out.Complete || out.Count != 1 || out.Sum == nil || *out.Sum != "7" {
			t.Fatal("fallback lost rows", out, err)
		}
	}
	for _, damage := range []string{
		`UPDATE damaged_source SET p_0001_h='invalid' WHERE record_id='0'`,
		`UPDATE damaged_source SET p_0001='{}' WHERE record_id='0'`,
		`UPDATE damaged_source SET revision=99 WHERE record_id='0'`,
	} {
		if _, err := db.Exec("CREATE OR REPLACE TEMP TABLE damaged_source AS SELECT * FROM " + source); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(damage); err != nil {
			t.Fatal(err)
		}
		output := filepath.Join(t.TempDir(), "must-not-publish.parquet")
		if _, err := writeTypedArtifact(ctx, db, "damaged_source", nil, output, []scalarProjection{p}); !errors.Is(err, ErrEvidence) {
			t.Fatal("corruption re-signed", err)
		}
		if _, err := os.Stat(output); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("output written before validation", err)
		}
	}
	// Even an internally consistent old hash cannot certify a changed shape.
	if _, err := db.Exec(`UPDATE damaged_source SET p_0001='{"a":[{"x":17}]}',p_0001_s=4`); err != nil {
		t.Fatal(err)
	}
	q := querySQL{}
	if _, err := db.Exec("UPDATE damaged_source SET p_0001_h="+q.projectionProof(p, ""), q.args...); err != nil {
		t.Fatal(err)
	}
	if _, err := writeTypedArtifact(ctx, db, "damaged_source", nil, filepath.Join(t.TempDir(), "shape.parquet"), []scalarProjection{p}); !errors.Is(err, ErrEvidence) {
		t.Fatal("shape drift certified", err)
	}
	var stages int64
	if err := db.QueryRow(`SELECT count(*) FROM duckdb_tables() WHERE temporary AND starts_with(table_name,'lake_projection_artifact_stage_')`).Scan(&stages); err != nil || stages != 0 {
		t.Fatal("builder leaked stages", stages, err)
	}
}

func TestTypedArrayArtifactExecution(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	p := scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{
		{Path: []string{"n"}, Type: "integer"},
		{Path: []string{"category"}, Type: "string"},
		{Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		{Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
		{Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"y"}, Type: "string"},
	}}
	raws := []string{
		` {"n":9007199254740993,"category":"red","a":[{"x":"yes","active":true,"children":[{"y":"goal"},{"y":"goal"}]},{"x":"yes","active":true,"children":[{"y":"goal"}]}]} `,
		`{"n":7,"category":"blue","a":[{"x":"yes","active":false,"children":[{"y":"goal"}]},{"x":"no","active":true,"children":[{"y":"goal"}]}]}`,
		`{"n":11,"category":"red","a":[{"x":"yes","active":true,"children":[{"y":"other"}]},{"x":"no","active":true,"children":[{"y":"goal"}]}]}`,
		`{"n":13,"a":[null,{}, {"x":null,"active":true,"children":[null,{}]}]}`,
		`{"n":17,"a":[]}`, `{"n":19,"a":null}`, `{"n":23}`,
	}
	old, oldFile, oldSource := typedArrayFixture(t, db, p, raws, 1, "c")
	updated := append([]string(nil), raws...)
	updated[0] = `{"n":5,"category":"blue","a":[{"x":"yes","active":true,"children":[{"y":"goal"}]}]}`
	updated[2] = "" // explicit tombstone, not an absent row
	current, currentFile, currentSource := typedArrayFixture(t, db, p, updated, 2, "c")
	fields := map[string]QueryField{}
	for i, name := range []string{"n", "category", "x", "active", "y"} {
		fields[name] = p.Fields[i]
	}
	// Persisted and hydrated metadata can encode empty ancestry differently.
	// Field identity must not depend on JSON's null versus [] serialization.
	for _, name := range []string{"x", "active"} {
		f := fields[name]
		f.Nested = [][]string{}
		fields[name] = f
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: fields, ValidateTypes: true}}}
	run := func(snapshot TableSnapshot, file, source string, plan QueryPlan) (QueryResult, error) {
		t.Helper()
		cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": snapshot}, projectedReady: map[string]bool{"left": true, "n0": true}}
		q, err := compileLakeQuery(cut, cat, plan, QueryLimits{20, 65536})
		if err != nil {
			t.Fatal("compile", err)
		}
		if !q.arrayArtifactProjected || q.strategy != "pinned_typed_array_artifact" {
			t.Fatal("typed array not selected", q.strategy)
		}
		for _, forbidden := range []string{"json_extract", "AS JSON[]", "lake_query_contract"} {
			if strings.Contains(q.text, forbidden) {
				t.Fatal("query reparses arrays", forbidden)
			}
		}
		if plan.Mode != "records" && (strings.Contains(q.text, "raw_bytes") || strings.Contains(q.text, "iceberg_scan")) {
			t.Fatal("aggregate reads raw source")
		}
		q.text = strings.ReplaceAll(q.text, "iceberg_scan($1,snapshot_from_id:=$2)", source)
		// Bind only the placeholders remaining after local raw transport substitution.
		for i, a := range q.args {
			if a == snapshot.projectionArtifact.Location {
				q.args[i] = file
			}
		}
		bound, err := bindQueryStatement(q.text, q.args)
		if err != nil {
			t.Fatal(err)
		}
		q.text, q.args = bound.text, bound.args
		return executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{20, 65536})
	}
	for _, tc := range []struct {
		n   int64
		sum string
	}{{1, "11"}, {2, "9007199254740993"}} {
		plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "sum", SumField: "n", GroupBy: []string{"category"}, ArrayMatches: queryspec.MatchCount(tc.n), Predicates: []QueryPredicate{
			{Side: "c", Field: "x", Op: "eq", Value: []byte(`"yes"`)}, {Side: "c", Field: "active", Op: "eq", Value: []byte(`true`)},
		}}
		out, err := run(old, oldFile, oldSource, plan)
		if err != nil || !out.Complete || out.Count != 1 || out.Sum == nil || *out.Sum != tc.sum || len(out.Groups) != 1 || out.Groups[0].Count != 1 {
			t.Fatalf("array_matches=%d: %+v %v", tc.n, out, err)
		}
	}
	for _, version := range []struct {
		snapshot     TableSnapshot
		file, source string
		count        int64
		sum          string
		raws         []string
	}{
		{old, oldFile, oldSource, 2, "9007199254741004", raws},
		{current, currentFile, currentSource, 1, "5", updated},
		{old, oldFile, oldSource, 2, "9007199254741004", raws},
	} {
		for _, nested := range []bool{false, true} {
			for _, mode := range []string{"count", "sum", "records"} {
				plan := QueryPlan{Collection: "c", Output: "left", Mode: mode, Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}, {Side: "left", Field: "active", Op: "eq", Value: []byte(`true`)}}}
				wantCount, wantSum := version.count, version.sum
				if nested {
					plan.Predicates = append(plan.Predicates, QueryPredicate{Side: "left", Field: "y", Op: "eq", Value: []byte(`"goal"`)})
					wantCount = 1
					if version.snapshot.SnapshotID == 1 {
						wantSum = "9007199254740993"
					}
				}
				if mode == "sum" {
					plan.SumField = "n"
				}
				out, err := run(version.snapshot, version.file, version.source, plan)
				if err != nil || !out.Complete || out.Count != wantCount || mode == "sum" && (out.Sum == nil || *out.Sum != wantSum) {
					t.Fatalf("revision=%d nested=%t mode=%s result=%+v error=%v", version.snapshot.SnapshotID, nested, mode, out, err)
				}
				for _, record := range out.Records {
					if record.ID == "0" && record.Raw != version.raws[0] || record.ID == "2" && record.Raw != version.raws[2] || record.ID != "0" && record.ID != "2" {
						t.Fatal("wrong original record", record)
					}
				}
			}
		}
	}
	// Missing/null predicates on members must not collapse into each other.
	for _, op := range []string{queryspec.OpNull, queryspec.OpMissing} {
		out, err := run(old, oldFile, oldSource, QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: op}}})
		if err != nil || !out.Complete || out.Count != 1 {
			t.Fatal(op, out, err)
		}
	}
	// Persisted ancestor ordinals and native physical types, not compact JSON.
	var ancestor, child int64
	if err := db.QueryRow(`SELECT p_0001_t.a0.items[2].ordinal,p_0001_t.a0.items[1].a0.items[2].ordinal FROM read_parquet(?) WHERE record_id='0'`, oldFile).Scan(&ancestor, &child); err != nil || ancestor != 1 || child != 1 {
		t.Fatal(ancestor, child, err)
	}
	var rawColumns int
	if err := db.QueryRow(`SELECT count(*) FROM parquet_schema(?) WHERE name IN ('raw_bytes','profile_json','p_0001')`, oldFile).Scan(&rawColumns); err != nil || rawColumns != 0 {
		t.Fatal("JSON in typed file", rawColumns, err)
	}
	// Compound array keys across one edge, then a second collection join. The
	// split-ancestor rows must not acquire a match through independent witnesses.
	peer, peerFile, _ := typedArrayFixture(t, db, p, []string{`{"category":"red","a":[{"x":"yes","children":[{"y":"goal"}]}]}`}, 1, "peer")
	group, groupFile, _ := typedArrayFixture(t, db, p, []string{`{"category":"red"}`}, 1, "group")
	joinCat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{}, Relations: map[string]QueryRelation{
		"members": {Left: "c", Right: "peer", KeyMode: schemacatalog.ElementTupleV1, Pairs: []QueryPair{{Left: "x", Right: "x"}, {Left: "y", Right: "y"}}},
		"groups":  {Left: "peer", Right: "group", Pairs: []QueryPair{{Left: "category", Right: "category"}}},
	}}
	for _, col := range []string{"c", "peer", "group"} {
		joinCat.Collections[col] = QueryCollection{Fields: fields, ValidateTypes: true}
	}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": old, "peer": peer, "group": group}, projectedReady: map[string]bool{"n0": true, "n1": true, "n2": true}}
	for _, mode := range []string{"count", "sum"} {
		for _, grouped := range []bool{false, true} {
			plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Relations: []string{"members", "groups"}, Mode: mode, Predicates: []QueryPredicate{{Side: "c", Field: "active", Op: "eq", Value: []byte(`true`)}}}
			if mode == "sum" {
				plan.SumField = "n"
			}
			if grouped {
				plan.GroupBy = []string{"category"}
			}
			q, err := compileLakeQuery(cut, joinCat, plan, QueryLimits{20, 65536})
			if err != nil {
				t.Fatal(err)
			}
			if strings.Count(q.text, "FROM n0_base ") != 1 || strings.Contains(q.text, "JOIN unique_ids") || strings.Contains(q.text, "group_input AS MATERIALIZED") {
				t.Fatal("aggregate rescans or buffers parent rows", q.text)
			}
			if len(q.preparedArrays) != 3 || strings.Contains(q.text, "iceberg_scan") || strings.Contains(q.text, "json_extract") {
				t.Fatal("join bypassed typed sources", q.strategy)
			}
			locations := map[string]string{old.projectionArtifact.Location: oldFile, peer.projectionArtifact.Location: peerFile, group.projectionArtifact.Location: groupFile}
			for i, arg := range q.args {
				if s, ok := arg.(string); ok {
					if file, ok := locations[s]; ok {
						q.args[i] = file
					}
				}
			}
			out, err := executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{20, 65536})
			if err != nil || !out.Complete {
				t.Fatal("compound multi-join", out, err)
			}
			if grouped {
				if len(out.Groups) != 1 || out.Groups[0].Count != 1 || string(out.Groups[0].Keys[0].Value) != `"red"` || mode == "sum" && (out.Groups[0].Sum == nil || *out.Groups[0].Sum != "9007199254740993") {
					t.Fatal("grouped join", out)
				}
			} else if out.Count != 1 || mode == "sum" && (out.Sum == nil || *out.Sum != "9007199254740993") {
				t.Fatal("join", out)
			}
		}
	}
	// A post-preflight edit must fail the ordinary execution guard.
	for _, damage := range []string{
		`UPDATE damaged SET p_0001_t=struct_update(p_0001_t,f0_v:=123) WHERE record_id='0'`,
		`UPDATE damaged SET p_0001_t=struct_update(p_0001_t,a0:=struct_pack(s:=4,items:=list_slice(p_0001_t.a0.items,1,1))) WHERE record_id='0'`,
		`DELETE FROM damaged WHERE record_id='0'`,
		`INSERT INTO damaged SELECT * FROM damaged WHERE record_id='0'`,
		`UPDATE damaged SET revision=999 WHERE record_id='0'`,
	} {
		if _, err := db.Exec(`CREATE OR REPLACE TEMP TABLE damaged AS SELECT * FROM read_parquet(?)`, oldFile); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(damage); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "damaged.parquet")
		if _, err := db.Exec("COPY damaged TO '" + file + "' (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		out, err := run(old, file, oldSource, QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: []byte(`"yes"`)}}})
		if !errors.Is(err, ErrQueryCoverage) || out.Complete {
			t.Fatal("corruption accepted", damage, out, err)
		}
	}
}
