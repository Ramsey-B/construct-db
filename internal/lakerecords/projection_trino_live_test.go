package lakerecords

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Interoperability prerequisite, NOT protected foreground query qualification.
// The real production stager/writer creates Parquet; Trino registers those exact
// objects and checks typed values, ordinals and existing proofs without a CTAS.
// The established disposable trino-summary warehouse must already exist.
func TestProjectionArtifactTrinoInterop(t *testing.T) {
	endpoint, objects := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), os.Getenv("TRINO_SUMMARY_TEST_OBJECTS")
	if endpoint == "" || objects == "" {
		t.Skip("requires capped local Trino/MinIO warehouse")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(s string) trino.Result {
		t.Helper()
		r, e := c.Query(ctx, s)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	db := stageTestDB(t)
	db.SetMaxOpenConns(1)
	if dir := os.Getenv("LAKE_EXTENSION_DIRECTORY"); dir != "" {
		if _, err = db.Exec("SET extension_directory=" + bulkSQLLiteral(dir)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.Exec("LOAD httpfs; SET s3_region='us-east-1'; SET s3_url_style='path'; SET s3_use_ssl=false; SET s3_access_key_id='count-task-test'; SET s3_secret_access_key='count-task-local-test'; SET s3_endpoint=" + bulkSQLLiteral(strings.TrimPrefix(objects, "http://"))); err != nil {
		t.Fatal(err)
	}
	p := queryspec.Projection{Alias: "p_0001", Path: []string{}, Type: queryspec.CompactSubtreeProjection, Fields: []queryspec.Field{
		{Path: []string{"n"}, Type: "integer"},
		{Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		{Array: []string{"a"}, Nested: [][]string{{"children"}}, Path: []string{"y"}, Type: "string"},
	}}
	docs := []string{`{"n":9007199254740993,"a":[{"x":"yes","children":[{"y":"goal"},{"y":"goal"}]}]}`, `{"n":7,"a":[{"x":"yes","children":[{"y":"other"}]},{"x":"no","children":[{"y":"goal"}]}]}`, `{"n":null,"a":null}`, `{}`, `{"a":[]}`, `{"n":-9223372036854775808,"a":[{"x":"雪😀/<>\"\\\n\u0000\u001f","children":[{"y":null},{}]}]}`}
	var escapeDoc map[string]any
	if err = json.Unmarshal([]byte(docs[5]), &escapeDoc); err != nil {
		t.Fatal(err)
	}
	escapes := "雪😀/<>\"\\\n\x00\x1f literal \\uD83D\\uDE00 slash \\😀 " + string(rune(0x10000)) + string(rune(0x10ffff))
	for i := 0; i < 32; i++ {
		escapes += string(rune(i))
	}
	escapeDoc["n"] = int64(-9223372036854775808)
	escapeDoc["a"].([]any)[0].(map[string]any)["x"] = escapes
	wire, e := json.Marshal(escapeDoc)
	if e != nil {
		t.Fatal(e)
	}
	docs[5] = string(wire)
	// Compact JSON escapes HTML characters. The existing writer deliberately
	// falls back if that expands the raw document; padding keeps this positive
	// interop fixture covered without removing any difficult string characters.
	docs[5] += strings.Repeat(" ", 256)
	rawSnapshot, _, source := typedArrayFixture(t, db, p, docs, 1, "portable")
	schema := fmt.Sprintf("prepared_%d", time.Now().UnixNano())
	name := "lake." + schema + ".typed"
	query("CREATE SCHEMA lake." + schema)
	ddl, err := trino.ProjectionArtifactColumns(queryspec.TypedArtifactVersion, []queryspec.Projection{p})
	if err != nil {
		t.Fatal(err)
	}
	query("CREATE TABLE " + name + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
	t.Log("retained isolated interoperability fixture", schema)
	register := projectionInteropRegistrar(t, ctx, schema)
	var paths []string
	for i := 0; i < 3; i++ {
		prefix := "s3://trino-summary/" + schema + fmt.Sprintf("/unit%d", i)
		file := prefix + "/data.parquet"
		rows, e := writeTypedArtifact(ctx, db, "(SELECT * FROM "+source+fmt.Sprintf(" WHERE CAST(record_id AS BIGINT)%%2=%d)", i), nil, file, []scalarProjection{p})
		wantRows := int64(3)
		if i == 2 {
			wantRows = 0 // A fully deleted source unit still has an exact file receipt.
		}
		if e != nil || rows != wantRows {
			t.Fatal(rows, e)
		}
		register("typed", []string{file}, []int64{rows})
		paths = append(paths, file)
	}
	// Verify zero-copy registration via Iceberg's actual file inventory.
	files := query("SELECT file_path FROM lake." + schema + ".\"typed$files\" ORDER BY file_path")
	if len(files.Rows) != len(paths) {
		t.Fatal("wrong registered file count", files)
	}
	for i, file := range paths {
		if string(files.Rows[i][0]) != fmt.Sprintf("%q", file) {
			t.Fatal("file was copied or replaced", files)
		}
	}
	// Two catalog registrations share the same immutable files. Unregistering
	// one must leave all data and the other registration intact; never use DROP.
	query("CREATE TABLE lake." + schema + ".shared (" + ddl + ") WITH(format='PARQUET',format_version=2)")
	register("shared", paths, []int64{3, 3, 0})
	query("CALL lake.system.unregister_table(schema_name => '" + schema + "',table_name => 'shared')")
	if _, e := c.Query(ctx, "SELECT count(*) FROM lake."+schema+".shared"); e == nil {
		t.Fatal("unregistered table remained queryable")
	}
	// Isolated corruption probe: no current/historical answer uses this file.
	probe := "s3://trino-summary/" + schema + "/receipt-probe/data.parquet"
	if rows, e := writeTypedArtifact(ctx, db, "(SELECT * FROM "+source+" WHERE false)", nil, probe, []scalarProjection{p}); e != nil || rows != 0 {
		t.Fatal(rows, e)
	}
	query("CREATE TABLE lake." + schema + ".receipt_probe (" + ddl + ") WITH(format='PARQUET',format_version=2)")
	register("receipt_probe", []string{probe}, []int64{0})
	query("CALL lake.system.unregister_table(schema_name => '" + schema + "',table_name => 'receipt_probe')")
	proof, err := trino.ProjectionArtifactProof([]queryspec.Projection{p}, 0)
	if err != nil {
		t.Fatal(err)
	}
	proofs := query("SELECT count(*),count_if(p_0001_h IS DISTINCT FROM " + proof + ") FROM " + name)
	if len(proofs.Rows) != 1 || string(proofs.Rows[0][0]) != "6" || string(proofs.Rows[0][1]) != "0" {
		trinoJSON := strings.TrimSuffix(strings.TrimPrefix(proof, "lower(to_hex(sha256(to_utf8("), "))))")
		result := query("SELECT " + trinoJSON + " FROM " + name + " WHERE record_id='5'")
		q := querySQL{}
		duckJSON := strings.TrimSuffix(strings.TrimPrefix(q.typedProjectionProof(p), "sha256("), ")")
		var expected string
		if e := db.QueryRow("SELECT CAST("+duckJSON+" AS VARCHAR) FROM read_parquet('"+paths[1]+"') WHERE record_id='5'", q.args...).Scan(&expected); e != nil {
			t.Fatal(e)
		}
		t.Log("duck proof input", expected, "trino", string(result.Rows[0][0]))
		t.Fatal("cross-engine proof mismatch", proofs)
	}
	covered := query("SELECT count_if(p_0001_s=4) FROM " + name)
	if string(covered.Rows[0][0]) != "6" {
		t.Fatal("positive fixture must actually materialize every tested value", covered)
	}
	// Same-parent semantics: split witnesses must not match; duplicate matching
	// children must not double-count their parent. Exact BIGINT never uses floats.
	matched := query("SELECT count(*),CAST(sum(n) AS VARCHAR) FROM (SELECT DISTINCT record_id,p_0001_t.f0_v n FROM " + name + " CROSS JOIN UNNEST(p_0001_t.a0.items) AS a(ordinal,f1_v,f1_s,a0) CROSS JOIN UNNEST(a.a0.items) AS child(ordinal,f2_v,f2_s) WHERE a.f1_v='yes' AND child.f2_v='goal')")
	if len(matched.Rows) != 1 || string(matched.Rows[0][0]) != "1" || string(matched.Rows[0][1]) != `"9007199254740993"` {
		t.Fatal("correlation/exact integer mismatch", matched)
	}
	states := query("SELECT record_id,p_0001_t.a0.s,cardinality(p_0001_t.a0.items) FROM " + name + " WHERE record_id IN ('2','3','4') ORDER BY record_id")
	// Compare JSON scalar cells explicitly rather than normalizing nulls.
	want := [][]string{{`"2"`, "2", "null"}, {`"3"`, "1", "null"}, {`"4"`, "4", "0"}}
	if len(states.Rows) != len(want) {
		t.Fatal(states)
	}
	for i, row := range want {
		for j, v := range row {
			if string(states.Rows[i][j]) != v {
				t.Fatal("missing/null/empty mismatch", states)
			}
		}
	}
	t.Log("same three Parquet objects including empty unit; shared registration unregistered without deleting data; six exact typed proofs; correlated nested match; exact BIGINT; missing/null/empty preserved")
	// Now use the production logical-plan compiler. The raw relation deliberately
	// does not exist: covered aggregate SQL cannot accidentally rescan raw JSON.
	current := func() int64 {
		r := query("SELECT snapshot_id FROM lake." + schema + ".\"typed$history\" ORDER BY made_current_at DESC LIMIT 1")
		n, e := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
		if e != nil {
			t.Fatal(e)
		}
		return n
	}
	artifact := *rawSnapshot.projectionArtifact
	artifact.RowCount = int64(len(docs))
	cat := queryspec.Catalog{Tenant: "t", Collections: map[string]queryspec.Collection{"portable": {ValidateTypes: true, Fields: map[string]queryspec.Field{"n": p.Fields[0], "x": p.Fields[1], "y": p.Fields[2]}}}}
	prepared := &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "typed"}, SnapshotID: current(), Artifact: artifact, Layout: []queryspec.Projection{p}}
	in := trino.QueryInput{Catalog: cat, Sources: map[string]trino.QuerySource{"portable": {Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "raw_not_registered"}, SnapshotID: rawSnapshot.SnapshotID, TableUUID: rawSnapshot.TableUUID, Prepared: prepared}}}
	// Differently named tuple fields and another scalar edge exercise the same
	// production join-tree compiler, not a test-specific hand-written join.
	registerPeer := func(collection string, fields map[string]queryspec.Field, ordered []queryspec.Field, docs []string) {
		t.Helper()
		p := scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: ordered}
		snapshot, _, source := typedArrayFixture(t, db, p, docs, 1, collection)
		dir := "s3://trino-summary/" + schema + "/" + collection
		rows, e := writeTypedArtifact(ctx, db, source, nil, dir+"/data.parquet", []scalarProjection{p})
		if e != nil || rows != int64(len(docs)) {
			t.Fatal(rows, e)
		}
		ddl, e := trino.ProjectionArtifactColumns(queryspec.TypedArtifactVersion, []scalarProjection{p})
		if e != nil {
			t.Fatal(e)
		}
		table := "lake." + schema + "." + collection
		query("CREATE TABLE " + table + " (" + ddl + ") WITH(format='PARQUET',format_version=2)")
		register(collection, []string{dir + "/data.parquet"}, []int64{rows})
		r := query("SELECT snapshot_id FROM lake." + schema + ".\"" + collection + "$history\" ORDER BY made_current_at DESC LIMIT 1")
		id, e := strconv.ParseInt(string(r.Rows[0][0]), 10, 64)
		if e != nil {
			t.Fatal(e)
		}
		cat.Collections[collection] = queryspec.Collection{Fields: fields, ValidateTypes: true}
		in.Sources[collection] = trino.QuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: "absent_" + collection}, TableUUID: snapshot.TableUUID, SnapshotID: snapshot.SnapshotID, Prepared: &trino.PreparedQuerySource{Table: trino.TableName{Catalog: "lake", Schema: schema, Table: collection}, SnapshotID: id, Artifact: *snapshot.projectionArtifact, Layout: []scalarProjection{p}}}
	}
	label := queryspec.Field{Array: []string{"links"}, Path: []string{"label"}, Type: "string"}
	target := queryspec.Field{Array: []string{"links"}, Nested: [][]string{{"nested"}}, Path: []string{"target"}, Type: "string"}
	domain := queryspec.Field{Path: []string{"domain"}, Type: "string"}
	registerPeer("peer", map[string]queryspec.Field{"label": label, "target": target, "domain": domain}, []queryspec.Field{label, target, domain}, []string{`{"domain":"red","links":[{"label":"yes","nested":[{"target":"goal"}]}]}`})
	key := queryspec.Field{Path: []string{"key"}, Type: "string"}
	member := queryspec.Field{Array: []string{"members"}, Path: []string{}, Type: "string"}
	registerPeer("groups", map[string]queryspec.Field{"key": key, "member": member}, []queryspec.Field{key, member}, []string{`{"key":"red","members":[]}`})
	cat.Relations = map[string]queryspec.Relation{
		"members": {Left: "portable", Right: "peer", KeyMode: schemacatalog.ElementTupleV1, Pairs: []queryspec.Pair{{Left: "x", Right: "label"}, {Left: "y", Right: "target"}}},
		"groups":  {Left: "peer", Right: "groups", Pairs: []queryspec.Pair{{Left: "domain", Right: "key"}}},
	}
	in.Catalog = cat
	var last trino.QueryProgram
	for _, joined := range []bool{false, true} {
		for _, mode := range []string{"count", "sum"} {
			for _, grouped := range []bool{false, true} {
				plan := queryspec.Plan{Collection: "portable", Output: "left", Mode: mode, Predicates: []queryspec.Predicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(`"yes"`)}, {Side: "left", Field: "y", Op: "eq", Value: json.RawMessage(`"goal"`)}}}
				if mode == "sum" {
					plan.SumField = "n"
				}
				if grouped {
					plan.GroupBy = []string{"n"}
				}
				if joined {
					plan.Version = queryspec.JoinTreeV1
					plan.Output = "portable"
					plan.Relations = []string{"members", "groups"}
					plan.Predicates = nil
				}
				program, e := trino.CompileQuery(in, plan, queryspec.Limits{Rows: 10, Bytes: 4096})
				if e != nil {
					t.Fatal(e)
				}
				for _, phase := range [][]string{program.Integrity, program.Coverage, program.Contracts, program.Transforms} {
					for _, sql := range phase {
						r := query(sql)
						if len(r.Rows) != 1 || string(r.Rows[0][0]) != "0" {
							t.Log("failed guard SQL", sql)
							t.Fatal("prepared guard", r)
						}
					}
				}
				summary := query(program.Summary)
				payloadSQL, e := program.PayloadSQL(summary)
				if e != nil {
					t.Fatal(e)
				}
				var payload *trino.Result
				if payloadSQL != "" {
					r := query(payloadSQL)
					payload = &r
				}
				out, e := program.DecodeOutput(summary, payload)
				if e != nil {
					t.Fatal(e)
				}
				if grouped {
					if len(out.Groups) != 1 || out.Groups[0].Count != 1 || mode == "sum" && (out.Groups[0].Sum == nil || *out.Groups[0].Sum != "9007199254740993") {
						t.Fatal(out)
					}
				} else if out.Count != 1 || mode == "sum" && (out.Sum == nil || *out.Sum != "9007199254740993") {
					t.Fatal(out)
				}
				last = program
			}
		}
	}
	// A mutation invisible to the query predicate must still fail integrity.
	query("UPDATE " + name + " SET p_0001_h='corrupt' WHERE record_id='1'")
	// The previously compiled source remains pinned to the old table snapshot.
	old := query(last.Integrity[0])
	if string(old.Rows[0][0]) != "0" {
		t.Fatal("historical prepared guard changed", old)
	}
	prepared.SnapshotID = current()
	bad, e := trino.CompileQuery(in, queryspec.Plan{Collection: "portable", Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(`"yes"`)}, {Side: "left", Field: "y", Op: "eq", Value: json.RawMessage(`"goal"`)}}}, queryspec.Limits{Rows: 10, Bytes: 4096})
	if e != nil {
		t.Fatal(e)
	}
	damaged := query(bad.Integrity[0])
	if string(damaged.Rows[0][0]) == "0" {
		t.Fatal("corrupt nonmatching parent accepted", damaged)
	}
	// Legitimate uncovered state is not corruption, but may never be treated as
	// a complete prepared answer. Re-sign only this deliberate negative fixture.
	query("UPDATE " + name + " SET p_0001_s=0,p_0001_t=NULL WHERE record_id='1'")
	query("UPDATE " + name + " SET p_0001_h=" + proof + " WHERE record_id='1'")
	prepared.SnapshotID = current()
	coveragePlan := queryspec.Plan{Collection: "portable", Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(`"yes"`)}, {Side: "left", Field: "y", Op: "eq", Value: json.RawMessage(`"goal"`)}}}
	uncovered, e := trino.CompileQuery(in, coveragePlan, queryspec.Limits{Rows: 10, Bytes: 4096})
	if e != nil {
		t.Fatal(e)
	}
	valid := query(uncovered.Integrity[0])
	missing := query(uncovered.Coverage[0])
	if string(valid.Rows[0][0]) != "0" || string(missing.Rows[0][0]) != "1" {
		t.Fatal("uncovered state must require fallback", valid, missing)
	}
	query("INSERT INTO " + name + " SELECT * FROM " + name + " WHERE record_id='0'")
	prepared.SnapshotID = current()
	prepared.Artifact.RowCount = 7
	duplicate, e := trino.CompileQuery(in, coveragePlan, queryspec.Limits{Rows: 10, Bytes: 4096})
	if e != nil {
		t.Fatal(e)
	}
	invalid := query(duplicate.Integrity[0])
	if string(invalid.Rows[0][0]) == "0" {
		t.Fatal("duplicate parent accepted", invalid)
	}
	t.Log("production compiler: eight exact aggregate/grouped/compound three-collection join answers, historical guard stable, corrupt nonmatching parent rejected")
	t.Log("uncovered valid row requires fallback; duplicate parent rejected independently of row-count match")
}
