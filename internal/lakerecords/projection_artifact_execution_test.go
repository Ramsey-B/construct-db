package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestPublishedUnrestrictedTypedAggregateStreamsUniqueParents(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	snapshot, _, source := projectionExecutionFixture(t, db, layout, []string{`{"n":9007199254740993}`, `{"n":7}`, ""}, 1, "c")
	var evidence projectionFieldEvidence
	file := filepath.Join(t.TempDir(), "verified.parquet")
	if _, err := writeScalarArtifact(ctx, db, source, nil, file, layout, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Fields: &evidence}); err != nil {
		t.Fatal(err)
	}
	var err error
	snapshot.fieldContracts, err = admitProjectionFieldContracts(*snapshot.projectionArtifact, layout, &evidence)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.publication, err = queryspec.NewPreparedPublication(*snapshot.projectionArtifact, layout, "t", "c")
	if err != nil {
		t.Fatal(err)
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{"n": layout[0].Field()}}}}
	plan := QueryPlan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "sum", SumField: "n"}
	limits := QueryLimits{10, 4096}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": snapshot}, projectedReady: map[string]bool{"n0": true}}
	q, err := compileLakeQuery(cut, cat, plan, limits)
	if err != nil || strings.Contains(q.text, "matching_ids") || strings.Contains(q.text, "raw_bytes") {
		t.Fatal("proved aggregate should stream the typed values", err)
	}
	for i, arg := range q.args {
		if arg == snapshot.projectionArtifact.Location {
			q.args[i] = file
		}
	}
	result, err := executeLakeQuery(ctx, db, q, cut, plan, limits)
	if err != nil || !result.Complete || result.Count != 2 || result.Sum == nil || *result.Sum != "9007199254741000" {
		t.Fatal("wrong exact aggregate", result, err)
	}
	snapshot.publication = nil
	cut.tables["c"] = snapshot
	q, err = compileLakeQuery(cut, cat, plan, limits)
	if err != nil || !strings.Contains(q.text, "matching_ids") || !strings.Contains(q.text, "count(DISTINCT record_id)") {
		t.Fatal("a cut without publication proof must keep identity and matching guards", err)
	}
}

// This exercises the production projection stager, physical Parquet writer,
// preflight SQL and aggregate compiler. Local files substitute only for object
// transport; it is not an HTTP/Iceberg publication or retention qualification.
func TestScalarArtifactPreparedExecutionAcrossMutations(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	layout := []scalarProjection{
		{Alias: "p_0001", Path: []string{"n"}, Type: "integer"},
		{Alias: "p_0002", Path: []string{"category"}, Type: "string"},
		{Alias: "p_0003", Path: []string{"optional"}, Type: "string"},
	}
	makeMutation := func(id, raw string, revision int64, deleted bool) Mutation {
		return Mutation{Key: jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, RecordID: id},
			OperationID: fmt.Sprintf("%s-%d", id, revision), ExpectedRevision: revision - 1, Raw: []byte(raw), Delete: deleted}
	}
	build := func(snapshot int64, mutations []Mutation) (TableSnapshot, string) {
		t.Helper()
		if _, err := db.Exec(`DROP TABLE IF EXISTS lake_batch_projected; DROP TABLE IF EXISTS lake_projection_values; DROP TABLE IF EXISTS lake_batch_input; CREATE TEMP TABLE lake_batch_input AS SELECT * FROM input WHERE FALSE`); err != nil {
			t.Fatal(err)
		}
		summaries := map[string]jsonprofile.Summary{}
		for _, m := range mutations {
			var profile []byte
			if !m.Delete {
				p, err := jsonprofile.New(jsonprofile.Source{Collection: m.Key.Collection, Slice: m.Key.RecordID, Snapshot: fmt.Sprint(m.ExpectedRevision + 1)}, jsonprofile.DefaultLimits())
				if err != nil {
					t.Fatal(err)
				}
				if err = p.Observe(m.Raw); err != nil {
					t.Fatal(err)
				}
				summaries[m.Key.RecordID] = p.Summary()
				profile, _ = json.Marshal(p.Summary())
			}
			if _, err := db.Exec(`INSERT INTO lake_batch_input(tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete) VALUES ('t','c',?,?,?,?,encode(?),sha256(encode(?)),?,false)`,
				m.Key.RecordID, m.ExpectedRevision+1, m.OperationID, m.Delete, string(m.Raw), string(m.Raw), profile); err != nil {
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
		file := filepath.Join(t.TempDir(), "prepared's.parquet")
		rows, err := writeScalarArtifact(ctx, db, stage, nil, file, layout)
		if err != nil || rows != int64(len(mutations)) {
			t.Fatal("artifact population", rows, err)
		}
		var rawColumns int
		if err = db.QueryRow(`SELECT count(*) FROM parquet_schema(?) WHERE name IN ('raw_bytes','profile_json')`, file).Scan(&rawColumns); err != nil || rawColumns != 0 {
			t.Fatal("raw payload entered prepared file", rawColumns, err)
		}
		return TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: snapshot,
			MetadataLocation: "s3://bucket/raw/metadata/not-accessible.metadata.json", projections: layout,
			projectionArtifact: &projectionArtifact{Version: projectionArtifactVersion, TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: snapshot,
				Location: fmt.Sprintf("s3://bucket/prepared/%d.parquet", snapshot), LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: rows}}, file
	}
	old, oldFile := build(1, []Mutation{
		makeMutation("a", `{"n":9007199254740993,"category":"red","padding":"not projected"}`, 1, false),
		makeMutation("b", `{"n":7,"category":"blue","optional":null}`, 1, false),
	})
	current, currentFile := build(2, []Mutation{
		makeMutation("a", `{"n":11,"category":"blue","optional":"present"}`, 2, false),
		makeMutation("b", "", 2, true),
	})
	var missing, nulls, values, tombstones int
	if err := db.QueryRow(`SELECT count(*) FILTER(WHERE p_0003_s=1),count(*) FILTER(WHERE p_0003_s=2) FROM read_parquet(?)`, oldFile).Scan(&missing, &nulls); err != nil || missing != 1 || nulls != 1 {
		t.Fatal("missing/null states collapsed", missing, nulls, err)
	}
	if err := db.QueryRow(`SELECT count(*) FILTER(WHERE p_0003_s=4),count(*) FILTER(WHERE deleted AND p_0003_s IS NULL AND p_0003 IS NULL AND p_0003_h IS NULL) FROM read_parquet(?)`, currentFile).Scan(&values, &tombstones); err != nil || values != 1 || tombstones != 1 {
		t.Fatal("replacement/delete states changed", values, tombstones, err)
	}
	cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{
		"n": layout[0].Field(), "category": layout[1].Field(), "optional": layout[2].Field(),
	}}}}
	run := func(snapshot TableSnapshot, file string, mode string, grouped bool) (QueryResult, error) {
		t.Helper()
		probe := projectionProbe{side: "left", snapshot: snapshot, columns: layout[:2]}
		statement, args := projectionCoverageQuery(probe)
		if !strings.Contains(statement, "read_parquet(?)") || len(args) != 1 || args[0] != snapshot.projectionArtifact.Location {
			t.Fatal("preflight did not use the exact artifact", statement, args)
		}
		var missing int
		if err := db.QueryRow(statement, file).Scan(&missing); err != nil || missing != 0 {
			t.Fatal("coverage", missing, err)
		}
		cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": snapshot}, projectedReady: map[string]bool{"left": true}}
		plan := QueryPlan{Collection: "c", Output: "left", Mode: mode, Predicates: []QueryPredicate{{Side: "left", Field: "n", Op: queryspec.OpNotNull}}}
		if mode == "sum" {
			plan.SumField = "n"
		}
		if grouped {
			plan.GroupBy = []string{"category"}
		}
		q, err := compileLakeQuery(cut, cat, plan, QueryLimits{10, 4096})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(q.text, "iceberg_scan") || strings.Contains(q.text, "raw_bytes") {
			t.Fatal("covered aggregate depends on raw source", q.text)
		}
		localize := func(args []any) {
			for i, arg := range args {
				if arg == snapshot.projectionArtifact.Location {
					args[i] = file
				}
			}
		}
		localize(q.args)
		for i := range q.checks {
			if strings.Contains(q.checks[i].text, "iceberg_scan") || strings.Contains(q.checks[i].text, "raw_bytes") {
				t.Fatal("covered guard depends on raw source")
			}
			localize(q.checks[i].args)
		}
		return executeLakeQuery(ctx, db, q, cut, plan, QueryLimits{10, 4096})
	}
	for _, tc := range []struct {
		snapshot TableSnapshot
		file     string
		count    int64
		sum      string
		groups   int
	}{{old, oldFile, 2, "9007199254741000", 2}, {current, currentFile, 1, "11", 1}, {old, oldFile, 2, "9007199254741000", 2}} {
		for _, mode := range []string{"count", "sum"} {
			out, err := run(tc.snapshot, tc.file, mode, false)
			if err != nil || !out.Complete || out.Count != tc.count || mode == "sum" && (out.Sum == nil || *out.Sum != tc.sum) {
				t.Fatal("wrong prepared answer", mode, out, err)
			}
		}
		for _, mode := range []string{"count", "sum"} {
			out, err := run(tc.snapshot, tc.file, mode, true)
			if err != nil || !out.Complete || len(out.Groups) != tc.groups {
				t.Fatal("wrong grouped answer", mode, out, err)
			}
			want := map[string]string{`"red"`: "9007199254740993", `"blue"`: "7"}
			if tc.snapshot.SnapshotID == 2 {
				want = map[string]string{`"blue"`: "11"}
			}
			for _, g := range out.Groups {
				if len(g.Keys) != 1 || g.Keys[0].Type != "string" || g.Keys[0].State != "value" || g.Count != 1 {
					t.Fatal("incorrect group identity/count", g)
				}
				expected, ok := want[string(g.Keys[0].Value)]
				if !ok || mode == "sum" && (g.Sum == nil || *g.Sum != expected) {
					t.Fatal("incorrect grouped values", g)
				}
				delete(want, string(g.Keys[0].Value))
			}
			if len(want) != 0 {
				t.Fatal("missing groups", want)
			}
		}
	}
	// Tampering can pass a state-only preflight; normal execution must still
	// reject a changed value, missing row, duplicate identity or wrong revision.
	for _, mutation := range []string{
		"UPDATE damaged SET p_0001=123 WHERE record_id='a'",
		"DELETE FROM damaged WHERE record_id='a'",
		"INSERT INTO damaged SELECT * FROM damaged WHERE record_id='a'",
		"UPDATE damaged SET revision=999 WHERE record_id='a'",
	} {
		if _, err := db.Exec("CREATE OR REPLACE TEMP TABLE damaged AS SELECT * FROM read_parquet(?)", oldFile); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(mutation); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "damaged.parquet")
		// Deliberately bypass the publisher to model post-publication damage.
		// The writer now rejects several of these inputs before emitting a file.
		if _, err := db.Exec("COPY damaged TO " + bulkSQLLiteral(file) + " (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		if out, err := run(old, file, "count", false); !errors.Is(err, ErrQueryCoverage) || out.Complete {
			t.Fatal("corrupt prepared data accepted", mutation, out, err)
		}
	}
	if _, err := db.Exec(`CREATE OR REPLACE TEMP TABLE partial AS SELECT * FROM read_parquet(?)`, oldFile); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE partial SET p_0001_s=0,p_0001=NULL,p_0001_h=NULL WHERE record_id='a'`); err != nil {
		t.Fatal(err)
	}
	partialFile := filepath.Join(t.TempDir(), "partial.parquet")
	if _, err := db.Exec("COPY partial TO " + bulkSQLLiteral(partialFile) + " (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	statement, _ := projectionCoverageQuery(projectionProbe{snapshot: old, columns: layout[:1]})
	if err := db.QueryRow(statement, partialFile).Scan(&missing); err != nil || missing != 1 {
		t.Fatal("partial population promoted to ready", missing, err)
	}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": old}, projectedReady: map[string]bool{"left": false}}
	plan := QueryPlan{Collection: "c", Output: "left", Mode: "sum", SumField: "n"}
	q, err := compileLakeQuery(cut, cat, plan, QueryLimits{10, 4096})
	if err != nil || q.strategy == "pinned_typed_scalar_artifact" || !strings.Contains(q.text, "raw_bytes") {
		t.Fatal("partial coverage lost raw fallback", q.strategy, err)
	}
}

func TestProjectionPreflightSourceBinding(t *testing.T) {
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	snapshot := TableSnapshot{TableUUID: "source", SnapshotID: 7, MetadataLocation: "s3://bucket/raw/metadata/v7.metadata.json", projections: layout}
	snapshot.projectionArtifact = &projectionArtifact{Version: projectionArtifactVersion, TableUUID: "source", SnapshotID: 7,
		Location: "s3://bucket/prepared/file.parquet", LayoutHash: queryspec.ScalarLayoutHash(layout), RowCount: 3}
	probe := projectionProbe{snapshot: snapshot, columns: layout}
	statement, args := projectionCoverageQuery(probe)
	if !strings.Contains(statement, "read_parquet(?)") || len(args) != 1 {
		t.Fatal(statement, args)
	}
	probe.snapshot.SnapshotID++
	statement, args = projectionCoverageQuery(probe)
	if !strings.Contains(statement, "iceberg_scan") || len(args) != 2 || args[1] != int64(8) {
		t.Fatal("stale artifact used", statement, args)
	}
	probe.snapshot = snapshot
	probe.columns = []scalarProjection{subtreeLayout(t)}
	statement, _ = projectionCoverageQuery(probe)
	if !strings.Contains(statement, "iceberg_scan") {
		t.Fatal("compact array incorrectly routed to scalar file")
	}
}
