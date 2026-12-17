package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestProjectionUnitSourceBackfillsRawImmutableUnit(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	if _, err := db.Exec(`CREATE TEMP TABLE raw_backfill(
tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,operation_id VARCHAR,deleted BOOLEAN,
raw_bytes BLOB,content_hash VARCHAR,profile_json BLOB,projection_complete BOOLEAN)`); err != nil {
		t.Fatal(err)
	}
	insert := func(id, raw string, complete bool) {
		t.Helper()
		p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: id, Snapshot: "1"}, jsonprofile.DefaultLimits())
		if err != nil || p.Observe([]byte(raw)) != nil {
			t.Fatal(err)
		}
		summary := p.Summary()
		if !complete {
			summary.Complete = false
			summary.Reasons = []string{"duplicate_object_keys"}
		}
		profile, _ := json.Marshal(summary)
		if _, err = db.Exec(`INSERT INTO raw_backfill VALUES ('t','c',?,1,'op',false,encode(?),sha256(encode(?)),?,false)`, id, raw, raw, profile); err != nil {
			t.Fatal(err)
		}
	}
	insert("ready", `{"n":7,"a":[{"x":"yes"}],"secret":"must-not-copy"}`, true)
	insert("fallback", `{"n":11,"a":[{"x":"yes"}]}`, false)

	group := subtreeLayout(t)
	scalar := scalarProjection{Alias: "p_0002", Path: []string{"n"}, Type: "integer"}
	source, args, cleanup, err := projectionUnitSource(ctx, db, "raw_backfill", nil, []scalarProjection{group, scalar})
	if err != nil || cleanup == nil || len(args) == 0 {
		t.Fatal("raw source did not select bounded backfill", len(args), cleanup != nil, err)
	}
	file := filepath.Join(t.TempDir(), "backfilled.parquet")
	rows, err := writeTypedArtifact(ctx, db, source, args, file, []scalarProjection{group, scalar})
	if err != nil || rows != 2 {
		t.Fatal("typed backfill", rows, err)
	}
	if err = cleanup(); err != nil {
		t.Fatal(err)
	}
	var groupState, scalarState int
	var value int64
	var typed any
	if err = db.QueryRow(`SELECT p_0001_s,p_0002_s,p_0002,p_0001_t FROM read_parquet(?) WHERE record_id='ready'`, file).Scan(&groupState, &scalarState, &value, &typed); err != nil || groupState != 4 || scalarState != 4 || value != 7 || typed == nil {
		t.Fatal("complete row was not backfilled", groupState, scalarState, value, typed, err)
	}
	if err = db.QueryRow(`SELECT p_0001_s,p_0002_s FROM read_parquet(?) WHERE record_id='fallback'`, file).Scan(&groupState, &scalarState); err != nil || groupState != 0 || scalarState != 0 {
		t.Fatal("incomplete evidence was upgraded", groupState, scalarState, err)
	}
	var forbidden int
	if err = db.QueryRow(`SELECT count(*) FROM parquet_schema(?) WHERE name IN ('raw_bytes','profile_json','secret')`, file).Scan(&forbidden); err != nil || forbidden != 0 {
		t.Fatal("raw/unselected payload copied", forbidden, err)
	}
}

func TestScalarBackfillConverterStates(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	for i, test := range []struct {
		raw      string
		complete bool
		state    int64
		value    int64
	}{
		{`{}`, true, 1, 0}, {`{"n":null}`, true, 2, 0},
		{`{"n":9007199254740993}`, true, 4, 9007199254740993},
		{`{"n":-9223372036854775808}`, true, 4, -9223372036854775808},
		{`{"n":9223372036854775807}`, true, 4, 9223372036854775807},
		{`{"n":9223372036854775808}`, true, 3, 0},
		{`{"n":1.0}`, true, 3, 0}, {`{"n":1e0}`, true, 3, 0},
		{`{"n":"1"}`, true, 3, 0}, {`{"n":true}`, true, 3, 0},
		{`{"n":7}`, false, 0, 0},
	} {
		p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "id", Snapshot: "1"}, jsonprofile.DefaultLimits())
		if err != nil || p.Observe([]byte(test.raw)) != nil {
			t.Fatal(err)
		}
		summary := p.Summary()
		summary.Complete = test.complete
		wire, _ := json.Marshal(summary)
		input := `(SELECT 't' tenant_id,'c' collection_id,'id' record_id,1::BIGINT revision,'op' operation_id,false deleted,encode(?) raw_bytes,sha256(encode(?)) content_hash,?::BLOB profile_json,false projection_complete)`
		source, args, clean, err := projectionBackfillSource(ctx, db, input, []any{test.raw, test.raw, wire}, layout)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), fmt.Sprintf("%d.parquet", i))
		_, err = writeScalarArtifact(ctx, db, source, args, path, layout)
		cleanupErr := clean()
		if err != nil || cleanupErr != nil {
			t.Fatal(err, cleanupErr)
		}
		var state int64
		var value sql.NullInt64
		if err = db.QueryRow("SELECT p_0001_s,p_0001 FROM read_parquet(?)", path).Scan(&state, &value); err != nil {
			t.Fatal(err)
		}
		if state != test.state || value.Valid != (state == 4) || value.Valid && value.Int64 != test.value {
			t.Fatalf("%s: state=%d value=%v", test.raw, state, value)
		}
	}
}
