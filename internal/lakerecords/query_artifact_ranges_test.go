package lakerecords

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Preserve the old path-set oracle while production retains ID associations.
func (a *Admission) selectedProjectionFiles(ctx context.Context, s TableSnapshot, tenant, collection string, ids []string) ([]string, bool, error) {
	groups, ok, err := a.selectedProjectionFileGroups(ctx, s, tenant, collection, ids)
	var paths []string
	for _, group := range groups {
		paths = append(paths, group.location)
	}
	return paths, ok, err
}

// Real PostgreSQL directory/index test. Synthetic file metadata is not a
// bucket-backed query or ingestion throughput result.
func TestPublishedRangeDirectory(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("range-directory-%d", time.Now().UnixNano())}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	for _, files := range []int{16, 4096} {
		root := projectionArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: int64(files), Location: fmt.Sprintf("s3://bucket/%s/root-%d.parquet", a.namespace, files), LayoutHash: queryspec.ArtifactLayoutHash(queryspec.ScalarArtifactVersion, layout), FileCount: int64(files), RowCount: int64(files * 2)}
		root.FilesHash = queryspec.ArtifactFilesSeed(root)
		for i := 1; i <= files; i++ {
			root.FilesHash = queryspec.ArtifactFilesPrefix(root.FilesHash, queryspec.ArtifactFile{UnitID: fmt.Sprintf("%064x", i), UnitVersion: strings.Repeat("a", 64), Location: fmt.Sprintf("%s-%d", root.Location, i), RowCount: 2})
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,$6,$7,1,'current')`, a.namespace, scope, root.Location, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version,row_count,unit_validation_version,record_id_min,record_id_max,identity_range_version)
SELECT $1,$2,$3||'-'||i,$4,$5,$6,$7,1,'reclaim',lpad(to_hex(i),64,'0'),repeat('a',64),2,$8,lpad((i*100)::text,10,'0'),lpad((i*100+9)::text,10,'0'),$9 FROM generate_series(1,$10::int) i`, a.namespace, scope, root.Location, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash, projectionUnitValidationVersion, projectionIdentityRangeVersion, files); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count)
SELECT $1,$2,i,lpad(to_hex(i),64,'0'),repeat('a',64),$2||'-'||i,2 FROM generate_series(1,$3::int) i`, a.namespace, root.Location, files); err != nil {
			t.Fatal(err)
		}
		if err := a.validateProjectionFileCoverage(ctx, tx, scope, root); err != nil {
			t.Fatal(err)
		}
		if err := a.sealProjectionRecordIdentity(ctx, tx, root); err != nil {
			t.Fatal(err)
		}
		var version string
		if err := tx.QueryRowContext(ctx, `SELECT range_directory_version FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&version); err != nil || version != projectionRangeDirectoryVersion {
			t.Fatal(version, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		s := TableSnapshot{TableUUID: root.TableUUID, SnapshotID: root.SnapshotID, projections: layout, projectionArtifact: &root, rangeDirectory: true}
		s.publication, err = queryspec.NewPreparedPublication(root, layout, "t", "c")
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			ids  []string
			want []string
		}{
			{[]string{"0000000100", "0000000109", "0000000300"}, []string{root.Location + "-1", root.Location + "-3"}},
			{[]string{"0000000099", "0000000150", "zzzz"}, []string{root.Location + "-1"}},
			{[]string{}, []string{root.Location + "-1"}},
		} {
			paths, ok, err := a.selectedProjectionFiles(ctx, s, "t", "c", tc.ids)
			if err != nil || !ok || !reflect.DeepEqual(paths, tc.want) {
				t.Fatal(paths, ok, err, tc.want)
			}
		}
		for _, change := range []func(*TableSnapshot){
			func(s *TableSnapshot) { s.rangeDirectory = false },
			func(s *TableSnapshot) { s.publication = nil },
			func(s *TableSnapshot) { s.SnapshotID++ },
		} {
			bad := s
			change(&bad)
			if _, ok, err := a.selectedProjectionFiles(ctx, bad, "t", "c", []string{"0000000100"}); err != nil || ok {
				t.Fatal("unpublished routing", ok, err)
			}
		}
		if _, ok, err := a.selectedProjectionFiles(ctx, s, "other", "c", []string{"0000000100"}); err != nil || ok {
			t.Fatal("cross-tenant routing", ok, err)
		}
		// Use actual planner output, without disabling sequential scans. Every
		// predecessor must use the root-local index and inspect at most one row.
		var plan []byte
		if err := db.QueryRowContext(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+selectedProjectionFilesSQL, a.namespace, root.Location, []string{"0000000100", "0000000150", "zzzz"}).Scan(&plan); err != nil {
			t.Fatal(err)
		}
		var nodes []map[string]any
		if err := json.Unmarshal(plan, &nodes); err != nil {
			t.Fatal(err)
		}
		found := false
		var visit func(map[string]any)
		visit = func(n map[string]any) {
			if n["Index Name"] == "projection_artifact_range_lookup" {
				found = true
				if n["Actual Rows"].(float64) > 1 || n["Actual Loops"].(float64) != 3 {
					t.Fatal("unbounded predecessor", n)
				}
			}
			if children, ok := n["Plans"].([]any); ok {
				for _, child := range children {
					visit(child.(map[string]any))
				}
			}
		}
		visit(nodes[0]["Plan"].(map[string]any))
		if !found {
			t.Fatal("range lookup did not use index", string(plan))
		}
		t.Logf("range_directory files=%d query_plan=%s", files, plan)
		// The selected bounded list binds as a real DuckDB variable without
		// enumerating or reading the complete manifest.
		engine := stageTestDB(t)
		owner := querySQL{}
		variable, groups, ok, err := a.prepareSelectedArtifactFiles(ctx, engine, s, "t", "c", []string{"0000000100"}, &owner)
		if err != nil || !ok {
			t.Fatal(variable, ok, err)
		}
		if len(groups) != 1 || !reflect.DeepEqual(groups[0].ids, []string{"0000000100"}) {
			t.Fatal("lost ID-to-file association", groups)
		}
		var count int
		if err := engine.QueryRow("SELECT len(getvariable('" + variable + "'))").Scan(&count); err != nil || count != 1 {
			t.Fatal(count, err)
		}
		if err := owner.cleanupStages(engine); err != nil {
			t.Fatal(err)
		}
	}
}
