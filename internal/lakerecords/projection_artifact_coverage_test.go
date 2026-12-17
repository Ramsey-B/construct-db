package lakerecords

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestProjectionFileCoverage(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	a := &Admission{control: db, namespace: fmt.Sprintf("projection-coverage-%d", time.Now().UnixNano())}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c'),($1,'other','t','other')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	root := projectionArtifact{Version: queryspec.TypedArtifactVersion, TableUUID: "table", SnapshotID: 2, Location: "s3://bucket/root.parquet", LayoutHash: hashString("layout"), FileCount: 130, RowCount: 129}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state)
VALUES($1,$2,$3,$4,$5,$6,$7,1,'building')`, a.namespace, scope, root.Location, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash); err != nil {
		t.Fatal(err)
	}
	root.FilesHash = queryspec.ArtifactFilesSeed(root)
	for i := int64(1); i <= root.FileCount; i++ {
		file := queryspec.ArtifactFile{UnitID: hashString(fmt.Sprint(i)), UnitVersion: hashString(fmt.Sprint("version", i)), Location: fmt.Sprintf("s3://bucket/unit-%d.parquet", i), RowCount: 1}
		if i == root.FileCount {
			file.RowCount = 0 // Empty units still contribute identity/coverage.
		}
		root.FilesHash = queryspec.ArtifactFilesPrefix(root.FilesHash, file)
		fields, _ := json.Marshal(projectionFieldEvidence{Version: projectionFieldVersion, Layout: root.LayoutHash, Rows: file.RowCount, Live: file.RowCount, Fields: []projectionFieldCount{{Field: QueryField{Path: []string{"v"}, Type: "string"}, Unknown: file.RowCount}}})
		// Child snapshot 1 is deliberately older than root snapshot 2: reuse is valid.
		if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version,row_count,unit_validation_version,field_evidence)
VALUES($1,$2,$3,$4,$5,1,$6,1,'reclaim',$7,$8,$9,$10,$11::jsonb)`, a.namespace, scope, file.Location, root.Version, root.TableUUID, root.LayoutHash, file.UnitID, file.UnitVersion, file.RowCount, projectionUnitValidationVersion, string(fields)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count) VALUES($1,$2,$3,$4,$5,$6,$7)`, a.namespace, root.Location, i, file.UnitID, file.UnitVersion, file.Location, file.RowCount); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, table, set, where string }{
		{"valid reused and empty units", "", "", ""},
		{"other scope", "objects", "scope='other'", "location='s3://bucket/unit-129.parquet'"},
		{"other table", "objects", "table_uuid='other'", "location='s3://bucket/unit-129.parquet'"},
		{"other layout", "objects", "layout_hash='other'", "location='s3://bucket/unit-129.parquet'"},
		{"other format", "objects", "version='other'", "location='s3://bucket/unit-129.parquet'"},
		{"other source unit", "objects", "unit_id='other'", "location='s3://bucket/unit-129.parquet'"},
		{"other source revision", "objects", "unit_version='other'", "location='s3://bucket/unit-129.parquet'"},
		{"older validator", "objects", "unit_validation_version=''", "location='s3://bucket/unit-129.parquet'"},
		{"unsealed", "objects", "row_count=NULL", "location='s3://bucket/unit-129.parquet'"},
		{"wrong count", "objects", "row_count=2", "location='s3://bucket/unit-129.parquet'"},
		{"being deleted", "objects", "state='deleting'", "location='s3://bucket/unit-129.parquet'"},
		{"being built", "objects", "state='building'", "location='s3://bucket/unit-129.parquet'"},
		{"unsealed reference", "files", "row_count=NULL", "ordinal=129"},
		{"reference count redistribution", "files", "row_count=CASE WHEN ordinal=129 THEN 0 ELSE 1 END", "ordinal IN (129,130)"},
		{"missing ordinal", "files", "ordinal=131", "ordinal=130"},
		{"field version", "objects", "field_evidence=jsonb_set(field_evidence,'{version}','\"future\"')", "location='s3://bucket/unit-129.parquet'"},
		{"field count", "objects", "field_evidence=jsonb_set(field_evidence,'{rows}','2')", "location='s3://bucket/unit-129.parquet'"},
		{"field mismatch", "objects", "field_evidence=jsonb_set(field_evidence,'{fields,0,field,Type}','\"integer\"')", "location='s3://bucket/unit-129.parquet'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if tc.table != "" {
				if _, err = tx.ExecContext(ctx, "UPDATE lake_admission.projection_artifact_"+tc.table+" SET "+tc.set+" WHERE namespace=$1 AND "+tc.where, a.namespace); err != nil {
					t.Fatal(err)
				}
			}
			err = a.validateProjectionFileCoverage(ctx, tx, scope, root)
			if tc.table == "" && err != nil || tc.table != "" && !errors.Is(err, ErrEvidence) {
				t.Fatalf("coverage: %v", err)
			}
			if tc.table == "" {
				var wire []byte
				if err = tx.QueryRowContext(ctx, `SELECT field_evidence FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&wire); err != nil {
					t.Fatal(err)
				}
				e, err := decodeProjectionFields(wire, root.LayoutHash, root.RowCount)
				if err != nil || e == nil || e.Live != 129 || e.Fields[0].Unknown != 129 {
					t.Fatal("paged summary", e, err)
				}
				// A legacy child is not silently dropped from the denominator.
				if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET field_evidence=NULL WHERE namespace=$1 AND location='s3://bucket/unit-129.parquet'`, a.namespace); err != nil {
					t.Fatal(err)
				}
				if err = a.validateProjectionFileCoverage(ctx, tx, scope, root); err != nil {
					t.Fatal(err)
				}
				if err = tx.QueryRowContext(ctx, `SELECT field_evidence FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&wire); err != nil || len(wire) != 0 {
					t.Fatal("legacy promoted", string(wire), err)
				}
			}
		})
	}
	for _, kind := range []string{"digest", "file count", "row count", "single-file masquerade", "reordered files"} {
		t.Run(kind, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			bad := root
			switch kind {
			case "digest":
				bad.FilesHash = hashString("wrong")
			case "file count":
				bad.FileCount--
			case "row count":
				bad.RowCount--
			case "single-file masquerade":
				bad.FileCount, bad.FilesHash = 0, ""
			case "reordered files":
				// Same owners/counts, contiguous ordinals, different manifest membership order.
				for _, sql := range []string{"ordinal=131 WHERE ordinal=129", "ordinal=129 WHERE ordinal=130", "ordinal=130 WHERE ordinal=131"} {
					if _, err = tx.ExecContext(ctx, "UPDATE lake_admission.projection_artifact_files SET "+sql+" AND namespace=$1", a.namespace); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err = a.validateProjectionFileCoverage(ctx, tx, scope, bad); !errors.Is(err, ErrEvidence) {
				t.Fatal("mismatched manifest accepted", err)
			}
		})
	}
}
