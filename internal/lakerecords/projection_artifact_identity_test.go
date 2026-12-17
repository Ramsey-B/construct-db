package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestProjectionIdentityRangeStage(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name, ids string
		want      projectionIdentityRange
		rows      int64
		bad       bool
	}{
		{"byte ordering and tombstones", "('a'),('Z'),('é'),('😀')", projectionIdentityRange{Min: "Z", Max: "😀"}, 4, false},
		{"singleton", "('owner-id')", projectionIdentityRange{Min: "owner-id", Max: "owner-id"}, 1, false},
		{"empty", "('unused')", projectionIdentityRange{}, 0, false},
		{"duplicate", "('same'),('same')", projectionIdentityRange{}, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := "(SELECT 't' AS tenant_id,'c' AS collection_id,id AS record_id,1 AS revision,'op' AS operation_id,true AS deleted,repeat('0',64) AS content_hash,false AS projection_complete FROM (VALUES " + tc.ids + ") v(id)"
			if tc.rows == 0 {
				source += " WHERE false"
			}
			source += ")"
			r := projectionIdentityRange{}
			_, n, cleanup, err := stageProjectionArtifact(ctx, db, source, nil, nil, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Rows: &tc.rows, Identity: &r})
			if tc.bad {
				if !errors.Is(err, ErrEvidence) || r != (projectionIdentityRange{}) {
					t.Fatal("invalid stage supplied a range", r, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			if n != tc.rows || r.Min != tc.want.Min || r.Max != tc.want.Max || r.HashVersion != projectionHashRangeVersion || !r.valid(n) {
				t.Fatal(n, r)
			}
		})
	}
}

func TestProjectionDisjointRecordIdentity(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	a := &Admission{control: db, namespace: fmt.Sprintf("projection-identity-%d", time.Now().UnixNano())}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	type unit struct {
		rows   int64
		lo, hi string
	}
	for _, tc := range []struct {
		name   string
		units  []unit
		legacy bool
		proven bool
	}{
		{"disjoint out of file order", []unit{{2, "y", "z"}, {2, "a", "b"}, {0, "", ""}}, false, true},
		{"touching is not disjoint", []unit{{2, "a", "b"}, {2, "b", "c"}}, false, false},
		{"nested needs running maximum", []unit{{2, "a", "z"}, {2, "b", "c"}, {2, "d", "e"}}, false, false},
		{"distinct IDs can have overlapping ranges", []unit{{2, "a", "z"}, {2, "b", "y"}}, false, false},
		{"duplicate singleton", []unit{{1, "id", "id"}, {1, "id", "id"}}, false, false},
		{"case and unicode byte order", []unit{{2, "Z", "a"}, {1, "é", "é"}, {1, "😀", "😀"}}, false, true},
		{"empty units", []unit{{0, "", ""}, {0, "", ""}}, false, true},
		{"empty plus singleton", []unit{{0, "", ""}, {1, "id", "id"}}, false, true},
		{"legacy remains unknown", []unit{{1, "a", "a"}, {1, "b", "b"}}, true, false},
		{"missing nonempty range", []unit{{2, "", ""}}, false, false},
		{"reversed range", []unit{{2, "z", "a"}}, false, false},
		{"impossible singleton", []unit{{1, "a", "b"}}, false, false},
		{"impossible unique population", []unit{{2, "a", "a"}}, false, false},
		{"empty with range", []unit{{0, "a", "a"}}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			root := projectionArtifact{Version: queryspec.TypedArtifactVersion, TableUUID: "table", SnapshotID: 2, Location: "s3://bucket/root", LayoutHash: hashString("layout"), FileCount: int64(len(tc.units))}
			if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,record_identity_validation) VALUES($1,$2,$3,$4,$5,2,$6,1,'current',$7)`, a.namespace, scope, root.Location, root.Version, root.TableUUID, root.LayoutHash, projectionDisjointIdentityVersion); err != nil {
				t.Fatal(err)
			}
			root.FilesHash = queryspec.ArtifactFilesSeed(root)
			for i, u := range tc.units {
				file := queryspec.ArtifactFile{UnitID: hashString(fmt.Sprint(i)), UnitVersion: hashString(fmt.Sprint("version", i)), Location: fmt.Sprintf("s3://bucket/unit-%d", i), RowCount: u.rows}
				root.RowCount += u.rows
				root.FilesHash = queryspec.ArtifactFilesPrefix(root.FilesHash, file)
				version := projectionIdentityRangeVersion
				if tc.legacy {
					version = ""
				}
				var lo, hi any
				if u.lo != "" {
					lo = u.lo
				}
				if u.hi != "" {
					hi = u.hi
				}
				if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version,row_count,unit_validation_version,record_id_min,record_id_max,identity_range_version) VALUES($1,$2,$3,$4,$5,1,$6,1,'reclaim',$7,$8,$9,$10,$11,$12,$13)`, a.namespace, scope, file.Location, root.Version, root.TableUUID, root.LayoutHash, file.UnitID, file.UnitVersion, file.RowCount, projectionUnitValidationVersion, lo, hi, version); err != nil {
					t.Fatal(err)
				}
				if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count) VALUES($1,$2,$3,$4,$5,$6,$7)`, a.namespace, root.Location, i+1, file.UnitID, file.UnitVersion, file.Location, file.RowCount); err != nil {
					t.Fatal(err)
				}
			}
			if err = a.validateProjectionFileCoverage(ctx, tx, scope, root); err != nil {
				t.Fatal(err)
			}
			if err = a.sealProjectionRecordIdentity(ctx, tx, root); err != nil {
				t.Fatal(err)
			}
			var proof string
			if err = tx.QueryRowContext(ctx, `SELECT record_identity_validation FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&proof); err != nil || (proof == projectionDisjointIdentityVersion) != tc.proven {
				t.Fatal("incorrect proof state", proof, err)
			}
			if err = a.sealProjectionPublication(ctx, tx, scope, root); err != nil {
				t.Fatal(err)
			}
			var wire []byte
			if err = tx.QueryRowContext(ctx, `SELECT publication_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&wire); err != nil {
				t.Fatal(err)
			}
			if p, err := decodeProjectionPublication(wire, a.namespace, scope, root, proof); err != nil || (p != nil) != tc.proven {
				t.Fatal("unknown uniqueness promoted to publication evidence", p, err)
			}
		})
	}
}
