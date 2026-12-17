package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestProjectionHashRangeStage(t *testing.T) {
	db := stageTestDB(t)
	for _, bits := range []int{0, 1, 4, 8, 16} {
		t.Run(fmt.Sprint(bits), func(t *testing.T) {
			var ids []string
			and, or := 65535, 0
			// Include Unicode and punctuation; hash exact bytes, not normalized IDs.
			for i := 0; len(ids) < 20; i++ {
				id := fmt.Sprintf("é/😀/owner-%d", i)
				h := sha256.Sum256([]byte(id))
				v := int(binary.LittleEndian.Uint64(h[:8]) & 65535)
				if v&((1<<bits)-1) != 0 {
					continue
				}
				if projectionRecordBucket(id, bits) != 0 {
					t.Fatal("Go hash contract")
				}
				ids = append(ids, "("+bulkSQLLiteral(id)+")")
				and &= v
				or |= v
			}
			source := "(SELECT 't' tenant_id,'c' collection_id,id record_id,1 revision,'op' operation_id,true deleted,repeat('0',64) content_hash,false projection_complete FROM (VALUES " + strings.Join(ids, ",") + ") v(id))"
			r := projectionIdentityRange{}
			_, n, cleanup, err := stageProjectionArtifact(context.Background(), db, source, nil, nil, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Identity: &r})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			if n != 20 || r.HashAnd != and || r.HashOr != or || r.HashVersion != projectionHashRangeVersion || !r.valid(n) {
				t.Fatal(n, r, and, or)
			}
		})
	}
	for _, r := range []projectionIdentityRange{
		{Min: "a", Max: "z", HashAnd: 1, HashOr: 0, HashVersion: projectionHashRangeVersion},
		{Min: "a", Max: "z", HashOr: -1, HashVersion: projectionHashRangeVersion},
		{Min: "a", Max: "z", HashOr: 65536, HashVersion: projectionHashRangeVersion},
		{Min: "a", Max: "z", HashVersion: "future"},
	} {
		if r.valid(2) {
			t.Fatal("invalid summary", r)
		}
	}
}

// Exact, synthetic per-file metadata tests index work separately from bucket
// execution. Actual stage hashing is independently checked above; no test-issued
// authority from this fixture enters the integrated query acceptance run.
func TestPublishedHashRangeDirectory(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("hash-directory-%d", time.Now().UnixNano())}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"n"}, Type: "integer"}}
	type file struct {
		Ordinal                int
		Unit, Location, Lo, Hi string
		HA, HO                 int
	}
	for _, size := range []int{16, 4096} {
		root := projectionArtifact{Version: queryspec.ScalarArtifactVersion, TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: int64(size), Location: fmt.Sprintf("s3://bucket/%s/root-%d.parquet", a.namespace, size), LayoutHash: queryspec.ArtifactLayoutHash(queryspec.ScalarArtifactVersion, layout), FileCount: int64(size), RowCount: int64(size * 2)}
		root.FilesHash = queryspec.ArtifactFilesSeed(root)
		files := make([]file, 0, size)
		var selected, want []string
		for i := 0; i < size; i++ {
			bucket, group := i%16, i/16
			var ids []string
			and, or := 65535, 0
			for j := group * 100000; len(ids) < 2; j++ {
				id := fmt.Sprintf("record-%012d", j)
				if projectionRecordBucket(id, 4) != bucket {
					continue
				}
				v := projectionRecordBucket(id, 16)
				and &= v
				or |= v
				ids = append(ids, id)
			}
			f := file{Ordinal: i + 1, Unit: hashString(fmt.Sprint(i)), Location: fmt.Sprintf("%s-unit-%d.parquet", root.Location, size-i), Lo: ids[0], Hi: ids[1], HA: and, HO: or}
			files = append(files, f)
			root.FilesHash = queryspec.ArtifactFilesPrefix(root.FilesHash, queryspec.ArtifactFile{UnitID: f.Unit, UnitVersion: hashString("version"), Location: f.Location, RowCount: 2})
			if len(selected) < queryspec.MaxSelectionRecords {
				selected = append(selected, f.Lo)
				want = append(want, f.Location)
			}
		}
		wire, _ := json.Marshal(files)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,$6,$7,1,'current')`, a.namespace, scope, root.Location, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version,row_count,unit_validation_version,record_id_min,record_id_max,identity_range_version,record_hash_and,record_hash_or,hash_range_version)
SELECT $1,$2,"Location",$3,$4,$5,$6,1,'reclaim',"Unit",$7,2,$8,"Lo","Hi",$9,"HA","HO",$10
FROM jsonb_to_recordset($11::jsonb) f("Location" text,"Unit" text,"Lo" text,"Hi" text,"HA" int,"HO" int)`, a.namespace, scope, root.Version, root.TableUUID, root.SnapshotID, root.LayoutHash, hashString("version"), projectionUnitValidationVersion, projectionIdentityRangeVersion, projectionHashRangeVersion, string(wire)); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count)
SELECT $1,$2,"Ordinal","Unit",$3,"Location",2 FROM jsonb_to_recordset($4::jsonb) f("Ordinal" int,"Unit" text,"Location" text)`, a.namespace, root.Location, hashString("version"), string(wire)); err != nil {
			t.Fatal(err)
		}
		if err = a.validateProjectionFileCoverage(ctx, tx, scope, root); err != nil {
			t.Fatal(err)
		}
		if err = a.sealProjectionRecordIdentity(ctx, tx, root); err != nil {
			t.Fatal(err)
		}
		if err = a.sealProjectionPublication(ctx, tx, scope, root); err != nil {
			t.Fatal(err)
		}
		var identity, version string
		var bits int
		var binding []byte
		if err = tx.QueryRowContext(ctx, `SELECT record_identity_validation,range_directory_version,range_directory_bits,publication_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&identity, &version, &bits, &binding); err != nil {
			t.Fatal(err)
		}
		if identity != projectionHashIdentityVersion || version != projectionHashDirectoryVersion || bits != 4 {
			t.Fatal(identity, version, bits)
		}
		if _, err = decodeProjectionPublication(binding, a.namespace, scope, root, identity); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		s := TableSnapshot{TableUUID: root.TableUUID, SnapshotID: root.SnapshotID, projections: layout, projectionArtifact: &root, rangeDirectory: true, rangeDirectoryBits: bits}
		s.publication, err = queryspec.NewPreparedPublication(root, layout, "t", "c")
		if err != nil {
			t.Fatal(err)
		}
		for _, count := range []int{1, 5, len(selected)} {
			paths, ok, err := a.selectedProjectionFiles(ctx, s, "t", "c", selected[:count])
			expected := append([]string(nil), want[:count]...)
			sort.Strings(expected)
			if err != nil || !ok || !reflect.DeepEqual(paths, expected) {
				t.Fatal(count, paths, ok, err)
			}
			groups, ok, err := a.selectedProjectionFileGroups(ctx, s, "t", "c", selected[:count])
			if err != nil || !ok || len(groups) != count {
				t.Fatal("grouped routing", groups, err)
			}
			byID := map[string]string{}
			for _, group := range groups {
				for _, id := range group.ids {
					if byID[id] != "" {
						t.Fatal("duplicate routed ID", id)
					}
					byID[id] = group.location
				}
			}
			for i, id := range selected[:count] {
				if byID[id] != want[i] {
					t.Fatal("wrong ID owner", id, byID[id], want[i])
				}
			}
		}
		for _, ids := range [][]string{{}, {"before-all", "record-000000099999", "zzzz"}} {
			paths, ok, err := a.selectedProjectionFiles(ctx, s, "t", "c", ids)
			if err != nil || !ok || len(paths) != 1 || paths[0] != files[0].Location {
				t.Fatal("gap schema binding", paths, ok, err)
			}
		}
		buckets := make([]int, len(selected))
		for i, id := range selected {
			buckets[i] = projectionRecordBucket(id, bits)
		}
		var plan []byte
		if err = db.QueryRowContext(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+selectedHashProjectionFilesSQL, a.namespace, root.Location, selected, buckets).Scan(&plan); err != nil {
			t.Fatal(err)
		}
		var nodes []map[string]any
		if err = json.Unmarshal(plan, &nodes); err != nil {
			t.Fatal(err)
		}
		found := false
		var visit func(map[string]any)
		visit = func(n map[string]any) {
			if n["Index Name"] == "projection_artifact_hash_range_lookup" {
				found = true
				if n["Actual Rows"].(float64) > 1 || n["Actual Loops"].(float64) != float64(len(selected)) {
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
			t.Fatal("missing indexed hash seek", string(plan))
		}
		t.Logf("hash_directory files=%d selected=%d plan=%s", size, len(selected), plan)
		// Overlap within the SAME bucket, legacy evidence, or unconstrained
		// hashes must refuse directory authority, never hide possible matches.
		for _, set := range []string{
			"record_id_min='a',record_id_max='zzzz',record_hash_and=0,record_hash_or=65520",
			"hash_range_version=''",
			"record_hash_and=0,record_hash_or=65535",
		} {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = tx.ExecContext(ctx, "UPDATE lake_admission.projection_artifact_objects SET "+set+" WHERE namespace=$1 AND unit_id<>''", a.namespace); err != nil {
				t.Fatal(err)
			}
			if err = a.sealProjectionRecordIdentity(ctx, tx, root); err != nil {
				t.Fatal(err)
			}
			var got string
			if err = tx.QueryRowContext(ctx, `SELECT range_directory_version FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, a.namespace, root.Location).Scan(&got); err != nil || got != "" {
				t.Fatal("invalid routing authorized", got, err)
			}
			tx.Rollback()
		}
	}
}
