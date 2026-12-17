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

func TestProjectionRegistrationManifestPages(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	namespace := fmt.Sprintf("registration_pages_%d", time.Now().UnixNano())
	a := &Admission{control: db, namespace: namespace, store: &Store{}}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	snap := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/table/metadata/v1.metadata.json", projections: []scalarProjection{subtreeLayout(t)}}
	root, err := projectionArtifactPlan(snap)
	if err != nil {
		t.Fatal(err)
	}
	root.FileCount, root.RowCount = 129, 129
	root.FilesHash = queryspec.ArtifactFilesSeed(root)
	insert := func(location, unit, version string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,unit_id,unit_version,row_count) VALUES($1,$2,$3,$4,$5,1,$6,1,'current',$7,$8,1)`, namespace, scope, location, root.Version, root.TableUUID, root.LayoutHash, unit, version); err != nil {
			t.Fatal(err)
		}
	}
	insert(root.Location, "", "")
	for i := 1; i <= 129; i++ {
		location, e := artifactLocation(snap, root.LayoutHash)
		if e != nil {
			t.Fatal(e)
		}
		f := queryspec.ArtifactFile{UnitID: hashString(fmt.Sprint(i)), UnitVersion: hashString("v" + fmt.Sprint(i)), Location: location, RowCount: 1}
		insert(location, f.UnitID, f.UnitVersion)
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files VALUES($1,$2,$3,$4,$5,$6,1)`, namespace, root.Location, i, f.UnitID, f.UnitVersion, f.Location); err != nil {
			t.Fatal(err)
		}
		root.FilesHash = queryspec.ArtifactFilesPrefix(root.FilesHash, f)
	}
	var sizes []int
	p := &TrinoProjectionRegistrar{remote: &TrinoQueryReader{reader: &QueryReader{admission: a}}, receipts: func(_ context.Context, files []queryspec.ArtifactFile) ([]BulkRegistrationFile, error) {
		sizes = append(sizes, len(files))
		out := make([]BulkRegistrationFile, len(files))
		for i, f := range files {
			out[i] = BulkRegistrationFile{Source: f.Location, Rows: f.RowCount, Bytes: 1, ETag: "etag", Digest: hashString(f.Location)}
		}
		return out, nil
	}}
	s := projectionRegistration{Artifact: root, Prefix: queryspec.ArtifactFilesSeed(root)}
	first, err := p.nextPage(ctx, s)
	if err != nil || first.Cursor != 128 || len(first.Files) != 128 {
		t.Fatal(first, err)
	}
	s.Cursor, s.Rows, s.Prefix = first.Cursor, first.Rows, first.Prefix
	last, err := p.nextPage(ctx, s)
	if err != nil || last.Cursor != 129 || len(last.Files) != 1 || last.Prefix != root.FilesHash {
		t.Fatal(last, err)
	}
	if len(sizes) != 2 || sizes[0] != 128 || sizes[1] != 1 {
		t.Fatal("unbounded receipt inspection", sizes)
	}
	bad := s
	bad.Artifact.FilesHash = hashString("wrong final membership")
	if _, err = p.nextPage(ctx, bad); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong membership accepted", err)
	}
	bad = s
	bad.Artifact.RowCount++
	if _, err = p.nextPage(ctx, bad); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong total rows accepted", err)
	}
	bad = s
	bad.Artifact.SnapshotID++
	bad.Prefix = queryspec.ArtifactFilesSeed(bad.Artifact)
	if _, err = p.nextPage(ctx, bad); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong source prefix accepted", err)
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 AND ordinal=129`, namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	if _, err = p.nextPage(ctx, s); !errors.Is(err, ErrEvidence) {
		t.Fatal("missing tail accepted", err)
	}
	if len(sizes) != 2 {
		t.Fatal("invalid pages reached object inspection", sizes)
	}
}
