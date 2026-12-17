package lakerecords

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestRecordCursorToken(t *testing.T) {
	s := recordCursorState{ID: strings.Repeat("a", 48), Key: bytes.Repeat([]byte{7}, 32)}
	for _, after := range []string{"a", "é", "a' OR true --", strings.Repeat("x", 4096)} {
		token := s.token(after)
		id, got, err := splitRecordCursor(token)
		if err != nil || id != s.ID || got != after || s.token(got) != token {
			t.Fatal(id, got, err)
		}
		other := s
		other.Key = bytes.Repeat([]byte{8}, 32)
		if other.token(got) == token {
			t.Fatal("key did not bind signature")
		}
	}
	for _, token := range []string{"", "a.b.c", s.token(""), s.token(strings.Repeat("x", 4097)), s.ID + ".YQ.%%%", s.token("a") + "."} {
		if _, _, err := splitRecordCursor(token); err == nil {
			t.Fatal("accepted malformed token", token)
		}
	}
}

func TestRecordCursorRetainsProjectionArtifact(t *testing.T) {
	for _, layout := range [][]scalarProjection{
		{{Alias: "p_0001", Path: []string{"owner"}, Type: "string"}},
		{subtreeLayout(t)},
	} {
		for _, manifest := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/manifest=%v", queryspec.ArtifactVersionFor(layout), manifest), func(t *testing.T) { testRecordCursorArtifact(t, layout, manifest) })
		}
	}
}

func testRecordCursorArtifact(t *testing.T, layout []scalarProjection, manifest bool) {
	t.Helper()
	snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7,
		MetadataLocation: "s3://bucket/table/metadata/v7.metadata.json"}
	version := queryspec.ArtifactVersionFor(layout)
	artifact := &projectionArtifact{Version: version, TableUUID: snapshot.TableUUID, SnapshotID: snapshot.SnapshotID,
		Location:   "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/7-proof.parquet",
		LayoutHash: queryspec.ArtifactLayoutHash(version, layout), RowCount: 42}
	if manifest {
		artifact.FileCount = 3
		artifact.FilesHash = hashString("files")
	}
	state := recordCursorState{Version: 3, Scope: jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"},
		Tables:    map[string]cursorTable{"devices": {Snapshot: snapshot, Projections: layout, Artifact: artifact, RawIdentity: mutationIdentityVersion}},
		Artifacts: map[string]string{"devices": artifact.Location}}
	wire, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var restored recordCursorState
	if err = json.Unmarshal(wire, &restored); err != nil {
		t.Fatal(err)
	}
	cut := restored.cut(nil)
	got := cut.tables["devices"]
	if got.projectionArtifact == nil || !validProjectionArtifact(*got.projectionArtifact, got) || cutArtifactLocation(cut, "devices") != artifact.Location || *got.projectionArtifact != *artifact {
		t.Fatal("durable cursor lost its exact projection artifact")
	}
	if got.rawIdentityVerified || !restored.cut(&QueryReader{publishedFieldContracts: true}).tables["devices"].rawIdentityVerified {
		t.Fatal("raw identity receipt lost its published-reader policy boundary")
	}
}

func TestCursorAdoptsOnlyItsOwnSealedPublication(t *testing.T) {
	db := stageTestDB(t)
	ctx := t.Context()
	r := &QueryReader{protectCuts: true, publishedFieldContracts: true, admission: &Admission{control: db, namespace: "ns"}}
	layout := []scalarProjection{subtreeLayout(t)}
	s := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7, MetadataLocation: "s3://bucket/table/metadata/v7.metadata.json"}
	state := recordCursorState{Scope: jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}, Pin: "original", Tables: map[string]cursorTable{"devices": {Snapshot: s, Projections: layout}}}
	cut := state.cut(r)
	version := queryspec.ArtifactVersionFor(layout)
	a := projectionArtifact{TableUUID: s.TableUUID, SnapshotID: 7, Version: version, Location: "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/7-proof.parquet", LayoutHash: queryspec.ArtifactLayoutHash(version, layout), RowCount: 3, FileCount: 1, FilesHash: hashString("files")}
	scope := scopeKey(state.Scope)
	binding := projectionPublication{Version: projectionPublicationVersion, Namespace: "ns", Scope: scope, Artifact: a, Units: projectionUnitValidationVersion, Identities: mutationIdentityVersion, FieldsHash: hashString("fields")}
	wire, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.Exec(stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE SCHEMA lake_admission;
 CREATE TABLE lake_admission.projection_artifacts(namespace VARCHAR,scope VARCHAR,version VARCHAR,table_uuid VARCHAR,snapshot_id BIGINT,location VARCHAR,layout_hash VARCHAR,row_count BIGINT,file_count BIGINT,files_hash VARCHAR);
 CREATE TABLE lake_admission.projection_artifact_objects(namespace VARCHAR,location VARCHAR,publication_binding BLOB,record_identity_validation VARCHAR)`)
	exec("INSERT INTO lake_admission.projection_artifacts VALUES ('ns',?,?,?,?,?,?,?,?,?)", scope, version, a.TableUUID, a.SnapshotID, a.Location, a.LayoutHash, a.RowCount, a.FileCount, a.FilesHash)
	check := func(input QueryCut, want *projectionArtifact) {
		t.Helper()
		got, err := r.preparedCursorCut(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		actual := got.tables["devices"].projectionArtifact
		if (actual == nil) != (want == nil) || actual != nil && *actual != *want {
			t.Fatalf("got %v want %v", actual, want)
		}
		if nullableCutArtifactLocation(got, "devices") != nil || got.pin != "original" || cut.tables["devices"].projectionArtifact != nil {
			t.Fatal("changed original pin or cursor")
		}
	}
	check(cut, nil)
	exec("INSERT INTO lake_admission.projection_artifact_objects VALUES ('ns',?,?,?)", a.Location, wire, mutationIdentityVersion)
	check(cut, &a)
	r.rawBaseline = true
	check(cut, nil)
	r.rawBaseline = false
	for _, update := range []string{"snapshot_id=8", "snapshot_id=7,table_uuid='other'"} {
		exec("UPDATE lake_admission.projection_artifacts SET " + update)
		check(cut, nil)
	}
	exec("UPDATE lake_admission.projection_artifacts SET table_uuid=?,layout_hash='bad'", a.TableUUID)
	if _, err := r.preparedCursorCut(ctx, cut); err != ErrEvidence {
		t.Fatal("accepted broken exact descriptor", err)
	}
	state.Artifacts = map[string]string{"devices": a.Location}
	existing := state.cut(r)
	if got, err := r.preparedCursorCut(ctx, existing); err != nil || cutArtifactLocation(got, "devices") != a.Location || got.tables["devices"].projectionArtifact != nil {
		t.Fatal("rebound an existing location", err)
	}
}
