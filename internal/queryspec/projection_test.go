package queryspec

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestScalarArtifactBinding(t *testing.T) {
	layout := []Projection{{Alias: "p_0001", Path: []string{"external.id"}, Type: "string"}}
	a := ScalarArtifact{Version: ScalarArtifactVersion, TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7, Location: "s3://bucket/prepared/a.parquet", LayoutHash: ScalarLayoutHash(layout), RowCount: 2}
	if !a.ValidFor(a.TableUUID, 7, layout) {
		t.Fatal("valid source binding rejected")
	}
	for _, snapshot := range []int64{0, -1} {
		bad := a
		bad.SnapshotID = snapshot
		if bad.ValidFor(a.TableUUID, snapshot, layout) {
			t.Fatal("empty/latest sentinel accepted as an artifact snapshot")
		}
	}
	noIdentity := a
	noIdentity.TableUUID = ""
	if noIdentity.ValidFor("", 7, layout) {
		t.Fatal("missing table identity accepted")
	}
	for _, change := range []func(*ScalarArtifact){
		func(a *ScalarArtifact) { a.Version = "unknown" },
		func(a *ScalarArtifact) { a.TableUUID += "other" },
		func(a *ScalarArtifact) { a.SnapshotID++ },
		func(a *ScalarArtifact) { a.RowCount = -1 },
		func(a *ScalarArtifact) { a.LayoutHash = strings.Repeat("0", 64) },
		func(a *ScalarArtifact) { a.Location = "file:///tmp/a.parquet" },
		func(a *ScalarArtifact) { a.Location += "?latest=true" },
		func(a *ScalarArtifact) { a.FileCount = -1 },
		func(a *ScalarArtifact) { a.FileCount = 1 },
		func(a *ScalarArtifact) { a.FilesHash = strings.Repeat("0", 64) },
	} {
		bad := a
		change(&bad)
		if bad.ValidFor(a.TableUUID, 7, layout) {
			t.Fatalf("accepted wrong binding %+v", bad)
		}
	}
	changed := CloneProjectionLayout(layout)
	changed[0].Path = []string{"external", "id"}
	if a.ValidFor(a.TableUUID, 7, changed) {
		t.Fatal("literal dotted key confused with nested path")
	}
	wire, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	var roundtrip ScalarArtifact
	if err = json.Unmarshal(wire, &roundtrip); err != nil || roundtrip != a {
		t.Fatal("durable descriptor changed", err)
	}
}

func TestProjectionPhysicalContract(t *testing.T) {
	const wire = `[{"alias":"p_0001","path":["n"],"type":"integer"},{"alias":"p_0002","path":[],"type":"subtree_v1","fields":[{"Path":["id"],"Array":["owners"],"Type":"string","Format":"","Nested":null}]}]`
	layout, err := DecodeProjectionLayout(wire)
	if err != nil {
		t.Fatal(err)
	}
	columns := ScalarArtifactColumns(layout)
	want := append(ProjectionIdentityColumns(), "p_0001", "p_0001_s", "p_0001_h")
	if !reflect.DeepEqual(columns, want) {
		t.Fatal("scalar files must exclude raw JSON and compact subtrees", columns)
	}
	clone := CloneProjectionLayout(layout)
	clone[0].Path[0] = "different"
	clone[1].Fields[0].Array[0] = "different"
	if layout[0].Path[0] != "n" || layout[1].Fields[0].Array[0] != "owners" {
		t.Fatal("mutable paths escaped")
	}
	if !layout[1].CoversSubtree([]Field{{Array: []string{"owners"}, Path: []string{"id"}, Type: "string"}}) ||
		layout[1].CoversSubtree([]Field{{Array: []string{}, Path: []string{"id"}, Type: "string"}}) {
		t.Fatal("array ancestry lost")
	}
	// Existing persisted layout bytes determine row proofs: refactoring the
	// contract must not silently reserialize it differently.
	encoded, err := json.Marshal(layout)
	if err != nil || string(encoded) != wire {
		t.Fatalf("physical registry wire changed: %s %v", encoded, err)
	}
}
