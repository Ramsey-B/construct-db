package queryspec

import (
	"encoding/json"
	"testing"
)

func TestPreparedPublicationBoundAndPrivate(t *testing.T) {
	layout := []Projection{{Alias: "p_0001", Path: []string{"owner"}, Type: "string"}}
	a := ScalarArtifact{Version: ScalarArtifactVersion, TableUUID: "source", SnapshotID: 1, Location: "s3://bucket/data.parquet", LayoutHash: ScalarLayoutHash(layout), RowCount: 3}
	p, err := NewPreparedPublication(a, layout, "tenant", "collection")
	if err != nil || !p.Covers(a, "tenant", "collection") {
		t.Fatal(err)
	}
	if p.Covers(a, "other", "collection") || p.Covers(a, "tenant", "other") {
		t.Fatal("scope drift accepted")
	}
	for _, mutate := range []func(*ScalarArtifact){
		func(a *ScalarArtifact) { a.SnapshotID++ },
		func(a *ScalarArtifact) { a.TableUUID = "other" },
		func(a *ScalarArtifact) { a.Location += "other" },
		func(a *ScalarArtifact) { a.RowCount++ },
		func(a *ScalarArtifact) { a.FilesHash += "other" },
		func(a *ScalarArtifact) { a.LayoutHash += "other" },
	} {
		other := a
		mutate(&other)
		if p.Covers(other, "tenant", "collection") {
			t.Fatal("artifact drift accepted")
		}
	}
	wire, err := json.Marshal(p)
	if err != nil || string(wire) != "{}" {
		t.Fatal("serialized authority", string(wire), err)
	}
	var restored PreparedPublication
	if err := json.Unmarshal(wire, &restored); err != nil || restored.Covers(a, "tenant", "collection") {
		t.Fatal("restored authority", err)
	}
	if _, err := NewPreparedPublication(a, layout, "", "collection"); err == nil {
		t.Fatal("empty scope accepted")
	}
}
