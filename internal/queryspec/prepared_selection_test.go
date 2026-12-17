package queryspec

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPreparedFileSelection(t *testing.T) {
	layout := []Projection{{Alias: "p_0001", Path: []string{"owner"}, Type: "string"}}
	a := ScalarArtifact{Version: ScalarArtifactVersion, TableUUID: "raw", SnapshotID: 17, Location: "s3://bucket/root.parquet", LayoutHash: ScalarLayoutHash(layout), RowCount: 10}
	pub, err := NewPreparedPublication(a, layout, "t", "c")
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"a", "gap", "z"}
	files := []SelectedArtifactFile{{Location: "s3://bucket/z", IDs: []string{"z"}}, {Location: "s3://bucket/a", IDs: []string{"a"}}}
	s, err := NewPreparedFileSelection(pub, ids, files)
	if err != nil {
		t.Fatal(err)
	}
	files[0].IDs[0] = "mutated"
	got, ok := s.Files(a, "t", "c", ids)
	if !ok || len(got) != 2 || got[0].IDs[0] != "a" || got[1].IDs[0] != "z" {
		t.Fatal(got, ok)
	}
	got[0].IDs[0] = "also mutated"
	got, _ = s.Files(a, "t", "c", ids)
	if got[0].IDs[0] != "a" {
		t.Fatal("mutable authority")
	}
	other := a
	other.SnapshotID++
	for _, c := range []struct {
		a           ScalarArtifact
		tenant, col string
		ids         []string
	}{
		{other, "t", "c", ids}, {a, "other", "c", ids}, {a, "t", "other", ids}, {a, "t", "c", []string{"a"}}, {a, "t", "c", nil},
	} {
		if _, ok := s.Files(c.a, c.tenant, c.col, c.ids); ok {
			t.Fatal("stale selection accepted", c)
		}
	}
	wire, err := json.Marshal(s)
	if err != nil || string(wire) != "{}" {
		t.Fatal(string(wire), err)
	}
	var restored PreparedFileSelection
	if err := json.Unmarshal(wire, &restored); err != nil {
		t.Fatal(err)
	}
	if _, ok := restored.Files(a, "t", "c", ids); ok {
		t.Fatal("serialized authority")
	}
	for _, bad := range [][]SelectedArtifactFile{
		{{Location: "", IDs: []string{"a"}}},
		{{Location: strings.Repeat("x", 8193), IDs: []string{"a"}}},
		{{Location: "x", IDs: []string{"other"}}},
		{{Location: "x", IDs: []string{"a", "a"}}},
		{{Location: "x", IDs: []string{"a"}}, {Location: "y", IDs: []string{"a"}}},
		{{Location: "x", IDs: []string{"a"}}, {Location: "x", IDs: []string{"z"}}},
		make([]SelectedArtifactFile, MaxSelectionRecords+1),
	} {
		if _, err := NewPreparedFileSelection(pub, ids, bad); err == nil {
			t.Fatal("invalid directory accepted", bad)
		}
	}
	if _, err := NewPreparedFileSelection(nil, ids, nil); err == nil {
		t.Fatal("missing publication")
	}
	if _, err := NewPreparedFileSelection(pub, nil, nil); err == nil {
		t.Fatal("missing selection")
	}
	for _, empty := range [][]string{{}, {"gap"}} {
		x, err := NewPreparedFileSelection(pub, empty, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := x.Files(a, "t", "c", empty)
		if !ok || len(got) != 0 {
			t.Fatal("empty/gap proof lost", got, ok)
		}
	}
}
