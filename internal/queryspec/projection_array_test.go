package queryspec

import "testing"

func TestTypedProjectionTreeAndBinding(t *testing.T) {
	p := Projection{Alias: "p_0001", Path: []string{}, Type: CompactSubtreeProjection, Fields: []Field{
		{Path: []string{"id"}, Type: "integer"},
		{Array: []string{"a.b"}, Path: []string{"id"}, Type: "string"},
		{Array: []string{"a.b"}, Nested: [][]string{{"/children"}}, Path: []string{}, Type: "integer"},
		{Array: []string{"a", "b"}, Path: []string{"id"}, Type: "string"},
	}}
	tree, err := TypedProjectionTree(p)
	if err != nil || len(tree.Fields) != 1 || len(tree.Children) != 2 || len(tree.Children[0].Children) != 1 || tree.Children[0].Fields[0] != 1 || tree.Children[0].Children[0].Fields[0] != 2 || tree.Children[1].Fields[0] != 3 {
		t.Fatal(tree, err)
	}
	layout := []Projection{p}
	a := ScalarArtifact{Version: TypedArtifactVersion, TableUUID: "source", SnapshotID: 1, Location: "s3://bucket/typed.parquet", LayoutHash: ArtifactLayoutHash(TypedArtifactVersion, layout), RowCount: 3}
	if !a.ValidFor("source", 1, layout) {
		t.Fatal("valid typed binding rejected")
	}
	changed := CloneProjectionLayout(layout)
	changed[0].Fields[2].Nested[0][0] = "different"
	if a.ValidFor("source", 1, changed) {
		t.Fatal("array ancestry not bound")
	}
	changed = CloneProjectionLayout(layout)
	changed[0].Fields[1].Type = "integer"
	if a.ValidFor("source", 1, changed) {
		t.Fatal("array type not bound")
	}
	if a.ValidFor("other", 1, layout) || a.ValidFor("source", 2, layout) {
		t.Fatal("wrong source accepted")
	}
	a.Version = ScalarArtifactVersion
	if a.ValidFor("source", 1, layout) {
		t.Fatal("typed file reinterpreted as scalar v1")
	}
	if ArtifactLayoutHash("unknown", layout) != "" {
		t.Fatal("unknown version accepted")
	}
	if _, err = TypedProjectionTree(Projection{Type: "string"}); err == nil {
		t.Fatal("scalar accepted as typed tree")
	}
	// Root arrays and literal object-member paths are distinct schema nodes.
	p.Fields = []Field{{Array: []string{}, Nested: [][]string{{}}, Path: []string{}, Type: "string"}}
	tree, err = TypedProjectionTree(p)
	if err != nil || tree.Child([]string{}) == nil || tree.Child([]string{}).Child([]string{}) == nil {
		t.Fatal(tree, err)
	}
}
