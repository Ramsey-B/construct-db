package queryspec

import (
	"encoding/json"
	"jsonstorage/internal/schemacatalog"
	"testing"
)

func TestPreparedFieldContractsAreBoundAndPrivate(t *testing.T) {
	f := Field{Path: []string{"owner"}, Type: "string"}
	layout := []Projection{{Alias: "p_0001", Path: []string{"owner"}, Type: "string"}}
	a := ScalarArtifact{Version: ScalarArtifactVersion, TableUUID: "source", SnapshotID: 1, Location: "s3://bucket/data.parquet", LayoutHash: ScalarLayoutHash(layout), RowCount: 3}
	witnesses := []FieldWitness{{Projection: "p_0001", Field: f}}
	p, err := NewPreparedFieldContracts(a, layout, witnesses)
	if err != nil || !p.Covers(a, layout, []Field{f}) {
		t.Fatal("valid contract not covered", err)
	}
	witnesses[0].Field.Path[0] = "mutated"
	f.Path = []string{"owner"}
	if !p.Covers(a, layout, []Field{f}) {
		t.Fatal("caller mutated owned evidence")
	}
	for _, mutate := range []func(*Field){
		func(f *Field) { f.Path = []string{"other"} },
		func(f *Field) { f.Type = "integer" },
		func(f *Field) { f.Format = "iso-date" },
		func(f *Field) { f.Array = []string{"users"} },
	} {
		other := f
		mutate(&other)
		if p.Covers(a, layout, []Field{other}) {
			t.Fatal("different field contract covered", other)
		}
	}
	for _, mutate := range []func(*ScalarArtifact){
		func(a *ScalarArtifact) { a.SnapshotID++ },
		func(a *ScalarArtifact) { a.TableUUID = "other" },
		func(a *ScalarArtifact) { a.Location += "other" },
		func(a *ScalarArtifact) { a.RowCount++ },
	} {
		other := a
		mutate(&other)
		if p.Covers(other, layout, []Field{f}) {
			t.Fatal("different artifact covered")
		}
	}
	wire, err := json.Marshal(p)
	if err != nil || string(wire) != "{}" {
		t.Fatal("private authority serialized", string(wire), err)
	}
	var restored PreparedFieldContracts
	if err := json.Unmarshal(wire, &restored); err != nil || restored.Covers(a, layout, []Field{f}) {
		t.Fatal("serialization restored authority", err)
	}
	if p.Covers(a, nil, []Field{f}) || p.Covers(a, layout, nil) {
		t.Fatal("empty selection covered")
	}
	if _, err := NewPreparedFieldContracts(a, layout, []FieldWitness{{Projection: "missing", Field: f}}); err == nil {
		t.Fatal("unknown physical projection admitted")
	}
}

func TestPreparedKeyInputCapability(t *testing.T) {
	f := Field{Path: []string{"owner"}, Type: "string"}
	layout := []Projection{{Alias: "p_0001", Path: f.Path, Type: "string"}}
	a := ScalarArtifact{Version: ScalarArtifactVersion, TableUUID: "source", SnapshotID: 1, Location: "s3://bucket/data.parquet", LayoutHash: ScalarLayoutHash(layout), RowCount: 3}
	k := &schemacatalog.KeyInputEvidence{Version: schemacatalog.KeyInputEvidenceVersion, Invalid: schemacatalog.KeyInputInvalidMask("north-node")}
	p, err := NewPreparedFieldContracts(a, layout, []FieldWitness{{Projection: "p_0001", Field: f, KeyInputs: k}})
	tr := &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"opaque"}, Separator: "-"}
	fields := map[string]Field{"opaque": f}
	if err != nil || !p.CoversTransform(a, layout, tr, fields) {
		t.Fatal(err)
	}
	k.Invalid = 1023
	if !p.CoversTransform(a, layout, tr, fields) {
		t.Fatal("caller mutated immutable evidence")
	}
	tr.Separator = ":"
	if p.CoversTransform(a, layout, tr, fields) {
		t.Fatal("separator mismatch authorized")
	}
	tr.Separator = "-"
	other := a
	other.SnapshotID++
	if p.CoversTransform(other, layout, tr, fields) || p.CoversTransform(a, nil, tr, fields) {
		t.Fatal("source/selection mismatch authorized")
	}
	legacy, err := NewPreparedFieldContracts(a, layout, []FieldWitness{{Projection: "p_0001", Field: f}})
	if err != nil || legacy.CoversTransform(a, layout, tr, fields) {
		t.Fatal("field validity alone authorized transform", err)
	}
	wire, _ := json.Marshal(p)
	var restored PreparedFieldContracts
	if err := json.Unmarshal(wire, &restored); err != nil || restored.CoversTransform(a, layout, tr, fields) {
		t.Fatal("JSON restored capability", err)
	}
	tr.Operator = "future"
	if p.CoversTransform(a, layout, tr, fields) {
		t.Fatal("unknown operator authorized")
	}
}
