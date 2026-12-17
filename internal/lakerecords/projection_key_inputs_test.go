package lakerecords

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestProjectionKeyInputEvidence(t *testing.T) {
	for _, compact := range []bool{false, true} {
		db := stageTestDB(t)
		f := QueryField{Path: []string{"o", "a/b"}, Type: "string"}
		layout := []scalarProjection{{Alias: "p_0001", Path: f.Path, Type: "string"}}
		write := writeScalarArtifact
		if compact {
			layout = []scalarProjection{{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{f, {Array: []string{"aliases"}, Path: []string{}, Type: "string"}}}}
			write = writeTypedArtifact
		}
		s, _, raw := projectionExecutionFixture(t, db, layout, []string{`{"o":{"a/b":"north-node"}}`, `{"o":{"a/b":null}}`, `{}`, ""}, 1, "c")
		var e projectionFieldEvidence
		if _, err := write(context.Background(), db, raw, nil, filepath.Join(t.TempDir(), "key.parquet"), layout, projectionSourceBinding{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Fields: &e}); err != nil {
			t.Fatal(err)
		}
		if e.Fields[0].KeyInputs == nil || e.Fields[0].KeyInputs.Invalid != schemacatalog.KeyInputInvalidMask("north-node") {
			t.Fatal("writer did not measure exact string validity", e)
		}
		tr := &schemacatalog.KeyTransform{Operator: schemacatalog.DelimiterPrefixV1, Fields: []string{"id"}, Separator: "-"}
		fields := map[string]QueryField{"id": f}
		proof, err := admitProjectionFieldContracts(*s.projectionArtifact, layout, &e)
		if err != nil || !proof.CoversTransform(*s.projectionArtifact, layout, tr, fields) {
			t.Fatal("valid publication not admitted", err)
		}
		// The legacy binary logical plan must use the same admission rule as
		// join trees. This is a compiler check; the multi-join oracle executes SQL.
		s.fieldContracts = proof
		cat := QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {ValidateTypes: true, Fields: fields}, "d": {ValidateTypes: true, Fields: fields}}, Relations: map[string]queryspec.Relation{"r": {Left: "c", Right: "d", Pairs: []queryspec.Pair{{LeftTransform: tr, Right: "id"}}}}}
		cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": s, "d": s}, projectedReady: map[string]bool{"left": true, "right": true}}
		plan := QueryPlan{Relation: "r", Output: "left", Mode: "count"}
		compiled, err := compileLakeQuery(cut, cat, plan, QueryLimits{Rows: 10, Bytes: 4096})
		if err != nil || compiled.transforms {
			t.Fatal("binary plan retained proven transform guard", err)
		}
		tr.Separator = "/"
		if proof.CoversTransform(*s.projectionArtifact, layout, tr, fields) {
			t.Fatal("different separator authorized")
		}
		compiled, err = compileLakeQuery(cut, cat, plan, QueryLimits{Rows: 10, Bytes: 4096})
		if err != nil || !compiled.transforms {
			t.Fatal("binary plan dropped unproven transform guard", err)
		}
		tr.Separator = "-"
		wire, _ := json.Marshal(e)
		digest, err := projectionFieldsDigest(wire, *s.projectionArtifact)
		if err != nil {
			t.Fatal(err)
		}
		e.Fields[0].KeyInputs.Invalid = 0
		changed, _ := json.Marshal(e)
		if h, err := projectionFieldsDigest(changed, *s.projectionArtifact); err != nil || h == digest {
			t.Fatal("key evidence not bound by publication digest", err)
		}
		// A valid mask cannot upgrade an unknown field/ancestor.
		e.Fields[0].Unknown = 1
		proof, err = admitProjectionFieldContracts(*s.projectionArtifact, layout, &e)
		if err != nil || proof.CoversTransform(*s.projectionArtifact, layout, tr, fields) {
			t.Fatal("unknown input promoted", err)
		}
	}
}

func TestProjectionKeyInputMergeLegacy(t *testing.T) {
	unit := func(mask int64) *projectionFieldEvidence {
		return &projectionFieldEvidence{Version: projectionFieldVersion, Layout: queryspec.ScalarLayoutHash([]scalarProjection{{Alias: "p_0001", Path: []string{"v"}, Type: "string"}}), Rows: 1, Live: 1, Fields: []projectionFieldCount{{Field: QueryField{Path: []string{"v"}, Type: "string"}, KeyInputs: &schemacatalog.KeyInputEvidence{Version: schemacatalog.KeyInputEvidenceVersion, Invalid: mask}}}}
	}
	a, b := unit(1), unit(2)
	var sum *projectionFieldEvidence
	if err := mergeProjectionFields(&sum, a); err != nil {
		t.Fatal(err)
	}
	if err := mergeProjectionFields(&sum, b); err != nil {
		t.Fatal(err)
	}
	if sum.Fields[0].KeyInputs.Invalid != 3 || a.Fields[0].KeyInputs.Invalid != 1 || b.Fields[0].KeyInputs.Invalid != 2 {
		t.Fatal("merge lost invalidity or mutated unit")
	}
	legacy := unit(0)
	legacy.Fields[0].KeyInputs = nil
	for _, first := range []bool{false, true} {
		sum = nil
		parts := []*projectionFieldEvidence{a, legacy, b}
		if first {
			parts = []*projectionFieldEvidence{legacy, a, b}
		}
		for _, p := range parts {
			if err := mergeProjectionFields(&sum, p); err != nil {
				t.Fatal(err)
			}
		}
		if sum.Fields[0].KeyInputs != nil {
			t.Fatal("legacy unit silently upgraded")
		}
	}
	for _, bad := range []*schemacatalog.KeyInputEvidence{{Version: "future"}, {Version: schemacatalog.KeyInputEvidenceVersion, Invalid: -1}, {Version: schemacatalog.KeyInputEvidenceVersion, Invalid: 1024}} {
		e := unit(0)
		e.Fields[0].KeyInputs = bad
		if err := e.validate(e.Layout, e.Rows); err == nil {
			t.Fatal("invalid version/mask accepted")
		}
	}
}
