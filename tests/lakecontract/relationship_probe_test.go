package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeRelationshipMembershipShapes(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	put := func(col string, doc any) collectionapi.Schema {
		raw, _ := json.Marshal(doc)
		m := h.write("primary", col, "r", string(raw), false)
		return h.ready("primary", col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	}
	left := map[string]any{}
	for i := 0; i < 96; i++ {
		left[fmt.Sprintf("padding_%03d", i)] = fmt.Sprintf("unrelated-%d", i)
	}
	left["groups"] = []any{map[string]any{"refs": []any{map[string]any{"scope": "A", "id": 1}, map[string]any{"scope": "B", "id": 2}, map[string]any{"scope": "A", "id": 1}}}}
	l := put("refs", left)
	r := put("targets", map[string]any{"members": []any{map[string]any{"namespace": "A", "key": 2}, map[string]any{"namespace": "B", "key": 1}}})
	field := func(col string, g collectionapi.Schema, path string) string {
		for _, f := range h.fields("primary", col, g) {
			if f.Path == path {
				return f.ID
			}
		}
		t.Fatal("missing field", path)
		return ""
	}
	d := schemacatalog.RelationDefinition{
		Left: schemacatalog.RelationEndpoint{Collection: "refs", Generation: l.Generation}, Right: schemacatalog.RelationEndpoint{Collection: "targets", Generation: r.Generation}, KeyMode: schemacatalog.ElementTupleV1,
		Pairs: []schemacatalog.RelationPair{
			{Left: field("refs", l, `$["groups"][]["refs"][]["scope"]`), Right: field("targets", r, `$["members"][]["namespace"]`), Type: "string"},
			{Left: field("refs", l, `$["groups"][]["refs"][]["id"]`), Right: field("targets", r, `$["members"][]["key"]`), Type: "integer"},
		},
	}
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "refs"}
	probe := func(want int64) {
		p, e := h.ports.ProbeRelationship(context.Background(), c, schemacatalog.RelationshipProbe{Definition: d, Side: "left", MaxKeys: 8})
		if e != nil || p.Status != "exact" || p.ReferenceDistinct == nil || *p.ReferenceDistinct != 2 || p.MatchedDistinct == nil || *p.MatchedDistinct != want || p.LeftSource != l.Source || p.RightSource != r.Source {
			t.Fatal(p, e)
		}
	}
	probe(0) // same scalar sets, but no complete tuple matches
	r = put("targets", map[string]any{"members": []any{map[string]any{"namespace": "A", "key": 1}, map[string]any{"namespace": "B", "key": 1}}})
	d.Right.Generation = r.Generation
	probe(1)
	d.Pairs[1].Type = "string"
	if _, e := h.ports.ProbeRelationship(context.Background(), c, schemacatalog.RelationshipProbe{Definition: d, Side: "left", MaxKeys: 8}); e == nil {
		t.Fatal("integer/string coercion")
	}
	t.Log("nested compound tuple membership, duplicate elements, >96-field raw fallback, replacement and type guards pass")
}
