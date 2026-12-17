package lakecontract

import (
	"encoding/json"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
	"os"
	"testing"
)

func TestLakeRelationshipServing(t *testing.T) {
	h, token, prefix := servingClient(t)
	left, right := prefix+"-left", prefix+"-right"
	for _, col := range []string{left, right} {
		count := 16
		if col == right {
			count = 32
		}
		m := h.write(token, col, "r", relationshipDocument(20261012, 0, count), false)
		h.ready(token, col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	}
	checkRelationshipServing(t, h, token, left, right)
}
func TestLakeRelationshipServingRestart(t *testing.T) {
	h, token, prefix := servingClient(t)
	if os.Getenv("LAKE_SERVING_VERIFY_RESTART") != "1" {
		t.Skip("explicit post-restart verification")
	}
	checkRelationshipServing(t, h, token, prefix+"-left", prefix+"-right")
}
func checkRelationshipServing(t *testing.T, h *acceptanceHTTP, token, left, right string) {
	t.Helper()
	g := h.ready(token, left, nil)
	field := ""
	for _, f := range h.fields(token, left, g) {
		if f.Path == `$["a.b[]"][]["q7"]` {
			field = f.ID
		}
	}
	if field == "" {
		t.Fatal("inference did not discover field")
	}
	b := h.expect(token, left, "POST", "/fields/"+field+"/relationships/search", schemacatalog.RelationshipSearch{Generation: g.Generation, Limit: 32}, "", 200)
	var p schemacatalog.RelationshipPage
	if json.Unmarshal(b, &p) != nil || p.Truncated || !p.Eligible || len(p.Candidates) != 1 {
		t.Fatal(string(b))
	}
	r := p.Candidates[0]
	if r.Right.Collection != right || r.State != "proposed" || r.Executable || r.Evidence.Matched != 16 || r.Evidence.LeftContainment != 1 || r.Evidence.RightContainment != 0.5 {
		t.Fatal("relationship oracle", r)
	}
	t.Log("standalone service discovers the other collection from automatically inferred value evidence; exact directional set oracle matches; no mappings supplied")
}
