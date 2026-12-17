package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func constructedCase(t *testing.T, h *acceptanceHTTP, token, prefix, separator, start, end string, mutate bool) {
	t.Helper()
	left, right, id := prefix+"-parts", prefix+"-keys", prefix+"-relation"
	// Independent explicit reference string, not the implementation's evaluator.
	key := start + "acme" + separator + "editor" + separator + "1" + end
	raw := ` {"a":"acme","b":"editor","c":"1","account":"A","cost":7} `
	docs := []map[string]string{
		{"l1": raw, "l2": `{"a":"acme","b":"editor","c":null,"account":"A","cost":9}`, "l3": `{"b":"editor","c":"1","account":"A","cost":10}`, "l4": `{"a":"Acme","b":"editor","c":"1","account":"A","cost":11}`},
		{"r1": fmt.Sprintf(`{"key":%q,"account":"A"}`, key), "r2": fmt.Sprintf(`{"key":%q,"account":"A"}`, key), "r3": fmt.Sprintf(`{"key":%q,"account":"B"}`, key)},
	}
	var gens [2]collectionapi.Schema
	var fields [2]map[string]string
	for i, col := range []string{left, right} {
		after := []collectionapi.After{}
		for record, raw := range docs[i] {
			m := h.write(token, col, record, raw, false)
			after = append(after, collectionapi.After{RecordID: record, OperationID: m.op})
		}
		gens[i] = h.ready(token, col, after)
		fields[i] = map[string]string{}
		for _, f := range h.fields(token, col, gens[i]) {
			fields[i][f.Path] = f.ID
		}
	}
	tr := &schemacatalog.KeyTransform{Operator: schemacatalog.SegmentKeyV1, Fields: []string{fields[0][`$["a"]`], fields[0][`$["b"]`], fields[0][`$["c"]`]}, Separator: separator, Prefix: start, Suffix: end}
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: left, Generation: gens[0].Generation}, Right: schemacatalog.RelationEndpoint{Collection: right, Generation: gens[1].Generation}, Pairs: []schemacatalog.RelationPair{{Right: fields[1][`$["key"]`], Type: "string", LeftTransform: tr}, {Left: fields[0][`$["account"]`], Right: fields[1][`$["account"]`], Type: "string"}}}
	encoded, _ := json.Marshal(schemacatalog.RelationWrite{Definition: d})
	var forged map[string]any
	json.Unmarshal(encoded, &forged)
	forged["definition"].(map[string]any)["pairs"].([]any)[0].(map[string]any)["left_transform"].(map[string]any)["sql"] = "SELECT arbitrary_code"
	h.metadata(token, "PUT", "relationships/"+id+"-forged", forged, 400)
	h.metadata(token, "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: d}, 200)
	q := collectionapi.Query{Generation: gens[0].Generation, RightGeneration: gens[1].Generation, RelationshipRevision: 1, Plan: queryspec.Plan{Collection: left, Relation: id, Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	h.expect(token, left, "POST", "/queries/execute", q, "", 409)
	h.metadata(token, "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	q.RelationshipRevision = 2
	check := func() {
		t.Helper()
		q.Plan.Mode = "records"
		q.Plan.SumField = ""
		q.Plan.GroupBy = nil
		q.Plan.Output = "left"
		q.Plan.Predicates = nil
		b := h.expect(token, left, "POST", "/queries/execute", q, "", 200)
		var out collectionapi.Result
		if json.Unmarshal(b, &out) != nil || !out.Complete || out.Count != 1 || len(out.Records) != 1 || out.Records[0].ID != "l1" || out.Records[0].Raw != raw {
			t.Fatal("constructed raw oracle", string(b))
		}
		q.Plan.Mode = "sum"
		q.Plan.SumField = fields[0][`$["cost"]`]
		q.Plan.GroupBy = []string{fields[0][`$["account"]`]}
		b = h.expect(token, left, "POST", "/queries/execute", q, "", 200)
		out = collectionapi.Result{}
		if json.Unmarshal(b, &out) != nil || out.Count != 1 || out.Sum == nil || *out.Sum != "7" || len(out.Groups) == 0 {
			t.Fatal("constructed aggregate oracle", string(b))
		}
		q.Plan.Mode = "count"
		q.Plan.SumField = ""
		q.Plan.GroupBy = nil
		q.Plan.Output = "right"
		b = h.expect(token, left, "POST", "/queries/execute", q, "", 200)
		json.Unmarshal(b, &out)
		if out.Count != 2 {
			t.Fatal("constructed right parents", string(b))
		}
	}
	check()
	// Paged navigation includes both endpoint directions, without exposing values.
	for _, col := range []string{left, right} {
		b := h.metadata(token, "POST", "relationships/search", schemacatalog.RelationSearch{Collection: col, State: "approved", Limit: 1}, 200)
		var page schemacatalog.RelationPage
		if json.Unmarshal(b, &page) != nil || len(page.Relations) != 1 || page.Relations[0].ID != id || page.ExecutionPolicy != schemacatalog.RelationshipExecutionPolicy || page.Freshness != "revalidate_at_execution" {
			t.Fatal("navigation", string(b))
		}
	}
	if !mutate {
		return
	}
	// Opposite-side construction uses the same contract.
	reverse := d
	reverse.Left, reverse.Right = d.Right, d.Left
	reverse.Pairs = []schemacatalog.RelationPair{{Left: fields[1][`$["key"]`], RightTransform: tr, Type: "string"}, {Left: fields[1][`$["account"]`], Right: fields[0][`$["account"]`], Type: "string"}}
	h.metadata(token, "PUT", "relationships/"+id+"-reverse", schemacatalog.RelationWrite{Definition: reverse}, 200)
	h.metadata(token, "POST", "relationships/"+id+"-reverse/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	reverseQ := q
	reverseQ.Generation, reverseQ.RightGeneration = q.RightGeneration, q.Generation
	reverseQ.Plan = queryspec.Plan{Collection: right, Relation: id + "-reverse", Output: "left", Mode: "count"}
	b := h.expect(token, right, "POST", "/queries/execute", reverseQ, "", 200)
	var out collectionapi.Result
	json.Unmarshal(b, &out)
	if out.Count != 2 {
		t.Fatal(string(b))
	}
	tr.Operator = "join_segments_v2"
	h.metadata(token, "PUT", "relationships/"+id+"-unknown", schemacatalog.RelationWrite{Definition: d}, 400)
	tr.Operator = schemacatalog.SegmentKeyV1
	// Collision guard covers all current inputs, even a predicate-excluded row
	// with another missing component; it must not silently disappear from counts.
	m := h.write(token, left, "trap", fmt.Sprintf(`{"a":%q,"c":"1","account":"excluded","cost":99}`, "bad"+separator+"segment"), false)
	g := h.ready(token, left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	q.Generation = g.Generation
	q.Plan.Output = "left"
	q.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: fields[0][`$["account"]`], Op: "eq", Value: json.RawMessage(`"A"`)}}
	h.expect(token, left, "POST", "/queries/execute", q, "", 422)
	for _, bad := range []string{"nul\x00input", strings.Repeat("é", 2049)} {
		body, _ := json.Marshal(map[string]any{"a": bad, "c": "1", "account": "excluded", "cost": 99})
		m = h.write(token, left, "trap", string(body), false)
		g = h.ready(token, left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
		q.Generation = g.Generation
		h.expect(token, left, "POST", "/queries/execute", q, "", 422)
	}
	m = h.write(token, left, "trap", "", true)
	g = h.ready(token, left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	q.Generation = g.Generation
	check()
	// Changing a transform input type invalidates the approved binding.
	m = h.write(token, left, "l1", `{"a":"acme","b":42,"c":"1","account":"A","cost":7}`, false)
	g = h.ready(token, left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	q.Generation = g.Generation
	h.expect(token, left, "POST", "/queries/execute", q, "", 422)
	m = h.write(token, left, "l1", raw, false)
	g = h.ready(token, left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	q.Generation = g.Generation
	check()
	h.metadata(token, "POST", "relationships/"+id+"/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	h.expect(token, left, "POST", "/queries/execute", q, "", 409)
}

func TestLakeConstructedRelationships(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	constructedCase(t, h, "primary", "software", ":", "cpe:2.3:a:", ":*:*:*:*:*:*:*", true)
	constructedCase(t, h, "primary", "inventory", "|", "inventory'--:", "", true)
	b := h.metadata("other", "POST", "relationships/search", schemacatalog.RelationSearch{Collection: "software-parts", Limit: 10}, 200)
	var page schemacatalog.RelationPage
	if json.Unmarshal(b, &page) != nil || len(page.Relations) != 0 {
		t.Fatal("cross-tenant navigation", string(b))
	}
	t.Log("CPE-shaped and non-IT declared constructed keys: exact raw/count/group sum, both transform sides, null/missing, case sensitivity, duplicate/account scope, SQL-literal safety, collision refusal before filters, type drift and revocation pass")
}

func TestLakeConstructedProjected(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, s, _, _ := queueFixture(t)
	s, e := s.WithScalarProjections(16)
	if e != nil {
		t.Fatal(e)
	}
	a, e := lakerecords.NewAdmission(db, s, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	constructedCase(t, h, "primary", "projected", ":", "item:", "", true)
}

func TestLakeRelationNavigation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL")
	}
	ctx := context.Background()
	db := queueControl(t)
	ns := fmt.Sprintf("navigation-%d", time.Now().UnixNano())
	repo, _ := schemapg.New(db, ns)
	if e := repo.Init(ctx); e != nil {
		t.Fatal(e)
	}
	d := schemacatalog.DeclaredRelation{State: "draft", Actor: "fixture", Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "selected", Generation: 1}, Right: schemacatalog.RelationEndpoint{Collection: "target", Generation: 1}, Pairs: []schemacatalog.RelationPair{{Left: "a", Right: "b", Type: "string"}}}}
	for i := 0; i < 205; i++ {
		d.ID = fmt.Sprintf("r%03d", i)
		d.State = "draft"
		if i%2 == 1 {
			d.State = "revoked"
		}
		if _, e := repo.SaveRelation(ctx, "tenant", 0, d); e != nil {
			t.Fatal(e)
		}
	}
	search := schemacatalog.RelationSearch{Collection: "selected", State: "draft", Limit: 7}
	seen := map[string]bool{}
	for i := 0; i < 40; i++ {
		p, e := repo.SearchRelations(ctx, "tenant", search)
		if e != nil || len(p.Relations) > 7 {
			t.Fatal(p, e)
		}
		for _, d := range p.Relations {
			if seen[d.ID] || d.State != "draft" || d.ID <= search.AfterID {
				t.Fatal("pagination", d)
			}
			seen[d.ID] = true
		}
		if p.NextID == "" {
			break
		}
		search.AfterID = p.NextID
	}
	if len(seen) != 103 {
		t.Fatal("missing mapping", len(seen))
	}
	other, _ := schemapg.New(db, ns+"-other")
	search.AfterID = ""
	for _, r := range []*schemapg.Repository{repo, other} {
		tenant := "other"
		if r == other {
			tenant = "tenant"
		}
		p, e := r.SearchRelations(ctx, tenant, search)
		if e != nil || len(p.Relations) != 0 {
			t.Fatal("isolation", p, e)
		}
	}
	search.State = "revoked"
	p, e := repo.SearchRelations(ctx, "tenant", search)
	if e != nil || len(p.Relations) != 7 || p.NextID == "" {
		t.Fatal(p, e)
	}
	search.Limit = 101
	if _, e = repo.SearchRelations(ctx, "tenant", search); e == nil {
		t.Fatal("unbounded navigation")
	}
	t.Log("205 declarations; seven-item cursor pages, exact 103 draft IDs, state filtering and tenant/namespace isolation pass")
}
func TestLakeConstructedServing(t *testing.T) {
	h, token, prefix := servingClient(t)
	constructedCase(t, h, token, prefix, ":", "cpe:2.3:a:", ":*:*:*:*:*:*:*", false)
}

func TestLakeConstructedServingRestart(t *testing.T) {
	h, token, prefix := servingClient(t)
	if os.Getenv("LAKE_SERVING_VERIFY_RESTART") != "1" {
		t.Skip("explicit read-only restart verification")
	}
	left, right, id := prefix+"-parts", prefix+"-keys", prefix+"-relation"
	lg, rg := h.ready(token, left, nil), h.ready(token, right, nil)
	b := h.metadata(token, "GET", "relationships/"+id, nil, 200)
	var d schemacatalog.DeclaredRelation
	if json.Unmarshal(b, &d) != nil || d.State != "approved" || d.Revision != 2 || len(d.Bindings) != 2 || d.Bindings[0].LeftTransform == nil || len(d.Bindings[0].LeftInputs) != 3 {
		t.Fatal("persisted transform authority", string(b))
	}
	q := collectionapi.Query{Generation: lg.Generation, RightGeneration: rg.Generation, RelationshipRevision: 2, Plan: queryspec.Plan{Collection: left, Relation: id, Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	b = h.expect(token, left, "POST", "/queries/execute", q, "", 200)
	var out collectionapi.Result
	if json.Unmarshal(b, &out) != nil || !out.Complete || out.Count != 1 || len(out.Records) != 1 || out.Records[0].Raw != ` {"a":"acme","b":"editor","c":"1","account":"A","cost":7} ` {
		t.Fatal("post-restart constructed raw oracle", string(b))
	}
}
