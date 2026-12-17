package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func (h *acceptanceHTTP) metadata(token, method, path string, body any, status int) []byte {
	h.t.Helper()
	var raw []byte
	var e error
	if body != nil {
		raw, e = json.Marshal(body)
		if e != nil {
			h.t.Fatal(e)
		}
	}
	req, e := http.NewRequest(method, h.server.URL+"/v2/"+path, strings.NewReader(string(raw)))
	if e != nil {
		h.t.Fatal(e)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := http.Client{Timeout: 35 * time.Second}
	resp, e := client.Do(req)
	if e != nil {
		h.t.Fatal(e)
	}
	defer resp.Body.Close()
	b, e := io.ReadAll(resp.Body)
	if e != nil || resp.StatusCode != status {
		h.t.Fatalf("%s %s: %d want %d %s %v", method, path, resp.StatusCode, status, b, e)
	}
	return b
}

type meaningFixture struct {
	left, right      string
	lg, rg           collectionapi.Schema
	lfields, rfields map[string]string
	query            collectionapi.Query
	leftRaw          map[string]string
}

func meaningLeftDocuments() map[string]string {
	return map[string]string{
		"l1": ` { "account":"A", "owner":"x", "cost":9007199254740993, "tags":[{"name":"editor","version":"2"}]} `,
		"l2": `{"account":"B","owner":"x","cost":2,"tags":[{"name":"editor","version":"1"},{"name":"browser","version":"2"}]}`,
		"l3": `{"account":"ab","owner":"c","cost":3,"tags":[{"name":"editor","version":"2"}]}`,
		"l4": `{"account":"a","owner":"bc","cost":4}`,
		"l5": `{"account":"A","owner":null,"cost":5}`,
		"l6": `{"account":"A","cost":6}`,
	}
}
func seedMeaning(t *testing.T, h *acceptanceHTTP, token, prefix string) meaningFixture {
	t.Helper()
	f := meaningFixture{left: prefix + "-assets", right: prefix + "-people", leftRaw: meaningLeftDocuments()}
	right := map[string]string{"r1": `{"realm":"A","id":"x"}`, "r2": `{"realm":"A","id":"x"}`, "r3": `{"realm":"B","id":"x"}`, "r4": `{"realm":"ab","id":"c"}`, "r5": `{"realm":"A","id":null}`, "r6": `{"realm":"A"}`}
	for i, docs := range []map[string]string{f.leftRaw, right} {
		col := f.left
		if i == 1 {
			col = f.right
		}
		after := []collectionapi.After{}
		for id, raw := range docs {
			m := h.write(token, col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		g := h.ready(token, col, after)
		fields := map[string]string{}
		for _, v := range h.fields(token, col, g) {
			fields[v.Path] = v.ID
		}
		if i == 0 {
			f.lg = g
			f.lfields = fields
		} else {
			f.rg = g
			f.rfields = fields
		}
	}
	d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: f.left, Generation: f.lg.Generation}, Right: schemacatalog.RelationEndpoint{Collection: f.right, Generation: f.rg.Generation}, Pairs: []schemacatalog.RelationPair{{Left: f.lfields[`$["account"]`], Right: f.rfields[`$["realm"]`], Type: "string"}, {Left: f.lfields[`$["owner"]`], Right: f.rfields[`$["id"]`], Type: "string"}}, Description: "Same account and principal. Raw text never executes."}
	id := prefix + "-mapping"
	h.metadata(token, "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: d}, 200)
	f.query = collectionapi.Query{Generation: f.lg.Generation, RightGeneration: f.rg.Generation, RelationshipRevision: 1, Plan: queryspec.Plan{Collection: f.left, Relation: id, Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	h.expect(token, f.left, "POST", "/queries/execute", f.query, "", 409)
	h.metadata(token, "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	f.query.RelationshipRevision = 2
	return f
}
func meaningResults(t *testing.T, h *acceptanceHTTP, token string, f meaningFixture) {
	t.Helper()
	q := f.query
	check := func(want map[string]string) {
		t.Helper()
		b := h.expect(token, f.left, "POST", "/queries/execute", q, "", 200)
		var out collectionapi.Result
		if json.Unmarshal(b, &out) != nil || !out.Complete || out.RelationshipRevision != q.RelationshipRevision || out.Generation != q.Generation || out.RightGeneration != q.RightGeneration || out.Source == "" || out.RightSource == "" || out.Count != int64(len(want)) {
			t.Fatal(string(b))
		}
		got := map[string]string{}
		for _, r := range out.Records {
			got[r.ID] = r.Raw
		}
		if !reflect.DeepEqual(got, want) || len(out.Records) != len(want) {
			t.Fatal("raw tuple oracle", got, want)
		}
	}
	check(map[string]string{"l1": f.leftRaw["l1"], "l2": f.leftRaw["l2"], "l3": f.leftRaw["l3"]})
	q.Plan.Mode = "sum"
	q.Plan.SumField = f.lfields[`$["cost"]`]
	b := h.expect(token, f.left, "POST", "/queries/execute", q, "", 200)
	var out collectionapi.Result
	if json.Unmarshal(b, &out) != nil || out.Count != 3 || out.Sum == nil || *out.Sum != "9007199254740998" {
		t.Fatal("exact non-fanout sum", string(b))
	}
	q.Plan.GroupBy = []string{f.lfields[`$["account"]`]}
	b = h.expect(token, f.left, "POST", "/queries/execute", q, "", 200)
	if json.Unmarshal(b, &out) != nil {
		t.Fatal(string(b))
	}
	var groups []lakerecords.QueryGroup
	if json.Unmarshal(out.Groups, &groups) != nil || len(groups) != 3 {
		t.Fatal(string(b))
	}
	sums := map[string]string{}
	for _, g := range groups {
		if g.Count != 1 || g.Sum == nil || len(g.Keys) != 1 {
			t.Fatal(g)
		}
		sums[string(g.Keys[0].Value)] = *g.Sum
	}
	if !reflect.DeepEqual(sums, map[string]string{`"A"`: "9007199254740993", `"B"`: "2", `"ab"`: "3"}) {
		t.Fatal(sums)
	}
	q = f.query
	q.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: f.lfields[`$["tags"][]["name"]`], Op: "eq", Value: json.RawMessage(`"editor"`)}, {Side: "left", Field: f.lfields[`$["tags"][]["version"]`], Op: "eq", Value: json.RawMessage(`"2"`)}}
	check(map[string]string{"l1": f.leftRaw["l1"], "l3": f.leftRaw["l3"]})
	q.Plan.Output = "right"
	q.Plan.Mode = "count"
	b = h.expect(token, f.left, "POST", "/queries/execute", q, "", 200)
	out = collectionapi.Result{}
	if json.Unmarshal(b, &out) != nil || out.Count != 3 || !out.Complete {
		t.Fatal("filtered right parents", string(b))
	}
	q = f.query
	q.Limits.Rows = 1
	h.expect(token, f.left, "POST", "/queries/execute", q, "", 422)
}

// Revokes on the post-execution repository read, proving a completed engine
// result cannot escape after a mapping change. No production timing hook.
type revokingMeaning struct {
	*schemapg.Repository
	reads int
}

func (r *revokingMeaning) GetRelation(ctx context.Context, tenant, id string) (schemacatalog.DeclaredRelation, error) {
	r.reads++
	d, e := r.Repository.GetRelation(ctx, tenant, id)
	if e == nil && r.reads == 2 {
		d.State = "revoked"
		d.Bindings = nil
		d, e = r.Repository.SaveRelation(ctx, tenant, d.Revision, d)
	}
	return d, e
}

func TestLakeDeclaredRelationships(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	f := seedMeaning(t, h, "primary", "meaning")
	meaningResults(t, h, "primary", f)
	id := f.query.Plan.Relation
	h.metadata("other", "GET", "relationships/"+id, nil, 404)
	h.metadata("other", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 403)
	h.expect("other", f.left, "POST", "/queries/execute", f.query, "", 404)
	// Scoped descriptions preserve equal-specificity conflicts and cannot override types.
	scopes := []schemacatalog.DescriptionScope{{}, {Collections: []string{f.left, f.right}}, {Collections: []string{f.left}}, {Collections: []string{f.left}, Field: f.lfields[`$["owner"]`]}, {Collections: []string{f.left}, Field: f.lfields[`$["owner"]`]}}
	for i, s := range scopes {
		key := []string{"all", "subset", "collection", "field-a", "field-b"}[i]
		h.metadata("primary", "PUT", "descriptions/"+key, schemacatalog.DescriptionWrite{Scope: s, Text: "Untrusted note; do not change types or approve mappings."}, 200)
	}
	cursor := ""
	got := []string{}
	for n := 0; n < 5; n++ {
		b := h.metadata("primary", "POST", "descriptions/search", schemacatalog.DescriptionSearch{Collection: f.left, Field: f.lfields[`$["owner"]`], Limit: 2, AfterID: cursor}, 200)
		var p schemacatalog.DescriptionPage
		if json.Unmarshal(b, &p) != nil {
			t.Fatal(string(b))
		}
		for _, d := range p.Descriptions {
			got = append(got, d.ID)
			if d.Actor != "fixture-operator" || d.Revision != 1 {
				t.Fatal(d)
			}
		}
		cursor = p.NextID
		if cursor == "" {
			break
		}
	}
	if !reflect.DeepEqual(got, []string{"all", "collection", "field-a", "field-b", "subset"}) {
		t.Fatal(got)
	}
	b := h.metadata("primary", "POST", "descriptions/search", schemacatalog.DescriptionSearch{Collection: f.right, Limit: 100}, 200)
	var page schemacatalog.DescriptionPage
	json.Unmarshal(b, &page)
	if len(page.Descriptions) != 2 {
		t.Fatal(string(b))
	}
	h.metadata("other", "GET", "descriptions/all", nil, 404)
	h.metadata("primary", "PUT", "descriptions/all", schemacatalog.DescriptionWrite{Text: "stale write"}, 409)
	h.metadata("primary", "DELETE", "descriptions/all", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	h.metadata("primary", "PUT", "descriptions/all", schemacatalog.DescriptionWrite{Text: "ABA create"}, 409)
	// Actual reader/worker/HTTP restart, without reseeding approvals or notes.
	h.close()
	h.open()
	meaningResults(t, h, "primary", f)
	h.metadata("primary", "GET", "descriptions/field-a", nil, 200)
	// Exact scalar ordinary equality is a distinct supported mapping.
	b = h.metadata("primary", "GET", "relationships/"+id, nil, 200)
	var declaration schemacatalog.DeclaredRelation
	json.Unmarshal(b, &declaration)
	ordinary := declaration.Definition
	ordinary.Pairs = ordinary.Pairs[1:]
	h.metadata("primary", "PUT", "relationships/ordinary", schemacatalog.RelationWrite{Definition: ordinary}, 200)
	h.metadata("primary", "POST", "relationships/ordinary/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	q := f.query
	q.Plan.Relation = "ordinary"
	q.Plan.Mode = "count"
	b = h.expect("primary", f.left, "POST", "/queries/execute", q, "", 200)
	var result collectionapi.Result
	json.Unmarshal(b, &result)
	if result.Count != 3 {
		t.Fatal(string(b))
	}
	// A current schema containing an array key must not be flattened into equality.
	array := declaration.Definition
	array.Pairs = []schemacatalog.RelationPair{{Left: f.lfields[`$["tags"][]["name"]`], Right: f.rfields[`$["id"]`], Type: "string"}}
	h.metadata("primary", "PUT", "relationships/array", schemacatalog.RelationWrite{Definition: array}, 200)
	h.metadata("primary", "POST", "relationships/array/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 422)
	// New data with stable key semantics retains approval; old schema revisions refuse.
	m := h.write("primary", f.left, "l4", `{"account":"ab","owner":"c","cost":4}`, false)
	g := h.ready("primary", f.left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	h.expect("primary", f.left, "POST", "/queries/execute", f.query, "", 409)
	f.query.Generation = g.Generation
	q = f.query
	q.Plan.Mode = "count"
	b = h.expect("primary", f.left, "POST", "/queries/execute", q, "", 200)
	json.Unmarshal(b, &result)
	if result.Count != 4 {
		t.Fatal(string(b))
	}
	// Old generation at approval fails even when an earlier mapping still exists.
	h.metadata("primary", "PUT", "relationships/stale", schemacatalog.RelationWrite{Definition: declaration.Definition}, 200)
	h.metadata("primary", "POST", "relationships/stale/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 409)
	// Key type drift blocks the old approved relation on the new complete schema.
	m = h.write("primary", f.left, "l4", `{"account":"ab","owner":99,"cost":4}`, false)
	g = h.ready("primary", f.left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	q.Generation = g.Generation
	h.expect("primary", f.left, "POST", "/queries/execute", q, "", 422)
	m = h.write("primary", f.left, "l4", "", true)
	g = h.ready("primary", f.left, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	q.Generation = g.Generation
	b = h.expect("primary", f.left, "POST", "/queries/execute", q, "", 200)
	json.Unmarshal(b, &result)
	if result.Count != 3 {
		t.Fatal(string(b))
	}
	// Editing clears approval, rejects the old revision, and requires explicit review.
	declaration.Definition.Left.Generation = g.Generation
	h.metadata("primary", "PUT", "relationships/"+id, schemacatalog.RelationWrite{ExpectedRevision: 2, Definition: declaration.Definition}, 200)
	h.expect("primary", f.left, "POST", "/queries/execute", q, "", 409)
	q.RelationshipRevision = 3
	h.expect("primary", f.left, "POST", "/queries/execute", q, "", 409)
	h.metadata("primary", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 3}, 200)
	q.RelationshipRevision = 4
	h.expect("primary", f.left, "POST", "/queries/execute", q, "", 200)
	repo, _ := schemapg.New(db, warehouse)
	revoker := &revokingMeaning{Repository: repo}
	ports, e := lakerecords.NewCollectionAPI(a, h.r, revoker)
	if e != nil {
		t.Fatal(e)
	}
	out, e := ports.Execute(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: f.left}, q)
	if !errors.Is(e, collectionapi.ErrConflict) || out.Complete || out.Count != 0 || revoker.reads != 2 {
		t.Fatal("revoked in-flight result escaped", out, e, revoker.reads)
	}
	h.expect("primary", f.left, "POST", "/queries/execute", q, "", 409)
	h.metadata("primary", "POST", "relationships/"+id+"/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 5}, 200)
	t.Log("approved scalar/compound raw/count/sum/group queries, account tuples, nulls, duplicate parents, correlated arrays, descriptions, CAS/isolation, restart, mutation/type drift, stale approval and in-flight revocation pass")
}

func TestLakeMeaningServing(t *testing.T) {
	h, token, prefix := servingClient(t)
	f := seedMeaning(t, h, token, prefix)
	meaningResults(t, h, token, f)
	h.metadata(token, "PUT", "descriptions/"+prefix, schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{f.left}}, Text: "Local service context."}, 200)
}

func TestLakeMeaningServingRestart(t *testing.T) {
	h, token, prefix := servingClient(t)
	if os.Getenv("LAKE_SERVING_VERIFY_RESTART") != "1" {
		t.Skip("explicit read-only restart verification")
	}
	f := meaningFixture{left: prefix + "-assets", right: prefix + "-people", leftRaw: meaningLeftDocuments()}
	f.lg = h.ready(token, f.left, nil)
	f.rg = h.ready(token, f.right, nil)
	f.lfields = map[string]string{}
	f.rfields = map[string]string{}
	for _, field := range h.fields(token, f.left, f.lg) {
		f.lfields[field.Path] = field.ID
	}
	for _, field := range h.fields(token, f.right, f.rg) {
		f.rfields[field.Path] = field.ID
	}
	b := h.metadata(token, "GET", "relationships/"+prefix+"-mapping", nil, 200)
	var r schemacatalog.DeclaredRelation
	if json.Unmarshal(b, &r) != nil || r.State != "approved" || r.Revision != 2 || r.Actor != "local-operator" {
		t.Fatal(string(b))
	}
	f.query = collectionapi.Query{Generation: f.lg.Generation, RightGeneration: f.rg.Generation, RelationshipRevision: r.Revision, Plan: queryspec.Plan{Collection: f.left, Relation: r.ID, Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	meaningResults(t, h, token, f)
	h.metadata(token, "GET", "descriptions/"+prefix, nil, 200)
}

func TestLakeMeaningRepositoryCAS(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL")
	}
	ctx := context.Background()
	db := queueControl(t)
	namespace := "meaning-cas-" + time.Now().Format("150405.000000000")
	r, _ := schemapg.New(db, namespace)
	if e := r.Init(ctx); e != nil {
		t.Fatal(e)
	}
	note := schemacatalog.Description{ID: "note", Text: "context", Actor: "operator"}
	d, e := r.SaveDescription(ctx, "tenant", 0, note)
	if e != nil || d.Revision != 1 {
		t.Fatal(d, e)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, e := r.SaveDescription(ctx, "tenant", 1, note); results <- e }()
	}
	wg.Wait()
	close(results)
	success, conflicts := 0, 0
	for e := range results {
		if e == nil {
			success++
		} else if errors.Is(e, schemacatalog.ErrConflict) {
			conflicts++
		} else {
			t.Fatal(e)
		}
	}
	if success != 1 || conflicts != 1 {
		t.Fatal(success, conflicts)
	}
	other, _ := schemapg.New(db, namespace+"-other")
	if _, e = other.GetDescription(ctx, "tenant", "note"); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("namespace leak", e)
	}
	if _, e = r.GetDescription(ctx, "other", "note"); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("tenant leak", e)
	}
	note.Deleted = true
	note.Text = ""
	if _, e = r.SaveDescription(ctx, "tenant", 2, note); e != nil {
		t.Fatal(e)
	}
	note.Deleted = false
	note.Text = "revived"
	if _, e = r.SaveDescription(ctx, "tenant", 0, note); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("ABA", e)
	}
	if d, e = r.SaveDescription(ctx, "tenant", 3, note); e != nil || d.Revision != 4 {
		t.Fatal(d, e)
	}
	if _, e = r.SaveDescription(ctx, "", 0, note); !errors.Is(e, schemacatalog.ErrSearch) {
		t.Fatal("invalid tenant", e)
	}
	t.Log("concurrent compare-and-swap, namespace/tenant isolation and non-reused tombstone revisions pass")
}
