package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

type treeFixture struct {
	h           *acceptanceHTTP
	generations map[string]collectionapi.Schema
	fields      map[string]map[string]string
}

func (f *treeFixture) seed(col string, docs map[string]string) {
	after := []collectionapi.After{}
	for id, raw := range docs {
		m := f.h.write("primary", col, id, raw, false)
		after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
	}
	g := f.h.ready("primary", col, after)
	f.generations[col] = g
	f.fields[col] = map[string]string{}
	for _, field := range f.h.fields("primary", col, g) {
		f.fields[col][field.Path] = field.ID
	}
}
func (f *treeFixture) relation(id, left, right, lp, rp, mode string) {
	d := schemacatalog.RelationDefinition{KeyMode: mode, Left: schemacatalog.RelationEndpoint{Collection: left, Generation: f.generations[left].Generation}, Right: schemacatalog.RelationEndpoint{Collection: right, Generation: f.generations[right].Generation}, Pairs: []schemacatalog.RelationPair{{Left: f.fields[left][lp], Right: f.fields[right][rp], Type: "string"}}}
	f.h.metadata("primary", "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: d}, 200)
	f.h.metadata("primary", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
}
func (f *treeFixture) query(root string, cols, relations []string) collectionapi.Query {
	q := collectionapi.Query{Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: root, Output: root, Relations: relations, Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	for _, col := range cols {
		q.Collections = append(q.Collections, collectionapi.CollectionVersion{Collection: col, Generation: f.generations[col].Generation})
	}
	for _, id := range relations {
		q.Relationships = append(q.Relationships, collectionapi.RelationshipVersion{ID: id, Revision: 2})
	}
	return q
}
func (f *treeFixture) pred(col, path, op, value string) queryspec.Predicate {
	return queryspec.Predicate{Side: col, Field: f.fields[col][path], Op: op, Value: json.RawMessage(value)}
}
func treeAnswer(t *testing.T, h *acceptanceHTTP, q collectionapi.Query, count int64, sum string, ids ...string) collectionapi.Result {
	t.Helper()
	b := h.expect("primary", q.Plan.Collection, "POST", "/queries/execute", q, "", 200)
	var out collectionapi.Result
	if json.Unmarshal(b, &out) != nil || !out.Complete || out.Count != count || len(out.Collections) != len(q.Collections) || !reflect.DeepEqual(out.Relationships, q.Relationships) {
		t.Fatal(string(b))
	}
	for i, v := range out.Collections {
		if v.Collection != q.Collections[i].Collection || v.Generation != q.Collections[i].Generation || v.Source == "" {
			t.Fatal("source vector", string(b))
		}
	}
	if sum != "" && (out.Sum == nil || *out.Sum != sum) {
		t.Fatal("sum", string(b))
	}
	if q.Plan.Mode == "records" {
		got := []string{}
		for _, r := range out.Records {
			got = append(got, r.ID)
		}
		if !reflect.DeepEqual(got, append([]string{}, ids...)) {
			t.Fatal("record oracle", got, ids)
		}
	}
	return out
}

const treeAssetRaw = ` {"region":"west","cost":9007199254740993,"members":[{"id":"u1","dept":"d1","active":true},{"id":"u1","dept":"d1","active":true}]} `

func seedJoinTree(h *acceptanceHTTP) treeFixture {
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	// a2 deliberately matches the owner edge and department edge in DIFFERENT
	// array elements. Independent per-edge parent matches would give a bad answer.
	f.seed("assets", map[string]string{"a1": treeAssetRaw, "a2": `{"region":"east","cost":2,"members":[{"id":"u1","dept":"d2","active":true},{"id":"u2","dept":"d1","active":true}]}`, "a3": `{"region":"west","cost":7,"members":[{"id":"u1","dept":"d1","active":false}]}`, "a4": `{"region":null,"cost":5,"members":[]}`})
	f.seed("people", map[string]string{"p1": `{"id":"u1","team":"t1"}`, "p2": `{"id":"u1","team":"t1"}`, "p3": `{"id":"u2","team":"t2"}`})
	f.seed("teams", map[string]string{"t1": `{"id":"t1","enabled":true}`, "t2": `{"id":"t2","enabled":false}`})
	f.seed("departments", map[string]string{"d1": `{"id":"d1","enabled":true}`, "d2": `{"id":"d2","enabled":false}`})
	f.relation("owners", "assets", "people", `$["members"][]["id"]`, `$["id"]`, schemacatalog.ElementTupleV1)
	f.relation("teams", "people", "teams", `$["team"]`, `$["id"]`, "")
	f.relation("departments", "assets", "departments", `$["members"][]["dept"]`, `$["id"]`, schemacatalog.ElementTupleV1)
	return f
}

func TestLakeJoinTree(t *testing.T) {
	for _, projected := range []bool{false, true} {
		name := "raw"
		if projected {
			name = "projected"
		}
		t.Run(name, func(t *testing.T) { runLakeJoinTree(t, projected) })
	}
}

func runLakeJoinTree(t *testing.T, projected bool) {
	runLakeJoinTreePhysical(t, projected, false)
}

func TestLakeSubtreeJoinTree(t *testing.T) { runLakeJoinTreePhysical(t, true, true) }

func runLakeJoinTreePhysical(t *testing.T, projected, subtree bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		if subtree {
			store = store.WithSubtreeProjections()
		}
		a, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	if subtree {
		// Establish the full representative array group before nondeterministic
		// map-order seeding; this is fixture setup, not a caller schema contract.
		m := h.write("primary", "assets", "a1", treeAssetRaw, false)
		h.ready("primary", "assets", []collectionapi.After{{RecordID: "a1", OperationID: m.op}})
	}
	f := seedJoinTree(h)
	q := f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"teams", "departments", "owners"}) // deliberately not traversal order
	q.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	out := treeAnswer(t, h, q, 2, "", "a1", "a3")
	if out.Records[0].Raw != treeAssetRaw {
		t.Fatal("raw bytes changed")
	}
	if subtree {
		cut, e := h.r.Capture(context.Background(), "acceptance-primary", []string{"assets"}, nil)
		if e != nil {
			t.Fatal(e)
		}
		cat := lakerecords.QueryCatalog{Tenant: "acceptance-primary", Collections: map[string]lakerecords.QueryCollection{"assets": {Fields: map[string]lakerecords.QueryField{"active": {Array: []string{"members"}, Path: []string{"active"}, Type: "boolean"}}}}}
		probe := lakerecords.QueryPlan{Collection: "assets", Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "active", `true`)}}
		got, e := h.r.Execute(context.Background(), cut, cat, probe, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
		if e != nil || got.Count != 2 || got.Strategy != "pinned_compact_subtree" {
			t.Fatal("subtree fixture fell back", got, e)
		}
		pageQuery := q
		pageQuery.Limits.Rows = 1
		var first, last collectionapi.RecordPage
		if json.Unmarshal(h.expect("primary", "assets", "POST", "/queries/pages/start", pageQuery, "", 200), &first) != nil || !first.HasMore || first.Returned != 1 || first.Records[0].Raw != treeAssetRaw {
			t.Fatal("first projected page", first)
		}
		h.close()
		h.open()
		if json.Unmarshal(h.expect("primary", "assets", "POST", "/queries/pages/continue", map[string]string{"cursor": first.NextCursor}, "", 200), &last) != nil || last.HasMore || last.Returned != 1 || last.Records[0].ID != "a3" {
			t.Fatal("restored projected page", last)
		}
		h.expect("primary", "assets", "POST", "/queries/pages/close", map[string]string{"cursor": first.NextCursor}, "", 204)
	}
	q.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{f.pred("assets", `$["members"][]["active"]`, "eq", "true")}}, {Predicates: []queryspec.Predicate{f.pred("assets", `$["region"]`, "eq", `"west"`)}}}
	// a1 matches both OR branches and has duplicate memberships/target parents.
	// Still exactly one contribution per parent, including the >2^53 value.
	treeAnswer(t, h, q, 2, "", "a1", "a3")
	q.Plan.Mode = "sum"
	q.Plan.SumField = f.fields["assets"][`$["cost"]`]
	q.Plan.GroupBy = []string{f.fields["assets"][`$["region"]`]}
	out = treeAnswer(t, h, q, 2, "9007199254741000")
	var groups []lakerecords.QueryGroup
	if json.Unmarshal(out.Groups, &groups) != nil || len(groups) != 1 || groups[0].Count != 2 || groups[0].Sum == nil || *groups[0].Sum != "9007199254741000" || string(groups[0].Keys[0].Value) != `"west"` {
		t.Fatal("group oracle", string(out.Groups))
	}
	q.Plan.Mode = "count"
	q.Plan.SumField = ""
	q.Plan.GroupBy = nil
	q.Plan.AnyOf = nil
	q.Plan.Predicates = append(q.Plan.Predicates, f.pred("assets", `$["members"][]["active"]`, "eq", "true"))
	treeAnswer(t, h, q, 1, "")
	// Root the same graph at the other side of the chain. Every edge is still
	// constrained by the same asset element; only p1/p2 (not p3) qualify.
	q.Plan.Collection = "people"
	q.Plan.Output = "people"
	q.Plan.Mode = "records"
	treeAnswer(t, h, q, 2, "", "p1", "p2")
	q.Plan.Collection = "assets"
	q.Plan.Output = "assets"
	q.Plan.Mode = "count"
	h.expect("other", "assets", "POST", "/queries/execute", q, "", 404)
	bad := q
	bad.Collections = append([]collectionapi.CollectionVersion{}, q.Collections...)
	bad.Collections[0].Generation++
	h.expect("primary", "assets", "POST", "/queries/execute", bad, "", 409)
	bad = q
	bad.Generation = 1
	h.expect("primary", "assets", "POST", "/queries/execute", bad, "", 400)
	bad = q
	bad.Collections = q.Collections[:3]
	h.expect("primary", "assets", "POST", "/queries/execute", bad, "", 400)
	bad = q
	bad.Plan.Relations = []string{"owners", "teams"}
	bad.Relationships = []collectionapi.RelationshipVersion{{ID: "owners", Revision: 2}, {ID: "teams", Revision: 2}}
	h.expect("primary", "assets", "POST", "/queries/execute", bad, "", 400)
	// A zero-edge tree still supports OR, including missing versus null.
	single := f.query("assets", []string{"assets"}, nil)
	single.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{f.pred("assets", `$["region"]`, "null", "")}}, {Predicates: []queryspec.Predicate{f.pred("assets", `$["region"]`, "missing", "")}}}
	treeAnswer(t, h, single, 1, "", "a4")
	h.close()
	h.open()
	treeAnswer(t, h, q, 1, "")
	// Concurrent publication must require a new generation vector, not silently
	// bind one old schema to a newer source. Deleting a1 changes the exact answer.
	m := h.write("primary", "assets", "a1", "", true)
	g := h.ready("primary", "assets", []collectionapi.After{{RecordID: "a1", OperationID: m.op}})
	h.expect("primary", "assets", "POST", "/queries/execute", q, "", 409)
	q.Collections[0].Generation = g.Generation
	treeAnswer(t, h, q, 0, "")
	// Post-execution batched authority read revokes one edge. No partial result
	// or populated source vector may escape after the check fails.
	repo, _ := schemapg.New(db, warehouse)
	revoker := &revokingTree{Repository: repo}
	ports, err := lakerecords.NewCollectionAPI(a, h.r, revoker)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ports.Execute(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "assets"}, q)
	if !errors.Is(err, collectionapi.ErrConflict) || result.Complete || len(result.Collections) > 0 || revoker.reads != 2 {
		t.Fatal("revoked result escaped", result, err, revoker.reads)
	}
	t.Log("four-collection chain/branch, correlated multi-edge arrays, OR dedup, exact grouped sum, output re-rooting, raw bytes, source vector, tenant isolation, restart/delete/stale generation and in-flight revocation pass")
}

type revokingTree struct {
	*schemapg.Repository
	reads int
}

func (r *revokingTree) GetRelations(ctx context.Context, tenant string, ids []string) ([]schemacatalog.DeclaredRelation, error) {
	r.reads++
	if r.reads == 2 {
		d, e := r.Repository.GetRelation(ctx, tenant, ids[0])
		if e != nil {
			return nil, e
		}
		d.State = "revoked"
		d.Bindings = nil
		if _, e = r.Repository.SaveRelation(ctx, tenant, d.Revision, d); e != nil {
			return nil, e
		}
	}
	return r.Repository.GetRelations(ctx, tenant, ids)
}
