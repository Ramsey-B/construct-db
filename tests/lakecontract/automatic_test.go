package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
	"os"
	"reflect"
	"testing"
)

type autoFencingRepo struct {
	*schemapg.Repository
	calls      int
	definition schemacatalog.RelationDefinition
}

type autoChangingRepo struct {
	*schemapg.Repository
	calls  int
	change func()
}

func (r *autoChangingRepo) HasDeclaration(ctx context.Context, tenant, left, right string) (bool, error) {
	r.calls++
	if r.calls == 2 {
		r.change()
	}
	return r.Repository.HasDeclaration(ctx, tenant, left, right)
}

func (r *autoFencingRepo) HasDeclaration(ctx context.Context, tenant, left, right string) (bool, error) {
	r.calls++
	if r.calls == 2 {
		_, e := r.SaveRelation(ctx, tenant, 0, schemacatalog.DeclaredRelation{ID: "inflight", Actor: "fixture", State: "draft", Definition: r.definition})
		if e != nil {
			return false, e
		}
	}
	return r.Repository.HasDeclaration(ctx, tenant, left, right)
}

func TestLakeAutomaticExecution(t *testing.T)          { runAutomaticExecution(t, false) }
func TestLakeAutomaticExecutionProjected(t *testing.T) { runAutomaticExecution(t, true) }
func runAutomaticExecution(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	if projected {
		var e error
		store, e = store.WithScalarProjections(16)
		if e != nil {
			t.Fatal(e)
		}
		a, e = lakerecords.NewAdmission(db, store, warehouse)
		if e != nil {
			t.Fatal(e)
		}
	}
	scopes := []schemacatalog.IdentityScope{{ID: "fixture-identity", Tenant: "acceptance-primary", Members: []schemacatalog.IdentityMember{{Collection: "items", Path: []string{"fk"}, Type: "string"}, {Collection: "principals", Path: []string{"key"}, Type: "string"}}}}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, automaticScopes: scopes}
	h.open()
	defer h.close()
	gens := map[string]collectionapi.Schema{}
	fields := map[string]map[string]string{}
	want := map[string]string{}
	for _, col := range []string{"items", "principals"} {
		after := []collectionapi.After{}
		for i := 0; i < 8; i++ {
			id := fmt.Sprintf("r%d", i)
			raw := fmt.Sprintf(`{"key":"value%d"}`, i)
			if col == "items" {
				raw = fmt.Sprintf(` { "fk":"value%d", "cost":%d, "kind":"g%d" } `, i, i+1, i%2)
				want[id] = raw
			}
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		gens[col] = h.ready("primary", col, after)
		fields[col] = map[string]string{}
		for _, f := range h.fields("primary", col, gens[col]) {
			fields[col][f.Path] = f.ID
		}
	}
	q := collectionapi.AutomaticQuery{Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "items", Generation: gens["items"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "principals", Generation: gens["principals"].Generation}, Pairs: []schemacatalog.RelationPair{{Left: fields["items"][`$["fk"]`], Right: fields["principals"][`$["key"]`], Type: "string"}}}, Plan: queryspec.Plan{Collection: "items", Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	call := func(in collectionapi.AutomaticQuery, status int) collectionapi.AutomaticResult {
		t.Helper()
		b := h.expect("primary", "items", "POST", "/queries/automatic", in, "", status)
		var out collectionapi.AutomaticResult
		if status == 200 && (json.Unmarshal(b, &out) != nil || out.Scope != "fixture-identity" || out.Policy != "host_identity_scope_exact_reference_v1" || !out.Result.Complete || out.Result.Source != out.Validation.LeftSource || out.Result.RightSource != out.Validation.RightSource) {
			t.Fatal(string(b))
		}
		return out
	}
	first := call(q, 200)
	if first.Validation.Cache != "miss" || first.Result.Count != 8 {
		t.Fatal(first)
	}
	got := map[string]string{}
	for _, r := range first.Result.Records {
		got[r.ID] = r.Raw
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("raw oracle", got, want)
	}
	if call(q, 200).Validation.Cache != "hit" {
		t.Fatal("identical sources rescanned")
	}
	sum := q
	sum.Plan.Mode = "sum"
	sum.Plan.SumField = fields["items"][`$["cost"]`]
	out := call(sum, 200)
	if out.Result.Sum == nil || *out.Result.Sum != "36" || out.Validation.Cache != "hit" {
		t.Fatal("sum or cache oracle", out)
	}
	sum.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: fields["items"][`$["kind"]`], Op: "eq", Value: json.RawMessage(`"g0"`)}}
	out = call(sum, 200)
	if out.Result.Count != 4 || out.Result.Sum == nil || *out.Result.Sum != "16" {
		t.Fatal("filtered oracle", out)
	}
	h.close()
	h.open()
	if call(q, 200).Validation.Cache != "hit" {
		t.Fatal("cache did not survive restart")
	}
	// Damaged private cache is a miss and revalidates, never a forged success.
	if _, e := db.Exec(`UPDATE json_schema.validation_cache SET checksum='\x00'::bytea WHERE namespace=$1`, warehouse); e != nil {
		t.Fatal(e)
	}
	if call(q, 200).Validation.Cache != "miss" {
		t.Fatal("corrupt cache reused")
	}
	put := func(id, raw string, del bool) {
		t.Helper()
		m := h.write("primary", "principals", id, raw, del)
		g := h.ready("primary", "principals", []collectionapi.After{{RecordID: id, OperationID: m.op}})
		q.Definition.Right.Generation = g.Generation
	}
	old := q
	put("r1", `{"key":"value0"}`, false)
	call(old, 409)
	call(q, 409)
	put("r1", `{"key":"value1"}`, false)
	if call(q, 200).Validation.Cache != "miss" {
		t.Fatal("new source reused old uniqueness")
	}
	put("r7", "", true)
	call(q, 409)
	put("r7", `{"key":"value7"}`, false)
	call(q, 200)
	// No scopes, wrong scope and wrong tenant cannot use valid cached statistics.
	h.close()
	h.automaticScopes = nil
	h.open()
	call(q, 422)
	h.close()
	h.automaticScopes = scopes
	h.open()
	wrong := q
	wrong.Definition.Pairs = append([]schemacatalog.RelationPair(nil), q.Definition.Pairs...)
	wrong.Definition.Pairs[0].Left = fields["items"][`$["kind"]`]
	call(wrong, 422)
	h.expect("other", "items", "POST", "/queries/automatic", q, "", 404)
	// Final check discards a completed query if a declaration appeared in flight.
	repo, _ := schemapg.New(db, warehouse)
	// A concurrent write must not switch validation/query onto different cuts.
	before := call(q, 200)
	changing := &autoChangingRepo{Repository: repo, change: func() { put("r1", `{"key":"value0"}`, false) }}
	concurrent, e := lakerecords.NewCollectionAPI(a, h.r, changing)
	if e != nil {
		t.Fatal(e)
	}
	concurrent, e = concurrent.WithAutomaticRelationships(scopes)
	if e != nil {
		t.Fatal(e)
	}
	held, e := concurrent.ExecuteAutomatic(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "items"}, q)
	if e != nil || held.Result.Count != 8 || held.Result.RightSource != before.Result.RightSource || held.Validation.RightSource != held.Result.RightSource {
		t.Fatal("mixed validation/query cut during write", held, e)
	}
	call(q, 409)
	put("r1", `{"key":"value1"}`, false)
	call(q, 200)
	fence := &autoFencingRepo{Repository: repo, definition: q.Definition}
	ports, e := lakerecords.NewCollectionAPI(a, h.r, fence)
	if e != nil {
		t.Fatal(e)
	}
	ports, e = ports.WithAutomaticRelationships(scopes)
	if e != nil {
		t.Fatal(e)
	}
	refused, e := ports.ExecuteAutomatic(context.Background(), jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "items"}, q)
	if !errors.Is(e, collectionapi.ErrConflict) || refused.Result.Complete || fence.calls != 2 {
		t.Fatal("inflight authority bypass", refused, e, fence.calls)
	}
	call(q, 409)
	h.metadata("primary", "POST", "relationships/inflight/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	call(q, 409)
	moved := q.Definition
	moved.Right.Collection = "elsewhere"
	h.metadata("primary", "PUT", "relationships/inflight", schemacatalog.RelationWrite{ExpectedRevision: 2, Definition: moved}, 200)
	call(q, 409) // Historical pair fence prevents edit-away ABA.
	t.Logf("automatic scoped join returns exact raw/count/sum with cold/hit/restart/corruption cache checks; stale/duplicate/deleted targets, default deny, tenant/path scope, in-flight declarations and revoke/edit-away fences pass; warehouse=%s", warehouse)
}
