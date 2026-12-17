package records

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
)

func TestScopedPlannerMembershipAndSeeds(t *testing.T) {
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "catalog.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	inputs := []Input{
		{RecordID: "a", Data: json.RawMessage(`{"labels":[{"name":"x","value":"y"}]}`), Metadata: json.RawMessage(`{"collection":"a'quoted"}`)},
		{RecordID: "b", Data: json.RawMessage(`{"foreign":{"private":true},"count":1}`), Metadata: json.RawMessage(`{"collection":"b"}`)},
		{RecordID: "empty", Data: json.RawMessage(`{"emptyCollection":true}`), Metadata: json.RawMessage(`{"collection":""}`)},
		{RecordID: "missing", Data: json.RawMessage(`{"missingCollection":true}`)},
	}
	if _, err = s.Write(ctx, "t", inputs, false, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Write(ctx, "other", []Input{{RecordID: "other", Data: json.RawMessage(`{"otherTenant":true}`), Metadata: json.RawMessage(`{"collection":"a'quoted"}`)}}, false, ""); err != nil {
		t.Fatal(err)
	}
	search := func(scope Scope) Catalog {
		t.Helper()
		cat, e := s.SearchScopedPlannerFields(ctx, CatalogRequest{TenantID: "t", Limit: 64}, scope, "", nil)
		if e != nil {
			t.Fatal(e)
		}
		return cat
	}
	a := search(Scope{Collections: []string{"a'quoted"}})
	if !a.Complete || a.RecordCount != 1 || len(a.Fields) != 5 {
		t.Fatalf("unexpected scoped catalog: %+v", a)
	}
	byID := map[string]Field{}
	var seed string
	for _, f := range a.Fields {
		byID[f.FieldID] = f
		if f.Path == `$["labels"][*]["name"]` {
			seed = f.FieldID
		}
	}
	if seed == "" {
		t.Fatal("missing child")
	}
	seeded, err := s.SearchScopedPlannerFields(ctx, CatalogRequest{TenantID: "t", Query: "unrelated", Limit: 1}, Scope{Collections: []string{"a'quoted"}}, a.CatalogVersion, []string{seed})
	if err != nil {
		t.Fatal(err)
	}
	present := map[string]bool{}
	for _, f := range seeded.Fields {
		if _, ok := byID[f.FieldID]; !ok {
			t.Fatal("seed expansion escaped collection")
		}
		present[f.FieldID] = true
	}
	if !present[seed] || !present[byID[seed].ParentArrayID] {
		t.Fatal("missing child ancestry")
	}
	b := search(Scope{Collections: []string{"b"}})
	if len(b.Fields) == 0 {
		t.Fatal("missing second scope")
	}
	if _, err = s.SearchScopedPlannerFields(ctx, CatalogRequest{TenantID: "t"}, Scope{Collections: []string{"b"}}, a.CatalogVersion, []string{seed}); err == nil {
		t.Fatal("out-of-scope seed accepted")
	}
	for _, scope := range []Scope{{Collections: []string{"absent"}}, {Collections: []string{"a'quoted"}, CohortIDs: []string{b.Fields[0].CohortID}}, {CohortIDs: []string{"absent"}}} {
		if cat := search(scope); len(cat.Fields) != 0 {
			t.Fatalf("scope widened: %+v", scope)
		}
	}
	empty := search(Scope{Collections: []string{""}})
	found := false
	for _, f := range empty.Fields {
		if f.Path == `$["missingCollection"]` {
			t.Fatal("missing collection matched empty string")
		}
		found = found || f.Path == `$["emptyCollection"]`
	}
	if !found || empty.RecordCount != 1 {
		t.Fatal("empty-string collection lost")
	}
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "new", Data: json.RawMessage(`{"new":1}`)}}, false, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SearchScopedPlannerFields(ctx, CatalogRequest{TenantID: "t"}, Scope{}, a.CatalogVersion, []string{seed}); err == nil {
		t.Fatal("stale description retrieval admitted")
	}
	// Missing/overflowed membership must never widen collection scope.
	if _, err = s.db.ExecContext(ctx, "UPDATE description_summary_state SET overflow=true WHERE tenant_id='t'"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SearchScopedPlannerFields(ctx, CatalogRequest{TenantID: "t"}, Scope{Collections: []string{"a'quoted"}}, "", nil); err == nil {
		t.Fatal("unavailable membership treated as complete")
	}
}
