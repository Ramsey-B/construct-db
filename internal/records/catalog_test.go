package records

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestCohortDriftAndTypeContributions(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "a", `{"a":1,"b":2,"c":3,"d":4,"e":5}`)
	put(t, s, "t", "b", `{"a":1,"b":2,"c":3,"d":4,"e":5,"optional":true}`)
	fields := fieldsByPath(t, s, "t")
	initial := fields[`$["a"]`]
	if initial.RecordCount != 2 || initial.Types["number"] != 2 {
		t.Fatal("minor shape drift fragmented the cohort", initial)
	}
	put(t, s, "t", "b", `{"a":"one","b":2,"c":3,"d":4,"e":5,"optional":true}`)
	fields = fieldsByPath(t, s, "t")
	current := fields[`$["a"]`]
	if current.CohortID != initial.CohortID || current.Types["number"] != 1 || current.Types["string"] != 1 {
		t.Fatal("replacement did not adjust type counts", current)
	}
	put(t, s, "t", "policy", `{"rules":[{"action":"deny"}],"enabled":true}`)
	fields = fieldsByPath(t, s, "t")
	if fields[`$["rules"]`].CohortID == initial.CohortID {
		t.Fatal("unrelated structure merged")
	}
}

func TestProfileBudgetPreservesDataAndSignalsCoverage(t *testing.T) {
	doc := map[string]any{}
	for i := 0; i < maxProfileFields+10; i++ {
		doc[fmt.Sprintf("key%04d", i)] = i
	}
	raw, _ := json.Marshal(doc)
	p, _, err := profileJSON(raw)
	if err != nil || !p.Truncated || len(p.Fields) > maxProfileFields {
		t.Fatalf("fields=%d truncated=%v %v", len(p.Fields), p.Truncated, err)
	}
	longKey, _ := json.Marshal(map[string]any{strings.Repeat("k", maxProfilePathBytes): 1})
	longProfile, _, err := profileJSON(longKey)
	if err != nil || !longProfile.Truncated {
		t.Fatal("long paths must be omitted with an incomplete marker", err)
	}
	s := newStore(t)
	// Exercise real write-time truncation without thousands of SQL inserts.
	partial, _ := json.Marshal(map[string]any{"n": 1, strings.Repeat("k", maxProfilePathBytes): 1})
	put(t, s, "t", "normal", string(partial))
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"})
	if err != nil || cat.Complete {
		t.Fatalf("%+v %v", cat, err)
	}
	f := fieldsByPath(t, s, "t")
	_, err = s.ValidateQuery(context.Background(), planCount(leaf(f[`$["n"]`], "eq", `1`)))
	assertCode(t, err, "catalog_incomplete")
	countPlan(t, s, planCount(nil), 1)
}

func TestExplicitQueryScope(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	for _, r := range []struct{ id, collection, data string }{{"d", "devices", `{"name":"example"}`}, {"p", "policies", `{"enabled":true}`}} {
		_, err := s.Write(ctx, "t", []Input{{RecordID: r.id, Data: json.RawMessage(r.data), Metadata: json.RawMessage(`{"collection":"` + r.collection + `"}`)}}, false, "")
		if err != nil {
			t.Fatal(err)
		}
	}
	p := planCount(nil)
	p.Scope.Collections = []string{"devices"}
	countPlan(t, s, p, 1)
	f := fieldsByPath(t, s, "t")
	p.Scope = Scope{CohortIDs: []string{f[`$["enabled"]`].CohortID}}
	countPlan(t, s, p, 1)
	p.Scope.CohortIDs = []string{"unknown"}
	_, err := s.ValidateQuery(ctx, p)
	assertCode(t, err, "invalid_plan")
}

func TestExactDecimalComparison(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "a", `{"n":0.123456789123456781}`)
	put(t, s, "t", "b", `{"n":0.123456789123456782}`)
	f := fieldsByPath(t, s, "t")
	countPlan(t, s, planCount(leaf(f[`$["n"]`], "eq", `0.123456789123456781`)), 1)
	countPlan(t, s, planCount(leaf(f[`$["n"]`], "gt", `0.123456789123456781`)), 1)
}

func TestExactDecimalsKeepArrayOrdinals(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"values":[null,0.123456789123456781,"other",0.123456789123456782],"items":[{"name":"first","n":0.123456789123456781},{"name":"second","n":0.123456789123456782}]}`)
	f := fieldsByPath(t, s, "t")
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f[`$["values"]`].FieldID, Where: leaf(f[`$["values"][*]`], "eq", `0.123456789123456782`)}
	countPlan(t, s, p, 1)
	correlated := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"]`].FieldID, Where: &Predicate{And: []*Predicate{leaf(f[`$["items"][*]["name"]`], "eq", `"first"`), leaf(f[`$["items"][*]["n"]`], "eq", `0.123456789123456782`)}}}}
	countPlan(t, s, planCount(correlated), 0)
	put(t, s, "scalar", "r", `0.123456789123456781`)
	roots := fieldsByPath(t, s, "scalar")
	scalar := planCount(leaf(roots["$"], "eq", `0.123456789123456781`))
	scalar.TenantID = "scalar"
	countPlan(t, s, scalar, 1)
}

func TestNumericCompanionBackfill(t *testing.T) {
	path := t.TempDir() + "/numeric.duckdb"
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "r", `{"n":0.123456789123456781}`)
	if _, err = s.db.Exec("UPDATE record_profiles SET numbers=NULL"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	f := fieldsByPath(t, s, "t")
	countPlan(t, s, planCount(leaf(f[`$["n"]`], "eq", `0.123456789123456781`)), 1)
}
