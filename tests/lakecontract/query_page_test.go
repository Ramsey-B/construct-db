package lakecontract

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sort"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemapg"
)

// Trusted test orchestration translates actual inferred catalog evidence, not
// hand-authored field IDs. Public cursor persistence/authority rechecks are a
// separate gate: these tests exercise the pinned executor, not HTTP continuation.
func pageCatalog(t *testing.T, h *acceptanceHTTP, f treeFixture, cut lakerecords.QueryCut, cols, relations []string) lakerecords.QueryCatalog {
	t.Helper()
	repo, err := schemapg.New(h.db, h.warehouse)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: "acceptance-primary", Collections: map[string]lakerecords.QueryCollection{}, Relations: map[string]lakerecords.QueryRelation{}}
	for _, col := range cols {
		ids := []string{}
		for _, id := range f.fields[col] {
			ids = append(ids, id)
		}
		g, err := repo.Lookup(context.Background(), jsonprofile.Collection{TenantID: cat.Tenant, CollectionID: col}, f.generations[col].Generation, ids)
		if err != nil {
			t.Fatal(err)
		}
		source, err := cut.SchemaIdentity(col)
		if err != nil || g.Require(source) != nil {
			t.Fatal("schema not bound to pinned source", err)
		}
		c := lakerecords.QueryCollection{Fields: map[string]lakerecords.QueryField{}}
		for _, field := range g.Profile.Fields {
			r, err := g.Resolve(field.ID)
			if err != nil {
				continue // non-queryable containers and mixed types are not cast
			}
			qf := lakerecords.QueryField{Path: r.Path, Type: r.Type}
			if len(r.ArrayPaths) > 0 {
				qf.Array, qf.Nested = r.ArrayPaths[0], r.ArrayPaths[1:]
			}
			c.Fields[field.ID] = qf
		}
		cat.Collections[col] = c
	}
	if len(relations) > 0 {
		decls, err := repo.GetRelations(context.Background(), cat.Tenant, relations)
		if err != nil || len(decls) != len(relations) {
			t.Fatal(err, len(decls))
		}
		for _, d := range decls {
			if d.State != "approved" {
				t.Fatal("fixture mapping not approved")
			}
			r := lakerecords.QueryRelation{Left: d.Definition.Left.Collection, Right: d.Definition.Right.Collection, KeyMode: d.Definition.KeyMode}
			for _, p := range d.Definition.Pairs {
				r.Pairs = append(r.Pairs, lakerecords.QueryPair{Left: p.Left, Right: p.Right, LeftTransform: p.LeftTransform, RightTransform: p.RightTransform})
			}
			cat.Relations[d.ID] = r
		}
	}
	return cat
}

func TestLakeRecordPages(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated synthetic bucket fixture only")
	}
	for _, projected := range []bool{false, true} {
		name := "raw"
		if projected {
			name = "projected"
		}
		t.Run(name, func(t *testing.T) { runLakeRecordPages(t, projected) })
	}
}

func runLakeRecordPages(t *testing.T, projected bool) {
	ctx := context.Background()
	warehouse, db, store, admission, _ := queueFixture(t)
	if projected {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		admission, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	cols, rels := []string{"assets", "people", "teams", "departments"}, []string{"teams", "departments", "owners"}
	q := f.query("assets", cols, rels)
	q.Plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
	q.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{f.pred("assets", `$["members"][]["active"]`, "eq", "true")}}, {Predicates: []queryspec.Predicate{f.pred("assets", `$["region"]`, "eq", `"west"`)}}}
	baseline := treeAnswer(t, h, q, 2, "", "a1", "a3")
	cut, err := h.r.Capture(ctx, "acceptance-primary", cols, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.r.ReleaseCut(ctx, cut) }()
	cat := pageCatalog(t, h, f, cut, cols, rels)
	w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 1, Bytes: 1 << 20}}
	first, err := h.r.ExecuteRecordPage(ctx, cut, cat, q.Plan, w)
	if err != nil || !first.PageComplete || !first.HasMore || first.NextAfterID != "a1" || first.Returned != 1 || first.Records[0].Raw != treeAssetRaw {
		t.Fatal("first array/join page", first, err)
	}
	// Replaying a page on the same cut is deterministic, not a consumption cursor.
	again, err := h.r.ExecuteRecordPage(ctx, cut, cat, q.Plan, w)
	if err != nil || !reflect.DeepEqual(first, again) {
		t.Fatal("page replay drift", err)
	}
	// Whole-result behavior is unchanged: rows:1 cannot truncate this query.
	if _, err = h.r.Execute(ctx, cut, cat, q.Plan, lakerecords.QueryLimits(w.Limits)); !errors.Is(err, lakerecords.ErrQueryBudget) {
		t.Fatal("ordinary records query silently truncated", err)
	}
	count := q.Plan
	count.Mode = "count"
	whole, err := h.r.Execute(ctx, cut, cat, count, lakerecords.QueryLimits(w.Limits))
	if err != nil || whole.Count != 2 {
		t.Fatal("page size changed aggregate input", whole, err)
	}
	count.Mode, count.SumField = "sum", f.fields["assets"][`$["cost"]`]
	whole, err = h.r.Execute(ctx, cut, cat, count, lakerecords.QueryLimits(w.Limits))
	if err != nil || whole.Sum == nil || *whole.Sum != "9007199254741000" {
		t.Fatal("exact whole-input sum changed", whole, err)
	}
	// Mutate both the output and a joined source between pages, including an
	// insertion before the page boundary. These writes must not block on paging.
	after := []collectionapi.After{}
	for _, m := range []acceptanceMutation{h.write("primary", "assets", "a0", treeAssetRaw, false), h.write("primary", "assets", "a1", "", true), h.write("primary", "assets", "a3", `{"members":[],"cost":0}`, false)} {
		after = append(after, collectionapi.After{RecordID: m.id, OperationID: m.op})
	}
	h.ready("primary", "assets", after)
	m := h.write("primary", "teams", "t1", "", true)
	h.ready("primary", "teams", []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	w.AfterID = first.NextAfterID
	last, err := h.r.ExecuteRecordPage(ctx, cut, cat, q.Plan, w)
	if err != nil || !last.PageComplete || last.HasMore || last.NextAfterID != "" || last.Returned != 1 || last.Records[0].ID != "a3" || last.Records[0].Raw != baseline.Records[1].Raw || !reflect.DeepEqual(first.Snapshots, last.Snapshots) {
		t.Fatal("writes changed pinned page membership/bytes", last, err)
	}
	w.AfterID = "a3"
	empty, err := h.r.ExecuteRecordPage(ctx, cut, cat, q.Plan, w)
	if err != nil || !empty.PageComplete || empty.Returned != 0 || empty.HasMore {
		t.Fatal("terminal keyset boundary", empty, err)
	}
	foreign := cat
	foreign.Tenant = "other"
	if out, err := h.r.ExecuteRecordPage(ctx, cut, foreign, q.Plan, w); !errors.Is(err, lakerecords.ErrQueryPlan) || out.PageComplete {
		t.Fatal("tenant/cut mismatch exposed a page", out, err)
	}
	if err := h.r.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if out, err := h.r.ExecuteRecordPage(ctx, cut, cat, q.Plan, w); !errors.Is(err, lakerecords.ErrQueryCut) || out.PageComplete {
		t.Fatal("released cut silently recaptured current data", out, err)
	}
	// Scalar/raw-byte paging also covers odd IDs, byte boundaries and no skipped
	// large record. The fixture ledger is independent of SQL page selection.
	docs := map[string]string{"A": ` {"v":1} `, "a' OR true --": `{"v":2}`, "e\u0301": `{"v":3}`, "z": `{"v":4}`, "é": `{"v":5}`}
	f.seed("labels", docs)
	labelCut, err := h.r.Capture(ctx, cat.Tenant, []string{"labels"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.r.ReleaseCut(ctx, labelCut) }()
	labels := pageCatalog(t, h, f, labelCut, []string{"labels"}, nil)
	p := f.query("labels", []string{"labels"}, nil).Plan
	p.Predicates = []queryspec.Predicate{f.pred("labels", `$["v"]`, "gt", "0")}
	legacy := queryspec.Plan{Collection: "labels", Output: "left", Mode: "records", Predicates: []queryspec.Predicate{f.pred("labels", `$["v"]`, "gt", "0")}}
	legacy.Predicates[0].Side = "left"
	wantStrategy := "pinned_raw_json"
	if projected {
		wantStrategy = "pinned_typed_scalar"
	}
	ids := []string{}
	for id := range docs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, plan := range []queryspec.Plan{p, legacy} {
		window := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 2, Bytes: 15}}
		got := []string{}
		for page := 0; page < len(ids); page++ {
			out, err := h.r.ExecuteRecordPage(ctx, labelCut, labels, plan, window)
			if err != nil || !out.PageComplete || out.Returned < 1 || out.Bytes > 15 {
				t.Fatal(out, err)
			}
			if out.Strategy != wantStrategy {
				t.Fatalf("record-page strategy: got %q, want %q", out.Strategy, wantStrategy)
			}
			for _, r := range out.Records {
				got = append(got, r.ID)
				if r.Raw != docs[r.ID] {
					t.Fatal("raw bytes changed")
				}
			}
			if !out.HasMore {
				break
			}
			window.AfterID = out.NextAfterID
		}
		if !reflect.DeepEqual(got, ids) {
			t.Fatal("gaps or duplicate records", got, ids)
		}
		window.AfterID, window.Limits.Bytes = "", 1
		if out, err := h.r.ExecuteRecordPage(ctx, labelCut, labels, plan, window); !errors.Is(err, lakerecords.ErrQueryBudget) || out.PageComplete {
			t.Fatal("oversized record skipped", out, err)
		}
	}
	t.Logf("projected=%t pinned pages preserve raw bytes, correlated array/OR join dedup, row/byte boundaries, whole-input count/sum and old source vector through insert/replace/delete; release and tenant mismatch reject", projected)
}
