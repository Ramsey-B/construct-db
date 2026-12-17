package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

func relationshipDocument(domain, first, count int) string {
	values := []map[string]any{}
	for i := 0; i < count; i++ {
		values = append(values, map[string]any{"q7": fmt.Sprintf("opaque-%d-%04d", domain, first+i), "status": "active", "enabled": true})
	}
	b, _ := json.Marshal(map[string]any{"a.b[]": values, "state": "active"})
	return string(b)
}

func TestLakeRelationshipIndexBounds(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	db := queueControl(t)
	namespace := fmt.Sprintf("relation-bounds-%d", time.Now().UnixNano())
	repo, _ := schemapg.New(db, namespace)
	if err := repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	profile := func(col, tenant string, fields int) *jsonprofile.Profiler {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, Slice: "current", Snapshot: "fixture"}, jsonprofile.DefaultLimits())
		doc := map[string]any{}
		for f := 0; f < fields; f++ {
			values := []string{}
			for i := 0; i < 32; i++ {
				values = append(values, fmt.Sprintf("shared-%d", i))
			}
			doc[fmt.Sprintf("f%03d", f)] = values
		}
		b, _ := json.Marshal(doc)
		if err := p.Observe(b); err != nil {
			t.Fatal(err)
		}
		return p
	}
	left, right, other := profile("left", "tenant", 1), profile("right", "tenant", 70), profile("other", "different-tenant", 70)
	var g schemacatalog.Generation
	for i, p := range []*jsonprofile.Profiler{left, right, other} {
		next, e := repo.ReplaceDiscovery(ctx, 0, p.SummaryWithExamples(), p.DiscoverySignatures())
		if e != nil {
			t.Fatal(e)
		}
		if i == 0 {
			g = next
		}
	}
	c := g.Profile.Source.Collection
	field := left.DiscoverySignatures()[0].FieldID
	check := func() {
		t.Helper()
		out, e := repo.Relationships(ctx, c, field, schemacatalog.RelationshipSearch{Generation: g.Revision, Limit: 5})
		if e != nil || !out.Eligible || !out.Truncated || len(out.Candidates) != 5 {
			t.Fatal(out, e)
		}
		for _, candidate := range out.Candidates {
			if candidate.Right.Collection != "right" || candidate.Evidence.Matched != 32 || candidate.Executable {
				t.Fatal("scope or proposal bound", candidate)
			}
		}
	}
	check()
	// Fail after header CAS and public-field replacement: all must roll back,
	// preserving both the previous public generation and private candidate index.
	bad := left.DiscoverySignatures()
	bad[0].Hashes = nil
	if _, e := repo.ReplaceDiscovery(ctx, g.Revision, left.SummaryWithExamples(), bad); e == nil {
		t.Fatal("malformed private evidence accepted")
	}
	check()
	if _, e := repo.ReplaceDiscovery(ctx, g.Revision+1, left.SummaryWithExamples(), left.DiscoverySignatures()); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("CAS bypass", e)
	}
	check()
	if _, e := repo.Relationships(ctx, c, field, schemacatalog.RelationshipSearch{Generation: g.Revision + 1, Limit: 5}); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal("stale cursor accepted", e)
	}
	if _, e := repo.Relationships(ctx, c, field, schemacatalog.RelationshipSearch{Generation: g.Revision, Limit: 33}); !errors.Is(e, schemacatalog.ErrSearch) {
		t.Fatal("unbounded results", e)
	}
	otherRepo, _ := schemapg.New(db, namespace+"-other")
	if _, e := otherRepo.Relationships(ctx, c, field, schemacatalog.RelationshipSearch{Generation: g.Revision, Limit: 5}); !errors.Is(e, schemacatalog.ErrNotFound) {
		t.Fatal("namespace leaked", e)
	}
	t.Log("70 competing fields, 2240 matching postings: explicit truncation, bounded output, tenant/namespace isolation and publication rollback/CAS pass")
}

// No catalog, field types, mappings, or collection pairs are installed by the
// fixture. Inputs are HTTP raw writes; discovery receives only an inferred field.
func TestLakeAutomaticRelationshipProposals(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	h.open()
	defer h.close()
	lefts := []string{"scope_8af", "scope_174", "scope_2de"}
	rights := []string{"scope_6f1", "scope_92e", "scope_440"}
	gens := map[string]collectionapi.Schema{}
	ids := map[string]map[string]string{}
	put := func(tenant, col, raw string, del bool) {
		t.Helper()
		m := h.write(tenant, col, "record", raw, del)
		g := h.ready(tenant, col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
		if tenant != "primary" {
			return
		}
		gens[col] = g
		ids[col] = map[string]string{}
		for _, f := range h.fields(tenant, col, g) {
			ids[col][f.Path] = f.ID
		}
	}
	search := func(col, field string, generation int64, status int) schemacatalog.RelationshipPage {
		t.Helper()
		b := h.expect("primary", col, "POST", "/fields/"+field+"/relationships/search", schemacatalog.RelationshipSearch{Generation: generation, Limit: 32}, "", status)
		if status != 200 {
			return schemacatalog.RelationshipPage{}
		}
		if strings.Contains(string(b), `"hashes"`) || strings.Contains(string(b), `"examples"`) || strings.Contains(string(b), "opaque-") {
			t.Fatal("private values escaped discovery")
		}
		var p schemacatalog.RelationshipPage
		if json.Unmarshal(b, &p) != nil || p.Generation != generation || p.Truncated || p.DataFreshness != "not_checked_against_candidate_data" || p.Multiplicity != "not_measured" {
			t.Fatal(string(b))
		}
		return p
	}
	for d := range lefts {
		put("primary", rights[d], relationshipDocument(d, 0, 32), false)
		put("primary", lefts[d], relationshipDocument(d, 0, 16), false)
	}
	put("other", rights[0], relationshipDocument(0, 0, 32), false)
	for d, col := range lefts {
		field := ids[col][`$["a.b[]"][]["q7"]`]
		p := search(col, field, gens[col].Generation, 200)
		if !p.Eligible || len(p.Candidates) != 1 {
			t.Fatal("hidden pair not uniquely retrieved", p)
		}
		r := p.Candidates[0]
		if r.State != "proposed" || r.Executable || r.Right.Collection != rights[d] || r.Right.Generation != gens[rights[d]].Generation || r.Evidence.Sampled || r.Evidence.Matched != 16 || r.Evidence.LeftDistinct != 16 || r.Evidence.RightDistinct != 32 || r.Evidence.LeftContainment != 1 || r.Evidence.RightContainment != 0.5 || !r.Evidence.EnoughSupport || len(r.Left.ArrayAncestors) != 1 {
			t.Fatal("independent set oracle", r)
		}
		for _, path := range []string{`$["state"]`, `$["a.b[]"][]["enabled"]`} {
			p = search(col, ids[col][path], gens[col].Generation, 200)
			if p.Eligible != (path == `$["state"]`) || len(p.Candidates) > 0 {
				t.Fatal("common value became key candidate", p)
			}
		}
	}
	// Persisted signature index is rebuilt from retained inference evidence on
	// upgrade, even with unchanged raw data and schema format.
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: lefts[0]}
	repo, _ := schemapg.New(db, warehouse)
	g, err := repo.Load(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Replace(context.Background(), g.Revision, g.Profile); err != nil {
		t.Fatal(err)
	}
	// A production audit is intentionally spaced five minutes apart. Make this
	// collection's scheduled audit due now so the finite gate verifies the same
	// automatic discovery-version recovery without sleeping five minutes.
	if _, err = db.ExecContext(context.Background(), `UPDATE lake_admission.schema_work w
SET audit_at=clock_timestamp() FROM lake_admission.collections c
WHERE w.namespace=$1 AND c.namespace=w.namespace AND c.scope=w.scope
AND c.tenant=$2 AND c.collection=$3`, warehouse, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	for attempts := 0; attempts < 200; attempts++ {
		current := h.ready("primary", lefts[0], nil)
		ready, err := repo.DiscoveryReady(context.Background(), c, current.Generation)
		if err == nil && ready {
			gens[lefts[0]] = current
			break
		}
		if attempts == 199 {
			t.Fatal("discovery index upgrade never completed")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(search(lefts[0], ids[lefts[0]][`$["a.b[]"][]["q7"]`], gens[lefts[0]].Generation, 200).Candidates) != 1 {
		t.Fatal("upgrade lost pair")
	}
	// Replacement and deletion remove overlap instead of accumulating history.
	put("primary", rights[0], relationshipDocument(0, 100, 32), false)
	if p := search(lefts[0], ids[lefts[0]][`$["a.b[]"][]["q7"]`], gens[lefts[0]].Generation, 200); len(p.Candidates) != 0 {
		t.Fatal("old overlap survived replacement")
	}
	put("primary", rights[0], relationshipDocument(0, 0, 32), false)
	put("primary", rights[0], "", true)
	h.close()
	h.open()
	if p := search(lefts[0], ids[lefts[0]][`$["a.b[]"][]["q7"]`], gens[lefts[0]].Generation, 200); len(p.Candidates) != 0 {
		t.Fatal("deleted relationship survived restart")
	}
	old := gens[lefts[1]].Generation
	put("primary", lefts[1], relationshipDocument(1, 8, 16), false)
	search(lefts[1], ids[lefts[1]][`$["a.b[]"][]["q7"]`], old, 409)
	t.Logf("three shuffled cross-collection pairs discovered, directional set oracles and array scopes match; status/bool traps, tenant isolation, unchanged-cut upgrade, replacement/delete/restart and stale-anchor refusal pass; warehouse=%s", warehouse)
}
