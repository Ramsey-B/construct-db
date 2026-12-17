package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

// Additional adversarial checks, separate from the frozen model scoring suite.
func TestComposeComparedDiscoveryGuards(t *testing.T) {
	if os.Getenv("FILEPLANE_DISCOVERY_PRESSURE") != "1" {
		t.Skip("explicit local qualification")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	p, e := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if e != nil {
		t.Fatal(e)
	}
	defer p.DB.Close()
	q, e := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if e != nil {
		t.Fatal(e)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	l.must(p.Bootstrap(ctx))
	_, e = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(e)
	f := loadPressureFixture(t)
	fields := pressureFields(t, f)
	var relations []CollectionRelation
	for _, r := range f.Relationships {
		relations = append(relations, pressureRelation(t, fields, r))
	}
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	pressurePopulate(l, ns, f, 128)
	// Exact leaves must reject requestedTitle, but inspect every matching posting,
	// including candidates beyond the old 16-card response cap.
	ter, e := requiredFieldTerms([]string{"title", "loanState"})
	l.must(e)
	r, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: ter, RequiredFields: []string{"title", "loanState"}})
	l.must(e)
	if len(r.Candidates) != 1 || r.Candidates[0].Collection != "c201" || r.Work.SchemasExamined != 43 || r.Work.SchemaBytes > 2<<20 {
		t.Fatal("exact-leaf completeness/budget", r)
	}
	_, e = p.SearchCatalogCollections(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: ter, RequiredFields: []string{"title"}})
	if !errors.Is(e, ErrCatalogPage) {
		t.Fatal("required fields allowed against nonpublished catalog", e)
	}
	other, e := p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "other", Terms: ter, RequiredFields: []string{"title"}})
	if !errors.Is(e, ErrCatalogSearchIncomplete) || other != nil {
		t.Fatal("unenrolled tenant must refuse, not expose other tenant's catalog", e)
	}
	_, e = p.SearchPublishedCatalog(ctx, ns, CatalogSearchRequest{Tenant: "a", Terms: []string{"id"}, RequiredFields: []string{"id"}})
	if !errors.Is(e, ErrCatalogSearchBroad) {
		t.Fatal("truncated common-term anchor admitted", e)
	}
	tc := f.Cases[2]
	golden := pressureGolden(t, fields, relations, tc)
	intent := CollectionIntent{Status: "ready", OutputRequest: "member records", FilterCollection: "c201", OutputCollection: "c202", Relation: golden.Relation, Operation: "records", Predicates: golden.Predicates}
	provider := comparedTestProvider{
		fields: func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
			return []byte(`{"status":"search","fields":["title","loanState"]}`), nil
		},
		compare: func(_ context.Context, _ string, c ComparisonContext) ([]byte, error) {
			if len(c.Candidates) != 1 || c.Candidates[0] != "c201" {
				t.Fatal("wrong candidate set")
			}
			// Mutating a provider's evidence copy must not modify server authority.
			c.Relationships[0].Right = "foreign"
			c.Fields["c201"][0].ID = "foreign"
			return json.Marshal(intent)
		},
	}
	plan, e := p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, provider)
	l.must(e)
	if plan.Status != "planned" || !pressurePlansEqual(plan.proposal, golden) {
		t.Fatal("binding/copy failed", plan)
	}
	bad := provider
	bad.compare = func(context.Context, string, ComparisonContext) ([]byte, error) {
		x := intent
		x.Predicates = []CollectionPredicate{{Field: "invented", Value: "Tides"}}
		return json.Marshal(x)
	}
	_, e = p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, bad)
	if !errors.Is(e, ErrRelational) {
		t.Fatal("invented predicate admitted", e)
	}
	bad = provider
	bad.fields = func(context.Context, string, []DiscoveryFeedback) ([]byte, error) {
		return []byte(`{"status":"search","fields":["unfindable"]}`), nil
	}
	_, e = p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, bad)
	if !errors.Is(e, ErrDiscoveryBudget) {
		t.Fatal("missing metadata became zero answer or unbounded retry", e)
	}
	// New path must retain both pending-coverage and publication-version fences.
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state='pending' WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, catalogHash("a", "c201"))
	l.must(e)
	pending, e := p.PlanDiscoveredCollection(ctx, ns, "a", tc.Question, relations, provider)
	l.must(e)
	if pending.LiveCoverageComplete {
		t.Fatal("pending metadata labeled current")
	}
	_, e = p.PrepareDiscoveredQuery(ctx, "compared-pending", pending)
	if !errors.Is(e, ErrCatalogSearchIncomplete) {
		t.Fatal("pending plan executed", e)
	}
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_nodes SET search_state='ready' WHERE namespace=$1 AND collection_key=$2 AND prefix=''`, ns, catalogHash("a", "c201"))
	l.must(e)
	_, e = p.DB.ExecContext(ctx, `UPDATE qualification.file_catalog_heads SET revision=revision+1 WHERE namespace=$1 AND tenant_key=$2`, ns, catalogHash("a"))
	l.must(e)
	_, e = p.PrepareDiscoveredQuery(ctx, "compared-stale", plan)
	if !errors.Is(e, ErrCatalogView) {
		t.Fatal("stale plan executed", e)
	}
	t.Log("COMPARED_GUARDS passed: full anchor, exact leaves, tenant, overflow, provider-copy, compiler, retries, pending and stale admission")
}
