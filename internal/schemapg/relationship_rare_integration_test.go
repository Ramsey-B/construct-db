package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestRelationshipRarePostingPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ns := fmt.Sprintf("rare-%d", time.Now().UnixNano())
	repo, _ := New(db, ns)
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(ctx, `DELETE FROM json_schema.current WHERE namespace=$1`, ns)
	put := func(tenant, col, raw string) (schemacatalog.Generation, string) {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, Slice: "s", Snapshot: col}, jsonprofile.DefaultLimits())
		if e := p.Observe([]byte(raw)); e != nil {
			t.Fatal(e)
		}
		g, e := repo.ReplaceDiscovery(ctx, 0, p.SummaryWithExamples(), p.DiscoverySignatures())
		if e != nil {
			t.Fatal(e)
		}
		for _, f := range g.Profile.Fields {
			if f.Types["string"] > 0 {
				return g, f.ID
			}
		}
		t.Fatal("string field missing")
		return g, ""
	}
	g, f := put("t", "assets", `{"owners":["active","account:xyz"]}`)
	// A common value has more postings than the endpoint budget. The useful
	// differently named singleton target is inserted LAST, after all noise.
	for i := 0; i < 70; i++ {
		put("t", fmt.Sprintf("noise-%d", i), `{"state":"active"}`)
	}
	put("t", "people", `{"id":"account:xyz"}`)
	put("other", "people", `{"id":"account:xyz"}`)
	p, e := repo.Relationships(ctx, g.Profile.Source.Collection, f, schemacatalog.RelationshipSearch{Generation: g.Revision, Limit: 32})
	if e != nil || !p.Truncated || len(p.Candidates) != 1 || p.Candidates[0].Right.Collection != "people" || p.Candidates[0].Executable {
		t.Fatal(p, e)
	}
	// The bound must never be mistaken for evidence of absence.
	ng, nf := put("t", "status-only", `{"category":"active"}`)
	p, e = repo.Relationships(ctx, ng.Profile.Source.Collection, nf, schemacatalog.RelationshipSearch{Generation: ng.Revision, Limit: 32})
	if e != nil || !p.Truncated || len(p.Candidates) != 0 {
		t.Fatal(p, e)
	}
	// Small opaque pairs work independently of names, UUID formatting or count.
	a, af := put("tiny", "orders", `{"customer_ref":"x"}`)
	put("tiny", "customers", `{"identifier":"x"}`)
	p, e = repo.Relationships(ctx, a.Profile.Source.Collection, af, schemacatalog.RelationshipSearch{Generation: a.Revision, Limit: 32})
	if e != nil || p.Truncated || len(p.Candidates) != 1 || p.Candidates[0].Right.Collection != "customers" {
		t.Fatal(p, e)
	}
	t.Log("differently named opaque singletons recovered; rare match survives 70 common postings; omissions explicit; tenant isolation")
	// Roles and names are not eligibility rules. Each case is isolated so a
	// match cannot accidentally be supplied by another fixture's shared values.
	for _, tc := range []struct {
		name, leftName, rightName string
		left, right               any
	}{
		{"id_owner", "id", "owner", "u:123", "u:123"},
		{"regions", "region", "deploymentZone", []string{"west", "east", "west"}, []string{"east", "west", "east"}},
		{"content_types", "contentType", "accepts", []string{"application/pdf", "image/png"}, []string{"image/png", "application/pdf"}},
		{"publishers", "publisher", "producer", []string{"Northwind", "Contoso"}, []string{"Contoso", "Northwind"}},
		{"renamed", "q7", "z2", []string{"west", "east", "west"}, []string{"east", "west", "east"}},
	} {
		lb, _ := json.Marshal(map[string]any{tc.leftName: tc.left})
		rb, _ := json.Marshal(map[string]any{tc.rightName: tc.right})
		lg, lf := put(tc.name, "left", string(lb))
		put(tc.name, "right", string(rb))
		page, e := repo.Relationships(ctx, lg.Profile.Source.Collection, lf, schemacatalog.RelationshipSearch{Generation: lg.Revision, Limit: 32})
		if e != nil || page.Truncated || len(page.Candidates) != 1 || page.Candidates[0].Right.Collection != "right" || page.Candidates[0].Evidence.LeftContainment != 1 || page.Candidates[0].Evidence.RightContainment != 1 {
			t.Fatal(tc.name, page, e)
		}
	}
	t.Log("id→owner, non-ID regions/content types/publishers, and opaque renaming have identical name-independent retrieval semantics")
}
