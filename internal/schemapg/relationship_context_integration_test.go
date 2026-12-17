package schemapg

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestRelationshipContextPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ns := fmt.Sprintf("context-%d", time.Now().UnixNano())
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
			if f.Path == `$["owner_id"]` {
				return g, f.ID
			}
		}
		t.Fatal("field")
		return g, ""
	}
	g, f := put("t", "left", `{"owner_id":"opaque-owner"}`)
	for i := 0; i < 9; i++ {
		put("t", fmt.Sprintf("right-%d", i), `{"owner_id":"unrelated"}`)
	}
	put("other", "right", `{"owner_id":"opaque-owner"}`)
	put("t", "noise", `{"owner_id":"2026-01-01"}`)
	put("t", "matching", `{"owner_id":"opaque-owner"}`)
	var after *schemacatalog.RelationshipContextCursor
	seen := map[string]bool{}
	for i := 0; i < 4; i++ {
		p, e := repo.ContextRelationships(ctx, g.Profile.Source.Collection, f, schemacatalog.RelationshipContextSearch{Generation: g.Revision, Limit: 4, After: after})
		if e != nil {
			t.Fatal(e)
		}
		for _, c := range p.Candidates {
			if seen[c.Right.Collection] || c.Right.Collection == "noise" || c.Right.Collection == "right" || c.State != "investigate" || c.Executable || c.Signals != nil {
				t.Fatal(c)
			}
			seen[c.Right.Collection] = true
		}
		after = p.Next
		if after == nil {
			break
		}
	}
	if len(seen) != 1 || !seen["matching"] || after != nil {
		t.Fatal("lost/duplicated candidates", seen, after)
	}
	// Complete disjoint domains were excluded; the match beyond empty pages
	// remained reachable. This is not an exclusion based on sampled absence.
	p, e := repo.Relationships(ctx, g.Profile.Source.Collection, f, schemacatalog.RelationshipSearch{Generation: g.Revision, Limit: 32})
	if e != nil || len(p.Candidates) != 1 {
		t.Fatal(p, e)
	}
	if _, e = repo.ContextRelationships(ctx, g.Profile.Source.Collection, f, schemacatalog.RelationshipContextSearch{Generation: g.Revision + 1, Limit: 1}); e != schemacatalog.ErrConflict {
		t.Fatal(e)
	}
	t.Log("9 complete-disjoint domains skipped across empty pages; later match, tenant/noise exclusions and generation fence pass")
}

func TestCompleteDomainsDisjoint(t *testing.T) {
	a := jsonprofile.DiscoverySignature{FieldID: "a", Kind: "string", Hashes: []uint64{1, 3}}
	b := jsonprofile.DiscoverySignature{FieldID: "b", Kind: "string", Hashes: []uint64{2, 4}}
	if !completeDomainsDisjoint(a, b) {
		t.Fatal("complete disjoint domains not recognized")
	}
	b.Sampled = true
	b.Hashes = make([]uint64, jsonprofile.DiscoveryCapacity)
	for i := range b.Hashes {
		b.Hashes[i] = uint64(10 + i)
	}
	if !b.Valid() {
		t.Fatal("sampled control must be valid")
	}
	if completeDomainsDisjoint(a, b) {
		t.Fatal("sampled absence rejected")
	}
	if completeDomainsDisjoint(b, a) {
		t.Fatal("sampled source absence rejected")
	}
	b.Sampled = false
	b.Hashes = []uint64{3, 4}
	if completeDomainsDisjoint(a, b) {
		t.Fatal("overlap rejected")
	}
	if completeDomainsDisjoint(a, jsonprofile.DiscoverySignature{}) {
		t.Fatal("missing evidence rejected")
	}
}
