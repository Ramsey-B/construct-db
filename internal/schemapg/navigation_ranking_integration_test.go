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

func TestNavigationLexicalVariantsPreserveCompoundFieldIdentity(t *testing.T) {
	got := navigationLexicalVariants("device_group_name")
	if len(got) != 2 || got[0] != "device_group_name" || got[1] != "device group name" {
		t.Fatal("compound JSON field forms diverged", got)
	}
}

func TestNavigationNormalizesFieldPathLengthPostgres(t *testing.T) {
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
	namespace := fmt.Sprintf("navigation-length-%d", time.Now().UnixNano())
	r, _ := New(db, namespace)
	if err := r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(ctx, `DELETE FROM json_schema.current WHERE namespace=$1`, namespace)
	put := func(tenant, collection, raw string) {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, Slice: "one", Snapshot: "one"}, jsonprofile.DefaultLimits())
		if err := p.Observe([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		if _, err := r.ReplaceDiscovery(ctx, 0, p.SummaryWithExamples(), p.DiscoverySignatures()); err != nil {
			t.Fatal(err)
		}
	}
	put("t", "a-qualified", `{"trainingAuthorizations":[{"active":true}],"calibrationMaterials":[{"certified":true,"grade":"sample"}]}`)
	put("t", "z-direct", `{"authorizations":[{"active":true}],"certifiedMaterials":[{"certified":true,"grade":"sample"}]}`)
	put("other", "a-direct", `{"authorizations":[{"active":true}],"certifiedMaterials":[{"certified":true,"grade":"sample"}]}`)
	for _, tc := range []struct {
		terms []string
		want  string
	}{
		{[]string{"authorization", "active"}, "z-direct"},
		{[]string{"certified", "material"}, "z-direct"},
		{[]string{"training", "authorization", "active"}, "a-qualified"},
		{[]string{"calibration", "material", "certified"}, "a-qualified"},
	} {
		page, err := r.NavigationCandidates(ctx, "t", schemacatalog.NavigationSearch{Terms: tc.terms, Limit: 20})
		if err != nil || len(page.Cards) != 2 || page.Cards[0].Collection != tc.want || page.Cards[0].Score <= page.Cards[1].Score {
			t.Fatal("qualified fragments eclipsed direct paths or explicit qualification was lost", tc, page, err)
		}
	}
}
