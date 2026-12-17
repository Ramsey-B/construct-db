package schemapg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Explicitly opt-in. This verifies that qualified provenance concepts survive
// publication as private hashes and are compared at exact generation fences.
func TestRelationshipSourceContextPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set SCHEMA_TEST_POSTGRES_DSN to an isolated test PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	namespace := fmt.Sprintf("source-context-%d", time.Now().UnixNano())
	repo, err := New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), `DELETE FROM json_schema.current WHERE namespace=$1`, namespace)

	publish := func(collection, raw string, expected int64) schemacatalog.Generation {
		t.Helper()
		p, e := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: collection}, Slice: "current", Snapshot: collection + "-cut"}, jsonprofile.DefaultLimits())
		if e != nil {
			t.Fatal(e)
		}
		for i := 0; i < 2; i++ {
			if e = p.Observe([]byte(raw)); e != nil {
				t.Fatal(e)
			}
		}
		generation, e := repo.ReplaceDiscovery(ctx, expected, p.SummaryWithExamples(), p.DiscoverySignatures())
		if e != nil {
			t.Fatal(e)
		}
		return generation
	}
	left := publish("left", `{"microsoftEntraTenantId":"tenant-a","amazonAccountId":123456789,"userAccountId":"not-source-a"}`, 0)
	right := publish("right", `{"tenant":{"id":"tenant-b"},"cloudAccountId":123456789,"userAccountId":"not-source-b"}`, 0)
	read := func() schemacatalog.RelationshipSourceContext {
		t.Helper()
		out, e := repo.RelationshipSourceContext(ctx, "tenant",
			schemacatalog.RelationEndpoint{Collection: "left", Generation: left.Revision},
			schemacatalog.RelationEndpoint{Collection: "right", Generation: right.Revision})
		if e != nil {
			t.Fatal(e)
		}
		return out
	}
	if got := read(); got.Status != "conflict" || !reflect.DeepEqual(got.CompatibleKeys, []string{"account"}) || !reflect.DeepEqual(got.ConflictKeys, []string{"tenant"}) || !got.Valid() {
		t.Fatal("persisted source context", got)
	}
	rows, err := db.QueryContext(ctx, `SELECT DISTINCT source_context_key FROM json_schema.discovery_fields d JOIN json_schema.current c USING(catalog_id) WHERE c.namespace=$1 AND c.tenant='tenant' AND source_context_key<>'' ORDER BY source_context_key`, namespace)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for rows.Next() {
		var key string
		if err = rows.Scan(&key); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if err = rows.Close(); err != nil || !sort.StringsAreSorted(keys) || !reflect.DeepEqual(keys, []string{"account", "tenant"}) {
		t.Fatal("persisted semantic keys", keys, err)
	}

	if _, err = db.ExecContext(ctx, `UPDATE json_schema.current SET discovery_version=7 WHERE namespace=$1 AND tenant='tenant' AND collection='right'`, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.RelationshipSourceContext(ctx, "tenant", schemacatalog.RelationEndpoint{Collection: "left", Generation: left.Revision}, schemacatalog.RelationEndpoint{Collection: "right", Generation: right.Revision}); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("v7 source context reused", err)
	}
	right = publish("right", `{"tenant":{"id":"tenant-b"},"cloudAccountId":123456789}`, right.Revision)
	if got := read(); got.Status != "conflict" || !got.Valid() {
		t.Fatal("republished source context", got)
	}
	arn := publish("arn-source", `{"resourceArn":"arn:aws:iam::123456789012:role/example"}`, 0)
	account := publish("account-source", `{"Account":"123456789012"}`, 0)
	if got, e := repo.RelationshipSourceContext(ctx, "tenant",
		schemacatalog.RelationEndpoint{Collection: "arn-source", Generation: arn.Revision},
		schemacatalog.RelationEndpoint{Collection: "account-source", Generation: account.Revision}); e != nil || got.Status != "compatible" || !reflect.DeepEqual(got.CompatibleKeys, []string{"account"}) || !got.Valid() {
		t.Fatal("persisted composite source context", got, e)
	}
	var raw []byte
	if err = db.QueryRowContext(ctx, `SELECT source_context_signature FROM json_schema.discovery_fields d JOIN json_schema.current c USING(catalog_id) WHERE c.namespace=$1 AND c.tenant='tenant' AND c.collection='arn-source' AND source_context_key='account'`, namespace).Scan(&raw); err != nil || strings.Contains(string(raw), "123456789012") {
		t.Fatal("composite source value persisted", string(raw), err)
	}
	partialProfile, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "partial-source"}, Slice: "current", Snapshot: "partial-cut"}, jsonprofile.DefaultLimits())
	if err != nil || partialProfile.Observe([]byte(`{"tenantId":"tenant-a"}`)) != nil || partialProfile.Observe([]byte(`{"deviceId":"device-b"}`)) != nil {
		t.Fatal("partial profile", err)
	}
	partial, err := repo.ReplaceDiscovery(ctx, 0, partialProfile.SummaryWithExamples(), partialProfile.DiscoverySignatures())
	if err != nil {
		t.Fatal(err)
	}
	if got, e := repo.RelationshipSourceContext(ctx, "tenant",
		schemacatalog.RelationEndpoint{Collection: "partial-source", Generation: partial.Revision},
		schemacatalog.RelationEndpoint{Collection: "right", Generation: right.Revision}); e != nil || got.Status != "unknown" || !got.Valid() {
		t.Fatal("partial persisted source context", got, e)
	}
	t.Log("qualified aliases, false-friend exclusion, private composite signatures, v7 rejection and v8 republish passed")
}
