package schemapg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestCollectionTagsPostgres(t *testing.T) {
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
	ns := fmt.Sprintf("tags-%d", time.Now().UnixNano())
	r, _ := New(db, ns)
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(ctx, `DELETE FROM json_schema.current WHERE namespace=$1`, ns)
	defer db.ExecContext(ctx, `DELETE FROM json_schema.collection_tags WHERE namespace=$1`, ns)
	put := func(tenant, col string, expected int64) {
		p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: col}, Slice: "s", Snapshot: fmt.Sprint(expected)}, jsonprofile.DefaultLimits())
		if e := p.Observe([]byte(`{"id":"x"}`)); e != nil {
			t.Fatal(e)
		}
		if _, e := r.ReplaceDiscovery(ctx, expected, p.SummaryWithExamples(), p.DiscoverySignatures()); e != nil {
			t.Fatal(e)
		}
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "a-opaque"}
	if got, e := r.GetCollectionTags(ctx, c); e != nil || got.Revision != 0 || len(got.Tags) != 0 {
		t.Fatal(got, e)
	}
	for _, col := range []string{"a-opaque", "b-opaque", "pending"} {
		if _, e := r.PutCollectionTags(ctx, jsonprofile.Collection{TenantID: "t", CollectionID: col}, "actor", schemacatalog.CollectionTagsWrite{Tags: []string{" Devices ", "devices", "managed"}}); e != nil {
			t.Fatal(e)
		}
	}
	put("t", "a-opaque", 0)
	put("t", "b-opaque", 0)
	put("t", "untagged", 0)
	put("other", "a-opaque", 0)
	put("t", "a-opaque", 1) // Profiling does not overwrite metadata.
	r, _ = New(db, ns)
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	search := schemacatalog.CollectionSearch{Limit: 1, Tags: []string{"DEVICES"}}
	page, e := r.Collections(ctx, "t", search)
	if e != nil || len(page.Collections) != 1 || page.Collections[0].Collection != "a-opaque" || page.Collections[0].TagsRevision != 1 || page.NextCollection != "a-opaque" {
		t.Fatal(page, e)
	}
	search.AfterCollection = page.NextCollection
	page, e = r.Collections(ctx, "t", search)
	if e != nil || len(page.Collections) != 1 || page.Collections[0].Collection != "b-opaque" || page.NextCollection != "" {
		t.Fatal(page, e)
	}
	for _, q := range []schemacatalog.CollectionSearch{{Limit: 10, Tags: []string{"devices", "missing"}}, {Limit: 10, Tags: []string{"device"}}, {Limit: 10, Text: "untagged", Tags: []string{"devices"}}} {
		if p, e := r.Collections(ctx, "t", q); e != nil || len(p.Collections) != 0 {
			t.Fatal(p, e)
		}
	}
	if p, e := r.Collections(ctx, "other", schemacatalog.CollectionSearch{Limit: 10, Tags: []string{"devices"}}); e != nil || len(p.Collections) != 0 {
		t.Fatal(p, e)
	}
	otherNS, _ := New(db, ns+"-other")
	if got, e := otherNS.GetCollectionTags(ctx, c); e != nil || got.Revision != 0 {
		t.Fatal(got, e)
	}
	nav, e := r.NavigationCandidates(ctx, "t", schemacatalog.NavigationSearch{Terms: []string{"devices"}, Limit: 20})
	if e != nil || len(nav.Cards) != 2 || nav.Cards[0].Matches[0].Kind != "tag" {
		t.Fatal(nav, e)
	}
	if got, e := r.GetCollectionTags(ctx, c); e != nil || !reflect.DeepEqual(got.Tags, []string{"devices", "managed"}) {
		t.Fatal(got, e)
	}
	if _, e := r.PutCollectionTags(ctx, c, "actor", schemacatalog.CollectionTagsWrite{Tags: []string{"bad"}}); !errors.Is(e, schemacatalog.ErrConflict) {
		t.Fatal(e)
	}
	// Concurrent replacements admit one winner; clearing retains its CAS fence.
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			_, e := r.PutCollectionTags(ctx, c, "actor", schemacatalog.CollectionTagsWrite{ExpectedRevision: 1, Tags: []string{}})
			results <- e
		}()
	}
	wins, conflicts := 0, 0
	for i := 0; i < 2; i++ {
		e := <-results
		if e == nil {
			wins++
		} else if errors.Is(e, schemacatalog.ErrConflict) {
			conflicts++
		} else {
			t.Fatal(e)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatal(wins, conflicts)
	}
	got, e := r.GetCollectionTags(ctx, c)
	if e != nil || got.Revision != 2 || len(got.Tags) != 0 {
		t.Fatal(got, e)
	}
	nav, e = r.NavigationCandidates(ctx, "t", schemacatalog.NavigationSearch{Terms: []string{"devices"}, Limit: 20})
	if e != nil || len(nav.Cards) != 1 || nav.Cards[0].Collection != "b-opaque" {
		t.Fatal(nav, e)
	}
	t.Log("tag CAS, pre-ingest annotations, refresh/reopen, exact AND paging, tenant/namespace isolation, lexical discovery and concurrent clear pass")
}
