package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Hold the projection engine busy while schema and foreground work execute.
// A shared serial gate times out; independent engines must also isolate temp data.
func TestPreparationReadersProgressIndependently(t *testing.T) {
	control, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	open := func(context.Context) (*sql.DB, error) {
		db, e := sql.Open("duckdb", "")
		if e == nil {
			db.SetMaxOpenConns(1)
		}
		return db, e
	}
	a := &Admission{control: control, store: &Store{open: open}, namespace: fmt.Sprintf("preparation_readers_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	foreground, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { return TableSnapshot{}, nil }, QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer foreground.Close()
	api := &CollectionAPI{admission: a, reader: foreground}
	schema, projection, err := api.newPreparationReaders()
	if err != nil {
		t.Fatal(err)
	}
	defer schema.Close()
	defer projection.Close()
	db, release, err := projection.queryDB(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	// Release on every test exit; Close must never bypass this active checkout.
	defer release(true)
	if _, err = db.ExecContext(ctx, `CREATE TEMP TABLE projection_only AS SELECT 7`); err != nil {
		t.Fatal(err)
	}
	for _, r := range []*QueryReader{schema, foreground} {
		turn, stop := context.WithTimeout(ctx, time.Second)
		borrowed, finish, e := r.queryDB(turn, "tenant")
		if e != nil {
			stop()
			t.Fatal("projection gate blocked another lane", e)
		}
		var n int
		e = borrowed.QueryRowContext(turn, `SELECT count(*) FROM duckdb_tables() WHERE table_name='projection_only'`).Scan(&n)
		finish(e == nil)
		stop()
		if e != nil || n != 0 {
			t.Fatal("preparation state crossed reader lanes", n, e)
		}
	}
}

func TestConcurrentSchemaClaimsKeepCollectionFences(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("schema_claims_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := NewSchemaSource(&QueryReader{admission: a, protectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"one", "two"} {
		c := jsonprofile.Collection{TenantID: "tenant", CollectionID: name}
		if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AdoptRefresh(ctx, "", 16); err != nil {
		t.Fatal(err)
	}
	type claimed struct {
		work  schemacatalog.RefreshWork
		found bool
		err   error
	}
	results := make(chan claimed, 2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() { <-start; w, found, err := s.ClaimRefresh(ctx, false); results <- claimed{w, found, err} }()
	}
	close(start)
	one, two := <-results, <-results
	if one.err != nil || two.err != nil || !one.found || !two.found || one.work.Collection == two.work.Collection {
		t.Fatal("claims not independent", one, two)
	}
	if _, found, err := s.ClaimRefresh(ctx, false); err != nil || found {
		t.Fatal("active collection reclaimed", found, err)
	}
	if err := s.FinishRefresh(ctx, one.work, false, 0); err != nil {
		t.Fatal(err)
	}
	next, found, err := s.ClaimRefresh(ctx, false)
	if err != nil || !found || next.Collection != one.work.Collection || next.Attempt <= one.work.Attempt {
		t.Fatal("attempt fence did not advance", next, err)
	}
	if err := s.FinishRefresh(ctx, one.work, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("stale attempt acknowledged work", err)
	}
	for _, w := range []schemacatalog.RefreshWork{next, two.work} {
		if err := s.FinishRefresh(ctx, w, false, 0); err != nil {
			t.Fatal(err)
		}
	}
}
