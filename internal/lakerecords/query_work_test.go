package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
)

func TestQueryWorkConnectionLifecycle(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		var closed atomic.Int32
		r := &QueryReader{open: func(context.Context) (*sql.DB, error) {
			return sql.OpenDB(queryTestConnector{&closed}), nil
		}}
		if reuse {
			r.session = &querySession{gate: make(chan struct{}, 1)}
		}
		begun, ended := 0, 0
		ctx := WithQueryDBObserver(context.Background(), func(db *sql.DB, purpose string) func() {
			begun++
			if db == nil || purpose != "execution" {
				t.Error("missing connection/purpose")
			}
			before := closed.Load()
			return func() {
				ended++
				if closed.Load() != before {
					t.Error("observation ran after connection closed")
				}
				if reuse && len(r.session.gate) != 1 {
					t.Error("observation ran outside exclusive checkout")
				}
			}
		})
		for _, success := range []bool{true, true, false} {
			_, release, err := r.queryDB(ctx, "tenant")
			if err != nil {
				t.Fatal(err)
			}
			release(success)
		}
		if begun != 3 || ended != 3 {
			t.Fatal(reuse, begun, ended)
		}
		if err := r.closeQueryEngine(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestQueryWorkObserverIsolation(t *testing.T) {
	var seen int
	want := errors.New("failed statement")
	ctx := WithQueryStatementObserver(context.Background(), func(id string, err error) {
		seen++
		if id != "q" || !errors.Is(err, want) {
			t.Error("lost failed attempt")
		}
	})
	observeQueryStatement(ctx, "q", want)
	observeQueryStatement(context.Background(), "background", nil)
	observeQueryDB(context.Background(), nil, "background")()
	if seen != 1 {
		t.Fatal(seen)
	}
}

func TestQueryAdmissionSharesBoundedReader(t *testing.T) {
	var opened, closed atomic.Int32
	r := &QueryReader{session: &querySession{gate: make(chan struct{}, 1)}, open: func(context.Context) (*sql.DB, error) {
		opened.Add(1)
		return sql.OpenDB(queryTestConnector{&closed}), nil
	}}
	defer r.closeQueryEngine()
	var first *sql.DB
	for _, purpose := range []string{"posting_seed", "posting_join", "execution", "posting_seed"} {
		observed := false
		ctx := WithQueryDBObserver(context.Background(), func(db *sql.DB, got string) func() {
			observed = true
			if got != purpose {
				t.Error("wrong accounting scope", got, purpose)
			}
			return nil
		})
		db, release, err := r.queryDBFor(ctx, "tenant", purpose)
		if err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first = db
		}
		if db != first || !observed || opened.Load() != 1 {
			t.Fatal("fresh engine per phase", opened.Load(), observed)
		}
		release(true)
	}
	// Failure invalidates the shared engine; neither admission nor execution may
	// inherit a connection with an interrupted query or failed staging cleanup.
	_, release, err := r.queryDBFor(context.Background(), "tenant", "posting_join")
	if err != nil {
		t.Fatal(err)
	}
	release(false)
	db, release, err := r.queryDB(context.Background(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if db == first || opened.Load() != 2 || closed.Load() != 1 {
		t.Fatal("failed reader reused")
	}
	release(true)
}
