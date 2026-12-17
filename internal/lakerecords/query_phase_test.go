package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestQueryPhaseChecks(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, canceled := range []bool{false, true} {
		var events []QueryPhaseEvent
		ctx, cancel := context.WithCancel(WithQueryPhaseObserver(context.Background(), func(e QueryPhaseEvent) { events = append(events, e) }))
		if canceled {
			cancel()
		}
		q := querySQL{checks: []querySourceCheck{{text: "SELECT 0"}, {text: "SELECT 1"}}}
		_, err := q.checkSources(ctx, db)
		cancel()
		want, calls := ErrQueryCoverage, 2
		if canceled {
			want, calls = context.Canceled, 1
		}
		if !errors.Is(err, want) || len(events) != calls*2 {
			t.Fatal(events, err)
		}
		for i := 0; i < calls; i++ {
			a, b := events[2*i], events[2*i+1]
			if a.Phase != "source_check" || a.Index != i || a.End || b.Phase != a.Phase || b.Index != i || !b.End || b.Elapsed < 0 {
				t.Fatal(a, b)
			}
		}
	}
	queryPhase(context.Background(), "unobserved", -1)()
	queryPhase(WithQueryPhaseObserver(context.Background(), nil), "nil", -1)()
}

func TestQueryDiagnosticValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profile.json")
	ctx, err := WithQueryDiagnostic(context.Background(), QueryDiagnosticOptions{Timeout: 45 * time.Second, ProfilePath: path})
	if err != nil {
		t.Fatal(err)
	}
	options, ok := queryDiagnostic(ctx)
	if !ok || options.Timeout != 45*time.Second || options.ProfilePath != path {
		t.Fatalf("diagnostic options changed: %+v %t", options, ok)
	}
	for _, test := range []QueryDiagnosticOptions{
		{Timeout: queryExecutionTimeout, ProfilePath: path},
		{Timeout: maxQueryDiagnosticTimeout + time.Second, ProfilePath: path},
		{Timeout: 45 * time.Second, ProfilePath: "relative.json"},
	} {
		if _, err = WithQueryDiagnostic(context.Background(), test); err == nil {
			t.Fatalf("accepted invalid diagnostic options: %+v", test)
		}
	}
}
