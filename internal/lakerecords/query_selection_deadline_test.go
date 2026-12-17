package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"jsonstorage/internal/fieldvalue"
)

func TestSelectionExpiredDriverInterrupt(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal("fixture deadline")
	}
	err := errors.Join(fmt.Errorf("lookup: %w", &duckdb.Error{Type: duckdb.ErrorTypeInterrupt, Msg: "Interrupted!"}))
	if !selectionUnavailable(ctx, err) {
		t.Fatal("optional lookup deadline escaped as a driver error")
	}
}

func TestSelectionFallbackDoesNotHideOtherFailures(t *testing.T) {
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	interrupt := &duckdb.Error{Type: duckdb.ErrorTypeInterrupt, Msg: "private engine detail"}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{"active interrupt", context.Background(), interrupt, false},
		{"cancelled interrupt", cancelled, interrupt, false},
		{"deadline interrupt", expired, interrupt, true},
		{"deadline IO", expired, &duckdb.Error{Type: duckdb.ErrorTypeIO}, false},
		{"text is not type", expired, errors.New("INTERRUPT Error: Interrupted!"), false},
		{"integrity with deadline", expired, errors.Join(context.DeadlineExceeded, ErrEvidence), false},
		{"interrupt with cleanup", expired, errors.Join(interrupt, errors.New("cleanup failed")), false},
		{"missing coverage", context.Background(), fmt.Errorf("coverage: %w", fieldvalue.ErrIncompleteCoverage), true},
		{"capacity", context.Background(), ErrBackpressure, true},
		{"optional joined", expired, errors.Join(interrupt, context.DeadlineExceeded), true},
		{"nil", expired, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := selectionUnavailable(tc.ctx, tc.err); got != tc.want {
				t.Fatalf("got %t want %t", got, tc.want)
			}
		})
	}
}

// Real engine cancellation and fresh-session recovery, not a string-matched
// simulated driver error. This is a component test, not a bucket scale result.
func TestSelectionDeadlineSessionRecovery(t *testing.T) {
	var opened atomic.Int32
	open := func(context.Context) (*sql.DB, error) {
		opened.Add(1)
		db, e := sql.Open("duckdb", "")
		if e == nil {
			db.SetMaxOpenConns(1)
		}
		return db, e
	}
	r := &QueryReader{admission: &Admission{store: &Store{open: open}}, open: open, session: &querySession{gate: make(chan struct{}, 1)}}
	defer r.Close()
	parent, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	db, release, err := r.queryDBFor(parent, "tenant", "posting_join")
	if err != nil {
		t.Fatal(err)
	}
	lookup, cancel := context.WithTimeout(parent, 20*time.Millisecond)
	defer cancel()
	var n string
	err = db.QueryRowContext(lookup, `SELECT sum(i)::VARCHAR FROM range(1000000000000) t(i)`).Scan(&n)
	optional := selectionUnavailable(lookup, err)
	// The interrupted optional checkout must be discarded even though the
	// caller proceeds without treating the optional optimization as an error.
	release(err == nil && lookup.Err() == nil)
	if !optional || parent.Err() != nil {
		t.Fatal("lookup deadline did not fall back", err, parent.Err())
	}
	db, release, err = r.queryDBFor(parent, "tenant", "execution")
	if err != nil {
		t.Fatal(err)
	}
	var got int
	err = db.QueryRowContext(parent, "SELECT 42").Scan(&got)
	release(err == nil)
	if err != nil || got != 42 || opened.Load() != 2 {
		t.Fatal("fallback reused interrupted engine", got, opened.Load(), err)
	}
}
