package lakerecords

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
)

type queryTestConnector struct{ closed *atomic.Int32 }

func TestQueryReaderSeparateExecutionOpener(t *testing.T) {
	var writers, readers int
	want := errors.New("reader credential refused")
	a := &Admission{store: &Store{open: func(context.Context) (*sql.DB, error) {
		writers++
		return nil, errors.New("publisher must not open")
	}}}
	r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { return TableSnapshot{}, nil }, QueryReaderOptions{Open: func(context.Context) (*sql.DB, error) {
		readers++
		return nil, want
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, _, err := r.queryDB(context.Background(), "t"); !errors.Is(err, want) || readers != 1 || writers != 0 {
		t.Fatal("query fell back to publisher", readers, writers, err)
	}
}

func (c queryTestConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, errors.New("no SQL expected")
}
func (c queryTestConnector) Driver() driver.Driver { return claimDriver{} }
func (c queryTestConnector) Close() error          { c.closed.Add(1); return nil }

func TestQuerySessionOwnership(t *testing.T) {
	var opened, closed atomic.Int32
	r := &QueryReader{admission: &Admission{store: &Store{open: func(context.Context) (*sql.DB, error) {
		opened.Add(1)
		return sql.OpenDB(queryTestConnector{&closed}), nil
	}}}, session: &querySession{gate: make(chan struct{}, 1)}}
	r.open = r.admission.store.open
	ctx := context.Background()
	first, release, err := r.queryDB(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	release(true)
	again, release, err := r.queryDB(ctx, "a")
	if err != nil || first != again {
		t.Fatal("not reused", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if _, _, err = r.queryDB(waitCtx, "a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("gate ignored context", err)
	}
	release(true)
	other, release, err := r.queryDB(ctx, "b")
	if err != nil || other == first || closed.Load() != 1 {
		t.Fatal("tenant session leaked", err)
	}
	release(false)
	if closed.Load() != 2 {
		t.Fatal("failed engine retained")
	}
	canceled, stop := context.WithCancel(ctx)
	_, release, err = r.queryDB(canceled, "b")
	if err != nil {
		t.Fatal(err)
	}
	stop()
	release(true)
	if closed.Load() != 3 {
		t.Fatal("canceled engine retained")
	}
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, done, e := r.queryDB(ctx, "b")
			if e != nil {
				t.Error(e)
				return
			}
			done(true)
		}()
	}
	wg.Wait()
	if opened.Load() != 4 {
		t.Fatal("unbounded engines", opened.Load())
	}
	_, release, err = r.queryDB(ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	go func() { r.Close(); close(finished) }()
	select {
	case <-finished:
		t.Fatal("closed active engine")
	case <-time.After(10 * time.Millisecond):
	}
	release(true)
	<-finished
	if err = r.Close(); err != nil || closed.Load() != 4 {
		t.Fatal("close not idempotent", err, closed.Load())
	}
	if _, _, err = r.queryDB(ctx, "b"); err == nil {
		t.Fatal("closed reader reopened")
	}
}

func TestQuerySessionOpenFailure(t *testing.T) {
	errOpen := errors.New("open failed")
	r := &QueryReader{admission: &Admission{store: &Store{open: func(context.Context) (*sql.DB, error) { return nil, errOpen }}}, session: &querySession{gate: make(chan struct{}, 1)}}
	r.open = r.admission.store.open
	for i := 0; i < 2; i++ {
		if _, _, e := r.queryDB(context.Background(), "a"); !errors.Is(e, errOpen) {
			t.Fatal(e)
		}
	}
	if e := r.Close(); e != nil {
		t.Fatal(e)
	}
}

func TestQuerySessionQueueObserver(t *testing.T) {
	var closed atomic.Int32
	r := &QueryReader{admission: &Admission{store: &Store{open: func(context.Context) (*sql.DB, error) {
		return sql.OpenDB(queryTestConnector{&closed}), nil
	}}}, session: &querySession{gate: make(chan struct{}, 1)}}
	defer r.Close()
	r.open = r.admission.store.open
	_, release, err := r.queryDB(context.Background(), "t")
	if err != nil {
		t.Fatal(err)
	}
	var events []QueryPhaseEvent
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	ctx = WithQueryPhaseObserver(ctx, func(e QueryPhaseEvent) { events = append(events, e) })
	_, _, err = r.queryDB(ctx, "t")
	release(true)
	if !errors.Is(err, context.DeadlineExceeded) || len(events) != 2 || events[0].Phase != "engine_queue" || events[0].End || !events[1].End || events[1].Elapsed <= 0 {
		t.Fatal(events, err)
	}
	events = nil
	ctx = WithQueryPhaseObserver(context.Background(), func(e QueryPhaseEvent) { events = append(events, e) })
	_, release, err = r.queryDB(ctx, "t")
	if err != nil {
		t.Fatal(err)
	}
	release(true)
	if len(events) != 2 || events[0].Phase != "engine_queue" || events[0].End || !events[1].End {
		t.Fatal(events)
	}
}

func TestQuerySessionInterruptedSQL(t *testing.T) {
	var opened atomic.Int32
	r := &QueryReader{admission: &Admission{store: &Store{open: func(context.Context) (*sql.DB, error) {
		opened.Add(1)
		db, e := sql.Open("duckdb", "")
		if e == nil {
			db.SetMaxOpenConns(1)
		}
		return db, e
	}}}, session: &querySession{gate: make(chan struct{}, 1)}}
	defer r.Close()
	r.open = r.admission.store.open
	ctx, cancel := context.WithCancel(context.Background())
	db, release, e := r.queryDB(ctx, "a")
	if e != nil {
		t.Fatal(e)
	}
	started := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		close(started)
		var n string
		finished <- db.QueryRowContext(ctx, `SELECT sum(i)::VARCHAR FROM range(1000000000000) t(i)`).Scan(&n)
	}()
	<-started
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case e = <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("query did not cancel")
	}
	if e == nil {
		t.Fatal("interrupted query returned success")
	}
	release(false)
	db, release, e = r.queryDB(context.Background(), "a")
	if e != nil {
		t.Fatal(e)
	}
	var n int
	e = db.QueryRow("SELECT 42").Scan(&n)
	release(e == nil)
	if e != nil || n != 42 || opened.Load() != 2 {
		t.Fatal("failed to reopen after interruption", n, e, opened.Load())
	}
}
