package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

func TestDiscoverySessionIsolationAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var opened atomic.Int32
	open := func(context.Context) (*sql.DB, error) {
		opened.Add(1)
		db, e := sql.Open("duckdb", "")
		if e == nil {
			db.SetMaxOpenConns(1)
		}
		return db, e
	}
	r := &FieldValueLakeReader{open: open, discoveryEngine: &QueryReader{open: open, session: &querySession{gate: make(chan struct{}, 1)}}}
	defer r.Close()
	for i := 0; i < 3; i++ {
		err := r.withDiscoveryDB(ctx, "tenant-a", true, func(db *sql.DB) error {
			_, e := db.ExecContext(ctx, `CREATE TEMP TABLE nomination_values AS SELECT 123 v; CREATE TEMP TABLE nomination_matches AS SELECT 7 v; CREATE TEMP TABLE nomination_coverage AS SELECT 1 v`)
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if opened.Load() != 1 {
		t.Fatal("did not reuse exclusive engine", opened.Load())
	}
	if err := r.withDiscoveryDB(ctx, "tenant-a", false, func(db *sql.DB) error {
		var n int
		err := db.QueryRowContext(ctx, `SELECT count(*) FROM duckdb_tables() WHERE temporary AND table_name LIKE 'nomination_%'`).Scan(&n)
		if err == nil && n != 0 {
			return fmt.Errorf("retained scratch tables: %d", n)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.withDiscoveryDB(ctx, "tenant-b", false, func(db *sql.DB) error { return nil }); err != nil || opened.Load() != 2 {
		t.Fatal("tenant switch retained engine", opened.Load(), err)
	}
	poison := errors.New("read failed")
	if err := r.withDiscoveryDB(ctx, "tenant-b", true, func(db *sql.DB) error {
		_, e := db.ExecContext(ctx, `CREATE TEMP TABLE nomination_values AS SELECT 1`)
		return errors.Join(e, poison)
	}); !errors.Is(err, poison) {
		t.Fatal(err)
	}
	if err := r.withDiscoveryDB(ctx, "tenant-b", false, func(db *sql.DB) error { return nil }); err != nil || opened.Load() != 3 {
		t.Fatal("failed engine reused", opened.Load(), err)
	}
	expired, stop := context.WithTimeout(ctx, 15*time.Millisecond)
	defer stop()
	if err := r.withDiscoveryDB(expired, "tenant-b", false, func(db *sql.DB) error {
		var n string
		return db.QueryRowContext(expired, `SELECT sum(i)::VARCHAR FROM range(1000000000000) t(i)`).Scan(&n)
	}); err == nil {
		t.Fatal("uncancelled query")
	}
	if err := r.withDiscoveryDB(ctx, "tenant-b", false, func(db *sql.DB) error { return nil }); err != nil || opened.Load() != 4 {
		t.Fatal("interrupted engine reused", opened.Load(), err)
	}
	started, finish, closed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	reading := make(chan error, 1)
	go func() {
		reading <- r.withDiscoveryDB(ctx, "tenant-b", false, func(db *sql.DB) error { close(started); <-finish; return nil })
	}()
	<-started
	go func() { closed <- r.Close() }()
	select {
	case err := <-closed:
		t.Fatal("closed active checkout", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(finish)
	if err := <-reading; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := r.withDiscoveryDB(ctx, "tenant-b", false, func(*sql.DB) error { t.Fatal("read after close"); return nil }); err == nil {
		t.Fatal("closed reader admitted operation")
	}
}

// Real durable uses and the production domain SQL, with transport alone replaced
// by a parameterized table function. One warm engine must read both fresh cuts
// and the retained old cut accurately, rather than caching a previous result.
func TestDiscoverySessionFreshProtectedCuts(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	var opened int
	tenant, collection := old.Coverage.Tenant, old.Coverage.Collection
	open := func(context.Context) (*sql.DB, error) {
		opened++
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(1)
		_, err = db.Exec(`CREATE MACRO iceberg_scan(location,snapshot_from_id) AS TABLE SELECT ` + bulkSQLLiteral(tenant) + ` tenant,` + bulkSQLLiteral(a.namespace) + ` namespace,` + bulkSQLLiteral(collection) + ` collection,'field-a' field_id,'string' value_type,CASE WHEN snapshot_from_id=21 THEN repeat('a',64) ELSE repeat('b',64) END value_digest,false known_noise`)
		if err != nil {
			db.Close()
		}
		return db, err
	}
	load := func(context.Context, string) (TableSnapshot, error) { return old.Snapshot, nil }
	r, err := NewReusableFieldValueLakeReader(a, open, load)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	scope := old.Coverage.Scope
	request := fieldvalue.BatchNominationRequest{References: []fieldvalue.FieldRef{{Scope: scope, FieldID: "field-a", Type: "string"}}, MaxValues: 4}
	check := func(cut FieldValueCut, want string) {
		t.Helper()
		values, counts, e := r.scanNominationDomains(ctx, cut, request)
		if e != nil || len(values) != 1 || len(values[0]) != 1 || values[0][0] != strings.Repeat(want, 64) || counts[0] != 1 {
			t.Fatal("wrong immutable domain", values, counts, e)
		}
	}
	check(old, "a")
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_snapshot='22' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	current, err := a.CaptureFieldValueCut(ctx, scope, load)
	if err != nil {
		t.Fatal(err)
	}
	defer a.ReleaseFieldValueCut(context.Background(), current)
	check(current, "b")
	check(old, "a")
	if opened != 1 {
		t.Fatal("protected scans did not reuse one engine", opened)
	}
}
