package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type boundEnrollmentSnapshot struct {
	source  jsonprofile.Source
	records [][]byte
	walks   int
	forbid  bool
}

func (s *boundEnrollmentSnapshot) Identity() jsonprofile.Source { return s.source }
func (*boundEnrollmentSnapshot) Close() error                   { return nil }
func (s *boundEnrollmentSnapshot) Walk(_ context.Context, limit int64, visit func([]byte) error) (bool, error) {
	s.walks++
	if s.forbid {
		return false, errors.New("bound enrollment rescanned source")
	}
	for i, raw := range s.records {
		if int64(i) >= limit {
			return false, nil
		}
		if err := visit(raw); err != nil {
			return false, err
		}
	}
	return true, nil
}

type boundUnitSnapshot struct{ *boundEnrollmentSnapshot }

func (s boundUnitSnapshot) ExactPopulation(context.Context) (int64, error) {
	return int64(len(s.records)), nil
}

func (s boundUnitSnapshot) Units(context.Context) ([]schemacatalog.SourceUnit, bool, error) {
	return []schemacatalog.SourceUnit{{ID: strings.Repeat("1", 64), Version: strings.Repeat("2", 64), MaxRecords: int64(len(s.records))}}, true, nil
}
func (s boundUnitSnapshot) UnitPage(_ context.Context, _ schemacatalog.SourceUnit, cursor string, limit int) (schemacatalog.RecordPage, error) {
	if s.forbid {
		return schemacatalog.RecordPage{}, errors.New("sealed enrollment rescanned unit")
	}
	s.walks++
	page := schemacatalog.RecordPage{Done: true}
	for i, raw := range s.records {
		id := fmt.Sprintf("record-%03d", i)
		if id <= cursor {
			continue
		}
		if len(page.Records) == limit {
			page.Done = false
			break
		}
		page.Records = append(page.Records, schemacatalog.InferenceRecord{ID: id, Version: strings.Repeat("3", 64), Raw: raw})
	}
	return page, nil
}

func TestFieldValueEnrollmentWideRecoveryPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r, _ := New(db, fmt.Sprintf("wide-binding-%d", time.Now().UnixNano()))
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "wide"}, Slice: "current", Snapshot: "old"}
	snap := boundUnitSnapshot{&boundEnrollmentSnapshot{source: source}}
	for i := 0; i < 16; i++ {
		doc := map[string]string{}
		for j := 0; j < 300; j++ {
			doc[fmt.Sprintf("field_%03d", j)] = fmt.Sprintf("opaque-key-%03d", i)
		}
		raw, _ := json.Marshal(doc)
		snap.records = append(snap.records, raw)
	}
	key := strings.Repeat("d", 48)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.BindFieldValueEnrollment(ctx, tx, key, source); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var p jsonprofile.Summary
	var sigs []jsonprofile.DiscoverySignature
	for turn := 0; turn < 32; turn++ {
		// Reconstruct the adapter every turn: private range state is durable.
		r, _ = New(db, r.namespace)
		p, sigs, err = r.LoadBoundFieldValueEnrollment(ctx, key, source, snap)
		if !errors.Is(err, schemacatalog.ErrPending) {
			break
		}
	}
	if err != nil || !p.Complete || p.RecordsSeen != 16 || len(sigs) != 300 || len(p.Fields) != 300 {
		t.Fatal("wide recovery", err, p.RecordsSeen, len(p.Fields), len(sigs))
	}
	snap.forbid = true
	if _, _, err = r.LoadBoundFieldValueEnrollment(ctx, key, source, snap); err != nil {
		t.Fatal(err)
	}
	// Source-bound reconstruction is not a new public collection generation.
	if _, err = r.Header(ctx, source.Collection); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("private schema leaked", err)
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.ReleaseFieldValueEnrollment(ctx, tx, key); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for turn := 0; turn < 32; turn++ {
		if err = r.PruneFieldValueEnrollments(ctx); err != nil {
			t.Fatal(err)
		}
		var count int
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.field_value_enrollments WHERE namespace=$1`, r.namespace).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			return
		}
	}
	t.Fatal("wide range metadata did not drain")
}

func TestFieldValueEnrollmentBindingPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	r, err := New(db, fmt.Sprintf("binding-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(r.Init(ctx))
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "generic"}
	old := jsonprofile.Source{Collection: c, Slice: "current", Snapshot: "old"}
	snapshot := &boundEnrollmentSnapshot{source: old}
	p, err := jsonprofile.New(old, jsonprofile.DefaultLimits())
	must(err)
	for i := 0; i < 16; i++ {
		m := map[string]any{}
		for j := 0; j < 200; j++ {
			m[fmt.Sprintf("field_%03d", j)] = fmt.Sprintf("opaque-key-%03d", i)
		}
		raw, _ := json.Marshal(m)
		snapshot.records = append(snapshot.records, raw)
		must(p.Observe(raw))
	}
	bind := func(key string, source jsonprofile.Source, commit bool) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		must(err)
		defer tx.Rollback()
		must(r.BindFieldValueEnrollment(ctx, tx, key, source))
		if commit {
			must(tx.Commit())
		}
	}
	key := strings.Repeat("a", 48)
	bind(key, old, true)
	// The derived job opened a durable private build before the public
	// profiler published the same source. Its partial generation must not
	// block adopting the completed public catalog on the next turn.
	privateNS, err := r.enrollmentNamespace(key)
	must(err)
	private, err := New(db, privateNS)
	must(err)
	_, err = private.BeginRanges(ctx, 0, old, jsonprofile.DefaultLimits(), strings.Repeat("1", 64), 1)
	must(err)
	_, err = r.ReplaceDiscovery(ctx, 0, p.Summary(), p.DiscoverySignatures())
	must(err)
	want, wantSignatures, err := r.LoadFieldValueEnrollment(ctx, old)
	must(err)
	bind(key, old, true)
	// Current schema can change type and population after the binding, including
	// between a derived commit and its lost reply. Retry must retain exact input.
	current := old
	current.Snapshot = "new"
	newProfile, err := jsonprofile.New(current, jsonprofile.DefaultLimits())
	must(err)
	must(newProfile.Observe([]byte(`{"field_000":42}`)))
	_, err = r.ReplaceDiscovery(ctx, 1, newProfile.Summary(), newProfile.DiscoverySignatures())
	must(err)
	snapshot.forbid = true
	restarted, _ := New(db, r.namespace)
	got, sigs, err := restarted.LoadBoundFieldValueEnrollment(ctx, key, old, snapshot)
	must(err)
	if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(sigs, wantSignatures) || snapshot.walks != 0 {
		t.Fatal("copy/restart changed enrollment")
	}
	tx, err := db.BeginTx(ctx, nil)
	must(err)
	if err = r.BindFieldValueEnrollment(ctx, tx, key, current); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("binding reused for another source", err)
	}
	must(tx.Rollback())
	// An old job without retained metadata reconstructs once on its protected
	// old cut; subsequent retries never consult current or re-profile raw data.
	recoveredKey := strings.Repeat("b", 48)
	bind(recoveredKey, old, true)
	snapshot.forbid = false
	got, sigs, err = r.LoadBoundFieldValueEnrollment(ctx, recoveredKey, old, snapshot)
	must(err)
	if got.Source != old || got.RecordsSeen != 16 || len(got.Fields) != len(want.Fields) || !reflect.DeepEqual(sigs, wantSignatures) {
		t.Fatal("old-source recovery differs")
	}
	walks := snapshot.walks
	snapshot.forbid = true
	_, _, err = restarted.LoadBoundFieldValueEnrollment(ctx, recoveredKey, old, snapshot)
	must(err)
	if snapshot.walks != walks {
		t.Fatal("recovery repeated raw scan")
	}
	header, err := r.Header(ctx, c)
	must(err)
	if header.Profile.Source != current {
		t.Fatal("recovery overwrote public schema")
	}
	// Rollback cannot publish a binding or retire a live one.
	rolledKey := strings.Repeat("c", 48)
	bind(rolledKey, old, false)
	if _, _, err = r.LoadBoundFieldValueEnrollment(ctx, rolledKey, old, snapshot); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("rolled-back binding visible", err)
	}
	tx, err = db.BeginTx(ctx, nil)
	must(err)
	must(r.ReleaseFieldValueEnrollment(ctx, tx, key))
	must(tx.Rollback())
	_, _, err = r.LoadBoundFieldValueEnrollment(ctx, key, old, snapshot)
	must(err)
	// Corrupt sealed metadata cannot trigger a fresh profile or silently change
	// a plan that might already have committed output.
	ns, _ := r.enrollmentNamespace(recoveredKey)
	_, err = db.ExecContext(ctx, `UPDATE json_schema.current SET header='corrupt'::bytea WHERE namespace=$1`, ns)
	must(err)
	if _, _, err = r.LoadBoundFieldValueEnrollment(ctx, recoveredKey, old, snapshot); !errors.Is(err, schemacatalog.ErrNotReady) {
		t.Fatal("corrupt binding accepted", err)
	}
	for _, binding := range []string{key, recoveredKey} {
		tx, err = db.BeginTx(ctx, nil)
		must(err)
		must(r.ReleaseFieldValueEnrollment(ctx, tx, binding))
		must(tx.Commit())
	}
	if _, _, err = r.LoadBoundFieldValueEnrollment(ctx, key, old, snapshot); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("retired binding readable", err)
	}
	must(r.PruneFieldValueEnrollments(ctx))
	var remains int
	must(db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.field_value_enrollments WHERE namespace=$1`, r.namespace).Scan(&remains))
	if remains == 0 {
		t.Fatal("wide cleanup was not paged")
	}
	for i := 0; i < 20 && remains > 0; i++ {
		must(r.PruneFieldValueEnrollments(ctx))
		must(db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.field_value_enrollments WHERE namespace=$1`, r.namespace).Scan(&remains))
	}
	if remains != 0 {
		t.Fatal("retired enrollment leaked")
	}
	header, err = r.Header(ctx, c)
	must(err)
	if header.Profile.Source != current {
		t.Fatal("cleanup touched public schema")
	}
}
