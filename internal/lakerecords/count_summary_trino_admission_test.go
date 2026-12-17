package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func trinoAdmissionCuts(cuts ...FieldValueCut) []FieldValueCut {
	sort.Slice(cuts, func(i, j int) bool {
		return scopeKey(fieldValueScope(cuts[i].Coverage.Scope)) < scopeKey(fieldValueScope(cuts[j].Coverage.Scope))
	})
	return cuts
}

func TestTrinoSummaryAdmissionReplayAndFencing(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	other := countSharedCollection(t, ctx, a, cut, "different-name")
	cuts := trinoAdmissionCuts(cut, other)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "replay")
	if err != nil || s.Expected != 2 || s.Captured != 0 || s.State != "capturing" {
		t.Fatal(s, err)
	}
	before := s
	invalid := cuts[0]
	invalid.Snapshot.SnapshotID = 0
	if _, e := a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{invalid}); !errors.Is(e, ErrEvidence) {
		t.Fatal("nonpositive source snapshot accepted", e)
	}
	if again, e := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "replay"); e != nil || again != s {
		t.Fatal("begin replay", again, e)
	}
	if err = a.ReleaseFieldValueCut(ctx, cuts[1]); err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, cuts); !errors.Is(err, ErrQueryCut) {
		t.Fatal("expired later pin admitted", err)
	}
	s, err = a.TrinoSummaryAdmission(ctx, s.ID)
	if err != nil || s != before {
		t.Fatal("partial page persisted", s, err)
	}
	var uses int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1`, a.namespace).Scan(&uses); err != nil || uses != 0 {
		t.Fatal("partial source holds", uses, err)
	}
	cuts[1], err = a.CaptureFieldValueCut(ctx, cuts[1].Coverage.Scope, func(context.Context, string) (TableSnapshot, error) { return cut.Snapshot, nil })
	if err != nil {
		t.Fatal(err)
	}
	s, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, cuts[:1])
	if err != nil || s.Captured != 1 || s.State != "capturing" {
		t.Fatal(s, err)
	}
	if err = a.ReleaseFieldValueCut(ctx, cuts[0]); err != nil {
		t.Fatal(err)
	}
	replay := cuts[0]
	replay.Snapshot.MetadataLocation = "s3://fixture/newer.metadata.json"
	if got, e := a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{replay}); e != nil || got != s {
		t.Fatal("lost acknowledgement did not replay expired cut", got, e)
	}
	changed := replay
	changed.Coverage.ExpectedRecords++
	changed.Coverage.IndexedRecords++
	if _, e := a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{changed}); !errors.Is(e, ErrConflict) {
		t.Fatal("changed replay accepted", e)
	}
	if _, e := a.AppendTrinoSummaryAdmission(ctx, s.ID, 2, cuts[1:]); !errors.Is(e, ErrConflict) {
		t.Fatal("skipped page accepted", e)
	}
	// Queue progress is not source change and must not restart capture.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=requested+1 WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
	cuts[1].owner = a
	s, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 1, cuts[1:])
	if err != nil || s.State != "sealed" || s.Captured != 2 {
		t.Fatal(s, err)
	}
	page, err := a.TrinoSummaryAdmissionPage(ctx, s.ID, 0, 128)
	if err != nil || len(page) != 2 {
		t.Fatal(len(page), err)
	}
	for i, e := range page {
		if !reflect.DeepEqual(e.Source.Coverage, cuts[i].Coverage) {
			t.Fatal("source changed", e)
		}
	}
	// This gate may not accidentally enroll an executable or visible job.
	var jobs int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_jobs WHERE namespace=$1`, a.namespace).Scan(&jobs); err != nil || jobs != 0 {
		t.Fatal("unbound admission executable", jobs, err)
	}
	for i := int64(1); i <= 2; i++ {
		s, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 1)
		if err != nil || s.Cleaned != i {
			t.Fatal(s, err)
		}
		if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1`, a.namespace).Scan(&uses); err != nil || int64(uses) != 2-i {
			t.Fatal(uses, err)
		}
	}
	if s.State != "abandoned" {
		t.Fatal(s)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 1, cuts[1:]); !errors.Is(err, ErrConflict) {
		t.Fatal("abandoned capture revived", err)
	}
	if again, e := a.AbandonTrinoSummaryAdmission(ctx, s.ID, 1); e != nil || again != s {
		t.Fatal("cleanup replay", again, e)
	}
}

func TestTrinoSummaryAdmissionSourceChangeAndConcurrentReplay(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	other := countSharedCollection(t, ctx, a, cut, "another")
	cuts := trinoAdmissionCuts(cut, other)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "race")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, e := a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, cuts[:1]); errs <- e }()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal("same page concurrent replay", e)
		}
	}
	var uses int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1`, a.namespace).Scan(&uses); err != nil || uses != 1 {
		t.Fatal("duplicate source hold", uses, err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='changed' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(cuts[1].Coverage.Scope))); err != nil {
		t.Fatal(err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 1, cuts[1:]); !errors.Is(err, ErrConflict) {
		t.Fatal("changed source vector sealed", err)
	}
	got, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "race")
	if err != nil || got.ID != s.ID || got.Captured != 1 {
		t.Fatal("stale attempt lost cleanup identity", got, err)
	}
	if got, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 128); err != nil || got.State != "abandoned" {
		t.Fatal(got, err)
	}
}

func seedTrinoAdmissionCollections(t *testing.T, ctx context.Context, a *Admission, cut FieldValueCut, count, width int) {
	t.Helper()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 0; i < count; i++ {
		c := cut.Coverage.Scope
		c.Collection = fmt.Sprintf("generic-%04d-%s", i, strings.Repeat("x", width))
		key := scopeKey(fieldValueScope(c))
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, key, c.Tenant, c.Collection); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
 SELECT namespace,$3,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(cut.Coverage.Scope)), key); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestTrinoSummaryAdmissionBeyondInlineBudget(t *testing.T) {
	ctx, a, cut := countControlFixture(t, 120*time.Second)
	// Long caller collection names are deliberate: no B-tree key-size failure,
	// and >4 MiB of metadata with a small, finite source count.
	seedTrinoAdmissionCollections(t, ctx, a, cut, 512, 4000)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "large")
	if err != nil {
		t.Fatal(err)
	}
	loads, turns := 0, 0
	load := func(context.Context, string) (TableSnapshot, error) { loads++; return cut.Snapshot, nil }
	for s.State != "sealed" && turns < 20 {
		a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
		before := s.Captured
		s, err = a.AdvanceTrinoSummaryAdmission(ctx, s.ID, load, 128)
		if err != nil || s.Captured <= before || s.Captured-before > 128 {
			t.Fatal(s, err)
		}
		turns++
	}
	if s.State != "sealed" || s.Expected != 513 || s.Captured != 513 || loads != turns {
		t.Fatal("capture incomplete or metadata fetched per collection", s, loads, turns)
	}
	var total, maxBytes, maxRows int
	var after int64
	for after < s.Captured {
		entries, e := a.TrinoSummaryAdmissionPage(ctx, s.ID, after, 128)
		if e != nil || len(entries) == 0 {
			t.Fatal("page stalled", after, e)
		}
		bytes := 0
		for _, entry := range entries {
			wire, _ := json.Marshal(entry)
			bytes += len(wire)
		}
		if bytes > trinoAdmissionPageBytes || len(entries) > 128 {
			t.Fatal("unbounded page", bytes, len(entries))
		}
		maxBytes = max(maxBytes, bytes)
		maxRows = max(maxRows, len(entries))
		total += bytes
		after += int64(len(entries))
	}
	if total <= countSummarySourceBytes {
		t.Fatal("fixture did not cross old inline limit", total)
	}
	// Page size may change on restart without changing the complete root.
	second, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "different-pages")
	if err != nil {
		t.Fatal(err)
	}
	for turn := 0; second.State != "sealed" && turn < 50; turn++ {
		second, err = a.AdvanceTrinoSummaryAdmission(ctx, second.ID, load, 13)
		if err != nil {
			t.Fatal(err)
		}
	}
	if second.State != "sealed" || second.SourceRoot != s.SourceRoot || second.InputRoot != s.InputRoot {
		t.Fatal("page size changed roots", second, s)
	}
	// Admission holds survive expiry, until bounded explicit abandonment.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = pruneFieldValuePins(ctx, tx, a.namespace, cut.Table); err != nil {
		t.Fatal(err)
	}
	var holds int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1`, a.namespace).Scan(&holds); err != nil || holds != 1026 {
		t.Fatal("lost protected cuts", holds, err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{s.ID, second.ID} {
		for turn := 0; turn < 20; turn++ {
			done, e := a.AbandonTrinoSummaryAdmission(ctx, id, 31)
			if e != nil {
				t.Fatal(e)
			}
			if done.State == "abandoned" {
				break
			}
			if turn == 19 {
				t.Fatal("cleanup stalled")
			}
		}
	}
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1`, a.namespace).Scan(&holds); err != nil || holds != 0 {
		t.Fatal("cleanup leaked holds", holds, err)
	}
	t.Logf("control-only: sources=%d bytes=%d max_page_rows=%d max_page_bytes=%d capture_turns=%d metadata_loads=%d root=%s", s.Captured, total, maxRows, maxBytes, turns, turns, s.SourceRoot)
}

func TestTrinoSummaryAdmissionZeroSources(t *testing.T) {
	ctx, a, _ := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, "empty-tenant", "lake", "fixture", "empty")
	if err != nil || s.State != "sealed" || s.Expected != 0 {
		t.Fatal(s, err)
	}
	if _, err = a.CountSummaryProjection(ctx, "empty-tenant"); err == nil {
		t.Fatal("empty admission fabricated a serving summary")
	}
	if s, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 1); err != nil || s.State != "abandoned" {
		t.Fatal(s, err)
	}
}
