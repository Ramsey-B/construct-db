package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
)

// Current source inventory -> production scope/index/batch/assembly APIs. No
// direct insertion of successful job receipts or caller-supplied cut inventory.
func buildTrinoPublicationFixture(t *testing.T, ctx context.Context, a *Admission, tenant, request, tablesURL string, client *trino.Client, load LoadTableSnapshot, batchSize ...int) (TrinoSummaryPlan, TrinoSummaryAssembly) {
	t.Helper()
	s, err := a.BeginTrinoSummaryAdmission(ctx, tenant, "lake", a.namespace, request)
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; s.State != "sealed" && n < 6; n++ {
		s, err = a.AdvanceTrinoSummaryAdmission(ctx, s.ID, load, 128)
		if err != nil {
			t.Fatal(err)
		}
	}
	if s.State != "sealed" {
		t.Fatal("capture did not seal", s)
	}
	scope, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, scope.ID, scope.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	r, err := trino.RESTSummaryScopeRecovery(http.DefaultClient, tablesURL, scope.Table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = trino.StageSummaryScope(ctx, client, j, scope.Input, scope.Table, r); err != nil {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	size := 128
	if len(batchSize) != 0 {
		size = batchSize[0]
	}
	p, err := a.BeginTrinoSummaryPlan(ctx, s.ID, size)
	if err != nil {
		t.Fatal(err)
	}
	j, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, p.ID, p.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	r, err = trino.RESTSummaryCutIndexRecovery(http.DefaultClient, tablesURL, p.Table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = trino.StageSummaryCutIndex(ctx, client, j, p.Input, p.Table, r); err != nil {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	var batches []TrinoSummaryBatch
	for turn := 0; !p.Planned && turn < 16; turn++ {
		b, e := a.PlanTrinoSummaryBatch(ctx, p.ID, p.PlannedCuts, client)
		if e != nil {
			t.Fatal(e)
		}
		batches = append(batches, b)
		p, err = a.TrinoSummaryPlan(ctx, p.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	p, err = a.TrinoSummaryPlan(ctx, p.ID)
	if err != nil || !p.Planned {
		t.Fatal(p, err)
	}
	var assembled TrinoSummaryAssembly
	for _, b := range batches {
		j, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, b.ID, b.Binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		r, err = trino.RESTSummaryRecovery(http.DefaultClient, tablesURL, b.Stage)
		if err != nil {
			t.Fatal(err)
		}
		w, err := trino.NewJournaledSummaryClient(client, j, b.Input, b.Stage, b.SourceProof, r)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = trino.StageCountSummary(ctx, w, b.Input, b.Stage, func(string) error { return nil }); err != nil {
			t.Fatal(err)
		}
		step, err := a.BeginTrinoSummaryAssemblyStep(ctx, p.ID, b.After, j, r)
		if err != nil {
			t.Fatal(err)
		}
		if err = j.Release(ctx); err != nil {
			t.Fatal(err)
		}
		j, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, step.ID, step.Binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		catalog, err := trino.RESTSummaryAssemblyCatalog(http.DefaultClient, tablesURL, step.Input)
		if err != nil {
			t.Fatal(err)
		}
		headRecovery, err := trino.RESTSummaryAssemblyRecovery(http.DefaultClient, tablesURL, step.Input.Targets)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = a.PublishTrinoSummaryAssembly(ctx, p.ID, headRecovery); !errors.Is(err, ErrConflict) {
			t.Fatal("unexecuted assembly published", err)
		}
		if len(batchSize) > 0 && b.After == 0 && step.Input.Sources[0].Rows == 0 {
			// Empty CTAS must recover from the actual REST commit just like a
			// populated one; row count zero is not an unknown-outcome shortcut.
			transport := &lostTrinoSummaryReply{client: client, lose: true}
			if _, err = trino.StageSummaryAssembly(ctx, transport, j, step.Input, catalog); !errors.Is(err, ErrUnknown) {
				t.Fatal("empty CREATE reply loss not injected", err)
			}
			if err = j.Release(ctx); err != nil {
				t.Fatal(err)
			}
			j, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, step.ID, step.Binding, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = trino.StageSummaryAssembly(ctx, transport, j, step.Input, catalog); err != nil || transport.writes != 2 {
				t.Fatal("empty CREATE recovery duplicated writes", transport.writes, err)
			}
		} else if _, err = trino.StageSummaryAssembly(ctx, client, j, step.Input, catalog); err != nil {
			t.Fatal(err)
		}
		if _, err = a.PublishTrinoSummaryAssembly(ctx, p.ID, headRecovery); !errors.Is(err, ErrConflict) {
			t.Fatal("uncheckpointed outputs published", err)
		}
		assembled, err = a.CompleteTrinoSummaryAssemblyStep(ctx, p.ID, b.After, j)
		if err != nil {
			t.Fatal(err)
		}
		if err = j.Release(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return p, assembled
}

func qualifyTrinoSummaryPublication(t *testing.T, ctx context.Context, a *Admission, stalePlan TrinoSummaryPlan, source FieldValueCut, client *trino.Client, tablesURL string, load LoadTableSnapshot) {
	t.Helper()
	recovery := func(b TrinoSummaryAssembly) trino.SummaryRecovery {
		t.Helper()
		r, e := trino.RESTSummaryAssemblyRecovery(http.DefaultClient, tablesURL, [2]trino.TableName{b.Outputs[0].Table, b.Outputs[1].Table})
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	stale, err := a.TrinoSummaryAssembly(ctx, stalePlan.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.PublishTrinoSummaryAssembly(ctx, stalePlan.ID, recovery(stale)); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("stale source vector published", err)
	}
	if _, err = a.ReleaseTrinoSummarySourceHolds(ctx, stalePlan.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("unpublished sources released", err)
	}
	// The earlier fixture added a third parent after capturing the old cut.
	// Publish a consistent new source contract for the new current generation.
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='13',expected_records=3,indexed_records=3 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(source.Coverage.Scope))); err != nil {
		t.Fatal(err)
	}
	p, b := buildTrinoPublicationFixture(t, ctx, a, source.Coverage.Tenant, "serving-current", tablesURL, client, load)
	r := recovery(b)
	wrongRows := func(ctx context.Context, table trino.TableName, marker string) (trino.Result, error) {
		proof, e := r(ctx, table, marker)
		if proof.UpdateCount != nil {
			n := *proof.UpdateCount + 1
			proof.UpdateCount = &n
		}
		return proof, e
	}
	if _, err = a.PublishTrinoSummaryAssembly(ctx, p.ID, wrongRows); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong catalog output adopted", err)
	}
	fault := "serving_reject_" + a.namespace
	if _, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected serving commit failure'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_admissions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"' AND NEW.state='published') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	drop := func(ctx context.Context) error {
		_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_admissions; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = drop(c)
	})
	if _, err = a.PublishTrinoSummaryAssembly(ctx, p.ID, r); err == nil || !strings.Contains(err.Error(), "injected serving commit failure") {
		t.Fatal("publication fault missing", err)
	}
	if _, err = a.CountSummaryProjection(ctx, source.Coverage.Tenant); err == nil {
		t.Fatal("failed publication became visible")
	}
	if _, err = a.ReleaseTrinoSummarySourceHolds(ctx, p.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("failed publication authorized release", err)
	}
	if err = drop(ctx); err != nil {
		t.Fatal(err)
	}
	var published [2]PublishedCountSummaryProjection
	var failures [2]error
	var wg sync.WaitGroup
	for i := range published {
		wg.Add(1)
		go func(i int) { defer wg.Done(); published[i], failures[i] = a.PublishTrinoSummaryAssembly(ctx, p.ID, r) }(i)
	}
	wg.Wait()
	if failures[0] != nil || failures[1] != nil || !reflect.DeepEqual(published[0], published[1]) {
		t.Fatal("concurrent publication diverged", failures)
	}
	pub := published[0]
	wire, _ := json.Marshal(pub)
	if len(wire) > 2048 || len(pub.Projection.Sources) != 0 || pub.Projection.SourceSet.Version != 3 || pub.Projection.SourceSet.Count != 513 {
		t.Fatal("serving descriptor not bounded", len(wire), pub)
	}
	loaded, err := a.CountSummaryProjection(ctx, source.Coverage.Tenant)
	if err != nil || !reflect.DeepEqual(loaded, pub) {
		t.Fatal("shared descriptor read", err)
	}
	// A source reference cannot authorize unrelated tables or changed counts.
	bad := pub.Projection
	bad.ValueRows++
	if err = a.PublishCountSummaryProjection(ctx, pub.ValuesTable, pub.FieldsTable, bad); err == nil {
		t.Fatal("forged counts accepted")
	}
	if err = a.PublishCountSummaryProjection(ctx, "unrelated_values", pub.FieldsTable, pub.Projection); !errors.Is(err, ErrConflict) {
		t.Fatal("reference reused on unrelated table", err)
	}
	pin, err := a.CaptureCountSummaryProjectionCut(ctx, source.Coverage.Tenant, load)
	if err != nil {
		t.Fatal(err)
	}
	execution, err := a.beginCountSummaryProjectionUse(ctx, pin)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.finishCountSummaryProjectionUse(pin, execution) })
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_pins SET until_at='-infinity' WHERE namespace=$1 AND token=$2`, a.namespace, pin.token); err != nil {
		t.Fatal(err)
	}
	readSources := func() []fieldvalue.CountSummarySource {
		t.Helper()
		var all []fieldvalue.CountSummarySource
		for turn := 0; int64(len(all)) < 513 && turn < 8; turn++ {
			page, e := a.CountSummaryProjectionSourcePage(ctx, pin, int64(len(all)), 128)
			if e != nil {
				t.Fatal(e)
			}
			pageWire, _ := json.Marshal(page)
			if len(pageWire) > 1<<20 || len(page) > 128 {
				t.Fatal("unbounded source page")
			}
			all = append(all, page...)
		}
		if len(all) != 513 || !pub.Projection.Covers(all) {
			t.Fatal("paged source root/coverage mismatch", len(all))
		}
		return all
	}
	before := readSources()
	wrongVersion := pin
	wrongSet := *pin.Published.Projection.SourceSet
	wrongSet.Version = 2
	wrongVersion.Published.Projection.SourceSet = &wrongSet
	if _, e := a.CountSummaryProjectionSourcePage(ctx, wrongVersion, 0, 128); !errors.Is(e, ErrQueryCut) {
		t.Fatal("pin reference version changed", e)
	}
	field := fieldvalue.FieldRef{Scope: source.Coverage.Scope, FieldID: "arbitrary[]", Type: fieldvalue.TypeString}
	point, err := a.CountSummaryProjectionSource(ctx, pin, field)
	if err != nil || point.Coverage.Source.Snapshot != "13" {
		t.Fatal("point lookup", point, err)
	}
	missing := field
	missing.Collection = "not-admitted"
	if _, err = a.CountSummaryProjectionSource(ctx, pin, missing); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("unknown scope resolved", err)
	}
	// Fail a cleanup COMMIT: cursor and releases must both roll back.
	cleanupFault := "release_reject_" + a.namespace
	if _, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+cleanupFault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected release commit failure'; END $$; CREATE CONSTRAINT TRIGGER "+cleanupFault+" AFTER UPDATE ON lake_admission.trino_summary_admissions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"' AND NEW.cleaned>OLD.cleaned) EXECUTE FUNCTION lake_admission."+cleanupFault+"()"); err != nil {
		t.Fatal(err)
	}
	dropCleanup := func(ctx context.Context) error {
		_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+cleanupFault+" ON lake_admission.trino_summary_admissions; DROP FUNCTION IF EXISTS lake_admission."+cleanupFault+"()")
		return e
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = dropCleanup(c)
	})
	if _, err = a.ReleaseTrinoSummarySourceHolds(ctx, p.ID, 128); err == nil || !strings.Contains(err.Error(), "injected release commit failure") {
		t.Fatal("cleanup fault missing", err)
	}
	state, err := a.TrinoSummaryAdmission(ctx, p.Admission)
	if err != nil || state.Cleaned != 0 {
		t.Fatal("failed cleanup advanced", state, err)
	}
	var holds int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND pin_token IS NOT NULL`, a.namespace, p.Admission).Scan(&holds); err != nil || holds != 513 {
		t.Fatal("failed cleanup lost holds", holds, err)
	}
	if err = dropCleanup(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
	pages := 0
	for ; state.Cleaned < state.Captured && pages < 6; pages++ {
		old := state.Cleaned
		var worked bool
		state, worked, err = restarted.ReleaseNextTrinoSummarySourceHolds(ctx, 128)
		if err != nil || !worked || state.ID != p.Admission || state.Cleaned-old > 128 {
			t.Fatal(state, err)
		}
	}
	if pages != 5 || state.Cleaned != 513 {
		t.Fatal("incomplete release", pages, state)
	}
	if _, worked, e := restarted.ReleaseNextTrinoSummarySourceHolds(ctx, 128); e != nil || worked {
		t.Fatal("completed cleanup still queued", worked, e)
	}
	if !reflect.DeepEqual(before, readSources()) {
		t.Fatal("cleanup changed pinned metadata")
	}
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1 AND execution=$2`, a.namespace, "trino-admission-"+p.Admission).Scan(&holds); err != nil || holds != 0 {
		t.Fatal("source uses leaked", holds, err)
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	if _, err = client.Query(ctx, "INSERT INTO lake."+a.namespace+"."+source.Table+" SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,value_digest,'replacement-parent',BIGINT '5',known_noise FROM lake."+a.namespace+"."+source.Table+" WHERE collection="+quote(source.Coverage.Collection)+" AND value_digest=lower(to_hex(sha256(to_utf8('a')))) LIMIT 1"); err != nil {
		t.Fatal(err)
	}
	head, err := load(ctx, source.Table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='14',derived_snapshot=$3,expected_records=4,indexed_records=4 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(source.Coverage.Scope)), fmtSnapshot(head.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	if _, err = a.CountSummaryProjection(ctx, source.Coverage.Tenant); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("stale summary current", err)
	}
	if !reflect.DeepEqual(before, readSources()) {
		t.Fatal("source advance invalidated pinned inventory")
	}
	nextPlan, next := buildTrinoPublicationFixture(t, ctx, restarted, source.Coverage.Tenant, "serving-replacement", tablesURL, client, load)
	nextPub, err := restarted.PublishTrinoSummaryAssembly(ctx, nextPlan.ID, recovery(next))
	if err != nil {
		t.Fatal(err)
	}
	if nextPub.Projection.Generation == pub.Projection.Generation {
		t.Fatal("replacement reused generation")
	}
	currentPin, err := restarted.CaptureCountSummaryProjectionCut(ctx, source.Coverage.Tenant, load)
	if err != nil {
		t.Fatal(err)
	}
	currentSource, err := restarted.CountSummaryProjectionSource(ctx, currentPin, field)
	if err != nil || currentSource.Coverage.Source.Snapshot != "14" {
		t.Fatal("new reader got old source", currentSource, err)
	}
	// Reclaim the obsolete unpublished generation while current and historical
	// readers remain protected. Both exact snapshot queries below must survive.
	qualifyTrinoSummaryRetirement(t, ctx, restarted, stalePlan)
	qualifyTrinoSummaryOutputCleanup(t, ctx, restarted, stalePlan, client, tablesURL)
	spy := &cleanupCatalogSpy{}
	if _, e := restarted.AdvanceTrinoSummaryOutputCleanup(ctx, p.Admission, spy); e == nil || spy.inspect+spy.purge != 0 {
		t.Fatal("historical serving generation entered output cleanup", e)
	}
	// Published scratch is a different authority from retired output deletion.
	// Both generations retain live readers while their scope/index/batch tables
	// are purged, including restart and ambiguous native purge/checkpoint replies.
	qualifyTrinoPublishedScratchCleanup(t, ctx, restarted, p, client, tablesURL, true)
	qualifyTrinoPublishedScratchCleanup(t, ctx, restarted, nextPlan, client, tablesURL, false)
	for i, cut := range []CountSummaryProjectionCut{pin, currentPin} {
		result, e := client.Query(ctx, "SELECT keyed_records,occurrences FROM lake."+a.namespace+"."+cut.Published.FieldsTable+" FOR VERSION AS OF "+fmtSnapshot(cut.Fields.SnapshotID)+" WHERE collection="+quote(source.Coverage.Collection))
		want := [][]json.RawMessage{{json.RawMessage("3"), json.RawMessage("1007")}}
		if i == 1 {
			want = [][]json.RawMessage{{json.RawMessage("4"), json.RawMessage("1012")}}
		}
		if e != nil || !reflect.DeepEqual(result.Rows, want) {
			t.Fatal("historical/current statistics mismatch", i, result, e)
		}
	}
	oldAgain, err := restarted.PublishTrinoSummaryAssembly(ctx, p.ID, nil)
	if err != nil || !reflect.DeepEqual(oldAgain, pub) {
		t.Fatal("lost publication ack not replayable", err)
	}
	current, err := restarted.CountSummaryProjection(ctx, source.Coverage.Tenant)
	if err != nil || !reflect.DeepEqual(current, nextPub) {
		t.Fatal("old retry overwrote current generation", err)
	}
	if !reflect.DeepEqual(before, readSources()) {
		t.Fatal("replacement changed old pinned sources")
	}
	if err = a.finishCountSummaryProjectionUse(pin, execution); err != nil {
		t.Fatal(err)
	}
	if _, err = a.CountSummaryProjectionSourcePage(ctx, pin, 0, 128); !errors.Is(err, ErrQueryCut) {
		t.Fatal("expired unheld pin used", err)
	}
	if err = restarted.ReleaseCountSummaryProjectionCut(ctx, currentPin); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 5; n++ {
		if _, err = restarted.ReleaseTrinoSummarySourceHolds(ctx, nextPlan.ID, 128); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("paged publication sources=513 descriptor_bytes=%d cleanup_pages=%d rows_per_cleanup<=128 current_and_historical_exact=true expired_active_use_retained=true publication_and_cleanup_rollback=true old_retry_cannot_replace_new=true fixture=%s", len(wire), pages, a.namespace)
}
