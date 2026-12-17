package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

func TestTrinoSummaryScopeHandoff(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "handoff")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control"); !errors.Is(err, ErrConflict) {
		t.Fatal("partial handoff", err)
	}
	s, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut})
	if err != nil {
		t.Fatal(err)
	}
	// Fail at COMMIT, after both journal enrollment and ownership transfer ran.
	fault := "scope_reject_" + a.namespace
	if _, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected scope handoff failure'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.trino_summary_admissions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"' AND NEW.state='executing') EXECUTE FUNCTION lake_admission."+fault+"()"); err != nil {
		t.Fatal(err)
	}
	dropFault := func(ctx context.Context) error {
		_, e := a.control.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+fault+" ON lake_admission.trino_summary_admissions; DROP FUNCTION IF EXISTS lake_admission."+fault+"()")
		return e
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = dropFault(ctx)
	})
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control"); err == nil || !strings.Contains(err.Error(), "injected scope handoff failure") {
		t.Fatal("missing failed commit", err)
	}
	after, err := a.TrinoSummaryAdmission(ctx, s.ID)
	if err != nil || after.State != "sealed" {
		t.Fatal("failed transaction transferred ownership", after, err)
	}
	var enrolled int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_jobs WHERE namespace=$1`, a.namespace).Scan(&enrolled); err != nil || enrolled != 0 {
		t.Fatal("failed handoff enrolled executable job", enrolled, err)
	}
	if err = dropFault(ctx); err != nil {
		t.Fatal(err)
	}
	var jobs [2]TrinoSummaryScopeJob
	var failures [2]error
	var wg sync.WaitGroup
	for i := range jobs {
		wg.Add(1)
		go func(i int) { defer wg.Done(); jobs[i], failures[i] = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control") }(i)
	}
	wg.Wait()
	if failures[0] != nil || failures[1] != nil || jobs[0] != jobs[1] {
		t.Fatal(jobs, failures)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("execution lost source protection", err)
	}
	if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); !errors.Is(err, ErrConflict) {
		t.Fatal("executing inventory modified", err)
	}
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, s.ID, "another_control"); !errors.Is(err, ErrConflict) {
		t.Fatal("handoff rebound", err)
	}
	j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, jobs[0].ID, jobs[0].Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("worker release freed execution protection", err)
	}
	if err = a.ReleaseFieldValueCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
	if job, e := restarted.BeginTrinoSummaryScopeJob(ctx, s.ID, "control"); e != nil || job != jobs[0] {
		t.Fatal(job, e)
	}
	var count int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses WHERE namespace=$1`, a.namespace).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	var name, uuid string
	var snapshot int64
	if err = a.control.QueryRowContext(ctx, `SELECT collection,source_uuid,source_snapshot FROM lake_admission.trino_summary_scope_export WHERE namespace=$1 AND admission=$2`, a.namespace, s.ID).Scan(&name, &uuid, &snapshot); err != nil || name != cut.Coverage.Collection || uuid != cut.Snapshot.TableUUID || snapshot != cut.Snapshot.SnapshotID {
		t.Fatal(name, uuid, snapshot, err)
	}
	// Abandonment wins the competing lifecycle: no journal may be enrolled.
	other, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", "fixture", "abandon-first")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, other.ID, 128); err != nil {
		t.Fatal(err)
	}
	if _, err = a.BeginTrinoSummaryScopeJob(ctx, other.ID, "control"); !errors.Is(err, ErrConflict) {
		t.Fatal("abandoned inventory revived", err)
	}
}

// Real paged metadata -> Trino inventory CTAS -> protected bucket occurrence
// scans -> exact field statistics. Raw JSON ingestion and final source-set
// publication are separate gates, not claimed by this fixture.
func TestTrinoSummaryScopeBeyondInlineBudget(t *testing.T) {
	endpoint, catalog := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), os.Getenv("COUNT_TASK_CATALOG_ENDPOINT")
	if endpoint == "" || catalog == "" {
		t.Skip("local Trino/REST/MinIO required")
	}
	ctx, a, cut := countControlFixture(t, 240*time.Second)
	client, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(q string) trino.Result {
		t.Helper()
		r, e := client.Query(ctx, q)
		if e != nil {
			t.Fatal(q, e)
		}
		return r
	}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	query("CREATE SCHEMA lake." + a.namespace)
	query("CREATE TABLE lake." + a.namespace + "." + cut.Table + " WITH (format='PARQUET',format_version=2) AS SELECT " + quote(cut.Coverage.Tenant) + " tenant," + quote(a.namespace) + " namespace,collection,'arbitrary[]' field_id,'string' value_type,'key' digest_key_id,lower(to_hex(sha256(to_utf8(value)))) value_digest,record_id,occurrence_count,false known_noise FROM (VALUES (" + quote(cut.Coverage.Collection) + ",'a','r1',BIGINT '2'),(" + quote(cut.Coverage.Collection) + ",'b','r1',BIGINT '1'),(" + quote(cut.Coverage.Collection) + ",'a','r2',BIGINT '1'),(" + quote(cut.Coverage.Collection) + ",'a','r1',BIGINT '3'),('unadmitted','a','r1',BIGINT '99')) v(collection,value,record_id,occurrence_count)")
	var warehouses struct {
		Warehouses []struct {
			Name string `json:"name"`
			ID   string `json:"warehouse-id"`
		} `json:"warehouses"`
	}
	if err = json.Unmarshal(countInventoryHTTP(t, catalog, "GET", "/management/v1/warehouse?project-id=00000000-0000-0000-0000-000000000000", nil), &warehouses); err != nil {
		t.Fatal(err)
	}
	warehouse := ""
	for _, w := range warehouses.Warehouses {
		if w.Name == "trino-summary" {
			warehouse = w.ID
		}
	}
	if warehouse == "" {
		t.Fatal("provision trino-summary fixture first")
	}
	tablesURL := catalog + "/catalog/v1/" + warehouse + "/namespaces/" + a.namespace + "/tables"
	load, err := RESTSnapshotLoader(&http.Client{Timeout: 10 * time.Second}, tablesURL)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := load(ctx, cut.Table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET table_uuid=$3,observed_snapshot=$4 WHERE namespace=$1 AND table_name=$2`, a.namespace, cut.Table, snapshot.TableUUID, fmtSnapshot(snapshot.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_table_uuid=$2,derived_snapshot=$3,expected_records=2,indexed_records=2 WHERE namespace=$1`, a.namespace, snapshot.TableUUID, fmtSnapshot(snapshot.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	cut, err = a.CaptureFieldValueCut(ctx, cut.Coverage.Scope, load)
	if err != nil {
		t.Fatal(err)
	}
	seedTrinoAdmissionCollections(t, ctx, a, cut, 512, 4000)
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET expected_records=0,indexed_records=0 WHERE namespace=$1 AND scope<>$2`, a.namespace, scopeKey(fieldValueScope(cut.Coverage.Scope))); err != nil {
		t.Fatal(err)
	}
	// A second real cut has repeated record/value IDs under a different scope.
	// Page size one forces the planner to continue across engine/control restart.
	otherScope := cut.Coverage.Scope
	otherScope.Collection = "generic-0000-" + strings.Repeat("x", 4000)
	query("CREATE TABLE lake." + a.namespace + ".occurrences_second WITH (format='PARQUET',format_version=2) AS SELECT tenant,namespace," + quote(otherScope.Collection) + " collection,field_id,value_type,digest_key_id,value_digest,record_id,occurrence_count,known_noise FROM lake." + a.namespace + "." + cut.Table + " WHERE collection=" + quote(cut.Coverage.Collection))
	otherSnapshot, err := load(ctx, "occurrences_second")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,'occurrences_second',$2,$3)`, a.namespace, otherSnapshot.TableUUID, fmtSnapshot(otherSnapshot.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_table_name='occurrences_second',derived_table_uuid=$3,derived_snapshot=$4,expected_records=2,indexed_records=2 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(otherScope)), otherSnapshot.TableUUID, fmtSnapshot(otherSnapshot.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "scope-large")
	if err != nil {
		t.Fatal(err)
	}
	for turn := 0; s.State != "sealed" && turn < 10; turn++ {
		s, err = a.AdvanceTrinoSummaryAdmission(ctx, s.ID, load, 128)
		if err != nil {
			t.Fatal(err)
		}
	}
	if s.State != "sealed" || s.Captured != 513 {
		t.Fatal(s)
	}
	// Provision a test-only role with SELECT on the view, not the underlying
	// tables. Production provisioning is external to admission Init.
	if _, err = a.control.ExecContext(ctx, `DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='trino_scope_reader') THEN CREATE ROLE trino_scope_reader LOGIN PASSWORD 'trino-scope-local-test'; END IF; END $$;
 GRANT USAGE ON SCHEMA lake_admission TO trino_scope_reader;
 GRANT SELECT ON lake_admission.trino_summary_scope_export TO trino_scope_reader;`); err != nil {
		t.Fatal(err)
	}
	job, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil {
		t.Fatal(err)
	}
	wire, _ := json.Marshal(job)
	if len(wire) > 2048 {
		t.Fatal("unbounded job reference", len(wire))
	}
	var bytes int64
	if err = a.control.QueryRowContext(ctx, `SELECT sum(octet_length(definition)) FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2`, a.namespace, s.ID).Scan(&bytes); err != nil || bytes <= countSummarySourceBytes {
		t.Fatal(bytes, err)
	}
	recover, err := trino.RESTSummaryScopeRecovery(&http.Client{Timeout: 10 * time.Second}, catalog+"/catalog/v1/"+warehouse+"/namespaces/"+a.namespace+"/tables", job.Table)
	if err != nil {
		t.Fatal(err)
	}
	first, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	transport := &lostTrinoSummaryReply{client: client, lose: true}
	if _, err = trino.StageSummaryScope(ctx, transport, first, job.Input, job.Table, recover); !errors.Is(err, ErrUnknown) {
		t.Fatal("lost CTAS reply not injected", err)
	}
	if _, err = a.AbandonTrinoSummaryAdmission(ctx, s.ID, 128); !errors.Is(err, ErrConflict) {
		t.Fatal("unknown write lost sources", err)
	}
	if err = first.Release(ctx); err != nil {
		t.Fatal(err)
	}
	a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
	loaded, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
	if err != nil || loaded != job {
		t.Fatal(loaded, err)
	}
	second, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	out, err := trino.StageSummaryScope(ctx, transport, second, loaded.Input, loaded.Table, recover)
	if err != nil || transport.writes != 1 || out.UpdateCount == nil || *out.UpdateCount != 513 || out.CatalogCommit == nil {
		t.Fatal(out, transport.writes, err)
	}
	if _, err = trino.StageSummaryScope(ctx, transport, first, job.Input, job.Table, recover); !errors.Is(err, trino.ErrSummaryFence) {
		t.Fatal("stale worker accepted", err)
	}
	bad := job.Input
	bad.InputRoot = strings.Repeat("0", 64)
	if _, err = trino.StageSummaryScope(ctx, transport, second, bad, job.Table, recover); !errors.Is(err, trino.ErrSummaryFence) {
		t.Fatal("root substitution accepted", err)
	}
	wrongCount := func(ctx context.Context, table trino.TableName, marker string) (trino.Result, error) {
		r, e := recover(ctx, table, marker)
		n := int64(512)
		r.UpdateCount = &n
		return r, e
	}
	if _, err = trino.StageSummaryScope(ctx, transport, second, job.Input, job.Table, wrongCount); !errors.Is(err, trino.ErrSummaryFence) {
		t.Fatal("partial inventory accepted", err)
	}
	// Exact data round-trip uses SQL set comparison; only its zero-row receipt
	// crosses Go, not 4 MiB of collection/source metadata.
	columns := "ordinal,scope_hash,tenant,namespace,collection,source_catalog,source_schema,source_table,source_uuid,source_snapshot,entry_checksum"
	bucket := "SELECT " + columns + " FROM lake." + a.namespace + "." + job.Table.Table
	control := "SELECT " + columns + " FROM control.lake_admission.trino_summary_scope_export WHERE namespace=" + quote(a.namespace) + " AND admission=" + quote(s.ID)
	difference, err := client.Query(ctx, "SELECT count(*) FROM (("+bucket+" EXCEPT ALL "+control+") UNION ALL ("+control+" EXCEPT ALL "+bucket+")) differences")
	if err != nil || !reflect.DeepEqual(difference.Rows, [][]json.RawMessage{{json.RawMessage("0")}}) {
		t.Fatal(difference, err)
	}
	if _, err = client.Query(ctx, "SELECT pin_token FROM control.lake_admission.trino_summary_admission_entries LIMIT 1"); err == nil {
		t.Fatal("connector can read protected control tables")
	}
	if _, err = client.Query(ctx, "DELETE FROM control.lake_admission.trino_summary_scope_export WHERE namespace="+quote(a.namespace)); err == nil {
		t.Fatal("connector can write export view")
	}
	if err = second.Release(ctx); err != nil {
		t.Fatal(err)
	}
	// Production planning derives the physical cuts from the durable scope
	// receipt. The caller supplies neither a source table nor a snapshot.
	plan, err := a.BeginTrinoSummaryPlan(ctx, s.ID, 1)
	if err != nil {
		t.Fatal(err)
	}
	indexJournal, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, plan.ID, plan.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	indexRecovery, err := trino.RESTSummaryCutIndexRecovery(&http.Client{Timeout: 10 * time.Second}, tablesURL, plan.Table)
	if err != nil {
		t.Fatal(err)
	}
	indexTransport := &lostTrinoSummaryReply{client: client, lose: true}
	if _, err = trino.StageSummaryCutIndex(ctx, indexTransport, indexJournal, plan.Input, plan.Table, indexRecovery); !errors.Is(err, ErrUnknown) {
		t.Fatal("cut-index reply loss not injected", err)
	}
	if _, err = a.PlanTrinoSummaryBatch(ctx, plan.ID, 0, client); !errors.Is(err, ErrConflict) {
		t.Fatal("unknown index published plan", err)
	}
	if err = indexJournal.Release(ctx); err != nil {
		t.Fatal(err)
	}
	indexJournal, err = trino.ClaimSummaryJob(ctx, a.control, a.namespace, plan.ID, plan.Binding, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	indexResult, err := trino.StageSummaryCutIndex(ctx, indexTransport, indexJournal, plan.Input, plan.Table, indexRecovery)
	if err != nil || indexTransport.writes != 1 || indexResult.UpdateCount == nil || *indexResult.UpdateCount != 2 {
		t.Fatal(indexResult, err)
	}
	if err = indexJournal.Release(ctx); err != nil {
		t.Fatal(err)
	}
	// Source publication may advance while planning continues. The immutable
	// inventory still selects its protected old snapshots; no ingestion lock or
	// epoch-driven rebuild is required to execute that historical cut correctly.
	query("INSERT INTO lake." + a.namespace + "." + cut.Table + " SELECT tenant,namespace,collection,field_id,value_type,digest_key_id,value_digest,'after-capture',BIGINT '1000',known_noise FROM lake." + a.namespace + "." + cut.Table + " WHERE collection=" + quote(cut.Coverage.Collection) + " LIMIT 1")
	advanced, err := load(ctx, cut.Table)
	if err != nil || advanced.SnapshotID == snapshot.SnapshotID {
		t.Fatal("source did not advance", advanced, err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_snapshot=$3 WHERE namespace=$1 AND derived_table_name=$2`, a.namespace, cut.Table, fmtSnapshot(advanced.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	for after := int64(0); after < 2; after++ {
		a = &Admission{control: a.control, store: a.store, namespace: a.namespace}
		batch, err := a.PlanTrinoSummaryBatch(ctx, plan.ID, after, client)
		if err != nil {
			t.Fatal(err)
		}
		if batch.Collections < 1 || len(batch.Input.Sources) != 1 || batch.Through != after+1 {
			t.Fatal(batch)
		}
		replay, err := a.PlanTrinoSummaryBatch(ctx, plan.ID, after, client)
		if err != nil || !reflect.DeepEqual(replay, batch) {
			t.Fatal("batch replay", err)
		}
		plan, err = a.TrinoSummaryPlan(ctx, plan.ID)
		if err != nil || plan.Planned != (after == 1) || plan.PlannedCuts != after+1 || after == 1 && plan.PlannedSources != 513 {
			t.Fatal(plan, err)
		}
		counts, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, batch.ID, batch.Binding, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		countRecovery, err := trino.RESTSummaryRecovery(&http.Client{Timeout: 10 * time.Second}, tablesURL, batch.Stage)
		if err != nil {
			t.Fatal(err)
		}
		worker, err := trino.NewJournaledSummaryClient(client, counts, batch.Input, batch.Stage, batch.SourceProof, countRecovery)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = trino.StageCountSummary(ctx, worker, batch.Input, batch.Stage, func(string) error { return nil }); err != nil {
			t.Fatal(err)
		}
		stats := query("SELECT keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM lake." + a.namespace + "." + batch.Stage.Fields.Table)
		if !reflect.DeepEqual(stats.Rows, [][]json.RawMessage{{json.RawMessage("2"), json.RawMessage("7"), json.RawMessage("3"), json.RawMessage("2"), json.RawMessage("1"), json.RawMessage("2"), json.RawMessage("2")}}) {
			t.Fatal("scoped statistics wrong", stats)
		}
		if err = counts.Release(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = a.CountSummaryProjection(ctx, cut.Coverage.Tenant); err == nil {
		t.Fatal("private batches became serving authority")
	}
	qualifyTrinoSummaryAssembly(t, ctx, a, plan, client, tablesURL)
	qualifyTrinoSummaryPublication(t, ctx, a, plan, cut, client, tablesURL, load)
	beforeHost, err := a.CountSummaryProjection(ctx, cut.Coverage.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	_, _, hosted := buildTrinoHostFixture(t, ctx, a, cut.Coverage.Tenant, "automatic-513", tablesURL, 128)
	for _, pair := range [][2]string{{beforeHost.ValuesTable, hosted.ValuesTable}, {beforeHost.FieldsTable, hosted.FieldsTable}} {
		left, right := "lake."+a.namespace+"."+pair[0], "lake."+a.namespace+"."+pair[1]
		diff := query("SELECT count(*) FROM ((SELECT * FROM " + left + " EXCEPT ALL SELECT * FROM " + right + ") UNION ALL (SELECT * FROM " + right + " EXCEPT ALL SELECT * FROM " + left + ")) d")
		if len(diff.Rows) != 1 || string(diff.Rows[0][0]) != "0" {
			t.Fatal("autonomous host changed exact output", diff)
		}
	}
	t.Logf("sources=513 admission_bytes=%d job_bytes=%d scope_CTAS=1 cut_index_CTAS=1 automatic_batches=2 source_advanced_during_planning=true exact_set_difference=0 lost_reply_recovered=true readonly_connector=true count_stats_per_batch=[2,7,3,2,1,2,2] fixture=%s", bytes, len(wire), a.namespace)
}
