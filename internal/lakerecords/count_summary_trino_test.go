package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
)

type lostTrinoSummaryReply struct {
	client *trino.Client
	lose   bool
	writes int
}

func (c *lostTrinoSummaryReply) QueryObserved(ctx context.Context, statement string, observe func(string) error) (trino.Result, error) {
	result, err := c.client.QueryObserved(ctx, statement, observe)
	if strings.HasPrefix(statement, "CREATE TABLE ") {
		c.writes++
		if err == nil && c.lose {
			c.lose = false
			return result, ErrUnknown
		}
	}
	return result, err
}

// Real PostgreSQL admission + existing bucket catalog + real Trino execution.
// No mocked publication, snapshots, table commits or recovery lookup.
func TestTrinoSummaryPublicationParity(t *testing.T) {
	t.Run("SingleSource", func(t *testing.T) { testTrinoSummaryPublicationParity(t, false) })
	t.Run("MultipleSources", func(t *testing.T) { testTrinoSummaryPublicationParity(t, true) })
}

func testTrinoSummaryPublicationParity(t *testing.T, multi bool, autonomous ...bool) {
	testTrinoSummaryPublicationParityMode(t, multi, "", autonomous...)
}

func testTrinoSummaryPublicationParityMode(t *testing.T, multi bool, killMode string, autonomous ...bool) {
	endpoint, catalog := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), os.Getenv("COUNT_TASK_CATALOG_ENDPOINT")
	if endpoint == "" || catalog == "" {
		t.Skip("local Trino/REST/MinIO and PostgreSQL required")
	}
	ctx, a, oldCut := countControlFixture(t, 120*time.Second)
	history := len(autonomous) > 2 && autonomous[2]
	var warehouses struct {
		Warehouses []struct {
			Name string `json:"name"`
			ID   string `json:"warehouse-id"`
		} `json:"warehouses"`
	}
	if err := json.Unmarshal(countInventoryHTTP(t, catalog, "GET", "/management/v1/warehouse?project-id=00000000-0000-0000-0000-000000000000", nil), &warehouses); err != nil {
		t.Fatal(err)
	}
	warehouse := ""
	for _, w := range warehouses.Warehouses {
		if w.Name == "trino-summary" {
			warehouse = w.ID
		}
	}
	if warehouse == "" {
		t.Fatal("run TestCountSummaryTrinoIceberg once to provision the disposable trino-summary warehouse")
	}
	client, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	query := func(s string) trino.Result {
		t.Helper()
		r, e := client.Query(ctx, s)
		if e != nil {
			t.Fatalf("%s: %v", s, e)
		}
		return r
	}
	query("CREATE SCHEMA lake." + a.namespace)
	source := "lake." + a.namespace + "." + oldCut.Table
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	query("CREATE TABLE " + source + " WITH (format='PARQUET',format_version=2) AS SELECT " + quote(oldCut.Coverage.Tenant) + " tenant," + quote(a.namespace) + " namespace," + quote(oldCut.Coverage.Collection) + ` collection,
 'arbitrary[]' field_id,'string' value_type,'key' digest_key_id,
 lower(to_hex(sha256(to_utf8(value)))) value_digest,record_id,occurrence_count,false known_noise
 FROM (VALUES ('a','r1',BIGINT '2'),('b','r1',BIGINT '1'),('a','r2',BIGINT '1'),('a','r1',BIGINT '3')) v(value,record_id,occurrence_count)`)
	if multi {
		// Equal field/value/record identifiers across collections must never merge
		// their memberships. Include an unadmitted collection on the same shard.
		query("INSERT INTO " + source + " SELECT " + quote(oldCut.Coverage.Tenant) + "," + quote(a.namespace) + `,collection,
 'arbitrary[]','string','key',lower(to_hex(sha256(to_utf8('a')))),record_id,n,false
 FROM (VALUES ('other''collection','r1',BIGINT '4'),('other''collection','r2',BIGINT '1'),('unadmitted','r1',BIGINT '99')) v(collection,record_id,n)`)
		query("CREATE TABLE lake." + a.namespace + ".occurrences_second WITH (format='PARQUET',format_version=2) AS SELECT tenant,namespace,'z-source' collection,field_id,value_type,digest_key_id,value_digest,record_id,occurrence_count,known_noise FROM " + source + " WHERE collection=" + quote(oldCut.Coverage.Collection))
	}
	tablesURL := catalog + "/catalog/v1/" + warehouse + "/namespaces/" + a.namespace + "/tables"
	httpClient := &http.Client{Timeout: 10 * time.Second}
	load, err := RESTSnapshotLoader(httpClient, tablesURL)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := load(ctx, oldCut.Table)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET table_uuid=$3,observed_snapshot=$4 WHERE namespace=$1 AND table_name=$2`, a.namespace, oldCut.Table, snapshot.TableUUID, fmtSnapshot(snapshot.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_table_uuid=$2,derived_snapshot=$3,expected_records=2,indexed_records=2 WHERE namespace=$1`, a.namespace, snapshot.TableUUID, fmtSnapshot(snapshot.SnapshotID)); err != nil {
		t.Fatal(err)
	}
	cut, err := a.CaptureFieldValueCut(ctx, oldCut.Coverage.Scope, load)
	if err != nil {
		t.Fatal(err)
	}
	cuts := []FieldValueCut{cut}
	if multi {
		second := countSharedCollection(t, ctx, a, cut, "other'collection")
		third := countSharedCollection(t, ctx, a, cut, "z-source")
		empty := countSharedCollection(t, ctx, a, cut, "zz-empty")
		thirdSnapshot, e := load(ctx, "occurrences_second")
		if e != nil {
			t.Fatal(e)
		}
		if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,'occurrences_second',$2,$3)`, a.namespace, thirdSnapshot.TableUUID, fmtSnapshot(thirdSnapshot.SnapshotID)); err != nil {
			t.Fatal(err)
		}
		if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_table_name='occurrences_second',derived_table_uuid=$3,derived_snapshot=$4 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(third.Coverage.Scope)), thirdSnapshot.TableUUID, fmtSnapshot(thirdSnapshot.SnapshotID)); err != nil {
			t.Fatal(err)
		}
		if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET expected_records=0,indexed_records=0 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(empty.Coverage.Scope))); err != nil {
			t.Fatal(err)
		}
		if err = a.ReleaseFieldValueCut(ctx, third); err != nil {
			t.Fatal(err)
		}
		if err = a.ReleaseFieldValueCut(ctx, empty); err != nil {
			t.Fatal(err)
		}
		third, err = a.CaptureFieldValueCut(ctx, third.Coverage.Scope, load)
		if err != nil {
			t.Fatal(err)
		}
		empty, err = a.CaptureFieldValueCut(ctx, empty.Coverage.Scope, load)
		if err != nil {
			t.Fatal(err)
		}
		cuts = append(cuts, third, empty, second) // Deliberately not collection order.
		// Qualify paged capture using the real catalog. Compare exact source proofs, then abandon these
		// pre-execution holds before exercising the paged serving path.
		admitted, e := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "paged-real-catalog")
		if e != nil {
			t.Fatal(e)
		}
		for turn := 0; admitted.State != "sealed" && turn < 4; turn++ {
			pager := &Admission{control: a.control, store: a.store, namespace: a.namespace}
			admitted, e = pager.AdvanceTrinoSummaryAdmission(ctx, admitted.ID, load, 2)
			if e != nil {
				t.Fatal(e)
			}
		}
		if admitted.State != "sealed" || admitted.Captured != 4 {
			t.Fatal(admitted)
		}
		entries, e := a.TrinoSummaryAdmissionPage(ctx, admitted.ID, 0, 128)
		if e != nil || len(entries) != 4 {
			t.Fatal(entries, e)
		}
		var pagedSources, expectedSources []fieldvalue.CountSummarySource
		for _, entry := range entries {
			pagedSources = append(pagedSources, entry.Source)
		}
		for _, c := range cuts {
			expectedSources = append(expectedSources, fieldvalue.CountSummarySource{Coverage: c.Coverage, Occurrences: fieldvalue.SourceCut{TableUUID: c.Snapshot.TableUUID, Snapshot: fmtSnapshot(c.Snapshot.SnapshotID)}})
		}
		gotProof, e := fieldvalue.CountSummarySourceProof(pagedSources)
		wantProof, we := fieldvalue.CountSummarySourceProof(expectedSources)
		if e != nil || we != nil || gotProof != wantProof {
			t.Fatal("real catalog paged capture changed sources", e, we)
		}
		for turn := 0; admitted.State != "abandoned" && turn < 4; turn++ {
			admitted, e = a.AbandonTrinoSummaryAdmission(ctx, admitted.ID, 1)
			if e != nil {
				t.Fatal(e)
			}
		}
		if admitted.State != "abandoned" {
			t.Fatal("paged fixture holds not released")
		}
	}
	var plan TrinoSummaryPlan
	if history {
		// Distinct physical cuts/collections force real independently planned
		// count batches, not repeated copies of one batch or fabricated receipts.
		for i := 1; i < trino.SummaryAssemblyHistoryLimit+3; i++ {
			name := fmt.Sprintf("history_%02d", i)
			query("CREATE TABLE lake." + a.namespace + "." + name + " WITH (format='PARQUET',format_version=2) AS SELECT tenant,namespace," + quote(name) + " collection,field_id,value_type,digest_key_id,value_digest,record_id,occurrence_count,known_noise FROM " + source)
			c := countSharedCollection(t, ctx, a, cut, name)
			head, e := load(ctx, name)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,$4)`, a.namespace, name, head.TableUUID, fmtSnapshot(head.SnapshotID)); e != nil {
				t.Fatal(e)
			}
			if _, e = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_table_name=$3,derived_table_uuid=$4,derived_snapshot=$5 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(c.Coverage.Scope)), name, head.TableUUID, fmtSnapshot(head.SnapshotID)); e != nil {
				t.Fatal(e)
			}
			if e = a.ReleaseFieldValueCut(ctx, c); e != nil {
				t.Fatal(e)
			}
			c, e = a.CaptureFieldValueCut(ctx, c.Coverage.Scope, load)
			if e != nil {
				t.Fatal(e)
			}
			cuts = append(cuts, c)
		}
	}
	var assembled TrinoSummaryAssembly
	var published PublishedCountSummaryProjection
	if killMode != "" {
		plan, assembled, published = buildTrinoProcessKillFixture(t, ctx, a, cut.Coverage.Tenant, tablesURL, killMode)
	} else if len(autonomous) > 0 && autonomous[0] {
		plan, assembled, published = buildTrinoHostFixtureMode(t, ctx, a, cut.Coverage.Tenant, "parity", tablesURL, len(autonomous) > 1 && autonomous[1], history)
	} else {
		plan, assembled = buildTrinoPublicationFixture(t, ctx, a, cut.Coverage.Tenant, "parity", tablesURL, client, load)
		recover, e := trino.RESTSummaryAssemblyRecovery(httpClient, tablesURL, [2]trino.TableName{assembled.Outputs[0].Table, assembled.Outputs[1].Table})
		if e != nil {
			t.Fatal(e)
		}
		published, err = a.PublishTrinoSummaryAssembly(ctx, plan.ID, recover)
		if err != nil {
			t.Fatal(err)
		}
	}
	wantValues, wantFields := int64(2), int64(1)
	if multi {
		wantValues, wantFields = 5, 3
	}
	if history {
		wantValues, wantFields = 2*int64(len(cuts)), int64(len(cuts))
		step, e := a.trinoSummaryAssemblyStep(ctx, a.control, plan.ID, int64(len(cuts)-1))
		if e != nil {
			t.Fatal(e)
		}
		if step.Input.MetadataRetentionVersion != 1 {
			t.Fatal("native metadata retention not enabled")
		}
		read, e := trino.RESTSummaryAssemblyCatalog(httpClient, tablesURL, step.Input)
		if e != nil {
			t.Fatal(e)
		}
		for _, o := range assembled.Outputs {
			p, e := read(ctx, o.Table, o.Marker)
			if e != nil || p.Snapshots != 5 || p.Commit != o.Commit || p.Rows != o.Rows {
				t.Fatal("history not bounded or head changed", p, e)
			}
		}
		var trims, qualified int
		if e = a.control.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE o.queued_registration) FROM lake_admission.trino_summary_operations o JOIN lake_admission.trino_summary_assembly_steps s ON s.namespace=o.namespace AND s.job=o.job WHERE s.namespace=$1 AND s.plan=$2 AND o.ordinal>=2 AND o.result IS NOT NULL`, a.namespace, plan.ID).Scan(&trims, &qualified); e != nil || trims != 2 || qualified != 2 {
			t.Fatal("missing journaled qualified native maintenance", trims, qualified, e)
		}
		t.Logf("native_history batches=%d trim_threshold=%d retained_after_trim=2 final_snapshots=5 native_trims=%d qualified=true fixture=%s", len(cuts), trino.SummaryAssemblyHistoryLimit, trims, a.namespace)
		qualifyTrinoHistoryFiles(t, ctx, tablesURL, published)
	}
	if published.Projection.ValueRows != wantValues || published.Projection.FieldRows != wantFields || published.Projection.SourceSet.Count != int64(len(cuts)) {
		t.Fatal(published)
	}
	for _, c := range cuts {
		if err = a.ReleaseFieldValueCut(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	if released, e := a.ReleaseTrinoSummarySourceHolds(ctx, plan.ID, 128); e != nil || released.Cleaned != int64(len(cuts)) {
		t.Fatal("source hold cleanup", released, e)
	}
	loaded, err := a.CountSummaryProjection(ctx, cut.Coverage.Tenant)
	if err != nil || !reflect.DeepEqual(published, loaded) {
		t.Fatal(loaded, err)
	}
	fields := query("SELECT keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM lake." + a.namespace + "." + published.FieldsTable + " ORDER BY collection")
	if len(fields.Rows) != int(wantFields) {
		t.Fatal(fields)
	}
	for row := range fields.Rows {
		stats := []int64{2, 7, 3, 2, 1, 2, 2}
		if multi && row == 1 {
			stats = []int64{2, 5, 2, 1, 1, 2, 1}
		}
		for i, want := range stats {
			var n int64
			if json.Unmarshal(fields.Rows[row][i], &n) != nil || n != want {
				t.Fatal("wrong exact statistic", i, n, want)
			}
		}
	}
	pin, err := a.CaptureCountSummaryProjectionCut(ctx, cut.Coverage.Tenant, load)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='12' WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = a.CountSummaryProjection(ctx, cut.Coverage.Tenant); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("stale summary presented as current", err)
	}
	if err = a.UseCountSummaryProjectionCut(ctx, pin, func(ctx context.Context, values, fieldCut TableSnapshot) error {
		if values.SnapshotID != assembled.Outputs[0].Commit.SnapshotID || fieldCut.SnapshotID != assembled.Outputs[1].Commit.SnapshotID {
			return ErrEvidence
		}
		if history {
			result, e := client.Query(ctx, "SELECT keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record FROM lake."+a.namespace+"."+published.FieldsTable+" FOR VERSION AS OF "+fmtSnapshot(fieldCut.SnapshotID)+" ORDER BY collection")
			if e != nil {
				return e
			}
			if !reflect.DeepEqual(result.Rows, fields.Rows) {
				return ErrEvidence
			}
		}
		return nil
	}); err != nil {
		t.Fatal("pinned historical reader blocked by write", err)
	}
	if err = a.ReleaseCountSummaryProjectionCut(ctx, pin); err != nil {
		t.Fatal(err)
	}
	t.Logf("paged serving parity sources=%d values=%d fields=%d all_seven_statistics_exact=true quoted_and_empty_scopes=true fixture=%s", len(cuts), wantValues, wantFields, a.namespace)
}
