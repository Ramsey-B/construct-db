package lakerecords

import (
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

// These are real empty Iceberg CTAS outputs, not successful receipts inserted by
// the test. Each physical cut is its own batch, including zero-occurrence cuts.
func TestTrinoSummaryEmptyGenerations(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows [2]int
	}{
		{"AllEmpty", [2]int{0, 0}},
		{"EmptyPrefix", [2]int{0, 1}},
		{"EmptySuffix", [2]int{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint, catalog := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT"), os.Getenv("COUNT_TASK_CATALOG_ENDPOINT")
			if endpoint == "" || catalog == "" {
				t.Skip("local Trino/REST/MinIO and PostgreSQL required")
			}
			ctx, a, seed := countControlFixture(t, 100*time.Second)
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
				t.Fatal("provision trino-summary fixture first")
			}
			tablesURL := catalog + "/catalog/v1/" + warehouse + "/namespaces/" + a.namespace + "/tables"
			client, err := trino.New(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			query := func(sql string) trino.Result {
				t.Helper()
				r, e := client.Query(ctx, sql)
				if e != nil {
					t.Fatalf("%s: %v", sql, e)
				}
				return r
			}
			quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
			query("CREATE SCHEMA lake." + a.namespace)
			load, err := RESTSnapshotLoader(http.DefaultClient, tablesURL)
			if err != nil {
				t.Fatal(err)
			}
			other := countSharedCollection(t, ctx, a, seed, "different-collection")
			for i, cut := range []FieldValueCut{seed, other} {
				table := []string{"empty_a", "empty_b"}[i]
				predicate := "false"
				if tc.rows[i] != 0 {
					predicate = "true"
				}
				query("CREATE TABLE lake." + a.namespace + "." + table + " WITH (format='PARQUET',format_version=2) AS SELECT " + quote(cut.Coverage.Tenant) + " tenant," + quote(a.namespace) + " namespace," + quote(cut.Coverage.Collection) + ` collection,
 'generic.field' field_id,'string' value_type,'key' digest_key_id,
 lower(to_hex(sha256(to_utf8('value')))) value_digest,'record' record_id,BIGINT '1' occurrence_count,false known_noise WHERE ` + predicate)
				head, e := load(ctx, table)
				if e != nil {
					t.Fatal(e)
				}
				if _, e = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,$4)`, a.namespace, table, head.TableUUID, fmtSnapshot(head.SnapshotID)); e != nil {
					t.Fatal(e)
				}
				if _, e = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_table_name=$3,derived_table_uuid=$4,derived_snapshot=$5,expected_records=$6,indexed_records=$6 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(cut.Coverage.Scope)), table, head.TableUUID, fmtSnapshot(head.SnapshotID), tc.rows[i]); e != nil {
					t.Fatal(e)
				}
				if e = a.ReleaseFieldValueCut(ctx, cut); e != nil {
					t.Fatal(e)
				}
			}
			plan, assembled := buildTrinoPublicationFixture(t, ctx, a, seed.Coverage.Tenant, "empty-test", tablesURL, client, load, 1)
			want := int64(tc.rows[0] + tc.rows[1])
			if !assembled.Complete || assembled.Cuts != 2 || assembled.Sources != 2 || assembled.Outputs[0].Rows != want || assembled.Outputs[1].Rows != want {
				t.Fatal("empty batches lost coverage", assembled)
			}
			step, err := a.trinoSummaryAssemblyStep(ctx, a.control, plan.ID, 1)
			if err != nil {
				t.Fatal(err)
			}
			for i, output := range assembled.Outputs {
				if tc.rows[1] == 0 && output.Commit != step.Input.Previous[i].Commit {
					t.Fatal("empty suffix changed snapshot")
				}
				if tc.rows[1] != 0 && output.Commit == step.Input.Previous[i].Commit {
					t.Fatal("populated suffix failed to append")
				}
				got := query("SELECT count(*) FROM lake." + a.namespace + "." + output.Table.Table + " FOR VERSION AS OF " + fmtSnapshot(output.Commit.SnapshotID))
				if !reflect.DeepEqual(got.Rows, [][]json.RawMessage{{json.RawMessage(fmtSnapshot(want))}}) {
					t.Fatal("wrong assembled count", got)
				}
			}
			if tc.rows[1] == 0 {
				var submitted int
				if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2 AND query_id<>''`, a.namespace, step.ID).Scan(&submitted); err != nil || submitted != 0 {
					t.Fatal("empty suffix submitted work", submitted, err)
				}
			}
			recovery, err := trino.RESTSummaryAssemblyRecovery(http.DefaultClient, tablesURL, [2]trino.TableName{assembled.Outputs[0].Table, assembled.Outputs[1].Table})
			if err != nil {
				t.Fatal(err)
			}
			published, err := a.PublishTrinoSummaryAssembly(ctx, plan.ID, recovery)
			if err != nil || published.Projection.ValueRows != want || published.Projection.FieldRows != want {
				t.Fatal(published, err)
			}
			pin, err := a.CaptureCountSummaryProjectionCut(ctx, seed.Coverage.Tenant, load)
			if err != nil {
				t.Fatal(err)
			}
			page, err := a.CountSummaryProjectionSourcePage(ctx, pin, 0, 128)
			if err != nil || len(page) != 2 || !published.Projection.Covers(page) {
				t.Fatal("empty source proof lost", page, err)
			}
			state, worked, err := a.ReleaseNextTrinoSummarySourceHolds(ctx, 128)
			if err != nil || !worked || state.Cleaned != 2 {
				t.Fatal(state, worked, err)
			}
			if tc.name != "EmptyPrefix" {
				// Replacement must preserve zero as a real historical result, not
				// confuse it with absent/unpublished output (and vice versa).
				nextRows := int64(1)
				if want == 0 {
					query("INSERT INTO lake." + a.namespace + ".empty_a VALUES (" + quote(seed.Coverage.Tenant) + "," + quote(a.namespace) + "," + quote(seed.Coverage.Collection) + ",'generic.field','string','key',lower(to_hex(sha256(to_utf8('value')))),'new-record',BIGINT '1',false)")
				} else {
					nextRows = 0
					query("DELETE FROM lake." + a.namespace + ".empty_a")
				}
				head, e := load(ctx, "empty_a")
				if e != nil {
					t.Fatal(e)
				}
				if _, e = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET source_snapshot='99',derived_snapshot=$3,expected_records=$4,indexed_records=$4 WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(seed.Coverage.Scope)), fmtSnapshot(head.SnapshotID), nextRows); e != nil {
					t.Fatal(e)
				}
				nextPlan, nextAssembly := buildTrinoPublicationFixture(t, ctx, a, seed.Coverage.Tenant, "empty-replacement", tablesURL, client, load, 1)
				nextRecovery, e := trino.RESTSummaryAssemblyRecovery(http.DefaultClient, tablesURL, [2]trino.TableName{nextAssembly.Outputs[0].Table, nextAssembly.Outputs[1].Table})
				if e != nil {
					t.Fatal(e)
				}
				if _, e = a.PublishTrinoSummaryAssembly(ctx, nextPlan.ID, nextRecovery); e != nil {
					t.Fatal(e)
				}
				currentPin, e := a.CaptureCountSummaryProjectionCut(ctx, seed.Coverage.Tenant, load)
				if e != nil {
					t.Fatal(e)
				}
				for i, retained := range []CountSummaryProjectionCut{pin, currentPin} {
					if _, e = a.CountSummaryProjectionSourcePage(ctx, retained, 0, 128); e != nil {
						t.Fatal(e)
					}
					r := query("SELECT count(*) FROM lake." + a.namespace + "." + retained.Published.FieldsTable + " FOR VERSION AS OF " + fmtSnapshot(retained.Fields.SnapshotID))
					if !reflect.DeepEqual(r.Rows, [][]json.RawMessage{{json.RawMessage(fmtSnapshot([]int64{want, nextRows}[i]))}}) {
						t.Fatal("empty replacement changed historical result", r)
					}
				}
				if _, e = a.ReleaseTrinoSummarySourceHolds(ctx, nextPlan.ID, 128); e != nil {
					t.Fatal(e)
				}
				if e = a.ReleaseCountSummaryProjectionCut(ctx, currentPin); e != nil {
					t.Fatal(e)
				}
				t.Logf("replacement old_rows=%d new_rows=%d both_pinned_results_exact=true", want, nextRows)
			}
			if err = a.ReleaseCountSummaryProjectionCut(ctx, pin); err != nil {
				t.Fatal(err)
			}
			t.Logf("sources=2 batches=2 input_rows=%v output_values=%d output_fields=%d empty_suffix_no_write=%v serving_and_cleanup=true fixture=%s", tc.rows, want, want, tc.rows[1] == 0, a.namespace)
		})
	}
}
