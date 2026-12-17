package collectionhost

// Opt-in prepared-source component comparison. Run the compiled test INSIDE the
// application cgroup; the host harness accounts for the entire Compose stack.
// It is not an HTTP-ingestion or live-model accuracy test.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/lakerecords"
)

func costDigest(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }

// Synthetic fixture only: retain the underlying stage error, normally redacted
// at the public API boundary, so a failed arm is diagnosable without rerunning it.
func costErrorTree(t *testing.T, err error) {
	if err == nil {
		return
	}
	if stage, ok := err.(interface{ BackgroundStage() string }); ok {
		t.Log("stage:", stage.BackgroundStage())
	}
	t.Log(err)
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		costErrorTree(t, e.Unwrap())
	case interface{ Unwrap() []error }:
		for _, child := range e.Unwrap() {
			costErrorTree(t, child)
		}
	}
}

func TestMatchedSummaryCostChild(t *testing.T) {
	phase := os.Getenv("MATCHED_COST_PHASE")
	if phase == "" {
		t.Skip("explicit container-only cost fixture")
	}
	n, err := strconv.Atoi(os.Getenv("MATCHED_COST_COPIES"))
	ns := os.Getenv("MATCHED_COST_NAMESPACE")
	if err != nil || (n != 32 && n != 4096) || !name.MatchString(ns) || len(ns) > 40 || (phase != "prepare" && phase != "duckdb" && phase != "trino") {
		t.Fatal("invalid frozen cost fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			costErrorTree(t, err)
			t.Fatal(err)
		}
	}
	c, err := FromEnv(os.Getenv)
	must(err)
	db, err := sql.Open("pgx", c.ControlDSN)
	must(err)
	defer db.Close()
	store, err := lakerecords.New(c.opener(), "lake", "generic")
	must(err)
	a, err := lakerecords.NewAdmission(db, store, ns)
	must(err)
	if phase == "prepare" {
		must(a.Init(ctx))
	}
	load, err := c.snapshotLoaderFor(ctx, "fieldvalue")
	must(err)
	sourceReader, err := lakerecords.NewFieldValueLakeReader(a, c.opener(), load)
	must(err)
	digestKey := sourceReader.DigestKeyID()
	tenant, table := "matched-cost", "mc_"+ns
	if phase == "prepare" {
		client, err := trino.New(c.TrinoEndpoint)
		must(err)
		// CREATE without IF NOT EXISTS makes re-preparing/overwriting a fixture an error.
		_, err = client.Query(ctx, fmt.Sprintf(`CREATE TABLE lake.fieldvalue.%s WITH(format='PARQUET',format_version=2) AS
SELECT %s tenant,%s namespace,collection,'members[]' field_id,
 CAST(i AS VARCHAR)||'/'||record_id record_id,'raw-'||collection table_uuid,'11' source_snapshot,
 'string' value_type,lower(to_hex(sha256(to_utf8(value||CASE WHEN i<%d THEN 'hot' ELSE CAST(i AS VARCHAR) END)))) value_digest,
 %s digest_key_id,occurrence_count,%s extraction_version,%s normalization_version,false known_noise
FROM UNNEST(sequence(0,%d)) r(i)
CROSS JOIN (VALUES ('alpha'),('beta')) c(collection)
CROSS JOIN (VALUES ('a','r1',BIGINT '2'),('b','r1',BIGINT '1'),('a','r2',BIGINT '1'),('a','r1',BIGINT '3')) v(value,record_id,occurrence_count)`, table, literal(tenant), literal(ns), n/4, literal(digestKey), literal(fieldvalue.ExtractionVersion), literal(fieldvalue.NormalizationVersion), n-1))
		must(err)
		snapshot, err := load(ctx, table)
		must(err)
		tx, err := db.BeginTx(ctx, nil)
		must(err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,$4)`, ns, table, snapshot.TableUUID, fmt.Sprint(snapshot.SnapshotID))
		must(err)
		for _, col := range []string{"alpha", "beta", "empty"} {
			wire, _ := json.Marshal([]string{tenant, col})
			scope := costDigest(string(wire))
			records := 2 * n
			if col == "empty" {
				records = 0
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, ns, scope, tenant, col)
			must(err)
			_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id) VALUES($1,$2,1,false,'complete',$3,'11',$4,$5,$6,$7,$7,$8,$9,$10)`, ns, scope, "raw-"+col, table, snapshot.TableUUID, fmt.Sprint(snapshot.SnapshotID), records, fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion, digestKey)
			must(err)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant) VALUES($1,$2)`, ns, tenant)
		must(err)
		must(tx.Commit())
		t.Logf("prepared copies=%d rows=%d snapshot=%d uuid=%s", n, 8*n, snapshot.SnapshotID, snapshot.TableUUID)
		return
	}
	start := time.Now()
	sources, err := a.CountSummaryProjectionSources(ctx, tenant)
	must(err)
	proof, err := fieldvalue.CountSummarySourceProof(sources)
	must(err)
	if len(sources) != 3 {
		t.Fatal("incomplete prepared sources")
	}
	if phase == "duckdb" {
		r, err := lakerecords.NewFieldValueLakeReader(a, c.opener(), load)
		must(err)
		mc := c.maintenanceConfig()
		mc.Namespace = "fieldvalue"
		replace, err := lakerecords.NewBulkReplaceCommand(mc)
		must(err)
		lake, err := lakerecords.NewCountSummaryProjectionLake(a, c.opener(), load, replace, "lake", "fieldvalue")
		must(err)
		worker, err := lakerecords.NewCountSummaryProjectionWorker(a, r, lake, t.TempDir(), lakerecords.MembershipProjectionBuildOptions{MemoryMiB: 256, SpillMiB: 512, Threads: 2})
		must(err)
		worked, err := worker.Step(ctx)
		must(err)
		if !worked {
			t.Fatal("no lightweight work")
		}
	} else {
		url, err := c.catalogTablesURL(ctx, "fieldvalue")
		must(err)
		h, err := lakerecords.NewTrinoSummaryHost(ctx, lakerecords.TrinoSummaryHostConfig{Admission: a, Endpoint: c.TrinoEndpoint, Catalog: "lake", Schema: "fieldvalue", ControlCatalog: "control", TablesURL: url, HTTP: &http.Client{Timeout: 15 * time.Second}, PageSize: 128, Workers: 1, Lease: 30 * time.Second, TurnTimeout: 120 * time.Second, IdleDelay: 10 * time.Millisecond, ErrorDelay: time.Second, OnError: func(err error) { t.Error(err) }})
		must(err)
		admitted, err := a.BeginTrinoSummaryAdmission(ctx, tenant, "lake", "fieldvalue", "matched-cost")
		must(err)
		for {
			_, err = h.RunNext(ctx)
			must(err)
			var done bool
			must(db.QueryRowContext(ctx, `SELECT host_done AND scratch_done AND state='published' FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, ns, admitted.ID).Scan(&done))
			if done {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
		}
	}
	published, err := a.CountSummaryProjection(ctx, tenant)
	must(err)
	pin, err := a.CaptureCountSummaryProjectionCut(ctx, tenant, load)
	must(err)
	wantValues, wantFields := costOracle(n)
	must(a.UseCountSummaryProjectionCut(ctx, pin, func(ctx context.Context, values, fields lakerecords.TableSnapshot) error {
		reader, err := c.opener()(ctx)
		if err != nil {
			return err
		}
		defer reader.Close()
		rows, err := reader.QueryContext(ctx, `SELECT collection,value_digest,memberships,occurrences,tenant,namespace,field_id,value_type,digest_key_id,known_noise FROM iceberg_scan(?,snapshot_from_id:=?)`, values.MetadataLocation, values.SnapshotID)
		if err != nil {
			return err
		}
		got := map[string][2]int64{}
		for rows.Next() {
			var col, digest string
			var rt, rn, field, kind, key string
			var noise bool
			var v [2]int64
			if err = rows.Scan(&col, &digest, &v[0], &v[1], &rt, &rn, &field, &kind, &key, &noise); err != nil {
				rows.Close()
				return err
			}
			if rt != tenant || rn != ns || field != "members[]" || kind != "string" || key != digestKey || noise {
				rows.Close()
				return fmt.Errorf("value identity mismatch")
			}
			k := col + "/" + digest
			if _, ok := got[k]; ok {
				rows.Close()
				return fmt.Errorf("duplicate value")
			}
			got[k] = v
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(got, wantValues) {
			return fmt.Errorf("value oracle mismatch got=%d want=%d", len(got), len(wantValues))
		}
		rows, err = reader.QueryContext(ctx, `SELECT collection,keyed_records,occurrences,memberships,distinct_values,duplicate_values,max_multiplicity,max_values_per_record,tenant,namespace,field_id,value_type,digest_key_id FROM iceberg_scan(?,snapshot_from_id:=?)`, fields.MetadataLocation, fields.SnapshotID)
		if err != nil {
			return err
		}
		defer rows.Close()
		actual := map[string][7]int64{}
		for rows.Next() {
			var col string
			var rt, rn, field, kind, key string
			var v [7]int64
			if err = rows.Scan(&col, &v[0], &v[1], &v[2], &v[3], &v[4], &v[5], &v[6], &rt, &rn, &field, &kind, &key); err != nil {
				return err
			}
			if rt != tenant || rn != ns || field != "members[]" || kind != "string" || key != digestKey {
				return fmt.Errorf("field identity mismatch")
			}
			if _, ok := actual[col]; ok {
				return fmt.Errorf("duplicate field")
			}
			actual[col] = v
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if !reflect.DeepEqual(actual, wantFields) {
			return fmt.Errorf("field oracle mismatch: %v want %v", actual, wantFields)
		}
		return nil
	}))
	must(a.ReleaseCountSummaryProjectionCut(ctx, pin))
	after, err := a.CountSummaryProjectionSources(ctx, tenant)
	must(err)
	afterProof, err := fieldvalue.CountSummarySourceProof(after)
	must(err)
	if afterProof != proof {
		t.Fatal("source changed")
	}
	result := map[string]any{"engine": phase, "copies": n, "source_proof": proof, "source_rows": 8 * n, "memberships": 6 * n, "value_rows": published.Projection.ValueRows, "field_rows": published.Projection.FieldRows, "elapsed_seconds": time.Since(start).Seconds(), "exact": true}
	wire, _ := json.Marshal(result)
	t.Logf("matched_summary_cost %s", wire)
}

func costOracle(n int) (map[string][2]int64, map[string][7]int64) {
	values := map[string][2]int64{}
	fields := map[string][7]int64{}
	for _, col := range []string{"alpha", "beta"} {
		for i := 0; i < n; i++ {
			k := strconv.Itoa(i)
			if i < n/4 {
				k = "hot"
			}
			for _, x := range []struct {
				key  string
				m, o int64
			}{{"a", 2, 6}, {"b", 1, 1}} {
				key := col + "/" + costDigest(x.key+k)
				v := values[key]
				v[0] += x.m
				v[1] += x.o
				values[key] = v
			}
		}
		fields[col] = [7]int64{int64(2 * n), int64(7 * n), int64(3 * n), int64(2 * (n - n/4 + 1)), int64(n - n/4 + 2), int64(n / 2), 2}
	}
	return values, fields
}

func TestMatchedCostOracle(t *testing.T) {
	v, f := costOracle(32)
	if len(v) != 100 || f["alpha"] != ([7]int64{64, 224, 96, 50, 26, 16, 2}) {
		t.Fatal(len(v), f)
	}
}
