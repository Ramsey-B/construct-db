package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"jsonstorage/internal/fieldvalue"
)

func requireCountRuntimeFenceError(t *testing.T, err error) {
	t.Helper()
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || (pg.Code != "55000" && pg.Code != "40001") {
		t.Fatalf("expected retirement/serialization rejection, got %v", err)
	}
}

func TestCountRuntimeFinalRetirementControl(t *testing.T) {
	t.Run("parked metadata discovery is still ownership", func(t *testing.T) {
		ctx, a, _ := countRetirementFixture(t)
		gen := hashString("parked-metadata-discovery")
		if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_generations(namespace,id,tenant,state,definition,checksum,progress,progress_checksum) VALUES($1,$2,'tenant','published','{}','fixture','{}','fixture')`, a.namespace, gen); err != nil {
			t.Fatal(err)
		}
		if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_generation_retirements(namespace,generation,catalog_identity,dropped,exports_released) VALUES($1,$2,$2,2,true)`, a.namespace, gen); err != nil {
			t.Fatal(err)
		}
		if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_generation_metadata_work(namespace,generation,progress,checksum,ready_at) VALUES($1,$2,'{}','fixture',clock_timestamp()+interval '1 hour')`, a.namespace, gen); err != nil {
			t.Fatal(err)
		}
		if err := a.CloseLegacyCountEnrollment(ctx); err != nil {
			t.Fatal(err)
		}
		r, err := a.FinalizeLegacyCountRetirement(ctx, 8)
		if !errors.Is(err, ErrConflict) || r.Retired || retirementCategory(t, r, "metadata_discovery_queue").Observed != 1 {
			t.Fatalf("parked metadata work lost: %+v %v", r, err)
		}
	})
	t.Run("final decision excludes concurrent mutator and stale transaction", func(t *testing.T) {
		ctx, a, _ := countRetirementFixture(t)
		for _, table := range countRuntimeMutationTables {
			var guarded bool
			if err := a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass($1) AND tgname='count_runtime_mutation_guard' AND tgenabled='O')`, "lake_admission."+table).Scan(&guarded); err != nil || !guarded {
				t.Fatalf("missing installed mutation guard for %s: %v", table, err)
			}
		}
		var dependencies int
		if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM pg_constraint WHERE contype='f' AND conrelid IN ('lake_admission.count_summary_source_sets'::regclass,'lake_admission.count_summary_source_entries'::regclass,'lake_admission.count_summary_retired_tables'::regclass) AND confrelid IN ('lake_admission.count_summary_task_builds'::regclass,'lake_admission.count_summary_generations'::regclass,'lake_admission.count_summary_generation_retirements'::regclass)`).Scan(&dependencies); err != nil || dependencies != 0 {
			t.Fatalf("compatibility still depends on writer schema: %d %v", dependencies, err)
		}
		gen := hashString("retirement-mutator")
		if _, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_generations(namespace,id,tenant,state,definition,checksum,progress,progress_checksum) VALUES($1,$2,'tenant','published','{}','fixture','{}','fixture')`, a.namespace, gen); err != nil {
			t.Fatal(err)
		}
		if _, err := a.FinalizeLegacyCountRetirement(ctx, 8); !errors.Is(err, ErrConflict) {
			t.Fatalf("unclosed enrollment finalized: %v", err)
		}
		if err := a.CloseLegacyCountEnrollment(ctx); err != nil {
			t.Fatal(err)
		}
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_generation_uses(namespace,generation,token) VALUES($1,$2,'running-mutator')`, a.namespace, gen); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { _, e := a.FinalizeLegacyCountRetirement(ctx, 8); result <- e }()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var waiting bool
			err = a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND wait_event_type='Lock' AND query LIKE '%SELECT retired FROM lake_admission.count_runtime_mutation_fences%FOR UPDATE%')`).Scan(&waiting)
			if err != nil {
				t.Fatal(err)
			}
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("final drain did not wait for mutator")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err = <-result; !errors.Is(err, ErrConflict) {
			t.Fatalf("committed mutator disappeared from drain decision: %v", err)
		}
		r, err := a.LegacyCountRetirementReport(ctx, 8)
		if err != nil || r.Retired || !r.HasBlockers {
			t.Fatalf("premature retirement: %+v %v", r, err)
		}
		if _, err = a.control.ExecContext(ctx, `DELETE FROM lake_admission.count_summary_generation_uses WHERE namespace=$1 AND generation=$2`, a.namespace, gen); err != nil {
			t.Fatal(err)
		}
		stale, err := a.control.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer stale.Rollback()
		var seen bool
		if err = stale.QueryRowContext(ctx, `SELECT retired FROM lake_admission.count_runtime_mutation_fences WHERE namespace=$1`, a.namespace).Scan(&seen); err != nil || seen {
			t.Fatalf("stale fixture: %v %v", seen, err)
		}
		r, err = a.FinalizeLegacyCountRetirement(ctx, 8)
		if err != nil || !r.Retired || r.HasBlockers {
			t.Fatalf("clean finalization: %+v %v", r, err)
		}
		_, err = stale.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_generation_uses(namespace,generation,token) VALUES($1,$2,'late-mutator')`, a.namespace, gen)
		requireCountRuntimeFenceError(t, err)
		for _, q := range []string{
			`INSERT INTO lake_admission.count_summary_generation_uses(namespace,generation,token) VALUES($1,$2,'late-mutator')`,
			`UPDATE lake_admission.count_summary_generations SET revision=revision+1 WHERE namespace=$1 AND id=$2`,
			`DELETE FROM lake_admission.count_summary_generations WHERE namespace=$1 AND id=$2`,
		} {
			_, err = a.control.ExecContext(ctx, q, a.namespace, gen)
			requireCountRuntimeFenceError(t, err)
		}
		if _, err = a.FinalizeLegacyCountRetirement(ctx, 8); err != nil {
			t.Fatalf("finalize replay: %v", err)
		}
		if err = a.Init(ctx); err != nil {
			t.Fatal(err)
		}
		// Occurrence/schema progress is shared, not old-runtime state.
		if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_snapshot='22' WHERE namespace=$1`, a.namespace); err != nil {
			t.Fatalf("retirement blocked ingestion: %v", err)
		}
	})
}

// A new DATABASE, not a new namespace in a database already containing old DDL.
func countFreshSchemaFixture(t *testing.T) (context.Context, *Admission, FieldValueCut) {
	t.Helper()
	if os.Getenv("COUNT_TASK_CONTROL_TEST") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	dsn := os.Getenv("LAKE_POSTGRES_DSN")
	if dsn == "" {
		t.Fatal("explicit disposable DSN required")
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("count_retirement_%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err = admin.ExecContext(ctx, `CREATE DATABASE `+name); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		defer admin.Close()
		if _, e := admin.ExecContext(ctx, `DROP DATABASE `+name); e != nil {
			t.Errorf("remove isolated test database %s: %v", name, e)
		}
	})
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	t.Setenv("LAKE_POSTGRES_DSN", u.String())
	return countControlFixtureWithOpen(t, "", func(ctx context.Context, _ string) (context.Context, *sql.DB) {
		db, e := sql.Open("pgx", u.String())
		if e != nil {
			t.Fatal(e)
		}
		return ctx, db
	})
}

func TestCountRuntimeFreshSchemaControl(t *testing.T) {
	ctx, a, cut := countFreshSchemaFixture(t)
	for _, table := range countRuntimeMutationTables {
		var exists bool
		if err := a.control.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, "lake_admission."+table).Scan(&exists); err != nil {
			t.Fatal(err)
		}
		compat := table == "count_summary_source_sets" || table == "count_summary_source_entries" || table == "count_summary_retired_tables"
		if exists != compat {
			t.Fatalf("fresh schema table %s: exists=%v compatibility=%v", table, exists, compat)
		}
	}
	if err := a.retireQueryOwner(ctx, "absent-owner"); err != nil {
		t.Fatalf("shared owner cleanup depends on obsolete table: %v", err)
	}
	// Seed a saved v2 serving binding, not an executable old generation. The
	// source wire/checksum is identical to persisted v2 entries from older releases.
	source := fieldvalue.CountSummarySource{Coverage: cut.Coverage, Occurrences: fieldvalue.SourceCut{TableUUID: cut.Snapshot.TableUUID, Snapshot: fmtSnapshot(cut.Snapshot.SnapshotID)}}
	proof, err := fieldvalue.CountSummarySourceProof([]fieldvalue.CountSummarySource{source})
	if err != nil {
		t.Fatal(err)
	}
	p := fieldvalue.CountSummaryProjection{Tenant: cut.Coverage.Tenant, Namespace: a.namespace, Generation: "g_lightweight", Values: fieldvalue.SourceCut{TableUUID: "30000000-0000-0000-0000-000000000001", Snapshot: "41"}, Fields: fieldvalue.SourceCut{TableUUID: "40000000-0000-0000-0000-000000000001", Snapshot: "42"}, Sources: []fieldvalue.CountSummarySource{source}, SourceProof: proof, ValueRows: 1, FieldRows: 1, Layout: fieldvalue.CountSummaryVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: source.Coverage.DigestKeyID}
	if err = a.PublishCountSummaryProjection(ctx, "compat_values", "compat_fields", p); err != nil {
		t.Fatal(err)
	}
	id, gen, build := hashString("compat-set"), hashString("compat-generation"), hashString("compat-build")
	root, err := fieldvalue.CountSummarySourceStep(fieldvalue.CountSummarySourceSeed(), source)
	if err != nil {
		t.Fatal(err)
	}
	var epoch int64
	if epoch, err = a.countSourceEpoch(ctx, a.control, p.Tenant, ""); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_source_sets(namespace,id,generation,tenant,source_revision,expected,count,root,digest_key_id,sealed) VALUES($1,$2,$3,$4,$5,1,1,$6,$7,true)`, a.namespace, id, gen, p.Tenant, epoch, root, p.DigestKeyID); err != nil {
		t.Fatal(err)
	}
	wire, err := json.Marshal(countSummaryV2SourceEntry{ID: build, Root: root, Total: 1, Source: source})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_source_entries(namespace,set_id,ordinal,collection,collection_hash,build,definition,checksum) VALUES($1,$2,1,$3,$4,$5,$6,$7)`, a.namespace, id, source.Coverage.Collection, hashString(source.Coverage.Collection), build, wire, hashString(string(wire))); err != nil {
		t.Fatal(err)
	}
	ref := fieldvalue.CountSummarySourceSet{Version: 2, ID: id, Count: 1, Root: root}
	refWire, _ := json.Marshal(ref)
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projections SET generation=$3,source_proof=$4,sources=$5::jsonb WHERE namespace=$1 AND tenant=$2`, a.namespace, p.Tenant, "g_"+gen, root, string(refWire)); err != nil {
		t.Fatal(err)
	}
	load := func(_ context.Context, table string) (TableSnapshot, error) {
		if strings.Contains(table, "values") {
			return TableSnapshot{TableUUID: p.Values.TableUUID, SnapshotID: 41, MetadataLocation: "s3://fixture/values.metadata.json"}, nil
		}
		return TableSnapshot{TableUUID: p.Fields.TableUUID, SnapshotID: 42, MetadataLocation: "s3://fixture/fields.metadata.json"}, nil
	}
	pin, err := a.CaptureCountSummaryProjectionCut(ctx, p.Tenant, load)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.CloseLegacyCountEnrollment(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := a.FinalizeLegacyCountRetirement(ctx, 8)
	if err != nil || !r.Retired || r.HasBlockers {
		t.Fatalf("retained v2 should not require old writers: %+v %v", r, err)
	}
	if c := retirementCategory(t, r, "retained_v2_serving"); c.Observed != 1 {
		t.Fatalf("missing serving ref: %+v", c)
	}
	if c := retirementCategory(t, r, "retained_v2_pins"); c.Observed != 1 {
		t.Fatalf("missing pin: %+v", c)
	}
	if _, err = a.CountSummaryProjection(ctx, p.Tenant); err != nil {
		t.Fatalf("current v2 read after final retirement: %v", err)
	}
	if err = a.PublishCountSummaryProjection(ctx, pin.Published.ValuesTable, pin.Published.FieldsTable, pin.Published.Projection); !errors.Is(err, ErrConflict) {
		t.Fatalf("retired v2 publisher was allowed through shared publication: %v", err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projections SET value_rows=value_rows+1 WHERE namespace=$1`, a.namespace)
	requireCountRuntimeFenceError(t, err)
	if err = a.PublishCountSummaryProjection(ctx, "compat_new_values", "compat_new_fields", p); err != nil {
		t.Fatalf("lightweight replacement blocked: %v", err)
	}
	field := fieldvalue.FieldRef{Scope: cut.Coverage.Scope, FieldID: "any", Type: "string"}
	if got, e := a.CountSummaryProjectionSource(ctx, pin, field); e != nil || !reflect.DeepEqual(got, source) {
		t.Fatalf("historical source changed: %+v %v", got, e)
	}
	if page, e := a.CountSummaryProjectionSourcePage(ctx, pin, 0, 8); e != nil || len(page) != 1 || !reflect.DeepEqual(page[0], source) {
		t.Fatalf("historical page changed: %+v %v", page, e)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_source_entries SET checksum='corrupt' WHERE namespace=$1`, a.namespace)
	requireCountRuntimeFenceError(t, err)
	if err = a.ReleaseCountSummaryProjectionCut(ctx, pin); err != nil {
		t.Fatal(err)
	}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	// Trino's shared control fixture must work on the same database without
	// quietly installing the superseded writer schema.
	t.Run("trino_queue_without_legacy_schema", TestTrinoSummaryQueueControl)
	var oldSchema bool
	if err = a.control.QueryRowContext(ctx, `SELECT to_regclass('lake_admission.count_summary_task_builds') IS NOT NULL`).Scan(&oldSchema); err != nil || oldSchema {
		t.Fatalf("Trino fixture restored old runtime: %v %v", oldSchema, err)
	}
}
