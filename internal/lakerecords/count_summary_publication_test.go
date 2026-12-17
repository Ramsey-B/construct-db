package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

func TestCountSummaryProjectionTablesAreStableAndSeparated(t *testing.T) {
	values, fields, err := countSummaryProjectionTables("default", "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	againValues, againFields, _ := countSummaryProjectionTables("default", "tenant-a")
	otherValues, otherFields, _ := countSummaryProjectionTables("default", "tenant-b")
	if values != againValues || fields != againFields || values == fields || values == otherValues || fields == otherFields ||
		!identifier.MatchString(values) || !identifier.MatchString(fields) {
		t.Fatalf("unstable count-summary tables: %q %q %q %q", values, fields, otherValues, otherFields)
	}
}

func TestCountSummaryProjectionCoverageIsDurableAndSourceFenced(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("LAKE_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("count_summary_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	for index, collection := range []string{"devices", "users"} {
		identity := jsonprofile.Collection{TenantID: "tenant", CollectionID: collection}
		scope := scopeKey(identity)
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, scope, identity.TenantID, identity.CollectionID); err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,
derived_table_name,derived_table_uuid,derived_snapshot,posting_table_name,posting_table_uuid,posting_snapshot,
posting_content_revision,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,1,1,false,'complete',$3,$4,'occurrences_v9',$5,$6,'postings_v9',$7,$8,$8,10,10,$9,$10,'key-1')`,
			a.namespace, scope, fmt.Sprintf("00000000-0000-0000-0000-%012d", index+1), fmt.Sprint(index+11),
			fmt.Sprintf("10000000-0000-0000-0000-%012d", index+1), fmt.Sprint(index+21),
			fmt.Sprintf("20000000-0000-0000-0000-%012d", index+1), fmt.Sprint(index+31),
			fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
			t.Fatal(err)
		}
	}
	sources, err := a.CountSummaryProjectionSources(ctx, "tenant")
	if err != nil || len(sources) != 2 {
		t.Fatal(sources, err)
	}
	proof, err := fieldvalue.CountSummarySourceProof(sources)
	if err != nil {
		t.Fatal(err)
	}
	projection := fieldvalue.CountSummaryProjection{Tenant: "tenant", Namespace: a.namespace, Generation: "g_input",
		Values:  fieldvalue.SourceCut{TableUUID: "30000000-0000-0000-0000-000000000001", Snapshot: "41"},
		Fields:  fieldvalue.SourceCut{TableUUID: "40000000-0000-0000-0000-000000000001", Snapshot: "42"},
		Sources: sources, SourceProof: proof, ValueRows: 12, FieldRows: 4,
		Layout: fieldvalue.CountSummaryVersion, Extraction: fieldvalue.ExtractionVersion,
		Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key-1"}
	if err = a.PublishCountSummaryProjection(ctx, "summary_values_v1", "summary_fields_v1", projection); err != nil {
		t.Fatal(err)
	}
	loaded, err := a.CountSummaryProjection(ctx, "tenant")
	if err != nil || loaded.ValuesTable != "summary_values_v1" || loaded.FieldsTable != "summary_fields_v1" ||
		!loaded.Projection.Covers(sources) {
		t.Fatal(loaded, err)
	}
	cut, err := a.CaptureCountSummaryProjectionCut(ctx, "tenant", func(_ context.Context, table string) (TableSnapshot, error) {
		switch table {
		case "summary_values_v1":
			return TableSnapshot{TableUUID: projection.Values.TableUUID, SnapshotID: 91,
				MetadataLocation: "s3://count-summary/values/v1.metadata.json"}, nil
		case "summary_fields_v1":
			return TableSnapshot{TableUUID: projection.Fields.TableUUID, SnapshotID: 92,
				MetadataLocation: "s3://count-summary/fields/v1.metadata.json"}, nil
		default:
			return TableSnapshot{}, ErrEvidence
		}
	})
	if err != nil || !cut.Valid() || cut.Values.SnapshotID != 41 || cut.Fields.SnapshotID != 42 {
		t.Fatal("capture exact count-summary pair", cut, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET derived_snapshot='99',derived_content_revision='99'
WHERE namespace=$1 AND scope=(SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND tenant='tenant' ORDER BY collection LIMIT 1)`, a.namespace); err != nil {
		t.Fatal(err)
	}
	used := false
	if err = a.UseCountSummaryProjectionCut(ctx, cut, func(_ context.Context, values, fields TableSnapshot) error {
		used = values.SnapshotID == 41 && fields.SnapshotID == 42
		return nil
	}); err != nil || !used {
		t.Fatal("captured count summary lost protection after source rollover", err)
	}
	if err = a.ReleaseCountSummaryProjectionCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	if err = a.UseCountSummaryProjectionCut(ctx, cut, func(context.Context, TableSnapshot, TableSnapshot) error { return nil }); !errors.Is(err, ErrQueryCut) {
		t.Fatalf("released count summary admitted a new read: %v", err)
	}
	if _, err = a.CountSummaryProjection(ctx, "tenant"); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatalf("stale count summary remained visible: %v", err)
	}
	if err = a.PublishCountSummaryProjection(ctx, "summary_values_v1", "summary_fields_v1", projection); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale count summary republished: %v", err)
	}
}
