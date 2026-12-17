package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"

	"jsonstorage/internal/jsonprofile"
)

func TestPrepareBulkImportPartitionsAndKeepsLatest(t *testing.T) {
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	inputs := []BulkInput{
		{RecordID: "z", Revision: 1, OperationID: "z/1", Raw: []byte(`{"value":"old"}`)},
		{RecordID: "a", Revision: 1, OperationID: "a/1", Raw: []byte(`{"value":"a"}`)},
		{RecordID: "z", Revision: 2, OperationID: "z/2", Raw: []byte(`{"value":"new"}`)},
		{RecordID: "m", Revision: 7, OperationID: "m/7", Deleted: true},
		// A byte-identical replay at the same revision is one current row.
		{RecordID: "a", Revision: 1, OperationID: "a/1", Raw: []byte(`{"value":"a"}`)},
	}
	dir := filepath.Join(t.TempDir(), "plan")
	plan, err := PrepareBulkImport(context.Background(), dir, collection, sliceBulkSource(inputs), BulkPlanOptions{Partitions: 4, MaxPartitionBytes: 1 << 20, Segment: BulkSegmentOptions{BatchRows: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Version != bulkPlanVersion || plan.InputRows != 5 || plan.LiveRows != 3 || plan.SupersededRows != 2 || len(plan.Segments) == 0 || len(plan.Segments) > 3 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	manifestBytes, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var persisted BulkPlan
	if json.Unmarshal(manifestBytes, &persisted) != nil || persisted.InputRows != plan.InputRows || persisted.LiveRows != plan.LiveRows {
		t.Fatal("manifest is not a complete plan commit marker")
	}
	for _, segment := range plan.Segments {
		if filepath.Base(segment.Path) != segment.Path {
			t.Fatal("manifest segment path is not portable and relative")
		}
		if _, err := os.Stat(filepath.Join(dir, segment.Path)); err != nil {
			t.Fatal(err)
		}
	}
	verification, err := VerifyBulkPlanDeep(context.Background(), dir)
	if err != nil || verification.Rows != 3 || verification.liveRows != 2 || verification.Segments != len(plan.Segments) {
		t.Fatalf("deep verification failed: %+v %v", verification, err)
	}

	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT record_id,revision,deleted,decode(raw_bytes) FROM read_parquet(?) ORDER BY record_id`, filepath.Join(dir, "*.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type current struct {
		id       string
		revision int64
		deleted  bool
		raw      string
	}
	var got []current
	for rows.Next() {
		var row current
		if err := rows.Scan(&row.id, &row.revision, &row.deleted, &row.raw); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if len(got) != 3 || got[0] != (current{"a", 1, false, `{"value":"a"}`}) || got[1] != (current{"m", 7, true, ""}) || got[2] != (current{"z", 2, false, `{"value":"new"}`}) {
		t.Fatalf("wrong current rows: %+v", got)
	}
}

func TestPrepareBulkImportLargeRecord(t *testing.T) {
	raw := []byte(`{"label":"` + strings.Repeat("x", 9<<20) + `","end":17}`)
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "large"}
	dir := filepath.Join(t.TempDir(), "plan")
	plan, err := PrepareBulkImport(context.Background(), dir, c, sliceBulkSource([]BulkInput{
		{RecordID: "one", OperationID: "first", Revision: 1, Raw: raw},
	}), BulkPlanOptions{Partitions: 1})
	if err != nil || plan.InputRawBytes != int64(len(raw)) || plan.LiveRows != 1 {
		t.Fatal("large record did not survive the bulk spool", plan.LiveRows, plan.InputRawBytes, err)
	}
	result, err := VerifyBulkPlanDeep(context.Background(), dir)
	if err != nil || result.Rows != 1 {
		t.Fatal("large raw record failed Parquet verification", result.Rows, err)
	}
}

func TestPrepareBulkImportRejectsConflictsAndBudgetsAtomically(t *testing.T) {
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	for _, tc := range []struct {
		name   string
		inputs []BulkInput
		budget int64
	}{
		{"same_revision_conflict", []BulkInput{
			{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{"v":1}`)},
			{RecordID: "a", Revision: 1, OperationID: "two", Raw: []byte(`{"v":2}`)},
		}, 1 << 20},
		{"decreasing_revision", []BulkInput{
			{RecordID: "a", Revision: 2, OperationID: "two", Raw: []byte(`{"v":2}`)},
			{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{"v":1}`)},
		}, 1 << 20},
		{"partition_budget", []BulkInput{
			{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{"v":"` + strings.Repeat("a", 600<<10) + `"}`)},
			{RecordID: "b", Revision: 1, OperationID: "two", Raw: []byte(`{"v":"` + strings.Repeat("b", 600<<10) + `"}`)},
		}, 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "failed-plan")
			_, err := PrepareBulkImport(context.Background(), dir, collection, sliceBulkSource(tc.inputs), BulkPlanOptions{Partitions: 1, MaxPartitionBytes: tc.budget})
			if err == nil {
				t.Fatal("invalid plan succeeded")
			}
			if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("failed plan became visible: %v", statErr)
			}
		})
	}
}

func TestPrepareBulkImportRequiresNewDestination(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "owned")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "owner")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := PrepareBulkImport(context.Background(), dir, jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}, sliceBulkSource([]BulkInput{{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{}`)}}), BulkPlanOptions{})
	if err == nil {
		t.Fatal("existing output directory accepted")
	}
	if data, readErr := os.ReadFile(marker); readErr != nil || string(data) != "keep" {
		t.Fatal("preexisting output directory was modified")
	}
}
