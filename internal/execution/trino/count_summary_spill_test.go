package trino

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"
)

// Re-execute the retained one-cut batch while its retired admission still
// protects that source. All outputs use new scratch names, separate from the
// durable journal and published projection.
func TestRetainedCountSummarySpill(t *testing.T) {
	path := os.Getenv("COUNT_SUMMARY_SPILL_BATCH")
	if path == "" {
		t.Skip("explicit retained batch required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	wire, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var batch struct{ Input SummaryInput }
	if err := json.Unmarshal(wire, &batch); err != nil {
		t.Fatal(err)
	}
	in := batch.Input
	if len(in.Sources) != 1 || in.Scopes == nil || in.Namespace != "trino_application" || in.Sources[0].SnapshotID != 3282839878873216029 {
		t.Fatal("expected the retained large-collection failure cut")
	}
	client, err := New("http://127.0.0.1:18080")
	if err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	table := func(prefix string) TableName { return TableName{"lake", "fieldvalue", prefix + suffix} }
	stage := SummaryStage{table("tbm_spill_"), table("tbv_spill_"), table("tbf_spill_")}
	receipt, err := StageCountSummary(ctx, client, in, stage, func(id string) error {
		t.Logf("spill_operation %s", id)
		return nil
	})
	if err != nil {
		t.Fatal("retained count batch", err)
	}
	// Success above proves the statements completed and verified both new
	// snapshots. On failure retain the private tables for diagnosis.
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		for _, output := range []TableName{stage.Fields, stage.Values, stage.Members} {
			name, _ := output.sql()
			if _, err := client.Query(cleanup, "DROP TABLE "+name); err != nil {
				t.Error("scratch cleanup", output.Table, err)
			}
		}
	}()
	t.Logf("spill_snapshots values=%d fields=%d", receipt.ValuesSnapshot, receipt.FieldsSnapshot)
	fields, _ := stage.Fields.sql()
	result, err := client.Query(ctx, "SELECT CAST(sum(memberships) AS BIGINT),CAST(sum(occurrences) AS BIGINT),CAST(sum(distinct_values) AS BIGINT) FROM "+fields)
	if err != nil || len(result.Rows) != 1 || len(result.Rows[0]) != 3 {
		t.Fatal("retained field totals unavailable", err)
	}
	vals, _ := stage.Values.sql()
	values, err := client.Query(ctx, "SELECT count(*) FROM "+vals)
	if err != nil {
		t.Fatal(err)
	}
	n, err := singleInt(values)
	var memberships, occurrences, distinct int64
	for i, target := range []*int64{&memberships, &occurrences, &distinct} {
		if decodeErr := json.Unmarshal(result.Rows[0][i], target); decodeErr != nil {
			t.Fatal(decodeErr)
		}
	}
	t.Logf("spill_totals memberships=%d occurrences=%d distinct_values=%d", memberships, occurrences, distinct)
	// The independent ordered replay of this snapshot includes scalar types
	// and known noise omitted from posting nomination.
	if err != nil || memberships != 14680064 || occurrences != 16777216 || distinct != 3670024 || distinct != n {
		t.Fatal("count output disagrees with the retained occurrence oracle", n, err)
	}
}
