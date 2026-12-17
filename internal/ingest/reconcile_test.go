package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestReconciliationDeletesOnlyAnOldMissingRecord(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{}
	records := &memRecords{}
	tokens := &memTokens{}
	adapter := &stagedAdapter{stages: [][]Message{
		fullPage("devices", 5, "a", "b", "c", "d", "e"),
		fullPage("other", 1, "shared"),
		fullPage("devices", 4, "a", "b", "c", "d"),
	}}
	for i := 0; i < 3; i++ {
		if _, err := Apply(context.Background(), adapter, ReadRequest{Partition: partitionOf(i)}, spec, records, tokens, book, nil); err != nil {
			t.Fatal(err)
		}
	}
	if body, ok := records.recs["e"]; !ok || len(body) != 0 || len(records.recs["shared"]) == 0 || len(records.recs["a"]) == 0 {
		t.Fatalf("records %#v", records.recs)
	}
	if _, ok := book.owned["e"]; ok {
		t.Fatal("missing record is still owned")
	}
	if own := book.owned["shared"]; own.partition != "other" {
		t.Fatalf("other partition lost ownership: %+v", own)
	}
}

func TestAWriteDuringTheListingIsKept(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{}
	records := &memRecords{}
	tokens := &memTokens{}
	adapter := &stagedAdapter{stages: [][]Message{
		fullPage("devices", 2, "a", "b"),
		{
			{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
			{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Restart: true}},
		},
	}}
	for i := 0; i < 2; i++ {
		if _, err := Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, book, nil); err != nil {
			t.Fatal(err)
		}
	}
	own := book.owned["b"]
	own.touched = book.row.StartedAt.Add(time.Millisecond)
	book.owned["b"] = own
	total := int64(1)
	result, err := Apply(context.Background(), staticAdapter{messages: []Message{
		{PartitionComplete: &PartitionComplete{Partition: "devices", FullListing: true, SourceTotal: &total}},
	}}, ReadRequest{Partition: "devices"}, spec, records, tokens, book, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Reconciled != 0 || len(records.recs["b"]) == 0 || book.owned["b"].partition != "devices" {
		t.Fatalf("result %+v owned %+v", result, book.owned["b"])
	}
}

func TestMassDeletionIsHeldAndAMismatchDeletesNothing(t *testing.T) {
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	book := &memBook{}
	records := &memRecords{}
	tokens := &memTokens{}
	adapter := &stagedAdapter{stages: [][]Message{
		fullPage("devices", 2, "a", "b"),
		fullPage("devices", 1, "a"),
	}}
	var result Result
	var err error
	for i := 0; i < 2; i++ {
		result, err = Apply(context.Background(), adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, book, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if result.Reconciled != 0 || result.Held != 1 || result.Incident != incidentMass || len(records.recs["b"]) == 0 {
		t.Fatalf("result %+v b %q", result, records.recs["b"])
	}

	mismatch := &memBook{}
	kept := &memRecords{}
	again := &memTokens{}
	source := int64(2)
	pages := &stagedAdapter{stages: [][]Message{
		fullPage("devices", 2, "a", "b"),
		{
			{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"a"}`)}},
			{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":""}`, Restart: true}},
			{PartitionComplete: &PartitionComplete{Partition: "devices", FullListing: true, SourceTotal: &source}},
		},
	}}
	for i := 0; i < 2; i++ {
		result, err = Apply(context.Background(), pages, ReadRequest{Partition: "devices"}, spec, kept, again, mismatch, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if result.Reconciled != 0 || result.Incident != incidentMismatch || len(kept.recs["b"]) == 0 {
		t.Fatalf("mismatch %+v b %q", result, kept.recs["b"])
	}
}

func TestReconcileDeletesTheMissingRow(t *testing.T) {
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		t.Skip("disposable ingest control DSN required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	if err = db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	namespace := fmt.Sprintf("ingestr%d", time.Now().UnixNano())
	spec := Spec{IntegrationID: "intune", TenantID: "contoso", CollectionID: "devices", IDField: "id"}
	progress, err := NewProgress(db, namespace, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = progress.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, query := range []string{
			`DELETE FROM lake_ingest.incidents WHERE namespace=$1`,
			`DELETE FROM lake_ingest.owned WHERE namespace=$1`,
			`DELETE FROM lake_ingest.seen WHERE namespace=$1`,
			`DELETE FROM lake_ingest.listings WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_ingest.tokens WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})
	records := &memRecords{}
	tokens := &memTokens{}
	adapter := &stagedAdapter{stages: [][]Message{
		fullPage("devices", 5, "a", "b", "c", "d", "e"),
		fullPage("devices", 4, "a", "b", "c", "d"),
	}}
	var result Result
	for i := 0; i < 2; i++ {
		if i == 1 {
			time.Sleep(20 * time.Millisecond)
		}
		result, err = Apply(ctx, adapter, ReadRequest{Partition: "devices"}, spec, records, tokens, progress.Cursor(), nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	if result.Reconciled != 1 || result.Incident != "" || len(records.recs["e"]) != 0 {
		t.Fatalf("result %+v e %q", result, records.recs["e"])
	}
	var left, incidents int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_ingest.owned WHERE namespace=$1 AND record_id='e'`, namespace).Scan(&left); err != nil || left != 0 {
		t.Fatalf("owned e %d err %v", left, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_ingest.incidents WHERE namespace=$1`, namespace).Scan(&incidents); err != nil || incidents != 0 {
		t.Fatalf("incidents %d err %v", incidents, err)
	}
}

func fullPage(partition string, total int64, ids ...string) []Message {
	msgs := make([]Message, 0, len(ids)+2)
	for _, id := range ids {
		msgs = append(msgs, Message{Record: &Record{Partition: partition, Data: json.RawMessage(fmt.Sprintf(`{"id":%q}`, id))}})
	}
	source := total
	msgs = append(msgs,
		Message{Checkpoint: &Checkpoint{Partition: partition, State: `{"next":""}`, Restart: true}},
		Message{PartitionComplete: &PartitionComplete{Partition: partition, FullListing: true, SourceTotal: &source}},
	)
	return msgs
}

func partitionOf(stage int) string {
	if stage == 1 {
		return "other"
	}
	return "devices"
}
