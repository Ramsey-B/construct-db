package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

func TestFieldValueSessionsBelongToWorkerLoops(t *testing.T) {
	lake := &FieldValueLake{open: func(context.Context) (*sql.DB, error) { return sql.Open("duckdb", "") }}
	w := &FieldValueWorker{writer: lake}
	a, sa := w.publicationSessionWorker()
	b, sb := w.publicationSessionWorker()
	defer sa.close()
	defer sb.close()
	if a == w || b == w || a == b || sa == sb || lake.sessions != nil {
		t.Fatal("session leaked onto shared adapter")
	}
	left := a.writer.(*FieldValueLake)
	right := b.writer.(*FieldValueLake)
	db, release, err := left.mutationDB(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	again, release, err := left.mutationDB(context.Background())
	if err != nil || db != again {
		t.Fatal("successful lease did not retain engine", err)
	}
	release()
	other, release, err := right.mutationDB(context.Background())
	if err != nil || db == other {
		t.Fatal("independent loops shared an engine", err)
	}
	release()
	sa.close()
	if err = db.Ping(); err == nil {
		t.Fatal("failed-turn/exit cleanup retained its connection")
	}
	reopened, release, err := left.mutationDB(context.Background())
	if err != nil || reopened == db {
		t.Fatal("failed-turn recovery reused the old engine", err)
	}
	release()
}

func TestFieldValueSessionSeesExternalBucketCommits(t *testing.T) {
	if os.Getenv("FIELDVALUE_SESSION_BUCKET") != "1" {
		t.Skip("explicit real-bucket writer reuse and external-commit regression")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	table := fmt.Sprintf("session_%d", time.Now().UnixNano())
	open := func(ctx context.Context) (*sql.DB, error) {
		db, err := completeQueryWriterOpen(ctx)
		if err == nil {
			_, err = db.ExecContext(ctx, "SET iceberg_use_metadata_log=false; SET httpfs_connection_caching=true")
		}
		if err != nil && db != nil {
			db.Close()
		}
		return db, err
	}
	lake, err := NewFieldValueLake(open, "lake", "fieldvalue", table, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err = lake.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	worker, sessions := (&FieldValueWorker{writer: lake}).publicationSessionWorker()
	defer sessions.close()
	owned := worker.writer.(*FieldValueLake)
	opens := 0
	owned.open = func(ctx context.Context) (*sql.DB, error) { opens++; return open(ctx) }
	scope := fieldvalue.Scope{Tenant: "session-test", Namespace: "trino_application", Collection: table}
	source := fieldvalue.SourceCut{TableUUID: "raw-source", Snapshot: "1"}
	extractor := fieldvalue.Extractor{DigestKeyID: "test", DigestKey: []byte("0123456789abcdef0123456789abcdef")}
	makeBatch := func(id string, revision int64, deleted bool) fieldvalue.WriteBatch {
		raw := []byte(fmt.Sprintf(`{"key":"value-%d"}`, revision))
		mutation := fieldvalue.RecordMutation{RecordID: id, Revision: revision, ContentProof: hashString(string(raw)), Deleted: deleted}
		if !deleted {
			mutation.Occurrences, err = extractor.ExtractDynamic(fieldvalue.Record{Scope: scope, ID: id, Revision: revision, ContentProof: mutation.ContentProof, Source: source, JSON: raw})
			if err != nil {
				t.Fatal(err)
			}
		}
		return fieldvalue.WriteBatch{Scope: scope, Source: source, Records: []fieldvalue.RecordMutation{mutation}}
	}
	apply := func(writer *FieldValueLake, id string, revision int64, deleted bool) {
		t.Helper()
		if err := writer.Apply(ctx, makeBatch(id, revision, deleted)); err != nil {
			t.Fatal(err)
		}
	}
	apply(owned, "a", 1, false)
	// Independent engines advance the same tables between retained-engine turns.
	apply(lake, "b", 1, false)
	apply(lake, "a", 2, false)
	apply(owned, "a", 3, false)
	apply(lake, "b", 2, true)
	apply(owned, "c", 1, false)
	if opens != 1 {
		t.Fatal("worker discarded a successful engine", opens)
	}
	verify, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer verify.Close()
	for _, suffix := range []string{"", "_p"} {
		var count, revision int
		if err := verify.QueryRowContext(ctx, "SELECT count(*),sum(record_revision) FROM lake.fieldvalue."+table+suffix).Scan(&count, &revision); err != nil || count != 2 || revision != 4 {
			t.Fatal("reused writer lost or resurrected external commits", suffix, count, revision, err)
		}
	}
	t.Logf("retained-engine external replacement/deletion preserved; tables=%s/%s_p engine_opens=%d", table, table, opens)
}
