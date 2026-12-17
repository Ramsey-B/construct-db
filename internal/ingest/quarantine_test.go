package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestQuarantineRowKeepsTheDigestNotTheBody(t *testing.T) {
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
	namespace := fmt.Sprintf("ingestq%d", time.Now().UnixNano())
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
			`DELETE FROM lake_ingest.quarantine WHERE namespace=$1`,
			`DELETE FROM lake_ingest.checkpoints WHERE namespace=$1`,
			`DELETE FROM lake_ingest.tokens WHERE namespace=$1`,
		} {
			if _, err := db.ExecContext(clean, query, namespace); err != nil {
				t.Error(err)
			}
		}
	})

	body := []byte(`{"note":"SECRET-BODY-SENTINEL"}`)
	objects := &memObjects{}
	records := &memRecords{}
	store := &memStore{}
	result, err := Apply(ctx, staticAdapter{messages: []Message{
		{Record: &Record{Partition: "devices", Data: body}},
		{Record: &Record{Partition: "devices", Data: json.RawMessage(`{"id":"ok","n":1}`)}},
		{Checkpoint: &Checkpoint{Partition: "devices", State: `{"next":"done"}`}},
	}}, ReadRequest{Partition: "devices"}, spec, records, &memTokens{}, store, progress.Quarantine(objects))
	if err != nil {
		t.Fatal(err)
	}
	if result.Written != 1 || result.Quarantined != 1 || !store.have {
		t.Fatalf("result %+v checkpoint %v", result, store.have)
	}

	reopened, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	var reason, digest, objectKey, recordKey string
	var size int64
	err = reopened.QueryRowContext(ctx, `SELECT record_key, digest, reason, size, object_key FROM lake_ingest.quarantine WHERE namespace=$1`, namespace).Scan(&recordKey, &digest, &reason, &size, &objectKey)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	if recordKey != "digest:"+hex.EncodeToString(sum[:]) || digest != hex.EncodeToString(sum[:]) || reason != reasonNoID || size != int64(len(body)) {
		t.Fatalf("row %s %s %s %d", recordKey, digest, reason, size)
	}
	if string(objects.bodies[objectKey]) != string(body) || strings.Contains(objectKey, "SECRET-BODY-SENTINEL") {
		t.Fatal("object key or body was not the stored record")
	}
	rows, err := reopened.QueryContext(ctx, `SELECT data_type FROM information_schema.columns WHERE table_schema='lake_ingest' AND table_name='quarantine'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		if err = rows.Scan(&kind); err != nil {
			t.Fatal(err)
		}
		if kind == "bytea" {
			t.Fatal("quarantine table stores a body")
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}

	objects.fail = fmt.Errorf("bucket unavailable %s", body)
	if err = progress.Quarantine(objects).Put(ctx, Defect{Partition: "devices", Reason: reasonNoID, Body: body}); err == nil || strings.Contains(err.Error(), "SECRET-BODY-SENTINEL") {
		t.Fatal(err)
	}
	var n int
	if err = reopened.QueryRowContext(ctx, `SELECT count(*) FROM lake_ingest.quarantine WHERE namespace=$1`, namespace).Scan(&n); err != nil || n != 1 {
		t.Fatalf("rows %d err %v", n, err)
	}
}
