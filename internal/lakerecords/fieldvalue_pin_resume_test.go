package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Control-plane fault injection only: this issues no field-coverage capability
// and executes no bucket query. The live publication fixture exercises workers.
func TestFieldValueArtifactPinResume(t *testing.T) {
	dsn := os.Getenv("FIELD_VALUE_PIN_TEST_DSN")
	if dsn == "" {
		t.Skip("explicit local control database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, mode := range []string{"legacy", "declared", "mismatch", "missing", "invalid"} {
		t.Run(mode, func(t *testing.T) {
			a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("fvpin_%s_%d", mode, time.Now().UnixNano())}
			if err := a.Init(ctx); err != nil {
				t.Fatal(err)
			}
			c := jsonprofile.Collection{TenantID: "test", CollectionID: "records"}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,attempt,lease_until) VALUES($1,$2,1,clock_timestamp()+interval '1 minute')`, a.namespace, scopeKey(c)); err != nil {
				t.Fatal(err)
			}
			loads := 0
			snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/source/metadata/one.metadata.json"}
			r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { loads++; return snapshot, nil }, QueryReaderOptions{ProtectCuts: true})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			work := fieldValueWork{Collection: c, Scope: scopeKey(c), Generation: 1, Attempt: 1, Backfill: true}
			job, _, err := a.openFieldValueJob(ctx, r, work, "occurrences_v4")
			if err != nil {
				t.Fatal(err)
			}
			location := "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/1-1111111111111111-2222222222222222.parquet"
			pinLocation := location
			if mode == "invalid" {
				pinLocation = "not-an-artifact"
			}
			if _, err := db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET artifact_location=$2 WHERE namespace=$1`, a.namespace, pinLocation); err != nil {
				t.Fatal(err)
			}
			wire, _ := json.Marshal(job)
			var stored map[string]any
			if err := json.Unmarshal(wire, &stored); err != nil {
				t.Fatal(err)
			}
			if mode == "declared" || mode == "mismatch" {
				stored["artifact_location"] = location
				if mode == "mismatch" {
					stored["artifact_location"] = "s3://other/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/1-1111111111111111-2222222222222222.parquet"
				}
			}
			wire, _ = json.Marshal(stored)
			if _, err := db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET job=$2,job_checksum=$3 WHERE namespace=$1`, a.namespace, wire, hashString(string(wire))); err != nil {
				t.Fatal(err)
			}
			if mode == "missing" {
				if _, err := db.ExecContext(ctx, `DELETE FROM lake_admission.query_pins WHERE namespace=$1`, a.namespace); err != nil {
					t.Fatal(err)
				}
			}
			snapshot.SnapshotID = 2 // Resume must never recapture latest.
			_, cut, err := a.openFieldValueJob(ctx, r, work, "occurrences_v4")
			if mode == "mismatch" || mode == "missing" || mode == "invalid" {
				if !errors.Is(err, ErrEvidence) || loads != 1 {
					t.Fatal("damaged retained pin accepted/recaptured", err, loads)
				}
				return
			}
			if err != nil || loads != 1 || cutArtifactLocation(cut, c.CollectionID) != location || cut.tables[c.CollectionID].SnapshotID != 1 {
				t.Fatal("checkpoint lost retained artifact", err, loads, cutArtifactLocation(cut, c.CollectionID))
			}
			use, err := r.beginCutExecution(ctx, cut)
			if err != nil {
				t.Fatal("retained pin cannot execute", err)
			}
			if err := r.finishCutExecution(cut, use); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRowContext(ctx, `SELECT job FROM lake_admission.field_value_work WHERE namespace=$1`, a.namespace).Scan(&wire); err != nil || json.Unmarshal(wire, &stored) != nil || stored["artifact_location"] != location {
				t.Fatal("recovered binding was not persisted", err)
			}
		})
	}
}
