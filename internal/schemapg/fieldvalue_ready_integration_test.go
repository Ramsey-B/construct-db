package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/jsonprofile"
)

func TestFieldValueCoverageRevisionsRelationshipDiscoveryPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set SCHEMA_TEST_POSTGRES_DSN to an isolated test PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	namespace := fmt.Sprintf("fieldvalue-ready-%d", time.Now().UnixNano())
	repo, err := New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		cleanDB, openErr := sql.Open("pgx", dsn)
		if openErr != nil {
			t.Error(openErr)
			return
		}
		defer cleanDB.Close()
		_, _ = cleanDB.ExecContext(cleanup, `DELETE FROM json_schema.background_jobs WHERE namespace=$1`, namespace)
		_, _ = cleanDB.ExecContext(cleanup, `DELETE FROM json_schema.background_group_turns WHERE namespace=$1`, namespace)
		_, _ = cleanDB.ExecContext(cleanup, `DELETE FROM json_schema.background_kind_service WHERE namespace=$1`, namespace)
		_, _ = cleanDB.ExecContext(cleanup, `DELETE FROM json_schema.current WHERE namespace=$1`, namespace)
	})

	profiler, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}, Slice: "current", Snapshot: "source-1"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range [][]byte{[]byte(`{"owner":"user-a"}`), []byte(`{"owner":"user-b"}`)} {
		if err = profiler.Observe(raw); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = repo.ReplaceDiscovery(ctx, 0, profiler.SummaryWithExamples(), profiler.DiscoverySignatures()); err != nil {
		t.Fatal(err)
	}
	var originalID string
	if err = db.QueryRowContext(ctx, `SELECT job_id FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant='tenant' AND target='devices'
AND kind IN ('relationship_candidates','relationship_candidates_signal')`, namespace).Scan(&originalID); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE json_schema.background_jobs SET state='failed',retries=5,last_error='old dependency'
WHERE namespace=$1 AND tenant='tenant' AND job_id=$2`, namespace, originalID); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.FieldValueCoverageReady(ctx, tx, profiler.Summary().Source.Collection, fmt.Sprintf("%064x", 1)); err == nil {
		err = tx.Commit()
	} else {
		_ = tx.Rollback()
	}
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, `SELECT job_id,state,spec FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant='tenant' AND target='devices'
AND kind IN ('relationship_candidates','relationship_candidates_signal') ORDER BY created_at,job_id`, namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	states := map[string]string{}
	fieldRevision := ""
	for rows.Next() {
		var id, state string
		var raw []byte
		if err = rows.Scan(&id, &state, &raw); err != nil {
			t.Fatal(err)
		}
		states[id] = state
		var spec backgroundwork.JobSpec
		if err = json.Unmarshal(raw, &spec); err != nil {
			t.Fatal(err)
		}
		for _, input := range spec.Inputs {
			if input.Name == "field_value" {
				fieldRevision = input.Value
			}
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(states) != 2 || states[originalID] != "canceled" || fieldRevision != fmt.Sprintf("%064x", 1) {
		t.Fatalf("coverage revision did not supersede failed discovery: states=%v revision=%q", states, fieldRevision)
	}
}
