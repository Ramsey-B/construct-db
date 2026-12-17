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
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestSchemaRefreshSupersedesOnceWithoutAcknowledging(t *testing.T) {
	ctx, a, c := batchingControl(t)
	scope := scopeKey(c)
	exec := func(q string) {
		t.Helper()
		if _, err := a.control.ExecContext(ctx, q, a.namespace, scope); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO lake_admission.schema_work(namespace,scope,requested,completed) VALUES($1,$2,2,1)`)
	current := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/one.metadata.json"}
	r, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { return current, nil }, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	source, err := NewSchemaSource(r)
	if err != nil {
		t.Fatal(err)
	}
	open := func(version int64) (schemacatalog.RefreshWork, *schemaSnapshot) {
		t.Helper()
		w, found, err := source.ClaimRefresh(ctx, false)
		if err != nil || !found || w.Version != version {
			t.Fatal("claim", w, found, err)
		}
		job, err := source.OpenRefresh(ctx, w)
		if err != nil {
			t.Fatal(err)
		}
		return w, job.(*schemaSnapshot)
	}
	old, job := open(2)
	use, err := r.beginCutExecution(ctx, job.cut)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.finishCutExecution(job.cut, use); err != nil {
			t.Error(err)
		}
	}()
	exec(`UPDATE lake_admission.schema_work SET requested=3 WHERE namespace=$1 AND scope=$2`)
	exec(`UPDATE lake_admission.collections SET pending=1 WHERE namespace=$1 AND scope=$2`)
	if stopped, err := job.SupersedeRefresh(ctx); stopped || err != nil {
		t.Fatal("yielded before queued writes drained", stopped, err)
	}
	exec(`UPDATE lake_admission.collections SET pending=0 WHERE namespace=$1 AND scope=$2`)
	current.SnapshotID = 2
	current.MetadataLocation = "s3://bucket/two.metadata.json"
	if stopped, err := job.SupersedeRefresh(ctx); !stopped || err != nil {
		t.Fatal("new published work did not supersede obsolete work", stopped, err)
	}
	if err := source.FinishRefresh(ctx, old, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
		t.Fatal("obsolete owner could acknowledge work", err)
	}
	var completed int64
	if err := a.control.QueryRowContext(ctx, `SELECT completed FROM lake_admission.schema_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&completed); err != nil || completed != 1 {
		t.Fatal("superseding acknowledged unfinished work", completed, err)
	}
	reservation, err := a.ReserveRetention(ctx, c, 0)
	if err != nil || len(reservation.Protected) != 1 || reservation.Protected[0].SnapshotID != 1 {
		t.Fatal("active reader lost its old cut", reservation, err)
	}
	if err = a.ReleaseRetention(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	next, newJob := open(3)
	if newJob.Identity() == job.Identity() {
		t.Fatal("next job failed to capture current source")
	}
	exec(`UPDATE lake_admission.schema_work SET requested=4 WHERE namespace=$1 AND scope=$2`)
	if stopped, err := newJob.SupersedeRefresh(ctx); stopped || err != nil {
		t.Fatal("a second yield could starve refresh", stopped, err)
	}
	if err := source.FinishRefresh(ctx, next, true, 0); err != nil {
		t.Fatal(err)
	}
	var used bool
	if err := a.control.QueryRowContext(ctx, `SELECT completed,superseded FROM lake_admission.schema_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&completed, &used); err != nil || completed != 3 || used {
		t.Fatal("completion did not replenish the one-yield budget", completed, used, err)
	}
	exec(`UPDATE lake_admission.collections SET pending=1 WHERE namespace=$1 AND scope=$2`)
	if w, found, err := source.ClaimRefresh(ctx, false); err != nil || found {
		t.Fatal("started another intermediate refresh while writes were queued", w, found, err)
	}
	exec(`UPDATE lake_admission.schema_work SET ready_at=clock_timestamp()-interval '6 seconds' WHERE namespace=$1 AND scope=$2`)
	w, _ := open(4)
	if err := source.FinishRefresh(ctx, w, true, 0); err != nil {
		t.Fatal("sustained writes starved the next refresh", err)
	}
}

// Real PostgreSQL lifecycle/fault tests; no bucket/engine/model claim here.
func TestSchemaRefreshRetentionControl(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated control database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, schemaWorkDDL); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"complete", "abandon", "legacy", "corrupt", "missing-pin"} {
		t.Run(mode, func(t *testing.T) {
			a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("refresh-%s-%d", mode, time.Now().UnixNano())}
			c := jsonprofile.Collection{TenantID: "test", CollectionID: "records"}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
				t.Fatal(err)
			}
			artifactLocation := "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/1-1111111111111111-2222222222222222.parquet"
			projections := []scalarProjection{{Alias: "p_0001", Path: []string{"owner"}, Type: "string"}}
			artifactHash := queryspec.ScalarLayoutHash(projections)
			current := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/one.metadata.json",
				projections:        projections,
				projectionArtifact: &projectionArtifact{Version: projectionArtifactVersion, TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, Location: artifactLocation, LayoutHash: artifactHash, RowCount: 1}}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_sources(namespace,scope,table_uuid,snapshot_id,version,live_rows)
VALUES($1,$2,$3,1,$4,1)`, a.namespace, scopeKey(c), current.TableUUID, mutationIdentityVersion); err != nil {
				t.Fatal(err)
			}
			// A retained legacy artifact must still have a durable owner. A fake
			// pointer alone cannot authorize capture under current protection.
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects
(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state)
VALUES($1,$2,$3,$4,$5,1,$6,1,'current')`, a.namespace, scopeKey(c), artifactLocation, projectionArtifactVersion, current.TableUUID, artifactHash); err != nil {
				t.Fatal(err)
			}
			loads := 0
			newSource := func() *SchemaSource {
				r, e := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) { loads++; return current, nil }, QueryReaderOptions{ProtectCuts: true})
				if e != nil {
					t.Fatal(e)
				}
				t.Cleanup(func() { _ = r.Close() })
				s, _ := NewSchemaSource(r)
				return s
			}
			s := newSource()
			if _, err := s.AdoptRefresh(ctx, "", 16); err != nil {
				t.Fatal(err)
			}
			w, found, err := s.ClaimRefresh(ctx, false)
			if err != nil || !found {
				t.Fatal(w, found, err)
			}
			snap, err := s.OpenRefresh(ctx, w)
			if err != nil {
				t.Fatal(err)
			}
			cut := snap.(*schemaSnapshot).cut
			use, err := s.reader.beginCutExecution(ctx, cut)
			if err != nil {
				t.Fatal(err)
			}
			if err = snap.Close(); err != nil {
				t.Fatal(err)
			}
			// New work and forced lease takeover without closing the old handle.
			if _, err = db.ExecContext(ctx, `UPDATE lake_admission.schema_work SET requested=requested+1,lease_until='-infinity' WHERE namespace=$1`, a.namespace); err != nil {
				t.Fatal(err)
			}
			current.SnapshotID = 2
			current.MetadataLocation = "s3://bucket/two.metadata.json"
			current.projections = nil
			current.projectionArtifact = nil
			if _, err = db.ExecContext(ctx, `UPDATE lake_admission.record_identity_sources SET snapshot_id=2,live_rows=2 WHERE namespace=$1`, a.namespace); err != nil {
				t.Fatal(err)
			}
			s2 := newSource()
			next, found, err := s2.ClaimRefresh(ctx, false)
			if err != nil || !found || next.Version != w.Version || next.Attempt <= w.Attempt {
				t.Fatal(next, found, err)
			}
			if _, err = s.OpenRefresh(ctx, w); !errors.Is(err, schemacatalog.ErrConflict) {
				t.Fatal("stale open", err)
			}
			if err = s.FinishRefresh(ctx, w, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
				t.Fatal("stale finish", err)
			}
			if err = s.AbandonRefresh(ctx, w); !errors.Is(err, schemacatalog.ErrConflict) {
				t.Fatal("stale abandon", err)
			}
			if _, err = s.reader.beginCutExecution(ctx, cut); !errors.Is(err, ErrQueryCut) {
				t.Fatal("stale execution", err)
			}
			if _, err = snap.(*schemaSnapshot).beginInventory(ctx, jsonprofile.DefaultLimits()); !errors.Is(err, schemacatalog.ErrConflict) {
				t.Fatal("stale inventory", err)
			}
			if mode == "corrupt" {
				if _, err = db.ExecContext(ctx, `UPDATE lake_admission.schema_work SET job_checksum='broken' WHERE namespace=$1`, a.namespace); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "missing-pin" {
				if err = s.reader.finishCutExecution(cut, use); err != nil {
					t.Fatal(err)
				}
				if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.query_pins WHERE namespace=$1`, a.namespace); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "legacy" {
				var wire []byte
				if err = db.QueryRowContext(ctx, `SELECT job FROM lake_admission.schema_work WHERE namespace=$1`, a.namespace).Scan(&wire); err != nil {
					t.Fatal(err)
				}
				var legacy map[string]any
				if json.Unmarshal(wire, &legacy) != nil {
					t.Fatal("invalid test job")
				}
				delete(legacy, "artifact_location")
				delete(legacy, "artifact")
				delete(legacy, "projections")
				delete(legacy, "live_population")
				wire, err = json.Marshal(legacy)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = db.ExecContext(ctx, `UPDATE lake_admission.schema_work SET job=$2,job_checksum=$3 WHERE namespace=$1`, a.namespace, wire, hashString(string(wire))); err != nil {
					t.Fatal(err)
				}
			}
			resumed, err := s2.OpenRefresh(ctx, next)
			if mode == "corrupt" || mode == "missing-pin" {
				if !errors.Is(err, ErrEvidence) || loads != 1 {
					t.Fatal("damaged source replaced with latest", err, loads)
				}
				if err = s2.FinishRefresh(ctx, next, true, 0); !errors.Is(err, ErrEvidence) {
					t.Fatal("damaged job acknowledged", err)
				}
				return
			}
			if err != nil || resumed.Identity() != snap.Identity() || loads != 1 {
				t.Fatal("source changed on resume", err, loads)
			}
			resumedCut := resumed.(*schemaSnapshot).cut
			population := resumed.(*schemaSnapshot).livePopulation
			if mode == "legacy" && population != nil || mode != "legacy" && (population == nil || *population != 1) {
				t.Fatal("retained schema job lost its own exact population", population)
			}
			resumedTable := resumedCut.tables[c.CollectionID]
			if mode != "legacy" && (len(resumedTable.projections) != 1 || resumedTable.projectionArtifact == nil || !validProjectionArtifact(*resumedTable.projectionArtifact, resumedTable)) {
				t.Fatal("retained refresh lost projection layout or artifact")
			}
			resumedUse, err := s2.reader.beginCutExecution(ctx, resumedCut)
			if err != nil {
				t.Fatal("retained artifact pin rejected", err)
			}
			if err = s2.reader.finishCutExecution(resumedCut, resumedUse); err != nil {
				t.Fatal(err)
			}
			if err = resumed.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "complete" {
				err = s2.FinishRefresh(ctx, next, true, 0)
			} else {
				err = s2.AbandonRefresh(ctx, next)
			}
			if err != nil {
				t.Fatal(err)
			}
			var requested, completed, pins int
			if err = db.QueryRowContext(ctx, `SELECT requested,completed FROM lake_admission.schema_work WHERE namespace=$1`, a.namespace).Scan(&requested, &completed); err != nil {
				t.Fatal(err)
			}
			want := 0
			if mode == "complete" {
				want = int(w.Version)
			}
			if requested != int(w.Version)+1 || completed != want {
				t.Fatal("new writes acknowledged", requested, completed)
			}
			if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1`, a.namespace).Scan(&pins); err != nil || pins != 1 {
				t.Fatal("active execution lost protection", pins, err)
			}
			reservation, err := a.ReserveRetention(ctx, c, 0)
			if err != nil || len(reservation.Protected) != 1 || reservation.Protected[0].SnapshotID != 1 {
				t.Fatal("retained source missing", reservation, err)
			}
			if err = a.ReleaseRetention(ctx, reservation); err != nil {
				t.Fatal(err)
			}
			if err = s.reader.finishCutExecution(cut, use); err != nil {
				t.Fatal(err)
			}
			reservation, err = a.ReserveRetention(ctx, c, reservation.Generation)
			if err != nil || len(reservation.Protected) != 0 {
				t.Fatal("completed retention leaked", reservation, err)
			}
			if err = a.ReleaseRetention(ctx, reservation); err != nil {
				t.Fatal(err)
			}
			latest, found, err := s2.ClaimRefresh(ctx, false)
			if err != nil || !found || latest.Version != int64(requested) {
				t.Fatal("new work lost", latest, found, err)
			}
			fresh, err := s2.OpenRefresh(ctx, latest)
			if err != nil || fresh.Identity() == snap.Identity() || loads != 2 {
				t.Fatal("latest not captured", err, loads)
			}
			if err = fresh.Close(); err != nil {
				t.Fatal(err)
			}
			if err = s2.AbandonRefresh(ctx, latest); err != nil {
				t.Fatal(err)
			}
		})
	}
}
