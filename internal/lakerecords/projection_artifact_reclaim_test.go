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

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func projectionArtifactPG(t *testing.T) (*sql.DB, context.Context, context.CancelFunc) {
	t.Helper()
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	dsn := os.Getenv("LAKE_TEST_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, ctx, cancel
}

func TestProjectionArtifactReplacementLifecycle(t *testing.T) {
	for _, version := range []string{queryspec.ScalarArtifactVersion, queryspec.TypedArtifactVersion} {
		t.Run(version, func(t *testing.T) { testProjectionArtifactReplacementLifecycle(t, version) })
	}
}

func testProjectionArtifactReplacementLifecycle(t *testing.T, version string) {
	t.Helper()
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	namespace := fmt.Sprintf("projection-replace-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "records"}
	layout := []scalarProjection{{Alias: "p_0001", Path: []string{"id"}, Type: "string"}}
	if version == queryspec.TypedArtifactVersion {
		layout = []scalarProjection{subtreeLayout(t)}
	}
	current := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://bucket/table/metadata/v1.metadata.json", SnapshotID: 1, projections: layout}
	a := &Admission{control: db, namespace: namespace}
	a.store = &Store{load: func(context.Context, string) (TableSnapshot, error) { return current, nil }}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_work(namespace,scope,requested,attempt,lease_until) VALUES($1,$2,1,1,'infinity')`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	hash := queryspec.ArtifactLayoutHash(version, layout)
	first := projectionArtifact{Version: version, TableUUID: current.TableUUID, SnapshotID: 1, Location: "s3://bucket/table/jsonstorage-projection-artifacts/" + version + "/1-" + hash[:16] + "-1111111111111111.parquet", LayoutHash: hash, RowCount: 10}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,$6,$7,1,'building')`, namespace, scope, first.Location, first.Version, first.TableUUID, first.SnapshotID, first.LayoutHash); err != nil {
		t.Fatal(err)
	}
	if err := a.finishProjectionArtifact(ctx, projectionArtifactWork{Collection: c, Scope: scope, Version: 1, Attempt: 1}, first, nil); err != nil {
		t.Fatal(err)
	}
	current.SnapshotID = 2
	current.MetadataLocation = "s3://bucket/table/metadata/v2.metadata.json"
	second := projectionArtifact{Version: version, TableUUID: current.TableUUID, SnapshotID: 2, Location: "s3://bucket/table/jsonstorage-projection-artifacts/" + version + "/2-" + hash[:16] + "-2222222222222222.parquet", LayoutHash: hash, RowCount: 11}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=2,attempt=2,lease_until='infinity' WHERE namespace=$1 AND scope=$2`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,$6,$7,2,'building')`, namespace, scope, second.Location, second.Version, second.TableUUID, second.SnapshotID, second.LayoutHash); err != nil {
		t.Fatal(err)
	}
	if err := a.finishProjectionArtifact(ctx, projectionArtifactWork{Collection: c, Scope: scope, Version: 2, Attempt: 2}, second, nil); err != nil {
		t.Fatal(err)
	}
	var firstState, secondState, descriptor string
	if err := db.QueryRowContext(ctx, `SELECT
 (SELECT state FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2),
 (SELECT state FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$3),
 (SELECT location FROM lake_admission.projection_artifacts WHERE namespace=$1 AND scope=$4)`, namespace, first.Location, second.Location, scope).Scan(&firstState, &secondState, &descriptor); err != nil {
		t.Fatal(err)
	}
	if firstState != "reclaim" || secondState != "current" || descriptor != second.Location {
		t.Fatal("replacement state is not atomic", firstState, secondState, descriptor)
	}
	third := projectionArtifact{Version: version, TableUUID: current.TableUUID, SnapshotID: 2, Location: "s3://bucket/table/jsonstorage-projection-artifacts/" + version + "/2-" + hash[:16] + "-3333333333333333.parquet", LayoutHash: hash, RowCount: 0}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=3,attempt=3,lease_until='infinity' WHERE namespace=$1 AND scope=$2`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES($1,$2,$3,$4,$5,$6,$7,3,'building')`, namespace, scope, third.Location, third.Version, third.TableUUID, third.SnapshotID, third.LayoutHash); err != nil {
		t.Fatal(err)
	}
	want := errors.New("copy failed")
	if err := a.finishProjectionArtifact(ctx, projectionArtifactWork{Collection: c, Scope: scope, Version: 3, Attempt: 3}, third, want); !errors.Is(err, want) {
		t.Fatal(err)
	}
	var state string
	if err := db.QueryRowContext(ctx, `SELECT state FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, namespace, third.Location).Scan(&state); err != nil || state != "reclaim" {
		t.Fatal("failed build was not retained for exact cleanup", state, err)
	}
}

func TestProjectionArtifactReclamationRoutesWorkerCapabilities(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	namespace := fmt.Sprintf("projection-routing-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "records"}
	a := &Admission{control: db, namespace: namespace, store: &Store{}}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	scope := scopeKey(c)
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects
(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state,native_binding,ready_at)
VALUES($1,$2,'native',$3,'00000000-0000-0000-0000-000000000001',1,$4,1,'reclaim','{}',clock_timestamp()-interval '2 seconds'),
($1,$2,'plain',$3,'00000000-0000-0000-0000-000000000001',2,$4,1,'reclaim',NULL,clock_timestamp()-interval '1 second')`, namespace, scope, projectionArtifactVersion, fmt.Sprintf("%064d", 0)); err != nil {
		t.Fatal(err)
	}
	claim, found, err := a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !found || claim.Location != "plain" || claim.Native {
		t.Fatal("native work starved plain cleanup", claim, found, err)
	}
	if err = a.finishProjectionArtifactReclaim(ctx, claim, nil); err != nil {
		t.Fatal(err)
	}
	deleter := &projectionLifecycleDeleter{}
	for i := 0; i < 3; i++ {
		if worked, err := a.ProjectionArtifactReclamationStep(ctx, deleter); worked || err != nil {
			t.Fatal(worked, err)
		}
	}
	var attempt int64
	if err = db.QueryRowContext(ctx, `SELECT attempt FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location='native'`, namespace).Scan(&attempt); err != nil || attempt != 0 || len(deleter.calls) != 0 {
		t.Fatal("plain cleaner touched native work", attempt, err)
	}
	claim, found, err = a.claimProjectionArtifactReclaim(ctx, true)
	if err != nil || !found || claim.Location != "native" || !claim.Native {
		t.Fatal("qualified worker cannot claim native work", claim, found, err)
	}
	if err = a.finishProjectionArtifactReclaim(ctx, claim, nil); err == nil {
		t.Fatal("routing bypassed native retirement checkpoint")
	}
}

func TestProjectionArtifactReclamationHonorsQueryPins(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	namespace := fmt.Sprintf("projection-reclaim-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "records"}
	a := &Admission{control: db, namespace: namespace, store: &Store{}}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	scope := scopeKey(c)
	current := "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/2-0123456789abcdef-2222222222222222.parquet"
	old := "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/1-0123456789abcdef-1111111111111111.parquet"
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.query_scopes(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	hash := fmt.Sprintf("%064d", 0)
	uuid := "00000000-0000-0000-0000-000000000001"
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifacts(namespace,scope,version,table_uuid,snapshot_id,location,layout_hash,row_count) VALUES($1,$2,$3,$4,2,$5,$6,1)`, namespace, scope, projectionArtifactVersion, uuid, current, hash); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES
 ($1,$2,$3,$5,$6,2,$7,2,'current'),($1,$2,$4,$5,$6,1,$7,1,'reclaim')`, namespace, scope, current, old, projectionArtifactVersion, uuid, hash); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.query_pins(namespace,scope,token) VALUES($1,$2,'capture')`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || found {
		t.Fatal("unfinished capture did not protect artifact", found, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET snapshot='{}' WHERE namespace=$1 AND scope=$2`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || found {
		t.Fatal("legacy/fallback pin did not conservatively protect scope", found, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET snapshot='{}',artifact_location=$3 WHERE namespace=$1 AND scope=$2`, namespace, scope, old); err != nil {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || found {
		t.Fatal("live finalized pin did not protect artifact", found, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1 AND scope=$2`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.query_uses(namespace,scope,token,execution) VALUES($1,$2,'capture','execution')`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || found {
		t.Fatal("in-flight execution did not protect artifact", found, err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND scope=$2`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	claimed, found, err := a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !found || claimed.Location != old || claimed.Attempt != 1 {
		t.Fatal("released artifact not claimed", found, claimed, err)
	}
	if err := a.finishProjectionArtifactReclaim(ctx, claimed, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='reclaim',ready_at=clock_timestamp(),lease_until='-infinity' WHERE namespace=$1 AND location=$2`, namespace, current); err != nil {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || found {
		t.Fatal("current descriptor became reclaimable", found, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET state='current' WHERE namespace=$1 AND location=$2`, namespace, current); err != nil {
		t.Fatal(err)
	}
	orphan := "s3://bucket/table/jsonstorage-projection-artifacts/scalar-projection-artifact-v1/3-0123456789abcdef-3333333333333333.parquet"
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state)
VALUES($1,$2,$3,$4,$5,3,$6,3,'reclaim')`, namespace, scope, orphan, projectionArtifactVersion, uuid, hash); err != nil {
		t.Fatal(err)
	}
	firstClaim, found, err := a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !found || firstClaim.Location != orphan || firstClaim.Attempt != 1 {
		t.Fatal(firstClaim, found, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET lease_until='-infinity' WHERE namespace=$1 AND location=$2`, namespace, orphan); err != nil {
		t.Fatal(err)
	}
	retryClaim, found, err := a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !found || retryClaim.Location != orphan || retryClaim.Attempt != 2 {
		t.Fatal(retryClaim, found, err)
	}
	if err := a.finishProjectionArtifactReclaim(ctx, firstClaim, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("stale delete checkpoint was accepted", err)
	}
	if err := a.finishProjectionArtifactReclaim(ctx, retryClaim, nil); err != nil {
		t.Fatal("idempotent delete retry did not checkpoint", err)
	}
}

// A reader may start before the prepared files exist and then adopt them on
// replay. Keep the matching root and its reused child across other retirements.
func TestSavedCursorProtectsOnlyReachableProjections(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("projection-cursor-%d", time.Now().UnixNano()), store: &Store{}}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "records"}
	scope := scopeKey(c)
	snap := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://bucket/table/metadata/12.metadata.json", SnapshotID: 12, SchemaSnapshotID: 10}
	wire, _ := json.Marshal(snap)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, append([]any{a.namespace, scope}, args...)...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'tenant','records')`)
	exec(`INSERT INTO lake_admission.query_scopes(namespace,scope,tenant,collection) VALUES($1,$2,'tenant','records')`)
	exec(`INSERT INTO lake_admission.query_pins(namespace,scope,token,snapshot) VALUES($1,$2,'pin',$3::jsonb)`, string(wire))
	exec(`INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state) VALUES
 ($1,$2,'same',$3,$4,12,$5,1,'reclaim'),($1,$2,'child',$3,$4,9,$5,1,'reclaim'),($1,$2,'unrelated',$3,$4,10,$5,1,'reclaim')`, projectionArtifactVersion, snap.TableUUID, fmt.Sprintf("%064d", 0))
	exec(`INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location)
SELECT namespace,'same',1,'u','v','child' FROM lake_admission.collections WHERE namespace=$1 AND scope=$2`)
	blocked := func() {
		t.Helper()
		if claim, ok, err := a.claimProjectionArtifactReclaim(ctx, false); err != nil || ok {
			t.Fatal("unsafe claim", claim, err)
		}
	}
	blocked() // A finalized pin alone is insufficient to narrow protection.
	api := CollectionAPI{admission: a}
	cut := QueryCut{tenant: c.TenantID, pin: "pin", tables: map[string]TableSnapshot{c.CollectionID: snap}}
	if _, err := api.saveRecordCursor(ctx, c, collectionapi.Query{}, QueryCatalog{}, collectionapi.Result{}, cut); err != nil {
		t.Fatal(err)
	}
	var bound int64
	if err := db.QueryRowContext(ctx, `SELECT cursor_snapshot_id FROM lake_admission.query_pins WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&bound); err != nil || bound != snap.SnapshotID {
		t.Fatal("cursor missing physical snapshot binding", bound, err)
	}
	exec(`UPDATE lake_admission.query_pins SET cursor_snapshot_id=11 WHERE namespace=$1 AND scope=$2`)
	blocked()
	exec(`UPDATE lake_admission.query_pins SET cursor_snapshot_id=12 WHERE namespace=$1 AND scope=$2`)
	exec(`INSERT INTO lake_admission.query_uses(namespace,scope,token,execution) VALUES($1,$2,'pin','reader')`)
	blocked()
	exec(`DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND scope=$2`)
	claim, ok, err := a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !ok || claim.Location != "unrelated" {
		t.Fatal("unrelated snapshot blocked", claim, err)
	}
	if err := a.finishProjectionArtifactReclaim(ctx, claim, nil); err != nil {
		t.Fatal(err)
	}
	blocked()
	exec(`INSERT INTO lake_admission.query_uses(namespace,scope,token,execution) VALUES($1,$2,'pin','reader')`)
	exec(`UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1 AND scope=$2`)
	blocked()
	exec(`DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND scope=$2`)
	for _, want := range []string{"same", "child"} {
		claim, ok, err := a.claimProjectionArtifactReclaim(ctx, false)
		if err != nil || !ok || claim.Location != want {
			t.Fatal("retirement order", want, claim, err)
		}
		if err := a.finishProjectionArtifactReclaim(ctx, claim, nil); err != nil {
			t.Fatal(err)
		}
	}
}
