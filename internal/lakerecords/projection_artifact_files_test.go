package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestPreparedRowScope(t *testing.T) {
	db := stageTestDB(t)
	// Every combination includes a deleted and an unknown state. Exactly
	// one live record belongs to both requested identifiers.
	const rows = ` FROM (VALUES ('a'),('b'),(NULL)) t(tenant_id)
		CROSS JOIN (VALUES ('x'),('y'),(NULL)) c(collection_id)
		CROSS JOIN (VALUES (true),(false),(NULL)) d(deleted) WHERE `
	for _, s := range []TableSnapshot{
		{},
		{projectionArtifact: &projectionArtifact{FileCount: 1}},
		{projectionArtifact: &projectionArtifact{FileCount: 2}},
		{projectionArtifact: &projectionArtifact{FileCount: 2}, selectionIDs: []string{"r"}},
	} {
		var n int
		var tenant, collection string
		var deleted bool
		query := "SELECT count(*),min(tenant_id),min(collection_id),bool_or(deleted)" + rows + preparedRowScope(s, "$1", "$2")
		err := db.QueryRow(query, "b", "x").Scan(&n, &tenant, &collection, &deleted)
		if err != nil || n != 1 || tenant != "b" || collection != "x" || deleted {
			t.Fatalf("scope %s returned %d rows (%q, %q, %v): %v", query, n, tenant, collection, deleted, err)
		}
	}
}

func TestProjectionManifestPreparedExecution(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	p := subtreeLayout(t)
	snapshot, left, _ := typedArrayFixture(t, db, p, []string{`{"n":7,"a":[{"x":"yes"}]}`}, 1, "c")
	_, right, _ := typedArrayFixture(t, db, p, []string{`{"n":11,"a":[{"x":"no"}]}`}, 2, "c")
	// Separate immutable source units must still have unique parent IDs.
	if _, err := db.Exec("CREATE TEMP TABLE right_part AS SELECT * REPLACE ('b' AS record_id) FROM read_parquet(?)", right); err != nil {
		t.Fatal(err)
	}
	q := querySQL{}
	if _, err := db.Exec("UPDATE right_part SET p_0001_h="+q.typedProjectionProof(p), q.args...); err != nil {
		t.Fatal(err)
	}
	right = filepath.Join(t.TempDir(), "right.parquet")
	if _, err := db.Exec("COPY right_part TO " + bulkSQLLiteral(right) + " (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	a := *snapshot.projectionArtifact
	a.Location = filepath.Join(t.TempDir(), "manifest.parquet")
	a.FileCount = 2
	a.RowCount = 2
	a.FilesHash = queryspec.ArtifactFilesSeed(a)
	if _, err := db.Exec("CREATE TEMP TABLE manifest(ordinal BIGINT,unit_id VARCHAR,unit_version VARCHAR,location VARCHAR,row_count BIGINT,prefix VARCHAR)"); err != nil {
		t.Fatal(err)
	}
	for i, path := range []string{left, right} {
		f := queryspec.ArtifactFile{UnitID: hashString(fmt.Sprint(i)), UnitVersion: hashString(path), Location: path, RowCount: 1}
		a.FilesHash = queryspec.ArtifactFilesPrefix(a.FilesHash, f)
		if _, err := db.Exec("INSERT INTO manifest VALUES(?,?,?,?,?,?)", i+1, f.UnitID, f.UnitVersion, f.Location, f.RowCount, a.FilesHash); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec("COPY manifest TO " + bulkSQLLiteral(a.Location) + " (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	owner := querySQL{}
	defer func() {
		if err := owner.cleanupStages(db); err != nil {
			t.Error(err)
		}
	}()
	variable, err := prepareArtifactFiles(ctx, db, a, &owner)
	if err != nil {
		t.Fatal(err)
	}
	var count, sum int64
	if err = db.QueryRow("SELECT count(*),sum(p_0001_t.f1_v) FROM read_parquet(getvariable('"+variable+"'))").Scan(&count, &sum); err != nil || count != 2 || sum != 18 {
		t.Fatal(count, sum, err)
	}
	// The same manifest must reject wrong source and incomplete membership.
	for _, kind := range []string{"snapshot", "layout", "count", "rows", "hash"} {
		bad := a
		switch kind {
		case "snapshot":
			bad.SnapshotID++
		case "layout":
			bad.LayoutHash = hashString("bad")
		case "count":
			bad.FileCount++
		case "rows":
			bad.RowCount++
		case "hash":
			bad.FilesHash = hashString("bad")
		}
		if _, err := prepareArtifactFiles(ctx, db, bad, &owner); !errors.Is(err, ErrEvidence) {
			t.Fatalf("%s accepted: %v", kind, err)
		}
	}
	for i, damage := range []string{
		"DELETE FROM damaged_manifest WHERE ordinal=2",
		"UPDATE damaged_manifest SET ordinal=1 WHERE ordinal=2",
		"UPDATE damaged_manifest SET location='wrong.parquet' WHERE ordinal=1",
		"UPDATE damaged_manifest SET unit_version='wrong' WHERE ordinal=1",
		"UPDATE damaged_manifest SET row_count=3 WHERE ordinal=1",
		"INSERT INTO damaged_manifest SELECT * FROM damaged_manifest WHERE ordinal=1",
	} {
		if _, err := db.Exec("CREATE OR REPLACE TEMP TABLE damaged_manifest AS SELECT * FROM manifest; " + damage); err != nil {
			t.Fatal(err)
		}
		bad := a
		bad.Location = filepath.Join(t.TempDir(), fmt.Sprintf("damaged-%d.parquet", i))
		if _, err := db.Exec("COPY damaged_manifest TO " + bulkSQLLiteral(bad.Location) + " (FORMAT PARQUET)"); err != nil {
			t.Fatal(err)
		}
		if _, err := prepareArtifactFiles(ctx, db, bad, &owner); !errors.Is(err, ErrEvidence) {
			t.Fatalf("damaged manifest accepted: %s %v", damage, err)
		}
	}
	if err := os.Remove(right); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT count(*) FROM read_parquet(getvariable('" + variable + "'))").Scan(&count); err == nil {
		t.Fatal("missing output accepted")
	}
}

func TestProjectionFilesInterruptedPublication(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	namespace := fmt.Sprintf("projection-files-resume-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/table/metadata/one.metadata.json", projections: []scalarProjection{subtreeLayout(t)}}
	a := &Admission{control: db, namespace: namespace, store: &Store{load: func(context.Context, string) (TableSnapshot, error) { return snapshot, nil }}}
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
	w := projectionArtifactWork{Collection: c, Scope: scope, Version: 1, Attempt: 1}
	root, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.registerProjectionArtifact(ctx, w, root); err != nil {
		t.Fatal(err)
	}
	unit := func(n int) schemacatalog.SourceUnit {
		return schemacatalog.SourceUnit{ID: hashString(fmt.Sprint(n)), Version: hashString("version" + fmt.Sprint(n)), MaxRecords: 1}
	}
	first, reused, err := a.reserveProjectionFile(ctx, w, root, snapshot, unit(1), 1)
	if err != nil || reused {
		t.Fatal(first, reused, err)
	}
	first.RowCount = 1
	fields := projectionFieldEvidence{Version: projectionFieldVersion, Layout: root.LayoutHash, Rows: 1, Live: 1, Fields: []projectionFieldCount{{Field: snapshot.projections[0].Fields[0], Unknown: 1}}}
	if err = a.sealProjectionFile(ctx, w, root.Location, first, &fields); err != nil {
		t.Fatal(err)
	}
	partial, _, err := a.reserveProjectionFile(ctx, w, root, snapshot, unit(2), 2)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.finishProjectionArtifact(ctx, w, root, context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	var published int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.projection_artifacts WHERE namespace=$1`, namespace).Scan(&published); err != nil || published != 0 {
		t.Fatal("partial root visible", published, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	resumed, found, err := a.claimProjectionArtifact(ctx)
	if err != nil || !found || resumed.Attempt != 2 {
		t.Fatal(resumed, found, err)
	}
	planned, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	continued, ok, err := a.resumeProjectionArtifact(ctx, resumed, planned)
	if err != nil || !ok || continued.Location != root.Location {
		t.Fatal("build did not resume", continued, ok, err)
	}
	partial.RowCount = 1
	if err = a.sealProjectionFile(ctx, w, root.Location, partial, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("expired writer sealed output", err)
	}
	second, reused, err := a.reserveProjectionFile(ctx, resumed, root, snapshot, unit(2), 2)
	if err != nil || reused || second.Location == partial.Location {
		t.Fatal("unsealed object reused", second, reused, err)
	}
	second.RowCount = 1
	if err = a.sealProjectionFile(ctx, resumed, root.Location, second, nil); err != nil {
		t.Fatal(err)
	}
	root.FileCount = 3
	root.RowCount = 2
	root.FilesHash = hashString("control-fixture")
	if err = a.finishProjectionArtifact(ctx, resumed, root, nil); !errors.Is(err, ErrEvidence) {
		t.Fatal("incomplete set published", err)
	}
	root.FileCount = 2
	// Correct totals are insufficient: an old/substituted manifest must not
	// become visible, and failed publication must roll back the root transition.
	if err = a.finishProjectionArtifact(ctx, resumed, root, nil); !errors.Is(err, ErrEvidence) {
		t.Fatal("wrong file digest published despite matching totals", err)
	}
	var rootState string
	if err = db.QueryRowContext(ctx, `SELECT state FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, namespace, root.Location).Scan(&rootState); err != nil || rootState != "building" {
		t.Fatal("failed publication changed ownership", rootState, err)
	}
	root.FilesHash = queryspec.ArtifactFilesPrefix(queryspec.ArtifactFilesPrefix(queryspec.ArtifactFilesSeed(root), first), second)
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET snapshot_id=99 WHERE namespace=$1 AND location=$2`, namespace, root.Location); err != nil {
		t.Fatal(err)
	}
	if err = a.finishProjectionArtifact(ctx, resumed, root, nil); !errors.Is(err, ErrEvidence) {
		t.Fatal("mismatched root owner published", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET snapshot_id=$3 WHERE namespace=$1 AND location=$2`, namespace, root.Location, root.SnapshotID); err != nil {
		t.Fatal(err)
	}
	if err = a.finishProjectionArtifact(ctx, resumed, root, nil); err != nil {
		t.Fatal(err)
	}
	// A newer snapshot reuses a sealed unit without weakening the source binding.
	snapshot.SnapshotID = 2
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=2,attempt=3,lease_until='infinity' WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	nextWork := projectionArtifactWork{Collection: c, Scope: scope, Version: 2, Attempt: 3}
	next, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.registerProjectionArtifact(ctx, nextWork, next); err != nil {
		t.Fatal(err)
	}
	changed := unit(2)
	changed.Version = hashString("replacement")
	// Stop at the changed unit even if a later position has a reusable
	// object. A retry must see a contiguous completed prefix.
	page := []schemaFile{{Unit: unit(1)}, {Unit: changed}, {Unit: unit(2)}}
	n, err := a.reuseProjectionPrefix(ctx, nextWork, next, 1, page)
	if err != nil || n != 1 {
		t.Fatal("reuse crossed the changed range", n, err)
	}
	linked, err := a.projectionFilePage(ctx, db, scope, next, 0)
	if err != nil || len(linked) != 1 || linked[0].ordinal != 1 || linked[0].file != first {
		t.Fatal("unchanged range lost its exact owner", linked, err)
	}
	same := linked[0].file
	var retained []byte
	if err = db.QueryRowContext(ctx, `SELECT field_evidence FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2`, namespace, same.Location).Scan(&retained); err != nil {
		t.Fatal(err)
	}
	if e, err := decodeProjectionFields(retained, next.LayoutHash, same.RowCount); err != nil || e == nil || e.Fields[0].Unknown != 1 {
		t.Fatal("reused file lost its summary", e, err)
	}
	replacement, reused, err := a.reserveProjectionFile(ctx, nextWork, next, snapshot, changed, 2)
	if err != nil || reused || replacement.Location == second.Location {
		t.Fatal("wrong unit version reused", replacement, reused, err)
	}
	// Failed builds do not change the current descriptor or release its files.
	if err = a.finishProjectionArtifact(ctx, nextWork, next, ErrEvidence); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	var location string
	if err = db.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifacts WHERE namespace=$1`, namespace).Scan(&location); err != nil || location != root.Location {
		t.Fatal("failed build replaced current", location, err)
	}
	// Independent inventory heads cannot cancel each other's checkpoints.
	r := &QueryReader{admission: a}
	s := &schemaSnapshot{reader: r, collection: c, cut: QueryCut{reader: r, tenant: c.TenantID, tables: map[string]TableSnapshot{c.CollectionID: snapshot}}}
	ordinary, err := s.beginInventory(ctx, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	s.inventoryOwner = projectionInventoryOwner
	derived, err := s.beginInventory(ctx, jsonprofile.DefaultLimits())
	if err != nil || derived.ID == ordinary.ID {
		t.Fatal("inventory heads not independent", err)
	}
	s.inventoryOwner = schemaInventoryOwner
	if _, err = s.saveInventory(ctx, ordinary, ordinary.State, nil); err != nil {
		t.Fatal("artifact head invalidated schema job", err)
	}
	// Pre-upgrade sealed files remain readable through their existing descriptor,
	// but cannot be silently promoted into newly validated output or resumed work.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET unit_validation_version='' WHERE namespace=$1 AND location=$2`, namespace, first.Location); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET requested=2,attempt=4,lease_until='infinity' WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	freshWork := projectionArtifactWork{Collection: c, Scope: scope, Version: 2, Attempt: 4}
	freshRoot, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.registerProjectionArtifact(ctx, freshWork, freshRoot); err != nil {
		t.Fatal(err)
	}
	if n, err := a.reuseProjectionPrefix(ctx, nextWork, next, 2, page); !errors.Is(err, ErrConflict) || n != 0 {
		t.Fatal("stale attempt attached part of a page", n, err)
	}
	if n, err := a.reuseProjectionPrefix(ctx, freshWork, freshRoot, 1, []schemaFile{{Unit: unit(1)}, {Unit: unit(2)}}); err != nil || n != 0 {
		t.Fatal("legacy unit authorized a partial suffix", n, err)
	}
	fresh, reused, err := a.reserveProjectionFile(ctx, freshWork, freshRoot, snapshot, unit(1), 1)
	if err != nil || reused || fresh.Location == first.Location {
		t.Fatal("legacy output reused as validated", fresh, reused, err)
	}
	fresh.RowCount = 1
	if err = a.sealProjectionFile(ctx, freshWork, freshRoot.Location, fresh, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET unit_validation_version='' WHERE namespace=$1 AND location=$2`, namespace, fresh.Location); err != nil {
		t.Fatal(err)
	}
	if err = a.finishProjectionArtifact(ctx, freshWork, freshRoot, context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	retry, found, err := a.claimProjectionArtifact(ctx)
	if err != nil || !found {
		t.Fatal(retry, found, err)
	}
	newPlan, err := projectionArtifactPlan(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, resumed, err := a.resumeProjectionArtifact(ctx, retry, newPlan); err != nil || resumed {
		t.Fatal("legacy partial build resumed", resumed, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifacts WHERE namespace=$1`, namespace).Scan(&location); err != nil || location != root.Location {
		t.Fatal("upgrade removed readable current artifact", location, err)
	}
	t.Logf("resumed sealed output, rejected late writer/incomplete set, retained current on failure, isolated inventory heads; namespace=%s", namespace)
}

func TestProjectionManifestReclamationPages(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	namespace := fmt.Sprintf("projection-files-gc-%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	a := &Admission{control: db, namespace: namespace}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	root := "s3://bucket/table/manifest.parquet"
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_objects(namespace,scope,location,version,table_uuid,snapshot_id,layout_hash,work_attempt,state)
SELECT $1,$2,CASE WHEN n=0 THEN $3 ELSE $3||n::text END,'typed-projection-artifact-v2','table',1,'layout',1,'reclaim' FROM generate_series(0,129) n`, namespace, scope, root); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_files(namespace,root_location,ordinal,unit_id,unit_version,location,row_count)
SELECT $1,$2,n,n::text,'version',$2||n::text,1 FROM generate_series(1,129) n`, namespace, root); err != nil {
		t.Fatal(err)
	}
	claim, found, err := a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !found || claim.Location != root {
		t.Fatal("shared children became eligible", claim, found, err)
	}
	if err = a.finishProjectionArtifactReclaim(ctx, claim, nil); err != nil {
		t.Fatal(err)
	}
	var refs, roots int
	if err = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.projection_artifact_files WHERE namespace=$1),(SELECT count(*) FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2)`, namespace, root).Scan(&refs, &roots); err != nil || refs != 1 || roots != 1 {
		t.Fatal("unbounded ownership deletion", refs, roots, err)
	}
	if err = a.finishProjectionArtifactReclaim(ctx, claim, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("stale completion drained another page", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET ready_at='-infinity' WHERE namespace=$1 AND location=$2`, namespace, root); err != nil {
		t.Fatal(err)
	}
	claim, found, err = a.claimProjectionArtifactReclaim(ctx, false)
	if err != nil || !found || claim.Location != root {
		t.Fatal(claim, found, err)
	}
	if err = a.finishProjectionArtifactReclaim(ctx, claim, nil); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.projection_artifact_files WHERE namespace=$1`, namespace).Scan(&refs); err != nil || refs != 0 {
		t.Fatal(refs, err)
	}
	t.Log("129 file references reclaimed in 128+1 pages; stale checkpoint rejected; children held until unlink")
}
