package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Real PostgreSQL job/inventory/ownership transitions with a controlled catalog.
// Bucket execution and throughput are separately exercised by readcapacity.
func TestProjectionJobAdvancingSource(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "items"}
	current := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 31,
		MetadataLocation: "s3://bucket/source/metadata/one.metadata.json", projections: []scalarProjection{subtreeLayout(t)}}
	loads := 0
	load := func(context.Context, string) (TableSnapshot, error) { loads++; return current, nil }
	a := &Admission{control: db, namespace: fmt.Sprintf("projection_job_%d", time.Now().UnixNano()), store: &Store{load: load}}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(c), c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	request := func() {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err = a.requestProjectionArtifact(ctx, tx, scopeKey(c)); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	due := func() {
		t.Helper()
		if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET ready_at=clock_timestamp() WHERE namespace=$1`, a.namespace); err != nil {
			t.Fatal(err)
		}
	}
	claim := func() projectionArtifactWork {
		t.Helper()
		w, found, err := a.claimProjectionArtifact(ctx)
		if err != nil || !found {
			t.Fatal("job not claimable", w, found, err)
		}
		return w
	}
	reader := func() *QueryReader {
		t.Helper()
		r, err := NewQueryReader(a, load, QueryReaderOptions{ProtectCuts: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		return r
	}
	request()
	due()
	w := claim()
	r := reader()
	cut, err := a.openProjectionJob(ctx, r, w)
	if err != nil {
		t.Fatal(err)
	}
	original := cut.tables[c.CollectionID]
	root, err := projectionArtifactPlan(original)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.registerProjectionArtifact(ctx, w, root); err != nil {
		t.Fatal(err)
	}
	source := &schemaSnapshot{reader: r, cut: cut, collection: c, inventoryOwner: projectionInventoryOwner}
	checkpoint, err := source.beginInventory(ctx, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	oldWork, oldCut := w, cut
	for turn := 0; turn < 4; turn++ {
		// The real scheduler retains pending/deadline/cancellation progress.
		reason := []error{schemacatalog.ErrPending, context.DeadlineExceeded, context.Canceled, schemacatalog.ErrPending}[turn]
		if turn == 2 {
			// Crash before finishing the turn: only the attempt lease expires;
			// the persisted source and checkpoint must survive process loss.
			if _, err = db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET lease_until='-infinity' WHERE namespace=$1`, a.namespace); err != nil {
				t.Fatal(err)
			}
			if _, err = r.beginCutExecution(ctx, cut); !errors.Is(err, ErrQueryCut) {
				t.Fatal("expired attempt started IO", err)
			}
		} else if err = a.finishProjectionArtifact(ctx, w, root, reason); !errors.Is(err, reason) {
			t.Fatal(err)
		}
		current.SnapshotID = int64(7 + turn) // Snapshot IDs are opaque, not sequence numbers.
		current.MetadataLocation = fmt.Sprintf("s3://bucket/source/metadata/%d.metadata.json", turn)
		request() // A write must not debounce an active job into starvation.
		w = claim()
		if w.Version != oldWork.Version || w.Attempt <= oldWork.Attempt {
			t.Fatal("requested generation replaced active job", w)
		}
		r = reader() // Process-local state is discarded on every turn.
		cut, err = a.openProjectionJob(ctx, r, w)
		if err != nil || loads != 1 || cut.pin != oldCut.pin || cut.tables[c.CollectionID].SnapshotID != original.SnapshotID ||
			!reflect.DeepEqual(cut.tables[c.CollectionID].projections, original.projections) {
			t.Fatal("restart lost captured source/layout/pin", loads, err)
		}
		source = &schemaSnapshot{reader: r, cut: cut, collection: c, inventoryOwner: projectionInventoryOwner}
		resumed, err := source.beginInventory(ctx, jsonprofile.DefaultLimits())
		if err != nil || resumed.ID != checkpoint.ID || resumed.Revision != checkpoint.Revision {
			t.Fatal("inventory restarted on newer raw source", resumed, checkpoint, err)
		}
		checkpoint, err = source.saveInventory(ctx, resumed, resumed.State, nil)
		if err != nil {
			t.Fatal(err)
		}
		planned, err := projectionArtifactPlan(cut.tables[c.CollectionID])
		if err != nil {
			t.Fatal(err)
		}
		resumedRoot, found, err := a.resumeProjectionArtifact(ctx, w, planned)
		if err != nil || !found || resumedRoot.Location != root.Location {
			t.Fatal("private root replaced", resumedRoot, found, err)
		}
	}
	if err = a.finishProjectionArtifact(ctx, oldWork, root, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("stale attempt published", err)
	}
	if _, err = oldCut.reader.beginCutExecution(ctx, oldCut); !errors.Is(err, ErrQueryCut) {
		t.Fatal("stale attempt began a source read", err)
	}
	// Seal one source unit, then publish while the catalog is already newer.
	unit := schemacatalog.SourceUnit{ID: hashString("source-unit"), Version: hashString("source-version"), MaxRecords: 1}
	file, reused, err := a.reserveProjectionFile(ctx, w, root, original, unit, 1)
	if err != nil || reused {
		t.Fatal(file, reused, err)
	}
	file.RowCount = 1
	fields := projectionFieldEvidence{Version: projectionFieldVersion, Layout: root.LayoutHash, Rows: 1, Live: 1,
		Fields: []projectionFieldCount{{Field: original.projections[0].Fields[0], Unknown: 1}}}
	if err = a.sealProjectionFile(ctx, w, root.Location, file, &fields); err != nil {
		t.Fatal(err)
	}
	root.RowCount, root.FileCount = 1, 1
	root.FilesHash = queryspec.ArtifactFilesPrefix(queryspec.ArtifactFilesSeed(root), file)
	use, err := r.beginCutExecution(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.finishProjectionArtifact(ctx, w, root, nil); err != nil {
		t.Fatal("captured job could not finish under advancing source", err)
	}
	var requested, completed, pins int
	if err = db.QueryRowContext(ctx, `SELECT requested,completed FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND job IS NULL`, a.namespace).Scan(&requested, &completed); err != nil || requested != 5 || completed != 1 {
		t.Fatal("older completion consumed newer requests", requested, completed, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1`, a.namespace).Scan(&pins); err != nil || pins != 1 {
		t.Fatal("in-flight execution lost retention", pins, err)
	}
	if err = r.finishCutExecution(cut, use); err != nil {
		t.Fatal(err)
	}
	fresh, err := r.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil || fresh.tables[c.CollectionID].projectionArtifact != nil {
		t.Fatal("historical output attached to latest", err)
	}
	if err = r.ReleaseCut(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	// All intervening writes coalesce into one catch-up source, reusing sealed units.
	w = claim()
	if w.Version != 5 {
		t.Fatal(w)
	}
	nextCut, err := a.openProjectionJob(ctx, r, w)
	if err != nil || nextCut.pin == cut.pin || nextCut.tables[c.CollectionID].SnapshotID != current.SnapshotID {
		t.Fatal("catch-up did not capture latest", err)
	}
	next, err := projectionArtifactPlan(nextCut.tables[c.CollectionID])
	if err != nil {
		t.Fatal(err)
	}
	if err = a.registerProjectionArtifact(ctx, w, next); err != nil {
		t.Fatal(err)
	}
	same, reused, err := a.reserveProjectionFile(ctx, w, next, current, unit, 1)
	if err != nil || !reused || same.Location != file.Location {
		t.Fatal("catch-up discarded useful prepared output", same, reused, err)
	}
	next.RowCount, next.FileCount = 1, 1
	next.FilesHash = queryspec.ArtifactFilesPrefix(queryspec.ArtifactFilesSeed(next), same)
	if err = a.finishProjectionArtifact(ctx, w, next, nil); err != nil {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifact(ctx); err != nil || found {
		t.Fatal("catch-up queue did not drain", found, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1`, a.namespace).Scan(&pins); err != nil || pins != 0 {
		t.Fatal("completed jobs leaked pins", pins, err)
	}
	// A damaged pin cannot silently switch sources. An explicit fatal build
	// failure with intact evidence retires the job without completing its work.
	request()
	due()
	w = claim()
	failedCut, err := a.openProjectionJob(ctx, r, w)
	if err != nil {
		t.Fatal(err)
	}
	before := loads
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at=clock_timestamp()+interval '1 minute' WHERE namespace=$1 AND token=$2`, a.namespace, failedCut.pin); err != nil {
		t.Fatal(err)
	}
	if _, err = a.openProjectionJob(ctx, reader(), w); !errors.Is(err, ErrEvidence) || loads != before {
		t.Fatal("unprotected job recaptured latest", loads, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='infinity' WHERE namespace=$1 AND token=$2`, a.namespace, failedCut.pin); err != nil {
		t.Fatal(err)
	}
	if err = a.finishProjectionArtifact(ctx, w, projectionArtifact{}, ErrEvidence); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT requested,completed FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND job IS NULL`, a.namespace).Scan(&requested, &completed); err != nil || requested != 6 || completed != 5 {
		t.Fatal("fatal failure consumed pending work", requested, completed, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1`, a.namespace).Scan(&pins); err != nil || pins != 0 {
		t.Fatal("abandoned job leaked pin", pins, err)
	}
}

func TestProjectionCheckpointScheduling(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, namespace: fmt.Sprintf("projection_schedule_%d", time.Now().UnixNano()), store: &Store{}}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "a"}
	other := jsonprofile.Collection{TenantID: "tenant", CollectionID: "b"}
	for _, col := range []jsonprofile.Collection{c, other} {
		if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(col), col.TenantID, col.CollectionID); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_work(namespace,scope,attempt,ready_at,lease_until) VALUES($1,$2,1,clock_timestamp()-interval '1 minute',clock_timestamp()+interval '1 minute')`, a.namespace, scopeKey(col)); err != nil {
			t.Fatal(err)
		}
	}
	w := projectionArtifactWork{Collection: c, Scope: scopeKey(c), Version: 1, Attempt: 1}
	// B was already waiting before A's bounded checkpoint finished.
	if _, err := db.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work SET lease_until='-infinity' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(other)); err != nil {
		t.Fatal(err)
	}
	progress := withBackgroundStage("schema_inventory_prepare", schemacatalog.ErrPending)
	if err := a.finishProjectionArtifact(ctx, w, projectionArtifact{}, progress); !projectionContinuation(err) {
		t.Fatal(err)
	}
	next, found, err := a.claimProjectionArtifact(ctx)
	if err != nil || !found || next.Collection != other {
		t.Fatal("continuation bypassed older ready work", next, found, err)
	}
	next, found, err = a.claimProjectionArtifact(ctx)
	if err != nil || !found || next.Collection != c {
		t.Fatal("successful checkpoint imposed failure backoff", next, found, err)
	}
	// Pending joined with a real failure must retain the retry delay.
	failure := errors.Join(progress, errors.New("cleanup failed"))
	if projectionContinuation(failure) {
		t.Fatal("real failure classified as normal progress")
	}
	if err := a.finishProjectionArtifact(ctx, next, projectionArtifact{}, failure); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, found, err := a.claimProjectionArtifact(ctx); err != nil || found {
		t.Fatal("actual failure lost retry backoff", found, err)
	}
}
