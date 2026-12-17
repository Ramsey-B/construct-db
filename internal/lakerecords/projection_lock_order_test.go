package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// A publisher holds the parent and then notifies work. Every projection build
// transition must wait on that parent BEFORE taking work or query-scope locks,
// including the FK parent lock acquired implicitly by object insertion.
func TestProjectionPublicationLockOrder(t *testing.T) {
	for _, mode := range []string{"register", "reserve", "seal", "resume", "finish"} {
		t.Run(mode, func(t *testing.T) {
			db, ctx, cancel := projectionArtifactPG(t)
			defer cancel()
			ns := fmt.Sprintf("projection-lock-%s-%d", mode, time.Now().UnixNano())
			c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
			snapshot := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 1, MetadataLocation: "s3://bucket/table/metadata/one.metadata.json", projections: []scalarProjection{subtreeLayout(t)}}
			a := &Admission{control: db, namespace: ns, store: &Store{load: func(context.Context, string) (TableSnapshot, error) { return snapshot, nil }}}
			if err := a.initAdmission(ctx); err != nil {
				t.Fatal(err)
			}
			scope := scopeKey(c)
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,'t','c')`, ns, scope); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.projection_artifact_work(namespace,scope,requested,attempt,lease_until) VALUES($1,$2,1,1,'infinity')`, ns, scope); err != nil {
				t.Fatal(err)
			}
			w := projectionArtifactWork{Collection: c, Scope: scope, Version: 1, Attempt: 1}
			root, err := projectionArtifactPlan(snapshot)
			if err != nil {
				t.Fatal(err)
			}
			unit := schemacatalog.SourceUnit{ID: hashString("u"), Version: hashString("v"), MaxRecords: 1}
			var file queryspec.ArtifactFile
			if mode != "register" {
				if err = a.registerProjectionArtifact(ctx, w, root); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "seal" {
				file, _, err = a.reserveProjectionFile(ctx, w, root, snapshot, unit, 1)
				if err != nil {
					t.Fatal(err)
				}
			}
			publisher, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer publisher.Rollback()
			var pid int
			if err = publisher.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, ns, scope).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				var e error
				switch mode {
				case "register":
					e = a.registerProjectionArtifact(ctx, w, root)
				case "reserve":
					_, _, e = a.reserveProjectionFile(ctx, w, root, snapshot, unit, 1)
				case "seal":
					e = a.sealProjectionFile(ctx, w, root.Location, file, nil)
				case "resume":
					_, _, e = a.resumeProjectionArtifact(ctx, w, root)
				case "finish":
					e = a.finishProjectionArtifact(ctx, w, root, ErrConflict)
					if errors.Is(e, ErrConflict) {
						e = nil
					}
				}
				done <- e
			}()
			defer func() {
				_ = publisher.Rollback()
				select {
				case <-done:
				case <-ctx.Done():
				}
			}()
			for {
				var blocked bool
				if err = db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&blocked); err != nil {
					t.Fatal(err)
				}
				if blocked {
					break
				}
				select {
				case e := <-done:
					done <- e
					t.Fatal("transition did not wait on collection", e)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(5 * time.Millisecond):
				}
			}
			// Old child-first registration/reservation deadlocks here. The query-scope
			// check also rejects taking that lock ahead of the parent even without a FK.
			if _, err = publisher.ExecContext(ctx, `SET LOCAL lock_timeout='500ms'`); err != nil {
				t.Fatal(err)
			}
			if err = a.requestProjectionArtifact(ctx, publisher, scope); err != nil {
				t.Fatal("publisher blocked behind child-first transition", err)
			}
			if _, _, err = a.lockQueryScope(ctx, publisher, c); err != nil {
				t.Fatal("publisher blocked behind query-scope-first transition", err)
			}
			if err = publisher.Commit(); err != nil {
				t.Fatal(err)
			}
			if err = <-done; err != nil {
				done <- err
				t.Fatal(err)
			}
			done <- nil
		})
	}
}
