package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestNativeSnapshotParent(t *testing.T) {
	for _, tc := range []struct {
		name, snapshots string
		want            int64
		bad             bool
	}{
		{"branch not chronological predecessor", `{"snapshot-id":30,"parent-snapshot-id":10},{"snapshot-id":20},{"snapshot-id":10}`, 10, false},
		{"expired parent remains explicit", `{"snapshot-id":30,"parent-snapshot-id":10},{"snapshot-id":20}`, 10, false},
		{"first snapshot", `{"snapshot-id":30}`, 0, false},
		{"nonmonotonic IDs", `{"snapshot-id":30,"parent-snapshot-id":99},{"snapshot-id":99}`, 99, false},
		{"self parent", `{"snapshot-id":30,"parent-snapshot-id":30}`, 0, true},
		{"invalid parent", `{"snapshot-id":30,"parent-snapshot-id":-1}`, 0, true},
		{"duplicate current", `{"snapshot-id":30,"parent-snapshot-id":10},{"snapshot-id":30,"parent-snapshot-id":20}`, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: queryTestTransport(func(r *http.Request) (*http.Response, error) {
				w := httptest.NewRecorder()
				fmt.Fprintf(w, `{"metadata-location":"s3://bucket/table/metadata/a.metadata.json","metadata":{"format-version":2,"table-uuid":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","current-snapshot-id":30,"snapshots":[%s]}}`, tc.snapshots)
				return w.Result(), nil
			})}
			load, err := RESTSnapshotLoader(client, "http://catalog.invalid/tables")
			if err != nil {
				t.Fatal(err)
			}
			s, err := load(context.Background(), "c_table")
			if tc.bad {
				if !errors.Is(err, ErrQueryCut) {
					t.Fatal("bad ancestry accepted", err)
				}
				return
			}
			if err != nil || !s.parentKnown || s.parentSnapshotID != tc.want {
				t.Fatal(s, err)
			}
			p, err := bulkParentSnapshot(s)
			if err != nil || p.SnapshotID != tc.want || p.parentKnown {
				t.Fatal("wrong recovery parent", p, err)
			}
		})
	}
	if _, err := bulkParentSnapshot(TableSnapshot{SnapshotID: 30}); !errors.Is(err, ErrEvidence) {
		t.Fatal("guessed unknown parent", err)
	}
}

func TestMutationIdentityLifecycle(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	scope := scopeKey(c)
	current := TableSnapshot{TableUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", MetadataLocation: "s3://bucket/table/metadata/a.metadata.json"}
	a := &Admission{control: db, namespace: fmt.Sprintf("mutation-identity-%d", time.Now().UnixNano()), store: &Store{load: func(context.Context, string) (TableSnapshot, error) { return current, nil }}}
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection,active_batch) VALUES($1,$2,'t','c',1)`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	w := admissionWork{scope: scope, collection: c, batch: 1}
	base, err := a.beginMutationIdentity(ctx, w)
	if err != nil || base == nil || !base.Proven || base.Snapshot != 0 {
		t.Fatal(base, err)
	}
	if !base.LiveRows.Valid || base.LiveRows.Int64 != 0 {
		t.Fatal("empty parent lacks an exact zero population", base.LiveRows)
	}
	if err = a.saveMutationPopulation(ctx, w, *base, 2, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err = a.saveMutationPopulation(ctx, w, *base, 1, nil, nil); !errors.Is(err, ErrConflict) {
		t.Fatal("count changed on replay", err)
	}
	current.SnapshotID, current.parentKnown = 30, true
	// Simulated restart after a native commit: reconstruct admission, preserving
	// the saved zero-snapshot base rather than adopting snapshot 30 as its parent.
	a2 := *a
	saved, err := a2.beginMutationIdentity(ctx, w)
	if err != nil || *saved != *base {
		t.Fatal("retry recaptured result as base", saved, err)
	}
	for _, tc := range []string{"unknown-parent", "wrong-parent", "wrong-uuid"} {
		bad := current
		switch tc {
		case "unknown-parent":
			bad.parentKnown = false
		case "wrong-parent":
			bad.parentSnapshotID = 20
		case "wrong-uuid":
			bad.TableUUID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
		}
		if err = a.finishMutationIdentity(ctx, w, base, nil, &bad); err != nil {
			t.Fatal(err)
		}
		var n int
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.record_identity_sources WHERE namespace=$1`, a.namespace).Scan(&n); err != nil || n != 0 {
			t.Fatal(tc, n, err)
		}
	}
	if err = a.finishMutationIdentity(ctx, w, base, nil, &current); err != nil {
		t.Fatal(err)
	}
	first := current
	count, err := a.readLivePopulation(ctx, c, first)
	if err != nil || !count.Valid || count.Int64 != 2 {
		t.Fatal("count was lost across native commit recovery", count, err)
	}
	// Subsequent arbitrary-ID replacements/deletes inherit the exact previous
	// snapshot, independent of any file-range shape or snapshot-ID ordering.
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.record_identity_writes WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.collections SET active_batch=2 WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	w.batch = 2
	base, err = a.beginMutationIdentity(ctx, w)
	if err != nil || !base.Proven || base.Snapshot != 30 || base.LiveRows != count {
		t.Fatal(base, err)
	}
	if err = a.saveMutationPopulation(ctx, w, *base, -1, nil, nil); err != nil {
		t.Fatal(err)
	}
	current.SnapshotID, current.parentSnapshotID = 12, 30
	if err = a.finishMutationIdentity(ctx, w, base, nil, &current); err != nil {
		t.Fatal(err)
	}
	var n int
	var id int64
	if err = db.QueryRowContext(ctx, `SELECT count(*),max(snapshot_id) FROM lake_admission.record_identity_sources WHERE namespace=$1`, a.namespace).Scan(&n, &id); err != nil || n != 1 || id != 12 {
		t.Fatal("proof history grew or failed to advance", n, id, err)
	}
	count, err = a.readLivePopulation(ctx, c, current)
	if err != nil || !count.Valid || count.Int64 != 1 {
		t.Fatal("delete did not reduce the verified count", count, err)
	}
	count, err = a.readLivePopulation(ctx, c, first)
	if err != nil || count.Valid {
		t.Fatal("new population authorized an old cut", count, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.collections SET active_batch=3 WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if err = a.finishMutationIdentity(ctx, w, base, nil, &current); !errors.Is(err, ErrConflict) {
		t.Fatal("late worker changed proof", err)
	}
	// A new, unqualified maintenance/foreign snapshot cannot inherit a proof
	// merely because its table UUID and collection match.
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.record_identity_writes WHERE namespace=$1`, a.namespace); err != nil {
		t.Fatal(err)
	}
	current.SnapshotID, current.parentSnapshotID = 77, 12
	w.batch = 3
	base, err = a.beginMutationIdentity(ctx, w)
	if err != nil || base.Proven {
		t.Fatal("unqualified transition inherited proof", base, err)
	}
}
