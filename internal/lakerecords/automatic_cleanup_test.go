package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func TestRawExpiry(t *testing.T) {
	// Deliberately permute the sequence and use decreasing IDs.
	var snapshots []string
	for i := 0; i < 30; i++ {
		seq := 1 + i*7%30
		snapshots = append(snapshots, fmt.Sprintf(`{"snapshot-id":%d,"sequence-number":%d}`, 100-seq, seq))
	}
	var m retentionMetadata
	if err := json.Unmarshal([]byte(`{"current-snapshot-id":99,"refs":{"tag":{"snapshot-id":98}},"snapshots":[`+strings.Join(snapshots, ",")+`]}`), &m); err != nil {
		t.Fatal(err)
	}
	expired, retained := rawExpiry(m, map[int64]bool{97: true})
	if len(expired) != 16 || len(retained) != 14 || expired[0] != 96 || expired[15] != 81 {
		t.Fatal(expired, retained)
	}
	for _, id := range []int64{99, 98, 97, 73, 72, 71, 70} {
		if !slices.Contains(retained, id) {
			t.Fatal("lost current, tag, pin or tail", id)
		}
	}
}

type rawFaults struct {
	binds, expires, deletes int
	digest                  string
	refuse                  bool
}

func (f *rawFaults) BindObjects(_ context.Context, j CleanupJob) (CleanupObjectBinding, error) {
	f.binds++
	if f.refuse {
		return CleanupObjectBinding{}, ErrEvidence
	}
	f.digest = j.Selection.Digest
	return CleanupObjectBinding{Store: strings.Repeat("a", 64), Selection: f.digest, Objects: []CleanupObjectVersion{{j.Selection.CandidateFiles[0], "frozen"}}}, nil
}
func (f *rawFaults) ExpireMetadata(_ context.Context, j CleanupJob) (TableSnapshot, error) {
	f.expires++
	if j.Objects == nil || j.Selection.Digest != f.digest {
		return TableSnapshot{}, ErrEvidence
	}
	if f.expires == 1 {
		return TableSnapshot{}, context.DeadlineExceeded
	}
	s := j.Selection.Base
	s.MetadataLocation = "s3://b/t/metadata/new.metadata.json"
	return s, nil
}
func (f *rawFaults) DeleteObjects(_ context.Context, j CleanupJob, count int) error {
	if j.Selection.Digest != f.digest || count != 1 || j.CompletedObjects != 0 || j.Objects.Objects[0].VersionID != "frozen" {
		return ErrEvidence
	}
	f.deletes++
	if f.deletes == 1 {
		return context.DeadlineExceeded
	}
	return nil
}

func TestRawCleanupRestart(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	ns := fmt.Sprintf("raw-auto-%d", time.Now().UnixNano())
	restart := func() *Admission { return &Admission{control: db, namespace: ns, store: &Store{}} }
	a := restart()
	if err := a.initAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "records"}
	scope := scopeKey(c)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, append([]any{ns, scope}, args...)...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO lake_admission.collections(namespace,scope,tenant,collection,next_batch) VALUES($1,$2,'t','records',9)`)
	exec(`INSERT INTO lake_admission.query_scopes(namespace,scope,tenant,collection) VALUES($1,$2,'t','records')`)
	base := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://b/t/metadata/a.metadata.json", SnapshotID: 2}
	s := RetentionSelection{Base: base, ExpireSnapshots: []int64{1}, RetainedSnapshots: []int64{2}, Reachability: "manifest-pages-v1", RetainedFiles: -1, CandidateFiles: []string{"s3://b/t/data/old.parquet"}}
	stage := func(gen int64) error { return a.stageRawCleanup(ctx, c, gen, 9, s) }
	old := base
	old.SnapshotID = 1
	wire, _ := json.Marshal(old)
	exec(`INSERT INTO lake_admission.query_pins(namespace,scope,token,snapshot,until_at) VALUES($1,$2,'old',$3::jsonb,'-infinity')`, string(wire))
	exec(`INSERT INTO lake_admission.query_uses(namespace,scope,token,execution) VALUES($1,$2,'old','reading')`)
	if err := stage(0); !errors.Is(err, ErrConflict) {
		t.Fatal("missed late active use", err)
	}
	// Even when the snapshot survives, a reader can still be using a prior
	// metadata file for that same snapshot. Inject it after optimistic planning.
	var history retentionMetadata
	for i := range 8 {
		history.History = append(history.History, metadataHistoryEntry{fmt.Sprintf("s3://b/t/metadata/%d.metadata.json", i)})
	}
	rotation := s
	rotation.Reachability = manifestGraphProof
	rotation.planRotation(history, nil, 256)
	late := base
	late.MetadataLocation = history.History[1].File
	wire, _ = json.Marshal(late)
	exec(`UPDATE lake_admission.query_pins SET snapshot=$3::jsonb WHERE namespace=$1 AND scope=$2 AND token='old'`, string(wire))
	if err := a.stageRawCleanup(ctx, c, 0, 9, rotation); !errors.Is(err, ErrConflict) {
		t.Fatal("missed pinned metadata for a retained snapshot", err)
	}
	exec(`DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND scope=$2`)
	if err := a.stageRawCleanup(ctx, c, 0, 8, s); !errors.Is(err, ErrConflict) {
		t.Fatal("stale publication", err)
	}
	// An oversized request must roll back both reservations before dispatch.
	large := s
	large.RetainedSnapshots = []int64{2}
	for i := int64(0); i < 1000; i++ {
		large.RetainedSnapshots = append(large.RetainedSnapshots, 1<<60+i)
	}
	if err := a.stageRawCleanup(ctx, c, 0, 9, large); !errors.Is(err, ErrQueryBudget) {
		t.Fatal("oversized expiration", err)
	}
	if err := stage(0); err != nil {
		t.Fatal(err)
	}
	head := base
	load := func(context.Context, string) (TableSnapshot, error) { return head, nil }
	faults := &rawFaults{}
	turn := func(want string, paused bool, wantErr error) {
		t.Helper()
		next, err := restart().rawCleanupTurn(ctx, "", load, faults)
		if next != scope || !errors.Is(err, wantErr) {
			t.Fatal(want, next, err)
		}
		var state string
		var gated, reserved bool
		if err = db.QueryRowContext(ctx, `SELECT j.state,c.retention_generation IS NOT NULL,q.reserved
FROM lake_admission.cleanup_jobs j JOIN lake_admission.collections c USING(namespace,scope)
JOIN lake_admission.query_scopes q USING(namespace,scope) WHERE j.namespace=$1 AND j.scope=$2`, ns, scope).Scan(&state, &gated, &reserved); err != nil || state != want || gated != paused || reserved != paused {
			t.Fatal(want, state, gated, reserved, err)
		}
	}
	head.MetadataLocation = "s3://b/t/metadata/changed.metadata.json"
	turn("cancelled", false, ErrConflict)
	if faults.binds != 0 {
		t.Fatal("bound stale plan")
	}
	head = base
	faults.refuse = true
	if err := stage(1); err != nil {
		t.Fatal(err)
	}
	turn("cancelled", false, ErrEvidence)
	if faults.expires != 0 {
		t.Fatal("expired without binding")
	}
	faults.refuse = false
	if err := stage(2); err != nil {
		t.Fatal(err)
	}
	turn("expiring", true, context.DeadlineExceeded)
	if faults.deletes != 0 {
		t.Fatal("deleted before expiration")
	}
	turn("retained", false, nil)
	turn("deleting", false, context.DeadlineExceeded)
	turn("settled", false, nil)
	if faults.binds != 2 || faults.expires != 2 || faults.deletes != 2 {
		t.Fatal(faults)
	}
	if next, err := restart().rawCleanupTurn(ctx, "", load, faults); next != "" || err != nil {
		t.Fatal("replayed settled job", next, err)
	}

	// Restart between recording a terminal dispatch decision and release.
	// Neither decision permits a new expiration or a second object binding.
	reservation := func(gen int64) RetentionReservation {
		return RetentionReservation{Collection: c, Generation: gen, Protected: []TableSnapshot{}, ProtectMutations: true, namespace: ns}
	}
	if err := stage(3); err != nil {
		t.Fatal(err)
	}
	if err := a.CancelCleanup(ctx, reservation(4)); err != nil {
		t.Fatal(err)
	}
	turn("cancelled", false, nil)
	var due bool
	if err := db.QueryRowContext(ctx, `SELECT cleanup_batch=next_batch FROM lake_admission.collections WHERE namespace=$1 AND scope=$2`, ns, scope).Scan(&due); err != nil || !due {
		t.Fatal("cancelled work lost on idle collection", err)
	}
	if err := stage(4); err != nil {
		t.Fatal(err)
	}
	if _, err := a.BindCleanupObjects(ctx, reservation(5), faults); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExpireCleanup(ctx, reservation(5), faults); err != nil {
		t.Fatal(err)
	}
	turn("retained", false, nil)
	turn("settled", false, nil)
	if faults.binds != 3 || faults.expires != 3 || faults.deletes != 3 {
		t.Fatal("replayed completed phase", faults)
	}
}
