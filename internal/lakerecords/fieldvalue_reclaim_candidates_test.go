package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type reclaimRangeProbe struct {
	rawFaults
	calls [][2]int
}

func (p *reclaimRangeProbe) DeleteObjects(_ context.Context, job CleanupJob, count int) error {
	p.calls = append(p.calls, [2]int{job.CompletedObjects, count})
	if len(p.calls) == 1 {
		return context.DeadlineExceeded
	}
	return nil
}

func TestFieldValueReclaimRangeRestart(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	ns := fmt.Sprintf("range_restart_%d", time.Now().UnixNano())
	restart := func() *Admission { return &Admission{control: db, namespace: ns, store: &Store{}} }
	if err := restart().Init(ctx); err != nil {
		t.Fatal(err)
	}
	const table = "occurrences_v2_s0000"
	base := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000009", SnapshotID: 7, MetadataLocation: "s3://b/table/metadata/v4.metadata.json"}
	job := CleanupJob{PhysicalTable: table, Collection: jsonprofile.Collection{TenantID: ns, CollectionID: table},
		Selection: RetentionSelection{Base: base, Generation: 1, ExpireSnapshots: []int64{4}, RetainedSnapshots: []int64{7}},
		Objects:   &CleanupObjectBinding{Store: strings.Repeat("a", 64)}}
	for i := 0; i < 20; i++ {
		path := fmt.Sprintf("s3://b/table/data/%02d.parquet", i)
		job.Selection.CandidateFiles = append(job.Selection.CandidateFiles, path)
		job.Objects.Objects = append(job.Objects.Objects, CleanupObjectVersion{path, "frozen"})
	}
	job.Selection.Digest = retentionDigest(job.Selection, nil)
	job.Objects.Selection = job.Selection.Digest
	wire, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot)
VALUES($1,$2,$3,'7')`, ns, table, base.TableUUID); err != nil {
		t.Fatal(err)
	}
	// Start on the cursor left by a previous single-version worker.
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_reclaims(namespace,table_name,generation,state,frozen,deleted_objects)
VALUES($1,$2,1,'deleting',$3,1)`, ns, table, wire); err != nil {
		t.Fatal(err)
	}
	probe := &reclaimRangeProbe{}
	load := func(context.Context, string) (TableSnapshot, error) { return TableSnapshot{}, ErrEvidence }
	for i, want := range []int{1, 17, 20} {
		ok, err := restart().ReclaimFieldValueTable(ctx, table, load, probe, false)
		if !ok || i == 0 && !errors.Is(err, context.DeadlineExceeded) || i > 0 && err != nil {
			t.Fatal(i, ok, err)
		}
		saved, err := restart().fieldValueReclaimJob(ctx, table)
		if err != nil || saved.CompletedObjects != want || (saved.State == "settled") != (want == 20) {
			t.Fatal(i, saved.CompletedObjects, saved.State, err)
		}
	}
	if !reflect.DeepEqual(probe.calls, [][2]int{{1, 16}, {1, 16}, {17, 3}}) {
		t.Fatal(probe.calls)
	}
}

func TestFieldValueReclaimLongHistoryExactCandidates(t *testing.T) {
	// The only live reference to one candidate is the final snapshot in a
	// history longer than the former 256-snapshot cutoff.
	var retained []int64
	for i := int64(2); i <= 321; i++ {
		retained = append(retained, i)
	}
	calls := 0
	scan := func(id int64, visit func(string) error) error {
		calls++
		paths := []string{"shared"}
		if id == 1 {
			paths = append(paths, "obsolete", "late-reference")
		}
		if id == 321 {
			paths = append(paths, "late-reference")
		}
		for _, p := range paths {
			if e := visit(p); e != nil {
				return e
			}
		}
		return nil
	}
	got, e := fieldValueReclaimCandidates([]int64{1}, retained, scan)
	if e != nil || !reflect.DeepEqual(got, []string{"obsolete"}) || calls != 321 {
		t.Fatal(got, calls, e)
	}
	failed := errors.New("missing retained manifest")
	_, e = fieldValueReclaimCandidates([]int64{1}, retained, func(id int64, v func(string) error) error {
		if id == 321 {
			return failed
		}
		return scan(id, v)
	})
	if !errors.Is(e, failed) {
		t.Fatal("incomplete proof authorized cleanup", e)
	}
}

func TestFieldValueReclaimEmptyCandidateShortCircuit(t *testing.T) {
	calls := 0
	got, e := fieldValueReclaimCandidates([]int64{1}, []int64{2, 3}, func(id int64, v func(string) error) error {
		calls++
		if id == 3 {
			t.Fatal("opened irrelevant history")
		}
		return v("shared")
	})
	if e != nil || len(got) != 0 || calls != 2 {
		t.Fatal(got, calls, e)
	}
}

func TestFieldValueReclaimDebtSurvivesIdleIngestion(t *testing.T) {
	j := CleanupJob{Selection: RetentionSelection{Base: TableSnapshot{SnapshotID: 1}}}
	for i := int64(1); i <= 100; i++ {
		j.Selection.RetainedSnapshots = append(j.Selection.RetainedSnapshots, i)
	}
	if fieldValueReclaimDebt(j) != fieldValueReclaimThreshold {
		t.Fatal("history stranded until next write")
	}
	for i := int64(2); i <= 100; i++ {
		j.Protected = append(j.Protected, TableSnapshot{SnapshotID: i})
	}
	if fieldValueReclaimDebt(j) != 0 {
		t.Fatal("protected cuts became cleanup debt")
	}
}

func TestFieldValueReclaimLastPageAndNamedCuts(t *testing.T) {
	base := TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000009", SnapshotID: 7, MetadataLocation: "s3://b/table/metadata/v4.metadata.json"}
	var m retentionMetadata
	if err := json.Unmarshal([]byte(`{"refs":{"main":{"snapshot-id":7},"branch":{"snapshot-id":4},"tag":{"snapshot-id":4},"pin":{"snapshot-id":9}}}`), &m); err != nil {
		t.Fatal(err)
	}
	known := map[int64]bool{4: true, 7: true, 8: true, 9: true}
	protected := map[int64]bool{7: true, 9: true}
	pin := base
	pin.SnapshotID = 9
	cuts, err := fieldValueNamedCuts(base, m, []TableSnapshot{pin}, protected, known)
	if err != nil || len(cuts) != 2 || cuts[0].SnapshotID != 4 || !reflect.DeepEqual(cuts[1], pin) || !protected[4] {
		t.Fatal("missing or duplicate reference", cuts, err)
	}
	job := CleanupJob{Selection: RetentionSelection{Base: base, RetainedSnapshots: []int64{4, 7, 9, 8}}, Protected: cuts}
	if fieldValueReclaimDebt(job) != fieldValueReclaimThreshold {
		t.Fatal("one remaining unprotected cut must schedule another turn")
	}
	job.Selection.RetainedSnapshots = job.Selection.RetainedSnapshots[:3]
	if fieldValueReclaimDebt(job) != 0 {
		t.Fatal("protected history alone should not keep scheduling work")
	}
	delete(known, 4)
	if _, err := fieldValueNamedCuts(base, m, cuts, protected, known); !errors.Is(err, ErrEvidence) {
		t.Fatal("accepted missing tag", err)
	}
}

func TestFieldValueReclaimDrainedFence(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("reclaim_empty_%d", time.Now().UnixNano())}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const table = "occurrences_v2_s0000"
	if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot,commits_since_reclaim)
VALUES($1,$2,'00000000-0000-0000-0000-000000000009','11',$3)`, a.namespace, table, fieldValueReclaimThreshold); err != nil {
		t.Fatal(err)
	}
	for _, failure := range []error{ErrNotFound, errFieldReclaimDrained} {
		_, err := a.prepareFieldValueReclaim(ctx, table, false, func(_ context.Context, gen int64, _ []TableSnapshot) (CleanupJob, error) {
			if gen == 0 {
				return CleanupJob{}, errFieldReclaimDrained
			}
			return CleanupJob{}, failure
		})
		if err != failure {
			t.Fatal(err)
		}
		var commits int
		var state string
		if err = db.QueryRowContext(ctx, `SELECT commits_since_reclaim,reclaim_state FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2`,
			a.namespace, table).Scan(&commits, &state); err != nil || state != "idle" || (commits == 0) != (failure == errFieldReclaimDrained) {
			t.Fatal("unexpected counter after fenced plan", failure, state, commits, err)
		}
	}
}

func TestFieldValueReclaimResumesUnpersistedFence(t *testing.T) {
	db, ctx, cancel := projectionArtifactPG(t)
	defer cancel()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("reclaim_crash_%d", time.Now().UnixNano())}
	if e := a.Init(ctx); e != nil {
		t.Fatal(e)
	}
	const table = "occurrences_v2_s0000_p"
	_, e := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,'00000000-0000-0000-0000-000000000009','11')`, a.namespace, table)
	if e != nil {
		t.Fatal(e)
	}
	gen, _, e := a.freezeFieldValueReclaim(ctx, table, true)
	if e != nil {
		t.Fatal(e)
	}
	resumed, _, e := a.freezeFieldValueReclaim(ctx, table, false)
	if e != nil || resumed != gen {
		t.Fatal("unpersisted fence did not resume", gen, resumed, e)
	}
	_, e = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_reclaims(namespace,table_name,generation,state,frozen) VALUES($1,$2,$3,'prepared',$4)`, a.namespace, table, gen, []byte("{}"))
	if e != nil {
		t.Fatal(e)
	}
	if _, _, e = a.freezeFieldValueReclaim(ctx, table, true); !errors.Is(e, ErrBackpressure) {
		t.Fatal("replanned active job", e)
	}
	a.unfreezeFieldValueReclaim(table, gen, false)
	var state string
	if e = db.QueryRowContext(ctx, `SELECT reclaim_state FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(&state); e != nil || state != "expiring" {
		t.Fatal("released active job", state, e)
	}
}

func fieldValueReclaimCandidates(expire, retain []int64, scan func(int64, func(string) error) error) ([]string, error) {
	paths, _, err := fieldValueReclaimCandidateSelection(expire, retain, scan, false)
	return paths, err
}

func TestFieldValueReclaimSelectionTopBitAndIndivisibleBudget(t *testing.T) {
	files := map[string]uint16{}
	for i := 0; i <= maxCleanupObjectBinding; i++ {
		files[fmt.Sprint(i)] = 1 << 15
	}
	files["shared"] = 1 | (1 << 15)
	paths, n, err := fieldValueReclaimBoundCandidates(files, 16, true)
	if err != nil || n != 15 || len(paths) != 0 {
		t.Fatal("lost highest deferred reference bit", n, len(paths), err)
	}
	for path := range files {
		files[path] = 1
	}
	if paths, n, err = fieldValueReclaimBoundCandidates(files, 1, true); !errors.Is(err, ErrQueryBudget) || n != 0 || paths != nil {
		t.Fatal("oversized indivisible selection authorized", n, len(paths), err)
	}
}
