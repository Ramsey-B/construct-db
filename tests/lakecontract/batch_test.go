package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

type batchTableState struct {
	summary         map[string]string
	path            string
	table           string
	snapshots       int
	snapshot        int64
	addedFiles      int
	totalAddedFiles int
}

// Each batch test has one collection in its own warehouse. Inspect actual REST
// metadata, not timings or the number of calls made by the adapter.
func batchState(t *testing.T, warehouse string) batchTableState {
	t.Helper()
	code, body := management(t, "GET", "/catalog/v1/config?warehouse="+warehouse, nil)
	if code != 200 {
		t.Fatalf("config %d: %s", code, body)
	}
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if err := json.Unmarshal(body, &cfg); err != nil {
		t.Fatal(err)
	}
	path := "/catalog/v1/" + cfg.Defaults["prefix"] + "/namespaces/generic/tables"
	code, body = management(t, "GET", path, nil)
	var list struct {
		Identifiers []struct {
			Name string `json:"name"`
		} `json:"identifiers"`
	}
	if code != 200 || json.Unmarshal(body, &list) != nil || len(list.Identifiers) != 1 {
		t.Fatalf("table list %d: %s", code, body)
	}
	code, body = management(t, "GET", path+"/"+list.Identifiers[0].Name, nil)
	var metadata struct {
		Location string `json:"metadata-location"`
		Metadata struct {
			Snapshot  int64 `json:"current-snapshot-id"`
			Snapshots []struct {
				ID      int64             `json:"snapshot-id"`
				Summary map[string]string `json:"summary"`
			} `json:"snapshots"`
		} `json:"metadata"`
	}
	if code != 200 || json.Unmarshal(body, &metadata) != nil {
		t.Fatalf("metadata %d: %s", code, body)
	}
	r := batchTableState{path: metadata.Location, table: "lake.generic." + list.Identifiers[0].Name, snapshots: len(metadata.Metadata.Snapshots), snapshot: metadata.Metadata.Snapshot}
	for _, snap := range metadata.Metadata.Snapshots {
		added, err := snapshotAddedFiles(snap.Summary)
		if err != nil {
			t.Fatalf("added file evidence: %v summary=%v", err, snap.Summary)
		}
		r.totalAddedFiles += added
		if snap.ID == r.snapshot {
			r.addedFiles = added
			r.summary = snap.Summary
		}
	}
	return r
}

func snapshotAddedFiles(summary map[string]string) (int, error) {
	if raw, exists := summary["added-data-files"]; exists {
		return strconv.Atoi(raw)
	}
	if summary["operation"] == "replace" && summary["jsonstorage.maintenance.operation"] != "" && summary["jsonstorage.maintenance.scope.v1"] != "" {
		if summary["jsonstorage.maintenance.subaction"] == "position-deletes" && summary["added-delete-files"] == "1" {
			n, e := strconv.Atoi(summary["removed-delete-files"])
			if e == nil && n >= 2 {
				return 0, nil
			}
		}
		// A data rewrite may materialize no output when all input rows are deleted.
		if summary["jsonstorage.maintenance.subaction"] == "" {
			n, e := strconv.Atoi(summary["deleted-data-files"])
			if e == nil && n >= 2 {
				return 0, nil
			}
		}
	}
	// Upstream metadata-only REPLACE has no added-data-files counter. Accept
	// this only for the qualified action with explicit manifest rewrite evidence.
	created, err := strconv.Atoi(summary["manifests-created"])
	kind := summary["jsonstorage.maintenance.kind"]
	if err == nil && created > 0 && summary["operation"] == "replace" && (kind == "manifests" || kind == "bucket-manifests") && summary["jsonstorage.maintenance.operation"] != "" {
		return 0, nil
	}
	return 0, fmt.Errorf("missing added-data-files evidence")
}

func TestSnapshotAddedFiles(t *testing.T) {
	valid := map[string]string{"operation": "replace", "jsonstorage.maintenance.kind": "manifests", "jsonstorage.maintenance.operation": "job", "manifests-created": "1"}
	if n, err := snapshotAddedFiles(valid); n != 0 || err != nil {
		t.Fatalf("manifest-only snapshot: %d %v", n, err)
	}
	valid["jsonstorage.maintenance.kind"] = "bucket-manifests"
	if n, err := snapshotAddedFiles(valid); n != 0 || err != nil {
		t.Fatalf("bucket manifest snapshot: %d %v", n, err)
	}
	for k := range valid {
		bad := make(map[string]string)
		for key, value := range valid {
			if key != k {
				bad[key] = value
			}
		}
		if _, err := snapshotAddedFiles(bad); err == nil {
			t.Fatalf("missing %s accepted", k)
		}
	}
	valid["added-data-files"] = "bad"
	if _, err := snapshotAddedFiles(valid); err == nil {
		t.Fatal("invalid explicit counter hidden")
	}
}

func assertBatchRows(t *testing.T, warehouse string, state batchTableState, want map[string]lakerecords.Mutation) {
	t.Helper()
	db, err := recordOpener(warehouse)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes FROM " + state.table)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var tenant, collection, id, op string
		var rev int64
		var deleted bool
		var raw []byte
		if err = rows.Scan(&tenant, &collection, &id, &rev, &op, &deleted, &raw); err != nil {
			t.Fatal(err)
		}
		m, exists := want[id]
		if !exists || seen[id] || tenant != m.Key.TenantID || collection != m.Key.CollectionID || rev != m.ExpectedRevision+1 || op != m.OperationID || deleted != m.Delete || !bytes.Equal(raw, m.Raw) {
			t.Fatalf("unexpected/duplicate batch row id=%s revision=%d operation=%s", id, rev, op)
		}
		seen[id] = true
	}
	if rows.Err() != nil || len(seen) != len(want) {
		t.Fatalf("row coverage %d/%d: %v", len(seen), len(want), rows.Err())
	}
}

func TestLakeBatchAdapter(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	warehouse := bootstrapLake(t)
	var commits atomic.Int32
	counted := catalogProxy(t, nil, func(resp *http.Response) error {
		if resp.Request.Method == "POST" && strings.HasSuffix(resp.Request.URL.Path, "/transactions/commit") && resp.StatusCode == 200 {
			commits.Add(1)
		}
		return nil
	})
	s, err := lakerecords.New(recordOpenerAt(warehouse, counted), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "batch-tenant", CollectionID: "any/collection"}
	if err = s.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	before := batchState(t, warehouse)
	batch := make([]lakerecords.Mutation, 64)
	want := map[string]lakerecords.Mutation{}
	for i := range batch {
		batch[i] = lakerecords.Mutation{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprintf("record-'%03d", i)}, OperationID: "initial", Raw: []byte(fmt.Sprintf(" {\"n\":%d,\"big\":9007199254740993,\"items\":[{\"x\":1},{\"x\":2}]}\n", i))}
		want[batch[i].Key.RecordID] = batch[i]
	}
	apply := func(ms []lakerecords.Mutation) []lakerecords.Result {
		t.Helper()
		got, e := s.ApplyBatch(ctx, ms)
		if e != nil || len(got) != len(ms) {
			t.Fatalf("batch apply: %v (%d results)", e, len(got))
		}
		for i, m := range ms {
			if got[i].Revision != m.ExpectedRevision+1 {
				t.Fatalf("result order/revision %d: %+v", i, got[i])
			}
		}
		return got
	}
	apply(batch)
	initial := batchState(t, warehouse)
	if initial.snapshots != before.snapshots+1 || initial.addedFiles != 1 || commits.Load() != 1 {
		t.Fatalf("64 inserts must yield one snapshot and data file: %+v -> %+v", before, initial)
	}
	assertBatchRows(t, warehouse, initial, want)
	for _, r := range apply(batch) {
		if !r.Replayed {
			t.Fatal("retry not recognized")
		}
	}
	if state := batchState(t, warehouse); state.snapshot != initial.snapshot {
		t.Fatal("replay produced a new snapshot")
	}
	// A late stale precondition rejects the entire batch, including its valid
	// leading insertion. No application-level partial success is allowed.
	newRecord := batch[0]
	newRecord.Key.RecordID = "must-not-appear"
	stale := batch[63]
	stale.OperationID = "stale"
	stale.ExpectedRevision = 42
	if got, e := s.ApplyBatch(ctx, []lakerecords.Mutation{newRecord, stale}); !errors.Is(e, lakerecords.ErrConflict) || got != nil {
		t.Fatalf("stale batch accepted: %v %v", got, e)
	}
	assertBatchRows(t, warehouse, batchState(t, warehouse), want)
	if state := batchState(t, warehouse); state.snapshot != initial.snapshot {
		t.Fatal("failed batch committed")
	}
	if commits.Load() != 1 {
		t.Fatalf("replay/rejected batch sent a commit: %d", commits.Load())
	}
	// Mix replacements, tombstones and a replay. Include fresh insertions in the
	// same MERGE to exercise both matched and unmatched clauses together.
	mixed := append([]lakerecords.Mutation(nil), batch...)
	for i := 0; i < 63; i++ {
		mixed[i].ExpectedRevision = 1
		mixed[i].OperationID = "second"
		if i%2 == 0 {
			mixed[i].Delete = true
			mixed[i].Raw = nil
		} else {
			mixed[i].Raw = []byte(`{"second":true}`)
		}
	}
	for i := 0; i < 8; i++ {
		m := newRecord
		m.Key.RecordID = fmt.Sprintf("new-%d", i)
		mixed = append(mixed, m)
	}
	got := apply(mixed)
	if !got[63].Replayed || got[0].Replayed {
		t.Fatal("mixed retry classification")
	}
	for _, m := range mixed {
		want[m.Key.RecordID] = m
	}
	after := batchState(t, warehouse)
	// The pinned engine retains an update snapshot and an insert snapshot for a
	// mixed MERGE, but publishes them together through ONE catalog transaction.
	// Only its final current snapshot is a valid application read cut.
	if after.snapshots != initial.snapshots+2 || after.totalAddedFiles-initial.totalAddedFiles != 2 || commits.Load() != 2 {
		t.Fatalf("mixed batch file/commit amplification: %+v", after)
	}
	assertBatchRows(t, warehouse, after, want)
	// A lost successful commit response must reconcile all members, including
	// recreation of tombstones, rather than acknowledge whichever row is first.
	lost := append([]lakerecords.Mutation(nil), mixed...)
	for i := range lost {
		lost[i].ExpectedRevision++
		lost[i].OperationID = "lost-batch"
		lost[i].Delete = false
		lost[i].Raw = []byte(fmt.Sprintf(`{"recreated":%d}`, i))
	}
	endpoint, dropped := dropCatalogCommitResponse(t)
	faulty, e := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
	if e != nil {
		t.Fatal(e)
	}
	results, e := faulty.ApplyBatch(ctx, lost)
	if e != nil || len(results) != len(lost) || dropped.Load() != 1 {
		t.Fatalf("batch reconciliation %d %v dropped=%d", len(results), e, dropped.Load())
	}
	for _, m := range lost {
		want[m.Key.RecordID] = m
	}
	final := batchState(t, warehouse)
	if final.snapshots != after.snapshots+1 {
		t.Fatal("response loss caused extra commits")
	}
	assertBatchRows(t, warehouse, final, want)
	for _, r := range apply(lost) {
		if !r.Replayed {
			t.Fatal("reconciled batch retry rewrote data")
		}
	}
	if state := batchState(t, warehouse); state.snapshot != final.snapshot {
		t.Fatal("reconciled retry committed again")
	}
	// Commit succeeds but the independent reader cannot open. This must not
	// acknowledge a subset. A fresh explicit retry reconciles the entire batch.
	deletes := append([]lakerecords.Mutation(nil), lost...)
	for i := range deletes {
		deletes[i].ExpectedRevision++
		deletes[i].OperationID = "all-deleted"
		deletes[i].Delete = true
		deletes[i].Raw = nil
	}
	var opens atomic.Int32
	verificationFailure, _ := lakerecords.New(func(ctx context.Context) (*sql.DB, error) {
		if opens.Add(1) == 2 {
			return nil, errors.New("injected verification outage")
		}
		return recordOpener(warehouse)(ctx)
	}, "lake", "generic")
	if results, e := verificationFailure.ApplyBatch(ctx, deletes); !errors.Is(e, lakerecords.ErrUnknown) || results != nil {
		t.Fatalf("unverified batch acknowledged: %v %v", results, e)
	}
	deleted := batchState(t, warehouse)
	for _, m := range deletes {
		want[m.Key.RecordID] = m
	}
	assertBatchRows(t, warehouse, deleted, want)
	for _, r := range apply(deletes) {
		if !r.Replayed {
			t.Fatal("unknown outcome replay rewrote tombstones")
		}
	}
	if state := batchState(t, warehouse); state.snapshot != deleted.snapshot || state.snapshots != final.snapshots+1 {
		t.Fatal("delete/reconciliation snapshot count")
	}
	t.Logf("64 inserts: catalog_commits=1 snapshots=1 added_data_files=%d; mixed 71 changes + 1 replay: catalog_commits=1 snapshots=2 added_data_files=%d; lost-response 72 changes: snapshots=1 added_data_files=%d; retained warehouse=%s", initial.addedFiles, after.totalAddedFiles-initial.totalAddedFiles, final.addedFiles, warehouse)
}

func TestLakeBatchMaximum(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	warehouse := bootstrapLake(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "max-tenant", CollectionID: "max-collection"}
	if err = s.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	before := batchState(t, warehouse)
	batch := make([]lakerecords.Mutation, lakerecords.MaxBatchRecords)
	want := map[string]lakerecords.Mutation{}
	for i := range batch {
		batch[i] = lakerecords.Mutation{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprint(i)}, OperationID: "maximum", Raw: []byte(fmt.Sprintf(`{"ordinal":%d,"payload":"%s"}`, i, strings.Repeat("x", 32<<10)))}
		want[batch[i].Key.RecordID] = batch[i]
	}
	results, err := s.ApplyBatch(ctx, batch)
	if err != nil || len(results) != len(batch) {
		t.Fatalf("maximum batch: %d %v", len(results), err)
	}
	after := batchState(t, warehouse)
	if after.snapshots != before.snapshots+1 || after.addedFiles != 1 {
		t.Fatalf("maximum batch amplification: %+v", after)
	}
	assertBatchRows(t, warehouse, after, want)
	t.Logf("128 records, >4 MiB raw, one snapshot and one data file; warehouse=%s", warehouse)
}

func TestLakeBatchConflict(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	warehouse := bootstrapLake(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	if err = s.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	base := lakerecords.Mutation{Key: jsonprofile.RecordKey{Collection: c, RecordID: "shared"}, OperationID: "initial", Raw: []byte(`{"v":0}`)}
	if _, err = s.Apply(ctx, base); err != nil {
		t.Fatal(err)
	}
	initial := batchState(t, warehouse)
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	var forwarded, accepted atomic.Int32
	unblock := func() { once.Do(func() { close(release) }) }
	endpoint := catalogProxy(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/transactions/commit") {
			forwarded.Add(1)
			select {
			case ready <- struct{}{}:
			case <-ctx.Done():
				return false
			}
			select {
			case <-release:
			case <-ctx.Done():
				return false
			}
		}
		return true
	}, func(resp *http.Response) error {
		if resp.Request.Method == "POST" && strings.HasSuffix(resp.Request.URL.Path, "/transactions/commit") && resp.StatusCode == 200 {
			accepted.Add(1)
		}
		return nil
	})
	defer unblock()
	fenced, _ := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
	type outcome struct {
		index   int
		results []lakerecords.Result
		err     error
	}
	out := make(chan outcome, 2)
	batches := make([][]lakerecords.Mutation, 2)
	for i := 0; i < 2; i++ {
		update := base
		update.ExpectedRevision = 1
		update.OperationID = fmt.Sprint("winner-", i)
		update.Raw = []byte(fmt.Sprintf(`{"v":%d}`, i+1))
		insert := base
		insert.Key.RecordID = fmt.Sprint("exclusive-", i)
		insert.OperationID = update.OperationID
		batches[i] = []lakerecords.Mutation{update, insert}
		go func(i int) { results, e := fenced.ApplyBatch(ctx, batches[i]); out <- outcome{i, results, e} }(i)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("both batches did not stage before timeout")
		}
	}
	// Both batches have staged DML, but neither catalog commit has been forwarded.
	// Independent readers must still see the complete previous state.
	assertBatchRows(t, warehouse, initial, map[string]lakerecords.Mutation{"shared": base})
	unblock()
	winner := -1
	for i := 0; i < 2; i++ {
		select {
		case result := <-out:
			if result.err == nil {
				if winner != -1 {
					t.Fatal("both conflicting batches committed")
				}
				winner = result.index
			} else if !errors.Is(result.err, lakerecords.ErrUnknown) || !strings.Contains(result.err.Error(), "Conflict_409") || result.results != nil {
				t.Fatalf("unexpected conflict: %+v", result)
			}
		case <-ctx.Done():
			t.Fatal("conflict results timed out")
		}
	}
	if winner < 0 {
		t.Fatal("neither batch succeeded")
	}
	want := map[string]lakerecords.Mutation{}
	for _, m := range batches[winner] {
		want[m.Key.RecordID] = m
	}
	after := batchState(t, warehouse)
	if after.snapshots != initial.snapshots+2 || forwarded.Load() != 2 || accepted.Load() != 1 {
		t.Fatalf("conflicting batch publication: snapshots %d->%d requests=%d successes=%d", initial.snapshots, after.snapshots, forwarded.Load(), accepted.Load())
	}
	assertBatchRows(t, warehouse, after, want)
	t.Log("one whole batch wins, losing exclusive insert absent; independent read succeeds while both commits are paused")
}
