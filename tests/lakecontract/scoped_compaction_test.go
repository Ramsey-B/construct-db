package lakecontract

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

//go:embed testdata/scoped-ids.json
var scopedIDsJSON []byte

// Four files in bucket 0 plus a replacement sharing position deletes across
// those files. Unrelated state is four files in one vs ten other buckets.
// Fixture IDs were generated with pinned upstream Iceberg bucket[16](string).
func scopedFixture(t *testing.T, unrelated int) (string, *lakerecords.Store, *lakerecords.Admission, jsonprofile.Collection, [][]string) {
	t.Helper()
	var ids [][]string
	if err := json.Unmarshal(scopedIDsJSON, &ids); err != nil || len(ids) != 11 || len(ids[0]) != 64 {
		t.Fatal("invalid fixed scope fixture", err)
	}
	ctx := context.Background()
	warehouse := bootstrapLake(t)
	open := recordOpener(warehouse)
	db, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "scoped-tenant", CollectionID: "generic-records"}
	encoded, _ := json.Marshal([]string{c.TenantID, c.CollectionID})
	digest := sha256.Sum256(encoded)
	table := "lake.generic.c_" + hex.EncodeToString(digest[:28])
	_, err = db.ExecContext(ctx, "CREATE SCHEMA lake.generic")
	if err == nil {
		_, err = db.ExecContext(ctx, `CREATE TABLE `+table+` (
			tenant_id VARCHAR, collection_id VARCHAR, record_id VARCHAR, revision BIGINT,
			operation_id VARCHAR, deleted BOOLEAN, raw_bytes BLOB, content_hash VARCHAR,
			profile_json BLOB, projection_complete BOOLEAN
		) PARTITIONED BY (bucket(16, record_id)) WITH ('format-version'='2',
			'write.parquet.compression-codec'='zstd', 'write.metadata.delete-after-commit.enabled'='false')`)
	}
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	s, err := lakerecords.New(open, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(queueControl(t), s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	// Seed through the normal automatic publisher, including its frozen-batch
	// unknown-outcome reconciliation. Wait for every submitted group before the
	// next one, preserving exactly the old file/batch layout. No blind resubmit.
	seedCtx, seedStop := context.WithTimeout(ctx, 90*time.Second)
	seedDone := make(chan struct{})
	go func() {
		defer close(seedDone)
		failures := 0
		_ = a.Run(seedCtx, 20*time.Millisecond, func(e error) {
			if seedCtx.Err() != nil {
				return
			}
			failures++
			t.Logf("SCOPED_SEED_RECOVERY attempt=%d error=%v", failures, e)
			if !errors.Is(e, lakerecords.ErrUnknown) || failures > 3 {
				seedStop()
			}
		})
	}()
	defer func() { seedStop(); <-seedDone }()
	publish := func(writes ...lakerecords.Write) {
		receipts, e := a.Submit(seedCtx, writes)
		if e != nil {
			t.Fatal(e)
		}
		for i, w := range writes {
			for {
				r, e := a.Receipt(seedCtx, w.Key, w.OperationID)
				if e != nil {
					t.Fatal(e)
				}
				if r.Complete {
					if r.Revision != receipts[i].Revision {
						t.Fatal("seed revision mismatch")
					}
					break
				}
				if e = workloadWait(seedCtx, time.Now().Add(20*time.Millisecond)); e != nil {
					t.Fatal("seed did not reconcile", e)
				}
			}
		}
	}
	for bucket := 0; bucket <= unrelated; bucket++ {
		width := len(ids[bucket]) / 4
		for start := 0; start < len(ids[bucket]); start += width {
			var writes []lakerecords.Write
			for i := start; i < start+width; i++ {
				writes = append(writes, newQueueWrite(t, a, c, ids[bucket][i], workloadRaw(i, 0)))
			}
			publish(writes...)
		}
	}
	var changes []lakerecords.Write
	for _, i := range []int{0, 16, 32, 48} {
		w := newQueueWrite(t, a, c, ids[0][i], workloadRaw(i, 1))
		if i == 0 {
			w.Delete, w.Raw = true, nil
		}
		changes = append(changes, w)
	}
	publish(changes...)
	seedStop()
	<-seedDone
	return warehouse, s, a, c, ids
}

func scopedArgs(state batchTableState) []string {
	args := []string{"-snapshot", fmt.Sprint(state.snapshot), "-partition-spec", "0", "-bucket", "0", "-data-files", "2"}
	if os.Getenv("LAKE_SCOPED_COMMIT") == "1" {
		args = append([]string{"-scoped-commit"}, args...)
	}
	return args
}

func scopedCommitPasses(small, large compactResult) bool {
	if small.CommitIO.Opens == 0 && large.CommitIO.Opens == 0 && small.CommitIO.ReadBytes == 0 && large.CommitIO.ReadBytes == 0 {
		// Zero physical reads are legitimate only with measured cached validation
		// and real committed output. Retain the 2x physical and logical-work gates.
		return small.CommitMode == "bucket-exclusive" && large.CommitMode == "bucket-exclusive" &&
			small.CommitIO.MetadataCacheHits > 0 && large.CommitIO.MetadataCacheHits > 0 && large.CommitIO.MetadataCacheHits <= 2*small.CommitIO.MetadataCacheHits &&
			small.CommitIO.WriteBytes > 0 && large.CommitIO.WriteBytes > 0 && large.CommitIO.WriteBytes <= 2*small.CommitIO.WriteBytes &&
			small.TotalIO.Opens > 0 && large.TotalIO.Opens > 0 && large.TotalIO.Opens <= 2*small.TotalIO.Opens &&
			small.TotalIO.ReadBytes > 0 && large.TotalIO.ReadBytes > 0 && large.TotalIO.ReadBytes <= 2*small.TotalIO.ReadBytes
	}
	return small.CommitMode == "bucket-exclusive" && large.CommitMode == "bucket-exclusive" &&
		small.CommitIO.Opens > 0 && large.CommitIO.Opens > 0 && small.CommitIO.ReadBytes > 0 && large.CommitIO.ReadBytes > 0 &&
		large.CommitIO.Opens <= small.CommitIO.Opens*2 && large.CommitIO.ReadBytes <= small.CommitIO.ReadBytes*2
}

func TestScopedCachedCommitGate(t *testing.T) {
	var s, l compactResult
	s.CommitMode = "bucket-exclusive"
	s.CommitIO.MetadataCacheHits = 13
	s.CommitIO.WriteBytes = 100
	s.TotalIO.Opens = 13
	s.TotalIO.ReadBytes = 1000
	l = s
	if !scopedCommitPasses(s, l) {
		t.Fatal("cached validation rejected")
	}
	l.CommitIO.MetadataCacheHits = 27
	if scopedCommitPasses(s, l) {
		t.Fatal("unbounded cached work accepted")
	}
	l = s
	l.CommitIO.MetadataCacheHits = 0
	if scopedCommitPasses(s, l) {
		t.Fatal("missing validation accepted")
	}
	l = s
	l.TotalIO.ReadBytes = 2001
	if scopedCommitPasses(s, l) || scopedCommitPasses(compactResult{}, compactResult{}) {
		t.Fatal("invalid physical evidence accepted")
	}
}

func scopedPlanningPasses(small, large compactResult) bool {
	return small.PlanningIO.Opens > 0 && large.PlanningIO.Opens > 0 && small.PlanningIO.ReadBytes > 0 && large.PlanningIO.ReadBytes > 0 &&
		large.PlanningIO.Opens <= small.PlanningIO.Opens*2 && large.PlanningIO.ReadBytes <= small.PlanningIO.ReadBytes*2
}

func TestScopedPlanningGate(t *testing.T) {
	var s, l compactResult
	s.PlanningIO.Opens, s.PlanningIO.ReadBytes = 10, 100
	l.PlanningIO.Opens, l.PlanningIO.ReadBytes = 20, 200
	if !scopedPlanningPasses(s, l) {
		t.Fatal("exact boundary rejected")
	}
	l.PlanningIO.ReadBytes++
	if scopedPlanningPasses(s, l) || scopedPlanningPasses(compactResult{}, compactResult{}) {
		t.Fatal("invalid cost accepted")
	}
}

func TestLakeScopedCompaction(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCOPED_COMPACTION") != "1" {
		t.Skip("explicit scoped maintenance qualification")
	}
	var costs []compactResult
	for _, unrelated := range []int{1, 10} {
		t.Run(fmt.Sprint(unrelated), func(t *testing.T) {
			warehouse, s, a, c, ids := scopedFixture(t, unrelated)
			before := batchState(t, warehouse)
			want := compactRows(t, warehouse, before)
			files := manifestLiveFiles(t, warehouse, before)
			r := compactRun(t, warehouse, before.table, "scoped-partial", scopedArgs(before)...)
			if r.Replayed || r.Noop || r.Scope == "" || r.PlannedDataFiles != 5 || r.PlannedDeleteFiles == 0 || r.RemovedDataFiles != 2 || r.AddedDataFiles != 1 || r.RemovedDeleteFiles != 0 {
				t.Fatalf("unexpected scoped rewrite %+v", r)
			}
			after := batchState(t, warehouse)
			assertCompactRows(t, warehouse, after, want)
			assertCompactRows(t, warehouse, before, want)
			afterFiles := manifestLiveFiles(t, warehouse, after)
			for path, value := range files {
				if strings.HasPrefix(value, "POSITION_DELETES:") && afterFiles[path] != value {
					t.Fatal("shared delete removed")
				}
			}
			wire, _ := json.Marshal(map[string]any{"unrelated_partitions": unrelated, "unrelated_files": 4 * unrelated, "warehouse": warehouse, "result": r})
			t.Logf("scoped_cost %s", wire)
			costs = append(costs, r)
			replay := compactRun(t, warehouse, before.table, "scoped-partial", scopedArgs(before)...)
			if !replay.Replayed || batchState(t, warehouse).snapshot != after.snapshot {
				t.Fatal("scoped replay changed snapshot")
			}
			for _, args := range [][]string{scopedArgs(before), nil, append(scopedArgs(before), "-bucket", "1")} {
				op := "scoped-partial"
				if args != nil && args[len(args)-1] == "2" {
					op = "stale-job"
				}
				b, e := compactCommand(context.Background(), warehouse, before.table, op, "http://catalog:8181/catalog", args...).CombinedOutput()
				if e == nil || (!strings.Contains(string(b), "scope") && !strings.Contains(string(b), "snapshot conflict")) {
					t.Fatalf("invalid scope accepted: %v %s", e, b)
				}
			}
			if batchState(t, warehouse).snapshot != after.snapshot {
				t.Fatal("refused job committed")
			}
			// Subsequent normal writer must preserve both compacted and untouched rows.
			w := newQueueWrite(t, a, c, ids[0][1], workloadRaw(1, 9))
			publishQueue(t, a, w)
			h, e := s.Get(context.Background(), w.Key)
			if e != nil || string(h.Raw) != string(w.Raw) {
				t.Fatal("post-rewrite write", e)
			}
			assertCompactRows(t, warehouse, before, want)
		})
	}
	if len(costs) != 2 || !scopedPlanningPasses(costs[0], costs[1]) {
		t.Errorf("scoped planning growth gate: %+v", costs)
	}
	if os.Getenv("LAKE_SCOPED_COMMIT") == "1" && (len(costs) != 2 || !scopedCommitPasses(costs[0], costs[1])) {
		t.Errorf("scoped commit growth gate: %+v", costs)
	}
}

func TestLakeScopedCompactionFaults(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_SCOPED_COMPACTION") != "1" {
		t.Skip("explicit scoped maintenance faults")
	}
	testLakeScopedCompactionFaults(t, false)
}

func testLakeScopedCompactionFaults(t *testing.T, combined bool) {
	kinds := []string{"data"}
	if combined {
		kinds = append(kinds, "bucket-manifests")
	}
	for _, kind := range kinds {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%v", kind, lost), func(t *testing.T) {
				warehouse, _, a, c, ids := scopedFixture(t, 1)
				if combined {
					state := batchState(t, warehouse)
					compactRun(t, warehouse, state.table, "make-wide", "-kind", "manifests")
					if kind == "data" {
						bucketManifestRepair(t, warehouse, batchState(t, warehouse), "repair-wide")
					}
				}
				before := batchState(t, warehouse)
				args := scopedArgs(before)
				if os.Getenv("LAKE_SCOPE_BIND_CURRENT") == "1" && kind == "data" {
					args = []string{"-scoped-commit", "-snapshot-current", "-partition-spec", "0", "-bucket", "0", "-data-files", "2"}
				}
				if kind != "data" {
					args = []string{"-kind", kind}
				}
				held := compactRows(t, warehouse, before)
				want := held
				var caught atomic.Int32
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				endpoint := catalogProxy(t, func(w http.ResponseWriter, r *http.Request) bool {
					if !lost && r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/") && caught.CompareAndSwap(0, 1) {
						close(entered)
						<-release
					}
					return true
				}, func(resp *http.Response) error {
					if lost && resp.Request.Method == "POST" && strings.Contains(resp.Request.URL.Path, "/tables/") && resp.StatusCode == 200 && caught.CompareAndSwap(0, 1) {
						resp.Body.Close()
						return fmt.Errorf("injected scoped response loss")
					}
					return nil
				})
				ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
				defer cancel()
				type outcome struct {
					b   []byte
					err error
				}
				done := make(chan outcome, 1)
				go func() {
					b, e := compactCommand(ctx, warehouse, before.table, "fault", endpoint, args...).CombinedOutput()
					done <- outcome{b, e}
				}()
				if !lost {
					select {
					case <-entered:
					case out := <-done:
						t.Fatalf("failed before conflict: %v %s", out.err, out.b)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					assertCompactRows(t, warehouse, before, held)
					w := newQueueWrite(t, a, c, ids[0][16], workloadRaw(16, 9))
					d := newQueueWrite(t, a, c, ids[0][32], "")
					d.Delete = true
					publishQueue(t, a, w, d)
					want = compactRows(t, warehouse, batchState(t, warehouse))
					unblock()
				}
				out := <-done
				if out.err == nil || caught.Load() != 1 {
					t.Fatalf("fault not exercised: %v %s", out.err, out.b)
				}
				after := batchState(t, warehouse)
				assertCompactRows(t, warehouse, after, want)
				assertCompactRows(t, warehouse, before, held)
				if lost {
					if !strings.Contains(string(out.b), "unknown") {
						t.Fatalf("expected unknown: %s", out.b)
					}
					r := compactRun(t, warehouse, before.table, "fault", args...)
					if !r.Replayed || batchState(t, warehouse).snapshot != after.snapshot {
						t.Fatal("lost response published twice")
					}
				} else if !strings.Contains(string(out.b), "snapshot conflict") {
					t.Fatalf("expected conflict: %s", out.b)
				}
			})
		}
	}
}
