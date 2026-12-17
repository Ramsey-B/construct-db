package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func bucketMaintenanceEnabled(t *testing.T) {
	t.Helper()
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_BUCKET_MANIFESTS") != "1" || os.Getenv("LAKE_SCOPED_COMMIT") != "1" {
		t.Skip("explicit combined bucket maintenance qualification")
	}
}

func bucketManifestRepair(t *testing.T, warehouse string, state batchTableState, job string) compactResult {
	t.Helper()
	files := manifestLiveFiles(t, warehouse, state)
	r := compactRun(t, warehouse, state.table, job, "-kind", "bucket-manifests")
	if r.Noop || r.Replayed || r.VerifiedManifestFiles == 0 || r.AddedManifests == 0 || r.TotalIO.ReadBytes != r.TotalIO.MetadataBytes {
		t.Fatalf("not a fresh bucket-only metadata repair: %+v", r)
	}
	if !reflect.DeepEqual(files, manifestLiveFiles(t, warehouse, batchState(t, warehouse))) {
		t.Fatal("clustering changed live data/delete files")
	}
	return r
}

// Construct independent raw oracles from fixture inputs, never SQL results.
func bucketQueryChecks(t *testing.T, warehouse string, a *lakerecords.Admission, c jsonprofile.Collection, ids [][]string, unrelated int) func() {
	t.Helper()
	ctx := context.Background()
	raw := map[string]map[string]string{c.CollectionID: {}}
	for bucket := 0; bucket <= unrelated; bucket++ {
		for i, id := range ids[bucket] {
			version := 0
			if bucket == 0 && i%16 == 0 {
				if i == 0 {
					continue
				}
				version = 1
			}
			raw[c.CollectionID][id] = workloadRaw(i, version)
		}
	}
	reader := lakeQueryReader(t, a, warehouse)
	held, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	base := workloadCatalog(c.TenantID).Collections["devices"]
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: base}, Relations: map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
	plans := []lakerecords.QueryPlan{
		{Collection: c.CollectionID, Output: "left", Mode: "sum", SumField: "amount", GroupBy: []string{"region", "flag"}},
		{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "department", `"sales"`), lakeEq("left", "product", `"editor"`), lakeEq("left", "version", `"8"`)}},
		{Relation: "self", Output: "left", Mode: "sum", SumField: "amount", GroupBy: []string{"region"}},
	}
	return func() {
		fresh, e := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
		if e != nil {
			t.Fatal(e)
		}
		for _, p := range plans {
			for _, cut := range []lakerecords.QueryCut{held, fresh} {
				got, e := reader.Execute(ctx, cut, cat, p, lakerecords.QueryLimits{Rows: 1000, Bytes: 1 << 20})
				if e != nil {
					t.Fatal(e)
				}
				assertQueryAnswer(t, got, queryOracle(t, raw, cat, p))
			}
		}
	}
}

func TestLakeBucketMaintenance(t *testing.T) {
	bucketMaintenanceEnabled(t)
	var costs [2][]compactResult
	for _, unrelated := range []int{1, 10} {
		t.Run(fmt.Sprint(unrelated), func(t *testing.T) {
			warehouse, s, a, c, ids := scopedFixture(t, unrelated)
			before := batchState(t, warehouse)
			want := compactRows(t, warehouse, before)
			queries := bucketQueryChecks(t, warehouse, a, c, ids, unrelated)
			// Deliberately reproduce size-only merging, including wide bounds.
			wide := compactRun(t, warehouse, before.table, "make-wide", "-kind", "manifests")
			if wide.Noop || wide.AddedManifests != 1 {
				t.Fatalf("wide fixture: %+v", wide)
			}
			repair := bucketManifestRepair(t, warehouse, batchState(t, warehouse), "repair-wide")
			if repair.AddedManifests != unrelated+1 {
				t.Fatalf("bucket boundaries not repaired: %+v", repair)
			}
			for round := 0; round < 2; round++ {
				state := batchState(t, warehouse)
				files := manifestLiveFiles(t, warehouse, state)
				job := fmt.Sprintf("combined-data-%d", round)
				r := compactRun(t, warehouse, state.table, job, scopedArgs(state)...)
				if r.Noop || r.Replayed || r.PlannedDataFiles != 5-round || r.RemovedDataFiles != 2 || r.AddedDataFiles != 1 || r.RemovedDeleteFiles != 0 {
					t.Fatalf("scoped data: %+v", r)
				}
				costs[round] = append(costs[round], r)
				wire, _ := json.Marshal(map[string]any{"unrelated_files": 4 * unrelated, "round": round, "warehouse": warehouse, "result": r})
				t.Logf("combined_cost %s", wire)
				after := batchState(t, warehouse)
				afterFiles := manifestLiveFiles(t, warehouse, after)
				for path, value := range files {
					if strings.HasPrefix(value, "POSITION_DELETES:") && afterFiles[path] != value {
						t.Fatal("shared delete removed")
					}
				}
				bucketManifestRepair(t, warehouse, after, fmt.Sprintf("combine-%d", round))
				after = batchState(t, warehouse)
				assertCompactRows(t, warehouse, after, want)
				assertCompactRows(t, warehouse, before, want)
				queries()
				noop := compactRun(t, warehouse, state.table, fmt.Sprintf("optimal-%d", round), "-kind", "bucket-manifests")
				if !noop.Noop || batchState(t, warehouse).snapshot != after.snapshot {
					t.Fatal("cluster repair did not converge")
				}
				replay := compactRun(t, warehouse, state.table, job, scopedArgs(state)...)
				if !replay.Replayed || batchState(t, warehouse).snapshot != after.snapshot {
					t.Fatal("data replay changed clustered snapshot")
				}
			}
			// Job IDs remain bound to clustering versus size-only merging.
			clusteredHead := batchState(t, warehouse).snapshot
			b, err := compactCommand(context.Background(), warehouse, before.table, "repair-wide", "http://catalog:8181/catalog", "-kind", "manifests").CombinedOutput()
			if err == nil || !strings.Contains(string(b), "another operation kind") || batchState(t, warehouse).snapshot != clusteredHead {
				t.Fatalf("cross-mode replay: %v %s", err, b)
			}
			replace := newQueueWrite(t, a, c, ids[0][1], workloadRaw(1, 9))
			deleteRecord := newQueueWrite(t, a, c, ids[0][2], "")
			deleteRecord.Delete = true
			publishQueue(t, a, replace, deleteRecord)
			h, err := s.Get(context.Background(), replace.Key)
			if err != nil || string(h.Raw) != string(replace.Raw) {
				t.Fatal("post-maintenance replacement", err)
			}
			h, err = s.Head(context.Background(), deleteRecord.Key)
			if err != nil || !h.Deleted {
				t.Fatal("post-maintenance deletion", err)
			}
			current := compactRows(t, warehouse, batchState(t, warehouse))
			if len(current) != len(want) {
				t.Fatal("post-maintenance writer changed record population")
			}
			for id, fingerprint := range want {
				if id != replace.Key.RecordID && id != deleteRecord.Key.RecordID && current[id] != fingerprint {
					t.Fatal("post-maintenance writer changed an unrelated record")
				}
			}
			assertCompactRows(t, warehouse, before, want)
		})
	}
	for round, results := range costs {
		if len(results) != 2 || !scopedPlanningPasses(results[0], results[1]) || !scopedCommitPasses(results[0], results[1]) {
			t.Errorf("combined growth round=%d: %+v", round, results)
		}
	}
}

func TestLakeBucketMaintenanceFaults(t *testing.T) {
	bucketMaintenanceEnabled(t)
	testLakeScopedCompactionFaults(t, true)
}
