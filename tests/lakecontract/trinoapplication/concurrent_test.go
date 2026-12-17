package trinoapplication

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

// A finite integrated concurrency oracle, not a throughput claim: a retained
// raw selection is read continuously while six replacements publish through
// HTTP. Every write must become query-visible with the exact new aggregate.
// No seeded tables, scripted SQL, sleep-based publication or model calls.
func TestApplicationConcurrentPublication(t *testing.T) {
	f := applicationFixture(t)
	drain := os.Getenv("TRINO_APPLICATION_VERIFY_DRAIN") == "1"
	verifyOnly := os.Getenv("TRINO_APPLICATION_CONCURRENT_VERIFY_ONLY") == "1"
	if drain && !verifyOnly {
		var existing int
		if err := f.db.QueryRowContext(f.ctx, `SELECT count(*) FROM lake_admission.collections WHERE namespace=$1 AND tenant=$2`, f.namespace, f.tenant).Scan(&existing); err != nil || existing != 0 {
			t.Fatalf("drain oracle needs a fresh tenant: existing=%d err=%v", existing, err)
		}
	}
	col := f.prefix + "_concurrent"
	records := map[string]string{"changing": `{ "owner":"person-a", "members":["person-a","person-b"], "score":7 }`, "stable": `{"owner":"person-b","members":[],"score":11}`}
	if verifyOnly {
		// Audit the retained fixture after all six writes but before the optional
		// delete, including recovery of an append whose publication rolled back.
		// No data writes, coverage seeding, lease edits or resets.
		records["changing"] = `{"owner":"person-c","members":["person-c","person-c","person-b"],"score":25}`
		f.verify(map[string]map[string]string{col: records}, nil, "")
		return
	}
	var after []collectionapi.After
	for _, id := range sortedKeys(records) {
		after = append(after, f.write(col, id, records[id]))
	}
	g, fields := f.schema(col, after, records)
	q := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: col, Generation: g.Generation}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: col, Mode: "records", Output: col}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	var snapshot collectionapi.Result
	if json.Unmarshal(f.expect(col, "POST", "/queries/snapshots/start", q, "", 200), &snapshot) != nil || snapshot.Snapshot == nil || snapshot.Count != 2 {
		t.Fatal("initial snapshot", snapshot)
	}
	ref := snapshot.Snapshot
	want := map[string]string{}
	for id, raw := range records {
		want[id] = raw
	}
	var active, overlapping, reads atomic.Int64
	started, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 12; i++ {
			active.Add(1)
			if i == 0 {
				close(started)
			}
			var result collectionapi.Result
			wire := f.expect(col, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": q}, "", 200)
			active.Add(-1)
			if json.Unmarshal(wire, &result) != nil || !result.Complete || result.Count != 2 {
				t.Error("retained answer incomplete")
				return
			}
			got := map[string]string{}
			for _, r := range result.Records {
				if _, ok := got[r.ID]; ok {
					t.Error("duplicate retained record")
					return
				}
				got[r.ID] = r.Raw
			}
			if !reflect.DeepEqual(got, want) {
				t.Error("concurrent write changed retained raw bytes")
				return
			}
			reads.Add(1)
		}
	}()
	// Join before fixture cleanup even if the writer fails. The shared deadline
	// bounds both clients; it cannot leave an unobserved background test running.
	defer func() { <-done }()
	<-started
	start := time.Now()
	var publicationMS []int64
	for turn := 0; turn < 6; turn++ {
		began := time.Now()
		score := 20 + turn
		records["changing"] = fmt.Sprintf(`{"owner":"person-c","members":["person-c","person-c","person-b"],"score":%d}`, score)
		if active.Load() > 0 {
			overlapping.Add(1)
		}
		receipt := f.write(col, "changing", records["changing"])
		current, _ := f.schema(col, []collectionapi.After{receipt}, records)
		if current.Generation <= g.Generation {
			t.Fatal("publication generation did not advance")
		}
		g = current
		currentQuery := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: col, Mode: "sum", Output: "left", SumField: fields[`$["score"]`]}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
		var answer collectionapi.Result
		before := f.remoteReads()
		if json.Unmarshal(f.expect(col, "POST", "/queries/execute", currentQuery, "", 200), &answer) != nil || !answer.Complete || answer.Count != 2 || answer.Sum == nil || *answer.Sum != fmt.Sprint(score+11) {
			t.Fatal("published aggregate", answer)
		}
		if !hasNewRemoteRead(before, f.remoteReads()) {
			t.Fatal("current read bypassed selected Trino executor")
		}
		publicationMS = append(publicationMS, time.Since(began).Milliseconds())
	}
	<-done
	if reads.Load() != 12 || overlapping.Load() == 0 {
		t.Fatalf("reads=%d writes overlapping reads=%d", reads.Load(), overlapping.Load())
	}
	f.expect(col, "POST", "/queries/snapshots/close", map[string]string{"token": ref.Token}, "", 204)
	t.Logf("concurrent_http_result writes=6 exact_current_sums=6 exact_retained_raw_reads=%d writes_started_during_reads=%d write_to_exact_sum_ms=%v elapsed_ms=%d", reads.Load(), overlapping.Load(), publicationMS, time.Since(start).Milliseconds())
	if drain {
		began := time.Now()
		generation := f.verify(map[string]map[string]string{col: records}, nil, "")
		t.Logf("post_write_exact_statistics_drain_ms=%d", time.Since(began).Milliseconds())
		receipt := f.write(col, "stable", "")
		delete(records, "stable")
		began = time.Now()
		f.verify(map[string]map[string]string{col: records}, map[string][]collectionapi.After{col: {receipt}}, generation)
		t.Logf("post_delete_exact_statistics_drain_ms=%d", time.Since(began).Milliseconds())
	}
}
