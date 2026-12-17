package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// A finite offered-load test, not a closed-loop write/readiness benchmark.
func TestLakeFieldRangeWrites(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated bucket fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	warehouse, db, store, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a}
	if os.Getenv("LAKE_RANGE_TIMING") == "1" {
		var mu sync.Mutex
		phases := map[string]time.Duration{}
		turns, staged, merged, splits := 0, 0, 0, 0
		restored, reusedUnits := 0, 0
		h.rangeObserver = func(v schemacatalog.RangeTiming) {
			mu.Lock()
			defer mu.Unlock()
			turns++
			staged += v.Staged
			merged += v.Merged
			splits += v.Split
			restored += v.Restored
			reusedUnits += v.ReusedUnits
			for k, d := range v.Phases {
				phases[k] += d
			}
		}
		t.Cleanup(func() {
			mu.Lock()
			defer mu.Unlock()
			ms := map[string]int64{}
			for k, d := range phases {
				ms[k] = d.Milliseconds()
			}
			b, _ := json.Marshal(ms)
			t.Logf("range_timing turns=%d staged=%d merged=%d splits=%d restored=%d reused_units=%d phase_ms=%s", turns, staged, merged, splits, restored, reusedUnits, b)
		})
	}
	h.open()
	defer h.close()
	h.stop()
	h.stop = nil
	c := jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "wide"}
	if err := store.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	const width, offers = 2304, 24
	const base int64 = 9007199254740993
	raw := func(cost int64, matches bool) string {
		m := map[string]any{"zCost": cost, "zMembers": []map[string]any{{"id": "chosen", "active": matches}, {"id": "other", "active": true}}}
		for i := 0; i < width; i++ {
			m[fmt.Sprintf("aNoise%04d", i)] = i
		}
		b, _ := json.Marshal(m)
		return " " + string(b) + "\n"
	}
	stable, decoy := raw(1, true), raw(100, false)
	var writes []lakerecords.Write
	for i := 0; i < 4; i++ {
		writes = append(writes, newQueueWrite(t, a, c, fmt.Sprintf("s%d", i), stable), newQueueWrite(t, a, c, fmt.Sprintf("d%d", i), decoy))
	}
	publishQueue(t, a, writes...)
	publishQueue(t, a, newQueueWrite(t, a, c, "hot", raw(base, true)))
	repo, _ := schemapg.New(db, warehouse)
	h.startWorkers()
	// Require actual unfinished initial range work before offering changes.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var pending int
		if e := db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.range_heads h JOIN json_schema.range_builds b ON b.id=h.build WHERE h.namespace=$1 AND b.pending>0`, warehouse).Scan(&pending); e != nil {
			t.Fatal(e)
		}
		if pending > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("did not observe initial unfinished range work")
		}
		time.Sleep(5 * time.Millisecond)
	}
	type ack struct {
		op  string
		lag time.Duration
		err error
	}
	acks := make(chan ack, offers)
	writerDone := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(writerDone)
		for i := 1; i <= offers; i++ {
			if e := workloadWait(ctx, start.Add(time.Duration(i-1)*time.Second)); e != nil {
				acks <- ack{err: e}
				return
			}
			lag := time.Since(start.Add(time.Duration(i-1) * time.Second))
			if lag > 250*time.Millisecond {
				acks <- ack{err: fmt.Errorf("offer lag %s", lag)}
				return
			}
			call, done := context.WithTimeout(ctx, 2*time.Second)
			b, e := ingestHTTP(call, h.server.URL, c.CollectionID, "hot", "POST", "/operations", "", "", 201)
			var token struct {
				Operation string `json:"operation_id"`
			}
			if e == nil {
				e = json.Unmarshal(b, &token)
				if token.Operation == "" {
					e = fmt.Errorf("missing operation")
				}
			}
			method, body := "PUT", raw(base+int64(i), i%2 == 0)
			if i%5 == 3 {
				method, body = "DELETE", ""
			}
			if e == nil {
				_, e = ingestHTTP(call, h.server.URL, c.CollectionID, "hot", method, "", body, token.Operation, 202)
			}
			done()
			acks <- ack{op: token.Operation, lag: lag, err: e}
			if e != nil {
				return
			}
		}
	}()
	defer func() { cancel(); <-writerDone }()
	var first collectionapi.Result
	var firstQuery collectionapi.Query
	var firstSum string
	var firstMS int64
	accepted, late, unready, conflicts, maxPending, maxSchemaPending := 0, 0, 0, 0, 0, int64(0)
	ages := map[string]*ingestQueueAge{}
	wantFinal := false
	// Inspect bytes independently of profiler statistics and query aggregates.
	checkRecords := func(result collectionapi.Result) string {
		t.Helper()
		if !result.Complete || result.Count != int64(len(result.Records)) {
			t.Fatal("incomplete result")
		}
		sum := big.NewInt(0)
		seen := map[string]bool{}
		for _, record := range result.Records {
			if seen[record.ID] {
				t.Fatal("duplicate parent", record.ID)
			}
			seen[record.ID] = true
			if record.ID != "hot" {
				if len(record.ID) != 2 || record.ID[0] != 's' || record.ID[1] < '0' || record.ID[1] > '3' || record.Raw != stable {
					t.Fatal("wrong correlated membership/raw bytes", record.ID)
				}
				sum.Add(sum, big.NewInt(1))
				continue
			}
			var doc struct {
				Cost int64 `json:"zCost"`
			}
			if json.Unmarshal([]byte(record.Raw), &doc) != nil {
				t.Fatal("invalid raw")
			}
			epoch := doc.Cost - base
			if epoch < 0 || epoch > offers || epoch%2 != 0 || epoch%5 == 3 || record.Raw != raw(doc.Cost, true) {
				t.Fatal("hot record not an original matching version", epoch)
			}
			sum.Add(sum, big.NewInt(doc.Cost))
		}
		for i := 0; i < 4; i++ {
			if !seen[fmt.Sprintf("s%d", i)] {
				t.Fatal("missing stable parent", i)
			}
		}
		if wantFinal && (len(result.Records) != 5 || !seen["hot"] || sum.String() != strconv.FormatInt(base+offers+4, 10)) {
			t.Fatal("final selection did not include the latest matching hot record", sum.String())
		}
		return sum.String()
	}
	checkSum := func(q collectionapi.Query, retained collectionapi.Result, expected string) {
		t.Helper()
		q.Plan.Mode = "sum"
		b := h.expect("primary", c.CollectionID, "POST", "/queries/snapshots/execute", map[string]any{"token": retained.Snapshot.Token, "query": q}, "", 200)
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != retained.Count || result.Sum == nil || *result.Sum != expected {
			t.Fatal("same-cut sum differs from independent raw oracle", string(b), expected)
		}
	}
	cacheBefore := map[string]int64{}
	sample := func() bool {
		code, b := h.call("primary", c.CollectionID, "POST", "/schema", map[string]any{}, "")
		var schema collectionapi.Schema
		if code == 409 {
			unready++
			return false
		}
		if code != 200 || json.Unmarshal(b, &schema) != nil {
			t.Fatal("schema response", code, string(b))
		}
		if schema.State != "ready" {
			unready++
			return false
		}
		fields, e := repo.Search(ctx, c, schemacatalog.Search{Revision: schema.Generation, Text: "z", Limit: 16})
		if e == schemacatalog.ErrConflict {
			conflicts++
			return false
		}
		if e != nil {
			t.Fatal(e)
		}
		ids := map[string]string{}
		for _, f := range fields.Fields {
			ids[f.Path] = f.ID
		}
		q := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: c.CollectionID, Generation: schema.Generation}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: c.CollectionID, Output: c.CollectionID, Mode: "records", SumField: ids[`$["zCost"]`], Predicates: []queryspec.Predicate{{Side: c.CollectionID, Field: ids[`$["zMembers"][]["id"]`], Op: "eq", Value: json.RawMessage(`"chosen"`)}, {Side: c.CollectionID, Field: ids[`$["zMembers"][]["active"]`], Op: "eq", Value: json.RawMessage(`true`)}}}, Limits: queryspec.Limits{Rows: 20, Bytes: 1 << 20}}
		// SumField is only valid on aggregate plans. Keep it outside the record request.
		cost := q.Plan.SumField
		q.Plan.SumField = ""
		code, b = h.call("primary", c.CollectionID, "POST", "/queries/snapshots/start", q, "")
		if code == 409 {
			conflicts++
			return false
		}
		if code != 200 {
			t.Fatal("current snapshot", code, string(b))
		}
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || result.Snapshot == nil {
			t.Fatal("missing snapshot")
		}
		expected := checkRecords(result)
		q.Plan.SumField = cost
		checkSum(q, result, expected)
		accepted++
		if time.Since(start) >= 12*time.Second && time.Since(start) < 24*time.Second {
			late++
		}
		if first.Snapshot == nil {
			first, firstQuery, firstSum = result, q, expected
			firstMS = time.Since(start).Milliseconds()
			rows, e := db.QueryContext(ctx, `SELECT cache_key,revision FROM json_schema.range_units WHERE namespace=$1`, warehouse)
			if e != nil {
				t.Fatal(e)
			}
			for rows.Next() {
				var k string
				var v int64
				if e = rows.Scan(&k, &v); e != nil {
					t.Fatal(e)
				}
				cacheBefore[k] = v
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				t.Fatal(e)
			}
		} else {
			h.expect("primary", c.CollectionID, "POST", "/queries/snapshots/close", map[string]string{"token": result.Snapshot.Token}, "", 204)
		}
		return true
	}
	var lastBuild int64
	lastRanges, buildChanges := 0, 0
	for time.Since(start) < 24*time.Second {
		var build int64
		var ranges int
		if e := db.QueryRowContext(ctx, `SELECT h.build,(SELECT count(*) FROM json_schema.range_work w WHERE w.build=h.build) FROM json_schema.range_heads h WHERE h.namespace=$1`, warehouse).Scan(&build, &ranges); e != nil {
			t.Fatal(e)
		}
		if lastBuild != 0 && build != lastBuild {
			buildChanges++
			if ranges < lastRanges {
				t.Fatal("source change discarded split plan", lastRanges, ranges)
			}
		}
		lastBuild, lastRanges = build, ranges
		backlog, e := sampleIngest(ctx, h, ages)
		if e != nil {
			t.Fatal(e)
		}
		maxPending = max(maxPending, backlog.Pending)
		maxSchemaPending = max(maxSchemaPending, backlog.SchemaPending)
		sample()
		time.Sleep(250 * time.Millisecond)
	}
	<-writerDone
	close(acks)
	count := 0
	last := ""
	var maxLag time.Duration
	for ack := range acks {
		if ack.err != nil {
			t.Fatal(ack.err)
		}
		count++
		last = ack.op
		maxLag = max(maxLag, ack.lag)
	}
	if count != offers {
		t.Fatal("missed offers", count)
	}
	t.Logf("wide_writes offers=%d first_answer_ms=%d accepted=%d late=%d unready=%d conflicts=%d pending_max=%d schema_pending_max=%d max_offer_lag_ms=%d build_changes=%d ranges=%d", count, firstMS, accepted, late, unready, conflicts, maxPending, maxSchemaPending, maxLag.Milliseconds(), buildChanges, lastRanges)
	// Diagnose availability before any drain: eventual catch-up is not this gate.
	if first.Snapshot == nil || late < 3 {
		t.Error("wide schema did not serve at least three exact current samples in the second half of continuing writes")
	}
	drain := time.Now()
	for {
		backlog, e := sampleIngest(ctx, h, ages)
		if e != nil {
			t.Fatal(e)
		}
		if backlog.Pending == 0 && backlog.SchemaPending == 0 {
			break
		}
		if time.Since(drain) > 20*time.Second {
			t.Fatal("wide queues failed to drain", backlog)
		}
		time.Sleep(50 * time.Millisecond)
	}
	g := h.ready("primary", c.CollectionID, []collectionapi.After{{RecordID: "hot", OperationID: last}})
	drainMS := time.Since(drain).Milliseconds()
	wantFinal = true
	if !sample() {
		t.Fatal("final current query unavailable")
	}
	var reused int
	rows, e := db.QueryContext(ctx, `SELECT cache_key,revision FROM json_schema.range_units WHERE namespace=$1`, warehouse)
	if e != nil {
		t.Fatal(e)
	}
	for rows.Next() {
		var k string
		var v int64
		if e = rows.Scan(&k, &v); e != nil {
			t.Fatal(e)
		}
		if cacheBefore[k] == v {
			reused++
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		t.Fatal(e)
	}
	if reused == 0 {
		t.Error("no unchanged unit/range cache checkpoints survived")
	}
	h.close()
	h.open()
	if first.Snapshot != nil {
		checkSum(firstQuery, first, firstSum)
		q := firstQuery
		q.Plan.SumField = ""
		b := h.expect("primary", c.CollectionID, "POST", "/queries/snapshots/execute", map[string]any{"token": first.Snapshot.Token, "query": q}, "", 200)
		var old collectionapi.Result
		if json.Unmarshal(b, &old) != nil || !reflect.DeepEqual(old.Records, first.Records) {
			t.Fatal("historical raw bytes changed after restart")
		}
	}
	if !sample() {
		t.Fatal("current query unavailable after restart")
	}
	// Exact final raw bytes and cost are also bound to the latest admitted receipt.
	b := h.expect("primary", c.CollectionID, "GET", "/records/hot", nil, "", 200)
	if string(b) != raw(base+offers, true) {
		t.Fatal("latest raw record", string(b))
	}
	t.Logf("wide_writes final_generation=%d drain_ms=%d unchanged_cache_rows=%d final_cost=%s historical_restart=true", g.Generation, drainMS, reused, strconv.FormatInt(base+offers, 10))
}
