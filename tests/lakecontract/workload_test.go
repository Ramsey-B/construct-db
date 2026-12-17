package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Fixed ROADMAP P1 workload; deliberately not a tunable benchmark ladder.
// Setup is excluded. Offered rates, duration, resources and gates are fixed.
// Two submitters, two automatic publishers and two independent query clients.
// Query oracle reads only pinned identity/revision/deletion columns and resolves
// those revisions to independently retained original input, never engine JSON.
var workloadCollections = []string{"devices", "users", "software", "orders", "customers", "line-items"}

type workloadVersion struct {
	raw     string
	deleted bool
}
type workloadWrite struct {
	w         lakerecords.Write
	scheduled time.Time
	revision  int64
}
type workloadState struct {
	sync.Mutex
	history           map[jsonprofile.RecordKey]map[int64]workloadVersion
	minimum           map[jsonprofile.RecordKey]int64
	writes            map[string]workloadWrite
	completed         map[string]bool
	writeMS, queryMS  []float64
	maxPendingSeconds float64
	workerErrors      int
	publicationPhases map[string]workloadPhase
}

type workloadPhase struct {
	Attempts int     `json:"attempts"`
	Records  int     `json:"records"`
	TotalMS  float64 `json:"total_ms"`
}

func workloadID(tenant, collection string, i int) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("fixed-seed-831/%s/%s/%d", tenant, collection, i))))[:32]
}
func workloadRaw(i, phase int) string {
	region := fmt.Sprintf(`,"region":"r%d"`, i%8)
	if i%13 == 0 {
		region = `,"region":null`
	} else if i%17 == 0 {
		region = ""
	}
	products := `[{"name":"editor","version":"8"},{"name":"editor","version":"8"}]`
	if (i+phase)%3 == 0 {
		products = `[{"name":"editor","version":"7"},{"name":"other","version":"8"}]`
	}
	return fmt.Sprintf(` {"key":"entity-%03d","owner":"entity-%03d","realm":"realm-%d","amount":%d,"flag":%t%s,"departments":[{"name":"sales","products":%s},{"name":"other","products":[{"name":"editor","version":"8"}]}],"Name":"UPPER","name":"lower","phase":%d} `, i%100, i%100, i%2, 9007199254740993+int64(i+phase), i%2 == 0, region, products, phase)
}
func workloadCatalog(tenant string) lakerecords.QueryCatalog {
	cat := lakerecords.QueryCatalog{Tenant: tenant, Collections: map[string]lakerecords.QueryCollection{}, Relations: map[string]lakerecords.QueryRelation{}}
	for i, name := range workloadCollections {
		cat.Collections[name] = lakerecords.QueryCollection{Fields: map[string]lakerecords.QueryField{
			"key": {Path: []string{"key"}, Type: "string"}, "owner": {Path: []string{"owner"}, Type: "string"}, "realm": {Path: []string{"realm"}, Type: "string"}, "amount": {Path: []string{"amount"}, Type: "integer"}, "region": {Path: []string{"region"}, Type: "string"}, "flag": {Path: []string{"flag"}, Type: "boolean"},
			"department": {Array: []string{"departments"}, Path: []string{"name"}, Type: "string"}, "product": {Array: []string{"departments"}, Nested: [][]string{{"products"}}, Path: []string{"name"}, Type: "string"}, "version": {Array: []string{"departments"}, Nested: [][]string{{"products"}}, Path: []string{"version"}, Type: "string"},
		}}
		cat.Relations[name] = lakerecords.QueryRelation{Left: name, Right: workloadCollections[(i+1)%6], Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}
	}
	return cat
}
func workloadPlan(i int) (lakerecords.QueryPlan, []string) {
	name := workloadCollections[(i/6)%6]
	p := lakerecords.QueryPlan{Collection: name, Output: "left", Mode: "count"}
	cols := []string{name}
	switch i % 6 {
	case 0:
		p.Mode = "records"
		p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "key", `"entity-017"`)}
	case 1:
		p.Mode = "sum"
		p.SumField = "amount"
	case 2:
		p.GroupBy = []string{"region", "flag"}
	case 3:
		p.Mode = "sum"
		p.SumField = "amount"
		p.GroupBy = []string{"region"}
		p.Collection = ""
		p.Relation = name
		cols = append(cols, workloadCollections[((i/6)%6+1)%6])
	case 4:
		p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "department", `"sales"`), lakeEq("left", "product", `"editor"`), lakeEq("left", "version", `"8"`)}
	case 5:
		p.GroupBy = []string{"region"}
		p.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "department", `"sales"`), lakeEq("left", "product", `"editor"`), lakeEq("left", "version", `"8"`)}
	}
	return p, cols
}
func workloadWait(ctx context.Context, at time.Time) error {
	timer := time.NewTimer(time.Until(at))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
func workloadP95(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	copy := append([]float64{}, values...)
	sort.Float64s(copy)
	return copy[(len(copy)*95+99)/100-1]
}

func TestLakeConcurrentWorkload(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_WORKLOAD") != "1" {
		t.Skip("fixed five-minute workload is separately opt-in")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Minute)
	defer cancel()
	warehouse, control, s, _, _ := queueFixture(t)
	s, err := s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	state := &workloadState{history: map[jsonprofile.RecordKey]map[int64]workloadVersion{}, minimum: map[jsonprofile.RecordKey]int64{}, writes: map[string]workloadWrite{}, completed: map[string]bool{}, publicationPhases: map[string]workloadPhase{}}
	for tenantIndex := 0; tenantIndex < 2; tenantIndex++ {
		tenant := fmt.Sprintf("workload-%d", tenantIndex)
		for _, name := range workloadCollections {
			col := jsonprofile.Collection{TenantID: tenant, CollectionID: name}
			if err = s.EnsureCollection(ctx, col); err != nil {
				t.Fatal(err)
			}
			for start := 0; start < 1000; start += 128 {
				var writes []lakerecords.Write
				for i := start; i < start+128 && i < 1000; i++ {
					w := newQueueWrite(t, a, col, workloadID(tenant, name, i), workloadRaw(i, 0))
					writes = append(writes, w)
					state.history[w.Key] = map[int64]workloadVersion{1: {raw: string(w.Raw)}}
					state.minimum[w.Key] = 1
				}
				publishQueue(t, a, writes...)
			}
		}
	}
	t.Logf("seed complete: 2 tenants x 6 collections x 1000 records; warehouse=%s", warehouse)
	var seededThrough int64
	if err = control.QueryRowContext(ctx, `SELECT max(seq) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&seededThrough); err != nil {
		t.Fatal(err)
	}
	readers := []*lakerecords.QueryReader{lakeQueryReader(t, a, warehouse), lakeQueryReader(t, a, warehouse)}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	errorsCh := make(chan error, 16)
	fail := func(e error) {
		select {
		case errorsCh <- e:
		default:
		}
		stop()
	}
	var background sync.WaitGroup
	for worker := 0; worker < 2; worker++ {
		background.Add(1)
		go func() {
			defer background.Done()
			traceCtx := lakerecords.WithPublicationObserver(runCtx, func(e lakerecords.PublicationEvent) {
				if e.Started {
					return
				}
				state.Lock()
				p := state.publicationPhases[e.Phase]
				p.Attempts++
				p.Records += e.Records
				p.TotalMS += float64(e.Elapsed) / float64(time.Millisecond)
				state.publicationPhases[e.Phase] = p
				state.Unlock()
			})
			_ = a.Run(traceCtx, 20*time.Millisecond, func(e error) { state.Lock(); state.workerErrors++; state.Unlock(); t.Logf("worker retry: %v", e) })
		}()
	}
	start := time.Now().Add(time.Second)
	background.Add(1)
	go func() {
		defer background.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		nextLog := start.Add(30 * time.Second)
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
			}
			rows, e := control.QueryContext(runCtx, `SELECT operation_id FROM lake_admission.receipts WHERE namespace=$1 AND seq>$2 AND complete`, warehouse, seededThrough)
			if e != nil {
				if runCtx.Err() == nil {
					fail(e)
				}
				return
			}
			for rows.Next() {
				var op string
				if e = rows.Scan(&op); e != nil {
					break
				}
				state.Lock()
				w, ok := state.writes[op]
				if ok && !state.completed[op] {
					state.completed[op] = true
					if w.revision > state.minimum[w.w.Key] {
						state.minimum[w.w.Key] = w.revision
					}
					state.writeMS = append(state.writeMS, float64(time.Since(w.scheduled).Microseconds())/1000)
				}
				state.Unlock()
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				if runCtx.Err() == nil {
					fail(e)
				}
				return
			}
			var pending int64
			var age float64
			e = control.QueryRowContext(runCtx, `SELECT count(*),coalesce(max(extract(epoch FROM(clock_timestamp()-created_at))),0) FROM lake_admission.receipts WHERE namespace=$1 AND NOT complete`, warehouse).Scan(&pending, &age)
			if e != nil {
				if runCtx.Err() == nil {
					fail(e)
				}
				return
			}
			state.Lock()
			if age > state.maxPendingSeconds {
				state.maxPendingSeconds = age
			}
			completed, queries := len(state.completed), len(state.queryMS)
			state.Unlock()
			if time.Now().After(nextLog) {
				t.Logf("elapsed_s=%.1f complete=%d queries=%d pending=%d oldest_pending_s=%.3f", time.Since(start).Seconds(), completed, queries, pending, age)
				nextLog = nextLog.Add(30 * time.Second)
			}
			if age > 10 {
				fail(fmt.Errorf("oldest pending %.3fs exceeds fixed 10s gate", age))
				return
			}
		}
	}()
	var clients sync.WaitGroup
	for tenantIndex := 0; tenantIndex < 2; tenantIndex++ {
		tenant := fmt.Sprintf("workload-%d", tenantIndex)
		clients.Add(1)
		go func() {
			defer clients.Done()
			for i := 0; i < 1500; i++ {
				scheduled := start.Add(time.Duration(i) * 200 * time.Millisecond)
				if workloadWait(runCtx, scheduled) != nil {
					return
				}
				name := workloadCollections[i%6]
				round := i / 6
				phase := round % 4
				index := 1000 + round/4
				key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: name}, RecordID: workloadID(tenant, name, index)}
				op, e := a.IssueOperation(runCtx, key)
				if e != nil {
					fail(e)
					return
				}
				w := lakerecords.Write{Key: key, OperationID: op, Raw: []byte(workloadRaw(index, phase))}
				if phase == 2 {
					w.Delete = true
					w.Raw = nil
				}
				revision := int64(phase + 1)
				state.Lock()
				if state.history[key] == nil {
					state.history[key] = map[int64]workloadVersion{}
				}
				state.history[key][revision] = workloadVersion{string(w.Raw), w.Delete}
				state.writes[op] = workloadWrite{w, scheduled, revision}
				state.Unlock()
				if _, e = a.Submit(runCtx, []lakerecords.Write{w}); e != nil {
					fail(e)
					return
				}
			}
		}()
		clients.Add(1)
		go func(reader *lakerecords.QueryReader) {
			defer clients.Done()
			cat := workloadCatalog(tenant)
			for i := 0; i < 300; i++ {
				scheduled := start.Add(time.Duration(i) * time.Second)
				if workloadWait(runCtx, scheduled) != nil {
					return
				}
				plan, cols := workloadPlan(i)
				// Copy acknowledged minima BEFORE capture. Every such key, including
				// tombstones, must exist at at least this revision in the captured cut.
				minimum := map[jsonprofile.RecordKey]int64{}
				state.Lock()
				for key, rev := range state.minimum {
					if key.TenantID == tenant {
						for _, col := range cols {
							if key.CollectionID == col {
								minimum[key] = rev
							}
						}
					}
				}
				state.Unlock()
				cut, e := reader.Capture(runCtx, tenant, cols, nil)
				if e != nil {
					fail(e)
					return
				}
				got, e := reader.Execute(runCtx, cut, cat, plan, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
				if e != nil {
					fail(fmt.Errorf("query %s/%d: %w", tenant, i, e))
					return
				}
				latency := float64(time.Since(scheduled).Microseconds()) / 1000
				// Oracle resolution is outside reported query latency but inside this
				// client's one-per-second schedule, so oracle overhead cannot hide lag.
				db, e := recordOpener(warehouse)(runCtx)
				if e != nil {
					fail(e)
					return
				}
				raw := map[string]map[string]string{}
				for _, snap := range cut.Snapshots() {
					raw[snap.Collection] = map[string]string{}
					rows, e := db.QueryContext(runCtx, `SELECT record_id,revision,deleted FROM iceberg_scan(?,snapshot_from_id:=?)`, snap.MetadataLocation, snap.SnapshotID)
					if e != nil {
						db.Close()
						fail(e)
						return
					}
					seen := map[string]bool{}
					for rows.Next() {
						var id string
						var rev int64
						var deleted bool
						if e = rows.Scan(&id, &rev, &deleted); e != nil {
							break
						}
						key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: snap.Collection}, RecordID: id}
						state.Lock()
						v, ok := state.history[key][rev]
						state.Unlock()
						if !ok || seen[id] || v.deleted != deleted || rev < minimum[key] {
							e = fmt.Errorf("snapshot identity/revision/visibility mismatch %s/%s/%d", snap.Collection, id, rev)
							break
						}
						seen[id] = true
						delete(minimum, key)
						if !deleted {
							raw[snap.Collection][id] = v.raw
						}
					}
					if e == nil {
						e = rows.Err()
					}
					rows.Close()
					if e != nil {
						db.Close()
						fail(e)
						return
					}
				}
				db.Close()
				if len(minimum) != 0 {
					fail(fmt.Errorf("snapshot missed %d acknowledged keys", len(minimum)))
					return
				}
				want := queryOracle(t, raw, cat, plan)
				sortQueryGroups(got.Groups)
				if !got.Complete || got.Count != want.Count || !reflect.DeepEqual(got.Sum, want.Sum) || !reflect.DeepEqual(got.Records, want.Records) || !reflect.DeepEqual(got.Groups, want.Groups) {
					fail(fmt.Errorf("wrong answer %s/%d got=%+v want=%+v", tenant, i, got, want))
					return
				}
				state.Lock()
				state.queryMS = append(state.queryMS, latency)
				state.Unlock()
			}
		}(readers[tenantIndex])
	}
	clientsDone := make(chan struct{})
	go func() { clients.Wait(); close(clientsDone) }()
	select {
	case <-clientsDone:
	case <-runCtx.Done():
	}
	if runCtx.Err() == nil {
		_ = workloadWait(runCtx, start.Add(5*time.Minute))
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			state.Lock()
			done := len(state.completed) == 3000
			state.Unlock()
			if done {
				break
			}
			if workloadWait(runCtx, time.Now().Add(100*time.Millisecond)) != nil {
				break
			}
		}
	}
	stop()
	clients.Wait()
	background.Wait()
	state.Lock()
	report := map[string]any{"warehouse": warehouse, "offered_mutations": len(state.writes), "completed_mutations": len(state.completed), "verified_queries": len(state.queryMS), "write_p95_ms": workloadP95(state.writeMS), "query_p95_ms": workloadP95(state.queryMS), "max_pending_seconds": state.maxPendingSeconds, "worker_errors": state.workerErrors, "elapsed_seconds": time.Since(start).Seconds()}
	report["publication_phases"] = state.publicationPhases
	state.Unlock()
	wire, _ := json.Marshal(report)
	t.Logf("WORKLOAD_RESULT %s", wire)
	select {
	case e := <-errorsCh:
		t.Fatal(e)
	default:
	}
	if len(state.completed) != 3000 || len(state.queryMS) != 600 || workloadP95(state.writeMS) > 2000 || workloadP95(state.queryMS) > 5000 || state.maxPendingSeconds > 10 {
		t.Fatal("fixed concurrent-workload gate failed; retain data and diagnose before another run")
	}
}

// Read-only reproduction on a retained failed workload, without publishers.
// Reconstruct original input from the fixed generator and physical revision.
func TestLakeWorkloadRetainedQuery(t *testing.T) {
	warehouse := os.Getenv("LAKE_WORKLOAD_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("retained workload diagnostic only")
	}
	ctx := context.Background()
	control := queueControl(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	reader := lakeQueryReader(t, a, warehouse)
	for _, tenant := range []string{"workload-0", "workload-1"} {
		plan, cols := workloadPlan(4)
		cat := workloadCatalog(tenant)
		cut, err := reader.Capture(ctx, tenant, cols, nil)
		if err != nil {
			t.Fatal(err)
		}
		snap := cut.Snapshots()[0]
		db, err := recordOpener(warehouse)(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var n, complete, rawBytes, profileBytes int64
		err = db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE json_extract(decode(profile_json),'/coverage_complete')='true'::JSON),sum(octet_length(raw_bytes)),sum(octet_length(profile_json)) FROM iceberg_scan(?,snapshot_from_id:=?) WHERE NOT deleted`, snap.MetadataLocation, snap.SnapshotID).Scan(&n, &complete, &rawBytes, &profileBytes)
		if err != nil {
			db.Close()
			t.Fatal(err)
		}
		t.Logf("tenant=%s rows=%d complete_profiles=%d raw_bytes=%d profile_bytes=%d snapshot=%d", tenant, n, complete, rawBytes, profileBytes, snap.SnapshotID)
		indices := map[string]int{}
		for i := 0; i < 1100; i++ {
			indices[workloadID(tenant, cols[0], i)] = i
		}
		raw := map[string]map[string]string{cols[0]: {}}
		rows, err := db.QueryContext(ctx, `SELECT record_id,revision,deleted FROM iceberg_scan(?,snapshot_from_id:=?)`, snap.MetadataLocation, snap.SnapshotID)
		if err != nil {
			db.Close()
			t.Fatal(err)
		}
		for rows.Next() {
			var id string
			var revision int64
			var deleted bool
			if err = rows.Scan(&id, &revision, &deleted); err != nil {
				break
			}
			i, ok := indices[id]
			if !ok {
				t.Fatal("unknown diagnostic fixture ID")
			}
			if !deleted {
				phase := 0
				if i >= 1000 {
					phase = int(revision) - 1
				}
				raw[cols[0]][id] = workloadRaw(i, phase)
			}
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		db.Close()
		if err != nil {
			t.Fatal(err)
		}
		got, err := reader.Execute(ctx, cut, cat, plan, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
		if err != nil {
			t.Fatal(err)
		}
		assertQueryAnswer(t, got, queryOracle(t, raw, cat, plan))
	}
}
