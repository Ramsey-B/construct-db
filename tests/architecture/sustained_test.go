package architecture

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

//go:embed sustained_profile.json
var sustainedJSON []byte

type sustainedProfile struct {
	Name    string `json:"name"`
	Seconds int    `json:"seconds"`
	QPS     int    `json:"query_qps"`
	WPS     int    `json:"write_batches_per_second"`
	Readers int    `json:"readers"`
	Queue   int    `json:"queue_size"`
	Records int    `json:"records_per_tenant"`
	Batch   int    `json:"records_per_write"`
	Pending int64  `json:"pending_batches_per_tenant"`
}

func parseSustained(raw []byte) (sustainedProfile, error) {
	var p sustainedProfile
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return p, err
	}
	if p.Name == "" || p.Seconds < 5 || p.Seconds > 120 || p.QPS < 1 || p.QPS > 40 || p.WPS < 1 || p.WPS > 30 || p.Seconds*p.WPS > 2000 || p.Readers < 1 || p.Readers > 4 || p.Queue < 1 || p.Queue > 32 || p.Records < 16 || p.Records > 128 || p.Batch < 1 || p.Batch > p.Records || p.Pending < 1 || p.Pending > 64 {
		return p, errors.New("invalid sustained profile")
	}
	return p, nil
}

type arrival struct {
	At     time.Time
	Index  int
	Tenant string
}

// A fixed finite schedule, not completion-driven traffic. Late producer wakeups
// retain original arrival times and offer every missed slot. Queue admission must
// be nonblocking. The bounded profile limits both catch-up and oracle memory.
func offerSchedule(ctx context.Context, start time.Time, seconds, rate int, offer func(arrival)) error {
	for i := 0; i < seconds*rate; i++ {
		at := start.Add(time.Duration(i+1) * time.Second / time.Duration(rate))
		if wait := time.Until(at); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		tenant := "a"
		if i%4 == 3 {
			tenant = "b"
		}
		offer(arrival{at, i, tenant})
	}
	return nil
}

type loadCounts struct {
	Offered, Completed, QueueRejected, CapacityRejected, Expired, Failed int
	P50MS, P95MS, P99MS                                                  float64
	latencies                                                            []time.Duration
}

func (c *loadCounts) finish(err error, elapsed time.Duration) {
	switch {
	case err == nil:
		c.Completed++
		c.latencies = append(c.latencies, elapsed)
	case errors.Is(err, authority.ErrCapacity):
		c.CapacityRejected++
	case errors.Is(err, context.DeadlineExceeded):
		c.Expired++
	default:
		c.Failed++
	}
}
func (c *loadCounts) summarize() bool {
	c.P50MS, c.P95MS, c.P99MS = percentile(c.latencies, .50), percentile(c.latencies, .95), percentile(c.latencies, .99)
	return c.Offered == c.Completed+c.QueueRejected+c.CapacityRejected+c.Expired+c.Failed
}

// Local acceptance gate for the unchanged checked-in workload, not customer SLOs.
// Backpressure remains required, but rejecting traffic no longer passes capacity.
func checkLocalCapacity(queries, writes map[string]*loadCounts) error {
	for _, group := range []struct {
		counts map[string]*loadCounts
		p95    float64
	}{{queries, 1000}, {writes, 100}} {
		for _, c := range group.counts {
			if c.Completed != c.Offered || c.P95MS > group.p95 {
				return errors.New("local capacity target missed")
			}
		}
	}
	return nil
}

type oracleRecord struct {
	Revision int64
	Deleted  bool
	Ordinals []int
}
type loadExpected struct {
	Matches []authority.NumericMatch
	Missing []string
	Records int
	Token   int64
	Ack     time.Time
}
type loadOracle struct {
	mu         sync.RWMutex
	writers    map[string]*sync.Mutex // One serialization boundary per fixture tenant, not globally.
	state      map[string]map[string]oracleRecord
	bySnapshot map[string]loadExpected
	latest     map[string]string
}

func snapshotKey(binding, tenant string, token int64) string {
	b, _ := json.Marshal([]any{binding, tenant, token})
	return records.Hash(b)
}
func expectedState(state map[string]oracleRecord) loadExpected {
	e := loadExpected{Matches: []authority.NumericMatch{}, Missing: []string{}}
	for id, r := range state {
		if r.Deleted {
			e.Missing = append(e.Missing, id)
			continue
		}
		e.Records++
		for _, ordinal := range r.Ordinals {
			e.Matches = append(e.Matches, authority.NumericMatch{ID: id, Revision: r.Revision, Ordinals: []int{ordinal}})
		}
	}
	sort.Strings(e.Missing)
	sort.Slice(e.Matches, func(i, j int) bool {
		if e.Matches[i].ID != e.Matches[j].ID {
			return e.Matches[i].ID < e.Matches[j].ID
		}
		return e.Matches[i].Ordinals[0] < e.Matches[j].Ordinals[0]
	})
	return e
}
func (o *loadOracle) check(tenant string, r authority.ReaderQueryResult) error {
	// A published commit may be visible just before its Write call returns.
	// Wait for that tenant's oracle update, without holding a database transaction.
	if lock := o.writers[tenant]; lock != nil {
		lock.Lock()
		defer lock.Unlock()
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	if len(r.Scopes) != 1 || len(r.Operations) != 1 {
		return errors.New("result shape")
	}
	e, ok := o.bySnapshot[tenant+":"+r.Scopes[0].Snapshot]
	if !ok {
		return errors.New("unknown or cross-tenant snapshot")
	}
	s := r.Scopes[0]
	if !s.Complete || !s.PublishedSelectionComplete || s.Records != e.Records || len(s.MissingIDs) != 0 || !reflect.DeepEqual(r.Operations[0].Matches, e.Matches) {
		return errors.New("snapshot oracle mismatch")
	}
	return nil
}

// The oracle is generated independently from SQL/JSON extraction: the fixture
// constructor declares exact matching ordinals, including duplicates and an
// adjacent decimal that must NOT collapse onto the requested value.
func loadDocument(tenant string, i, generation int) (string, []int) {
	n := exactValue
	if tenant == "b" {
		n = "0.123456789123456782"
	}
	ord := []int{}
	values := `[]`
	switch (i + generation) % 4 {
	case 0:
		values = `[null,{"n":` + n + `},{"n":` + n + `}]`
		if tenant == "a" {
			ord = []int{1, 2}
		}
	case 1:
		values = `[null,{"n":` + n + `}]`
		if tenant == "a" {
			ord = []int{1}
		}
	case 2:
		values = `[{"n":null},{}]`
	}
	return fmt.Sprintf(`{"generation":%d,"values":%s,"active":true}`, generation, values), ord
}

func loadInput(id, raw string) records.Input {
	in := put(id, raw)
	in.Metadata = []byte(`{"loadset":"items"}`)
	return in
}

type loadSample struct {
	Supervisor                                                      authority.SupervisorStatus
	ElapsedMS                                                       int64
	Tenants                                                         map[string]authority.Status
	OldestUnpublishedAckAgeMS                                       map[string]int64
	Registered                                                      int
	MemoryCurrent, MemoryPeak, PIDs                                 int64
	MemoryEvents, CPUStat                                           string
	AuthorityBytes, CatalogBytes, DataFiles, DeleteFiles, FileBytes int64
	ActiveDataFiles                                                 int64
}

func sampleLoad(ctx context.Context, db *sql.DB, f fixture, o *loadOracle, start time.Time) (loadSample, error) {
	s := loadSample{ElapsedMS: time.Since(start).Milliseconds(), Tenants: map[string]authority.Status{}, OldestUnpublishedAckAgeMS: map[string]int64{}}
	for _, tenant := range []string{"a", "b"} {
		v, err := f.s.Status(ctx, tenant)
		if err != nil {
			return s, err
		}
		s.Tenants[tenant] = v
		o.mu.RLock()
		for key, e := range o.bySnapshot {
			if strings.HasPrefix(key, tenant+":") && e.Token > v.Published {
				age := time.Since(e.Ack).Milliseconds()
				if age > s.OldestUnpublishedAckAgeMS[tenant] {
					s.OldestUnpublishedAckAgeMS[tenant] = age
				}
			}
		}
		o.mu.RUnlock()
	}
	for file, target := range map[string]*int64{"memory.current": &s.MemoryCurrent, "memory.peak": &s.MemoryPeak, "pids.current": &s.PIDs} {
		b, err := os.ReadFile("/sys/fs/cgroup/" + file)
		if err != nil {
			return s, err
		}
		*target, err = strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil {
			return s, err
		}
	}
	for file, target := range map[string]*string{"memory.events": &s.MemoryEvents, "cpu.stat": &s.CPUStat} {
		b, err := os.ReadFile("/sys/fs/cgroup/" + file)
		if err != nil {
			return s, err
		}
		*target = strings.TrimSpace(string(b))
	}
	err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM `+f.ns+`.reader_registrations),
 (SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='r'),
 (SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$2 AND c.relkind='r'),
 (SELECT count(*) FROM `+f.binding+`.ducklake_data_file), (SELECT count(*) FROM `+f.binding+`.ducklake_delete_file),
 (SELECT coalesce(sum(file_size_bytes),0) FROM (SELECT file_size_bytes FROM `+f.binding+`.ducklake_data_file UNION ALL SELECT file_size_bytes FROM `+f.binding+`.ducklake_delete_file) f),
 (SELECT count(*) FROM `+f.binding+`.ducklake_data_file WHERE end_snapshot IS NULL)`, f.ns, f.binding).Scan(&s.Registered, &s.AuthorityBytes, &s.CatalogBytes, &s.DataFiles, &s.DeleteFiles, &s.FileBytes, &s.ActiveDataFiles)
	return s, err
}

func TestSustainedHelpers(t *testing.T) {
	qcap := map[string]*loadCounts{"a": {Offered: 10, Completed: 10, P95MS: 999}}
	wcap := map[string]*loadCounts{"a": {Offered: 10, Completed: 10, P95MS: 99}}
	if checkLocalCapacity(qcap, wcap) != nil {
		t.Fatal("valid capacity rejected")
	}
	qcap["a"].Completed = 9
	if checkLocalCapacity(qcap, wcap) == nil {
		t.Fatal("rejected work counted as capacity success")
	}
	qcap["a"].Completed = 10
	wcap["a"].P95MS = 101
	if checkLocalCapacity(qcap, wcap) == nil {
		t.Fatal("latency target ignored")
	}
	p, err := parseSustained(sustainedJSON)
	if err != nil {
		t.Fatal(err)
	}
	p.Seconds = 121
	b, _ := json.Marshal(p)
	if _, err = parseSustained(b); err == nil {
		t.Fatal("unbounded profile accepted")
	}
	var got []arrival
	start := time.Now().Add(-10 * time.Second)
	if err = offerSchedule(context.Background(), start, 1, 20, func(a arrival) { got = append(got, a) }); err != nil || len(got) != 20 || got[19].At != start.Add(time.Second) {
		t.Fatal("missed arrivals lost", err, len(got))
	}
	counts := loadCounts{Offered: 4, QueueRejected: 1}
	counts.finish(nil, time.Millisecond)
	counts.finish(authority.ErrCapacity, 0)
	counts.finish(context.DeadlineExceeded, 0)
	if !counts.summarize() {
		t.Fatal("bad accounting")
	}
	e := expectedState(map[string]oracleRecord{"x": {Revision: 2, Ordinals: []int{1, 2}}, "y": {Deleted: true}})
	o := loadOracle{bySnapshot: map[string]loadExpected{"a:s": e}}
	r := authority.ReaderQueryResult{Scopes: []authority.ScopeEvidence{{Snapshot: "s", PublishedSelectionComplete: true}}, Operations: []authority.ReaderQueryOperationResult{{Matches: e.Matches}}}
	r.Scopes[0].Complete = true
	r.Scopes[0].Records = 1
	if o.check("a", r) != nil || o.check("b", r) == nil {
		t.Fatal("oracle tenant check")
	}
	r.Operations[0].Matches = r.Operations[0].Matches[:1]
	if o.check("a", r) == nil {
		t.Fatal("oracle lost duplicate-element evidence")
	}
}

func TestSustainedWorkload(t *testing.T) {
	if os.Getenv("ARCHITECTURE_SUSTAINED_LOAD") != "1" || os.Getenv("ARCHITECTURE_PROBE") != "1" {
		t.Skip("explicit isolated sustained workload only")
	}
	p, err := parseSustained(sustainedJSON)
	if err != nil {
		t.Fatal(err)
	}
	switch os.Getenv("PROBE_SUSTAINED_PROFILE") {
	case "smoke":
		p.Name = "sustained-smoke-v1"
		p.Seconds = 10
		p.QPS = 4
		p.WPS = 4
		p.Readers = 2
	case "sustained":
	default:
		t.Fatal("explicit smoke or sustained profile required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(p.Seconds+90)*time.Second)
	defer cancel()
	limits := authority.Limits{PendingBytes: 1 << 20, PendingBatches: p.Pending}
	f := authorityFixture(t, ctx, limits)
	if err = authority.InitializeReaderGuard(ctx, f.s, p.Readers); err != nil {
		t.Fatal(err)
	}
	spec, _ := dedicatedWorker(t, ctx, f)
	g, err := authority.OpenReaderGuard(ctx, f.s, authority.DefaultReaderGuardConfig())
	if err != nil {
		t.Fatal(err)
	}
	client, err := authority.NewReaderPool(g, spec, p.Readers)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var w *authority.Supervisor
	compacting := os.Getenv("ARCHITECTURE_AUTO_COMPACTION") == "1"
	if compacting {
		cfg := authority.DefaultSupervisorConfig()
		cfg.PageSize, cfg.PollInterval, cfg.RetryMin, cfg.RetryMax = 1, 5*time.Millisecond, time.Second, time.Second
		compact := authority.DefaultCompactionConfig()
		cfg.Compaction = &compact
		if err = authority.InitializeMaintenanceRecovery(ctx, f.s); err != nil {
			t.Fatal(err)
		}
		recovery, e := authority.OpenMaintenanceRecovery(ctx, f.s)
		if e != nil {
			t.Fatal(e)
		}
		w, err = authority.NewSupervisor(&authority.Publisher{Store: f.s, Lake: openLake(t, ctx, f.binding, false), Recovery: recovery}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("COMPACTION_CONFIG %+v", compact)
	} else {
		w = supervisor(t, ctx, f)
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := startSupervisor(workerCtx, w)
	defer func() {
		stopWorker()
		if e := <-workerDone; !errors.Is(e, context.Canceled) && !errors.Is(e, context.DeadlineExceeded) {
			t.Errorf("publisher: %v", e)
		}
	}()
	o := &loadOracle{state: map[string]map[string]oracleRecord{}, bySnapshot: map[string]loadExpected{}, latest: map[string]string{}, writers: map[string]*sync.Mutex{"a": {}, "b": {}}}
	for _, tenant := range []string{"a", "b"} {
		o.state[tenant] = map[string]oracleRecord{"anchor": {Revision: 1, Ordinals: []int{1}}}
		seed := []records.Input{loadInput("anchor", `{"values":[null,{"n":`+exactValue+`}]}`)}
		for i := 0; i < p.Records; i++ {
			raw, ord := loadDocument(tenant, i, 0)
			seed = append(seed, loadInput(assetID(i), raw))
			o.state[tenant][assetID(i)] = oracleRecord{Revision: 1, Ordinals: ord}
		}
		receipt := mustWrite(t, ctx, f.s, tenant, seed, false, "seed")
		e := expectedState(o.state[tenant])
		e.Token = receipt.Token
		e.Ack = time.Now()
		key := snapshotKey(f.binding, tenant, e.Token)
		o.bySnapshot[tenant+":"+key] = e
		o.latest[tenant] = key
		if _, err = f.s.WaitPublished(ctx, tenant, e.Token); err != nil {
			t.Fatal(err)
		}
	}
	query := authority.ReaderQuery{Scopes: []authority.ReaderQueryScope{{Alias: "items", Selector: authority.MetadataSelector{"loadset": "items"}}}, Operations: []authority.ReaderQueryOperation{{Kind: "numeric_matches", Scope: "items", FieldPath: `$["values"][*]["n"]`, Operator: "eq", Number: exactValue}}}
	var mu sync.Mutex
	queries, writes := map[string]*loadCounts{}, map[string]*loadCounts{}
	for _, tenant := range []string{"a", "b"} {
		queries[tenant] = &loadCounts{}
		writes[tenant] = &loadCounts{}
	}
	var firstErr error
	recordError := func(err error) {
		if err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
		}
	}
	queryJobs := make(chan arrival, p.Queue)
	writeJobs := map[string]chan arrival{"a": make(chan arrival, p.Queue), "b": make(chan arrival, p.Queue)}
	var consumers sync.WaitGroup
	for i := 0; i < p.Readers; i++ {
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			for job := range queryJobs {
				work, stop := context.WithDeadline(ctx, job.At.Add(5*time.Second))
				r, e := client.Query(work, job.Tenant, query)
				stop()
				elapsed := time.Since(job.At)
				if e == nil {
					e = o.check(job.Tenant, r)
					recordError(e)
				}
				if e != nil && !errors.Is(e, authority.ErrCapacity) && !errors.Is(e, context.DeadlineExceeded) {
					recordError(e)
				}
				mu.Lock()
				queries[job.Tenant].finish(e, elapsed)
				if e == nil && queries[job.Tenant].Completed%25 == 1 {
					t.Logf("READER_PHASES tenant=%s timing=%+v", job.Tenant, r.Timing)
				}
				mu.Unlock()
			}
		}()
	}
	for _, tenant := range []string{"a", "b"} {
		consumers.Add(1)
		go func(tenant string) {
			defer consumers.Done()
			for job := range writeJobs[tenant] {
				inputs := []records.Input{}
				next := map[string]oracleRecord{}
				deleting := job.Index%5 == 4
				o.writers[tenant].Lock()
				for j := 0; j < p.Batch; j++ {
					i := (job.Index*p.Batch + j) % p.Records
					id := assetID(i)
					old := o.state[tenant][id]
					n := old
					if deleting {
						inputs = append(inputs, records.Input{RecordID: id})
						if !old.Deleted {
							n.Revision++
						}
						n.Deleted = true
						n.Ordinals = nil
					} else {
						raw, ord := loadDocument(tenant, i, job.Index+1)
						inputs = append(inputs, loadInput(id, raw))
						n = oracleRecord{Revision: old.Revision + 1, Ordinals: ord}
					}
					next[id] = n
				}
				work, stop := context.WithDeadline(ctx, job.At.Add(5*time.Second))
				receipt, e := f.s.Write(work, tenant, inputs, deleting, fmt.Sprintf("load-%d", job.Index))
				stop()
				elapsed := time.Since(job.At)
				if e == nil {
					for _, item := range receipt.Results {
						if item.Revision != next[item.RecordID].Revision {
							e = errors.New("write revision oracle mismatch")
						}
					}
					for id, n := range next {
						o.state[tenant][id] = n
					}
					expected := expectedState(o.state[tenant])
					expected.Token = receipt.Token
					expected.Ack = time.Now()
					key := snapshotKey(f.binding, tenant, receipt.Token)
					o.mu.Lock()
					o.bySnapshot[tenant+":"+key] = expected
					o.latest[tenant] = key
					o.mu.Unlock()
				}
				o.writers[tenant].Unlock()
				// A timed-out write could have committed: fail qualification rather than
				// guessing its result or silently dropping it from the oracle history.
				if e != nil && !errors.Is(e, authority.ErrCapacity) {
					recordError(e)
				}
				mu.Lock()
				writes[tenant].finish(e, elapsed)
				mu.Unlock()
			}
		}(tenant)
	}
	start := time.Now()
	db := postgres(t)
	var samples []loadSample
	sample := func() {
		work, stop := context.WithTimeout(ctx, 3*time.Second)
		s, e := sampleLoad(work, db, f, o, start)
		s.Supervisor = w.Status()
		stop()
		recordError(e)
		if e == nil {
			samples = append(samples, s)
			b, _ := json.Marshal(s)
			t.Logf("SUSTAINED_SAMPLE %s", b)
			for _, v := range s.Tenants {
				if v.PendingBatches > p.Pending || v.PendingBytes > limits.PendingBytes {
					recordError(errors.New("outbox limit exceeded"))
				}
			}
		}
	}
	sample()
	var offers sync.WaitGroup
	offers.Add(2)
	go func() {
		defer offers.Done()
		defer close(queryJobs)
		recordError(offerSchedule(ctx, start, p.Seconds, p.QPS, func(a arrival) {
			mu.Lock()
			defer mu.Unlock()
			queries[a.Tenant].Offered++
			select {
			case queryJobs <- a:
			default:
				queries[a.Tenant].QueueRejected++
			}
		}))
	}()
	go func() {
		defer offers.Done()
		defer close(writeJobs["a"])
		defer close(writeJobs["b"])
		recordError(offerSchedule(ctx, start, p.Seconds, p.WPS, func(a arrival) {
			mu.Lock()
			defer mu.Unlock()
			writes[a.Tenant].Offered++
			select {
			case writeJobs[a.Tenant] <- a:
			default:
				writes[a.Tenant].QueueRejected++
			}
		}))
	}()
	done := make(chan struct{})
	go func() { offers.Wait(); consumers.Wait(); close(done) }()
	tick := time.NewTicker(time.Second)
traffic:
	for {
		select {
		case <-tick.C:
			sample()
		case <-done:
			break traffic
		}
	}
	tick.Stop()
	trafficMS := time.Since(start).Milliseconds()
	sample()
	// Stop offering, then prove accepted backlog can drain in a bounded window.
	drainStart := time.Now()
	for _, tenant := range []string{"a", "b"} {
		o.mu.RLock()
		e := o.bySnapshot[tenant+":"+o.latest[tenant]]
		o.mu.RUnlock()
		work, stop := context.WithTimeout(ctx, 30*time.Second)
		_, err = f.s.WaitPublished(work, tenant, e.Token)
		stop()
		recordError(err)
	}
	drainMS := time.Since(drainStart).Milliseconds()
	sample()
	for _, tenant := range []string{"a", "b"} {
		r, e := client.Query(ctx, tenant, query)
		if e == nil {
			e = o.check(tenant, r)
			if e == nil && r.Scopes[0].Snapshot != o.latest[tenant] {
				e = errors.New("final snapshot stale")
			}
		}
		recordError(e)
	}
	recordError(client.Close())
	d, err := g.BeginDrain(ctx)
	recordError(err)
	if err == nil {
		s, e := g.DrainStatus(ctx, d)
		recordError(e)
		if e == nil && (!s.Quiescent || s.Registered != 0) {
			recordError(errors.New("reader registration leaked"))
		}
		recordError(g.EndDrain(ctx, d))
	}
	// Record the post-close state too: idle pooled engines were still protected
	// in the earlier post-publication sample. The final sample must show zero.
	sample()
	for _, counts := range []map[string]*loadCounts{queries, writes} {
		for _, c := range counts {
			if !c.summarize() || c.Completed == 0 {
				recordError(errors.New("load accounting or tenant progress failed"))
			}
		}
	}
	recordError(checkLocalCapacity(queries, writes))
	if compacting && (w.Status().Compactions < 2 || w.Status().CompactionBudgetSkips != 0) {
		recordError(errors.New("automatic compaction did not progress within its budget"))
	}
	if compacting {
		recovery, e := authority.OpenMaintenanceRecovery(ctx, f.s)
		recordError(e)
		if e == nil {
			status, e := recovery.Status(ctx)
			recordError(e)
			if e == nil {
				t.Logf("MAINTENANCE_JOURNAL phase=%s recoveries=%d", status.Phase, status.Recoveries)
				if status.Phase != "released" {
					recordError(errors.New("maintenance journal not released"))
				}
			}
		}
	}
	t.Log("CAPACITY_TARGET all_offered_complete=true query_p95_ms=1000 write_p95_ms=100; fixed local workload only")
	last := loadSample{}
	if len(samples) == 0 {
		recordError(errors.New("no resource evidence"))
	} else {
		last = samples[len(samples)-1]
	}
	for _, s := range last.Tenants {
		if s.PendingBatches != 0 || s.PendingBytes != 0 || s.Accepted != s.Published {
			recordError(errors.New("accepted backlog not drained"))
		}
	}
	b, _ := json.Marshal(struct {
		Profile                                    sustainedProfile
		Queries, Writes                            map[string]*loadCounts
		TrafficAndQueueDrainMS, PublicationDrainMS int64
		Samples                                    int
		Namespace, Binding                         string
	}{p, queries, writes, trafficMS, drainMS, len(samples), f.ns, f.binding})
	t.Logf("SUSTAINED_RESULT %s", b)
	if firstErr != nil {
		t.Fatal(firstErr)
	}
	t.Log("SUSTAINED_COMPLETE")
}
