package fileplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

type soakRequest struct {
	Index           int
	Changes         []Mutation
	Bytes, Elements int
	Due, Accepted   time.Time
}
type soakQueue struct {
	mu                              sync.Mutex
	jobs                            []soakRequest
	pending, bytes, peak, peakBytes int
	done                            bool
}

func (q *soakQueue) offer(r soakRequest) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pending == 4 || q.bytes+r.Bytes > 1<<20 {
		return false
	}
	q.jobs = append(q.jobs, r)
	q.pending++
	q.bytes += r.Bytes
	q.peak = max(q.peak, q.pending)
	q.peakBytes = max(q.peakBytes, q.bytes)
	return true
}
func (q *soakQueue) take() ([]soakRequest, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	n, bytes, elements, records := 0, 0, 0, 0
	for _, r := range q.jobs {
		if n == 4 || bytes+r.Bytes > 512<<10 || elements+r.Elements > 16384 || records+len(r.Changes) > 2048 {
			break
		}
		n++
		bytes += r.Bytes
		elements += r.Elements
		records += len(r.Changes)
	}
	out := append([]soakRequest(nil), q.jobs[:n]...)
	q.jobs = append([]soakRequest(nil), q.jobs[n:]...)
	return out, q.done && q.pending == 0
}
func (q *soakQueue) finish(rs []soakRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, r := range rs {
		q.pending--
		q.bytes -= r.Bytes
	}
}

type soakAdmission struct {
	Index    int   `json:"index"`
	Accepted bool  `json:"accepted"`
	Bytes    int   `json:"encoded_bytes"`
	LateMS   int64 `json:"late_ms"`
}
type soakPublication struct {
	Indices        []int   `json:"indices"`
	Bytes          int     `json:"encoded_bytes"`
	Operations     int     `json:"operations"`
	ServiceMS      int64   `json:"service_ms"`
	RawMS          int64   `json:"raw_ms"`
	ItemsMS        int64   `json:"items_ms"`
	ActivateMS     int64   `json:"activate_ms"`
	LagMS          []int64 `json:"lag_ms"`
	MetadataReads  int     `json:"writer_file_open_calls"`
	PriorDataReads int     `json:"prior_data_reads"`
}
type soakRead struct {
	Index     int    `json:"last_request_index"`
	AtMS      int64  `json:"at_ms"`
	ElapsedMS int64  `json:"elapsed_ms"`
	QueryID   string `json:"query_id"`
	Rows      int64  `json:"processed_rows"`
	Bytes     int64  `json:"processed_bytes"`
}
type soakView struct {
	Raw, Items int64
	Index      int
	Want       [][]any
}
type soakViews struct {
	sync.RWMutex
	byOp map[string]soakView
}

func soakReadSQL(ns string, v soakView) string {
	raw := fmt.Sprintf("lake.%s.raw FOR VERSION AS OF %d", ns, v.Raw)
	items := fmt.Sprintf("lake.%s.items FOR VERSION AS OF %d", ns, v.Items)
	return `WITH r AS (SELECT * FROM ` + raw + `), i AS (SELECT * FROM ` + items + `)
 SELECT coalesce(r.tenant,i.tenant),count(DISTINCT r.id),count(i.id),count(DISTINCT i.id),cast(coalesce(sum(i.price),DECIMAL '0.00') AS varchar)
 FROM r FULL OUTER JOIN i ON r.tenant=i.tenant AND r.id=i.id GROUP BY 1
 UNION ALL
 SELECT json_extract_scalar(p.body,'$.department'),count(DISTINCT i.id),BIGINT '0',BIGINT '0',''
 FROM r p LEFT JOIN i ON p.tenant=i.tenant AND json_extract_scalar(p.body,'$.user_id')=i.owner AND json_extract_scalar(p.body,'$.account')=i.account
 WHERE p.tenant='a' AND json_extract_scalar(p.body,'$.user_id') IS NOT NULL GROUP BY 1 ORDER BY 1`
}

func soakCheck(ctx context.Context, c *trino.Client, q string, want any) (trino.Result, error) {
	r, err := c.Query(ctx, q)
	if err != nil {
		return r, err
	}
	got, _ := json.Marshal(r.Rows)
	b, _ := json.Marshal(want)
	if string(got) != string(b) {
		return r, fmt.Errorf("exact query mismatch: got %s want %s", got, b)
	}
	return r, nil
}

func publishSoak(ctx context.Context, p *Plane, plan Plan) (v soakView, e soakPublication, err error) {
	at := time.Now()
	for _, stage := range []string{"raw", "items"} {
		start := time.Now()
		prepared, x := p.Prepare(ctx, plan, stage, 1)
		if x != nil {
			err = x
			return
		}
		tbl, x := prepared.Tx.Commit(ctx)
		closeErr := prepared.DB.Close()
		if x != nil {
			err = x
			return
		}
		if closeErr != nil {
			err = closeErr
			return
		}
		if stage == "raw" {
			v.Raw = tbl.CurrentSnapshot().SnapshotID
			e.RawMS = time.Since(start).Milliseconds()
		} else {
			v.Items = tbl.CurrentSnapshot().SnapshotID
			e.ItemsMS = time.Since(start).Milliseconds()
		}
		e.PriorDataReads += prepared.Files.PriorDataReads()
		e.MetadataReads += len(prepared.Files.Opened)
	}
	if e.PriorDataReads != 0 {
		err = errors.New("writer scanned prior Parquet data")
		return
	}
	e.ServiceMS = time.Since(at).Milliseconds()
	return
}

func soakFileMetrics(ctx context.Context, p *Plane, c *trino.Client, ns string) (map[string]any, error) {
	out := map[string]any{}
	for _, stage := range []string{"raw", "items"} {
		q := fmt.Sprintf(`SELECT 'files',cast(content AS bigint),count(*),sum(file_size_in_bytes) FROM lake.%s."%s$files" GROUP BY content UNION ALL SELECT 'snapshots',BIGINT '-1',count(*),BIGINT '0' FROM lake.%s."%s$snapshots" ORDER BY 1,2`, ns, stage, ns, stage)
		r, err := c.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		out[stage] = r.Rows
		tbl, err := p.Catalog.LoadTable(ctx, []string{ns, stage})
		if err != nil {
			return nil, err
		}
		fs, err := tbl.FS(ctx)
		if err != nil {
			return nil, err
		}
		// Trino 483's $manifests table throws an NPE on optional null
		// partition summaries from this writer. Retain that incompatibility;
		// measure manifests with the maintained library, not a silent zero.
		manifests, err := tbl.CurrentSnapshot().Manifests(fs)
		if err != nil {
			return nil, err
		}
		var manifestBytes int64
		nullSummaries := 0
		for _, m := range manifests {
			manifestBytes += m.Length()
			if m.Partitions() == nil {
				nullSummaries++
			}
		}
		out[stage+"_manifest_list_metrics"] = map[string]any{"source": "iceberg_go", "manifests": len(manifests), "manifest_bytes": manifestBytes, "null_partition_summaries": nullSummaries}
		f, err := fs.Open(tbl.MetadataLocation())
		if err != nil {
			return nil, err
		}
		info, err := f.Stat()
		closeErr := f.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		out[stage+"_current_metadata_json_bytes"] = info.Size()
	}
	return out, nil
}

func selfMemory() (map[string]int64, error) {
	out := map[string]int64{}
	for _, key := range []string{"current", "peak", "max"} {
		b, err := os.ReadFile("/sys/fs/cgroup/memory." + key)
		if err != nil {
			return nil, err
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil {
			return nil, err
		}
		out[key] = n
	}
	b, err := os.ReadFile("/sys/fs/cgroup/memory.events")
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		kv := strings.Fields(line)
		if len(kv) != 2 {
			return nil, errors.New("invalid cgroup counters")
		}
		n, err := strconv.ParseInt(kv[1], 10, 64)
		if err != nil {
			return nil, err
		}
		out["event_"+kv[0]] = n
	}
	return out, nil
}

func TestComposeFilePlaneSoak(t *testing.T) {
	profile := os.Getenv("FILEPLANE_SOAK")
	if profile == "" {
		t.Skip("explicit soak profile required")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("requires isolated Compose")
	}
	requests, interval := 226, 4*time.Second
	if profile == "smoke" {
		requests, interval = 16, time.Second
	} else if profile != "15m" {
		t.Fatal("invalid soak profile")
	}
	started := time.Now()
	report := map[string]any{"started_utc": started.UTC().Format(time.RFC3339), "profile": profile, "scale_qualified": false, "requests": requests, "interval_ms": interval.Milliseconds(), "operations_per_request": 128, "readers": 2, "pending_limit": 4, "pending_encoded_bytes_limit": 1 << 20, "group_encoded_bytes_limit": 512 << 10, "group_array_elements_limit": 16384, "seed_background": 8192, "maintenance": false, "partitioned": false, "durable_admission_queue": false}
	defer func() {
		report["elapsed_ms"] = time.Since(started).Milliseconds()
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 23*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	c, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: c}
	l.must(p.Bootstrap(ctx))
	_, err = soakCheck(ctx, c, "SELECT version()", [][]any{{"483"}})
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	base, err := p.Create(ctx, ns)
	l.must(err)
	state := map[key]Mutation{}
	oracle := &soakOracle{}
	seed := soakSeed()
	var initial soakView
	initialOp := ""
	for offset := 0; offset < len(seed); offset += 2048 {
		plan := Plan{ns, fmt.Sprintf("seed-%d", offset), base, seed[offset:min(offset+2048, len(seed))]}
		initial, _, err = publishSoak(ctx, p, plan)
		l.must(err)
		l.must(p.Publish(ctx, plan, 1))
		l.must(oracle.apply(state, plan.Mutations))
		initialOp = plan.Operation
		base, err = soakBases(ctx, p, ns)
		l.must(err)
	}
	initial.Want = oracle.rows()
	initial.Index = -1
	_, err = soakCheck(ctx, c, soakReadSQL(ns, initial), initial.Want)
	l.must(err)
	files, err := soakFileMetrics(ctx, p, c, ns)
	l.must(err)
	report["files_before"] = files
	memory, err := selfMemory()
	l.must(err)
	report["writer_memory_before"] = memory
	views := &soakViews{byOp: map[string]soakView{initialOp: initial}}
	queue := &soakQueue{}
	arrivals := make(chan []soakAdmission, 1)
	published := []soakPublication{}
	reads := make(chan []soakRead, 2)
	readErrors := make(chan error, 2)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	loadCtx, loadCancel := context.WithCancel(ctx)
	defer loadCancel()
	loadStart := time.Now()
	for worker := 0; worker < 2; worker++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			var observations []soakRead
			defer func() { reads <- observations }()
			last := -1
			for len(observations) < 20000 {
				select {
				case <-stop:
					return
				case <-loadCtx.Done():
					return
				default:
				}
				var op string
				var raw, items int64
				err := p.DB.QueryRowContext(loadCtx, "SELECT published_op,raw_snapshot,items_snapshot FROM qualification.file_domains WHERE namespace=$1", ns).Scan(&op, &raw, &items)
				if err != nil {
					readErrors <- err
					loadCancel()
					return
				}
				views.RLock()
				v, ok := views.byOp[op]
				views.RUnlock()
				if !ok || v.Raw != raw || v.Items != items || v.Index < last {
					readErrors <- errors.New("unbound or regressed pinned pair")
					loadCancel()
					return
				}
				last = v.Index
				a := time.Now()
				r, err := soakCheck(loadCtx, c, soakReadSQL(ns, v), v.Want)
				if err != nil {
					readErrors <- err
					loadCancel()
					return
				}
				observations = append(observations, soakRead{v.Index, a.Sub(loadStart).Milliseconds(), time.Since(a).Milliseconds(), r.ID, r.Stats.ProcessedRows, r.Stats.ProcessedBytes})
				timer := time.NewTimer(100 * time.Millisecond)
				select {
				case <-stop:
					timer.Stop()
					return
				case <-loadCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
			readErrors <- errors.New("reader observation budget")
			loadCancel()
		}()
	}
	go func() {
		var out []soakAdmission
		defer func() { queue.mu.Lock(); queue.done = true; queue.mu.Unlock(); arrivals <- out }()
		for index := 0; index < requests; index++ {
			due := loadStart.Add(time.Duration(index) * interval)
			timer := time.NewTimer(time.Until(due))
			select {
			case <-loadCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			at := time.Now()
			changes := soakMutations(index)
			b, err := json.Marshal(changes)
			if err != nil {
				panic(err)
			}
			elements := 126*2 + 1 + index%2
			if index%5 == 0 {
				elements = 126*32 + 1 + index%2
			}
			r := soakRequest{index, changes, len(b), elements, due, time.Now()}
			accepted := queue.offer(r)
			out = append(out, soakAdmission{index, accepted, len(b), max(0, at.Sub(due).Milliseconds())})
		}
	}()
	lastProgress := time.Now()
	var writeErr error
	for {
		if loadCtx.Err() != nil {
			writeErr = loadCtx.Err()
			break
		}
		rs, done := queue.take()
		if done {
			break
		}
		if len(rs) == 0 {
			select {
			case <-loadCtx.Done():
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		serviceStart := time.Now()
		plan := Plan{ns, fmt.Sprintf("batch-%d", rs[len(rs)-1].Index), base, nil}
		for _, r := range rs {
			plan.Mutations = append(plan.Mutations, r.Changes...)
		}
		v, e, err := publishSoak(loadCtx, p, plan)
		if err != nil {
			writeErr = err
			break
		}
		if err = oracle.apply(state, plan.Mutations); err != nil {
			writeErr = err
			break
		}
		v.Want = oracle.rows()
		v.Index = rs[len(rs)-1].Index
		views.Lock()
		views.byOp[plan.Operation] = v
		views.Unlock()
		activate := time.Now()
		if err = p.Publish(loadCtx, plan, 1); err != nil {
			writeErr = err
			break
		}
		e.ActivateMS = time.Since(activate).Milliseconds()
		finished := time.Now()
		e.ServiceMS = finished.Sub(serviceStart).Milliseconds()
		for _, r := range rs {
			e.Indices = append(e.Indices, r.Index)
			e.Bytes += r.Bytes
			e.Operations += len(r.Changes)
			e.LagMS = append(e.LagMS, finished.Sub(r.Accepted).Milliseconds())
		}
		published = append(published, e)
		queue.finish(rs)
		base, err = soakBases(loadCtx, p, ns)
		if err != nil {
			writeErr = err
			break
		}
		if time.Since(lastProgress) > 30*time.Second {
			t.Logf("SOAK_PROGRESS elapsed_s=%d published_groups=%d last_request=%d service_ms=%d", int(time.Since(loadStart).Seconds()), len(published), v.Index, e.ServiceMS)
			lastProgress = time.Now()
		}
	}
	drained := time.Now()
	if writeErr != nil {
		loadCancel()
	}
	close(stop)
	readers.Wait()
	loadCancel()
	admitted := <-arrivals
	var allReads []soakRead
	for i := 0; i < 2; i++ {
		allReads = append(allReads, (<-reads)...)
	}
	report["publications"] = published
	report["admissions"] = admitted
	report["reads"] = allReads
	queue.mu.Lock()
	report["peak_pending"] = queue.peak
	report["peak_pending_encoded_bytes"] = queue.peakBytes
	report["pending_after_drain"] = queue.pending
	queue.mu.Unlock()
	report["load_elapsed_ms"] = drained.Sub(loadStart).Milliseconds()
	report["drain_after_last_due_ms"] = max(0, drained.Sub(loadStart.Add(time.Duration(requests-1)*interval)).Milliseconds())
	if len(readErrors) > 0 {
		t.Fatal(<-readErrors)
	}
	l.must(writeErr)
	if len(admitted) != requests {
		t.Fatal("arrival window incomplete")
	}
	report["summary"] = soakSummary(admitted, published, allReads, requests, drained.Sub(loadStart))
	files, err = soakFileMetrics(ctx, p, c, ns)
	l.must(err)
	report["files_after"] = files
	// No restart/cleanup/forced GC. Verify every raw body, then the full array bag.
	l.must(soakFinalOracle(ctx, p, c, ns, state))
	report["final_full_raw_and_array_oracles"] = true
	memory, err = selfMemory()
	l.must(err)
	report["writer_memory_after"] = memory
	if memory["max"] != 3<<30 || memory["event_oom"] != 0 || memory["event_oom_kill"] != 0 || memory["event_max"] != 0 || memory["peak"] > memory["max"]*95/100 {
		t.Fatal("writer memory gate")
	}
}

func soakBases(ctx context.Context, p *Plane, ns string) (map[string]string, error) {
	var raw, items string
	err := p.DB.QueryRowContext(ctx, "SELECT raw_location,items_location FROM qualification.file_domains WHERE namespace=$1", ns).Scan(&raw, &items)
	return map[string]string{"raw": raw, "items": items}, err
}

func soakSummary(a []soakAdmission, p []soakPublication, reads []soakRead, n int, elapsed time.Duration) map[string]any {
	accepted, totalBytes, ops, published := 0, 0, 0, 0
	var late, lag, service, read []int64
	windows := []map[string]any{}
	for _, r := range a {
		if r.Accepted {
			accepted++
		}
		late = append(late, r.LateMS)
	}
	for _, r := range p {
		totalBytes += r.Bytes
		ops += r.Operations
		published += len(r.Indices)
		lag = append(lag, r.LagMS...)
		service = append(service, r.ServiceMS)
	}
	for _, r := range reads {
		read = append(read, r.ElapsedMS)
	}
	for window := 0; window < 3; window++ {
		offered, yes := 0, 0
		var l, s, rr []int64
		for _, r := range a {
			if min(2, r.Index*3/(n-1)) == window {
				offered++
				if r.Accepted {
					yes++
				}
			}
		}
		for _, r := range p {
			for i, index := range r.Indices {
				if min(2, index*3/(n-1)) == window {
					l = append(l, r.LagMS[i])
					s = append(s, r.ServiceMS)
				}
			}
		}
		for _, r := range reads {
			if min(2, max(0, r.Index)*3/(n-1)) == window {
				rr = append(rr, r.ElapsedMS)
			}
		}
		windows = append(windows, map[string]any{"window": window, "offered": offered, "accepted": yes, "published": len(l), "lag_p95_ms": percentile(l, 95), "group_service_p95_ms_per_request": percentile(s, 95), "read_p95_ms_by_pinned_request": percentile(rr, 95), "read_count": len(rr)})
	}
	return map[string]any{"accepted": accepted, "refused": len(a) - accepted, "published": published, "operations": ops, "encoded_bytes": totalBytes, "operations_per_second_including_drain": float64(ops) / elapsed.Seconds(), "encoded_bytes_per_second_including_drain": float64(totalBytes) / elapsed.Seconds(), "lag_p95_ms": percentile(lag, 95), "service_p95_ms": percentile(service, 95), "read_p95_ms": percentile(read, 95), "reads": len(reads), "submit_late_max_ms": percentile(late, 100), "windows": windows, "all_offered_work_published": accepted == len(a) && published == accepted}
}

func soakFinalOracle(ctx context.Context, p *Plane, c *trino.Client, ns string, state map[key]Mutation) error {
	var rawID, itemID int64
	if err := p.DB.QueryRowContext(ctx, "SELECT raw_snapshot,items_snapshot FROM qualification.file_domains WHERE namespace=$1", ns).Scan(&rawID, &itemID); err != nil {
		return err
	}
	raw := fmt.Sprintf("lake.%s.raw FOR VERSION AS OF %d", ns, rawID)
	items := fmt.Sprintf("lake.%s.items FOR VERSION AS OF %d", ns, itemID)
	keys := make([]key, 0, len(state))
	for k := range state {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Tenant == keys[j].Tenant {
			return keys[i].ID < keys[j].ID
		}
		return keys[i].Tenant < keys[j].Tenant
	})
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	for offset := 0; offset < len(keys); offset += 512 {
		var want [][]any
		for _, k := range keys[offset:min(offset+512, len(keys))] {
			m := state[k]
			want = append(want, []any{m.Tenant, m.ID, m.Revision, m.Body})
		}
		where := "true"
		if offset > 0 {
			k := keys[offset-1]
			where = "(tenant>" + quote(k.Tenant) + " OR (tenant=" + quote(k.Tenant) + " AND id>" + quote(k.ID) + "))"
		}
		if _, err := soakCheck(ctx, c, "SELECT tenant,id,revision,body FROM "+raw+" WHERE "+where+" ORDER BY tenant,id LIMIT 512", want); err != nil {
			return err
		}
	}
	if _, err := soakCheck(ctx, c, "SELECT count(*) FROM "+raw, [][]any{{len(state)}}); err != nil {
		return err
	}
	q := `WITH expected AS (SELECT r.tenant,r.id,r.revision,ordinal,u.label,u.version,u.price,json_extract_scalar(r.body,'$.account') account,json_extract_scalar(r.body,'$.owner') owner FROM ` + raw + ` r CROSS JOIN UNNEST((CAST(json_parse(r.body) AS ROW(items ARRAY(ROW(label VARCHAR,version VARCHAR,price DECIMAL(30,2)))))).items) WITH ORDINALITY AS u(label,version,price,ordinal)), actual AS (SELECT tenant,id,revision,ordinal,label,version,price,nullif(account,'') account,nullif(owner,'') owner FROM ` + items + `) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`
	_, err := soakCheck(ctx, c, q, [][]any{{0}})
	return err
}
