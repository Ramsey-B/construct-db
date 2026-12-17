package fileplane

// Small, explicit cost/freshness measurement. A successful test certifies the
// measurement and answer oracles, NOT a throughput or production-capacity gate.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

type profileLoadCost struct {
	Stages             map[string]profileStageCost `json:"profile_stage_wall_us"`
	NativeUnits        int                         `json:"native_units_scanned"`
	NativeDataRows     int64                       `json:"native_data_file_rows"`
	NativeDeleteRows   int64                       `json:"native_delete_file_rows"`
	NativeObjectBytes  int64                       `json:"native_object_bytes_read"`
	Pages              int                         `json:"pages"`
	ReturnedRows       int64                       `json:"returned_rows"`
	DecodedBytes       int64                       `json:"decoded_body_collection_bytes"`
	ProcessedRows      int64                       `json:"engine_processed_rows"`
	ProcessedBytes     int64                       `json:"engine_processed_bytes"`
	CPUTimeMS          int64                       `json:"engine_cpu_ms"`
	WallTimeMS         int64                       `json:"engine_wall_ms"`
	CheckpointBytes    int64                       `json:"checkpoint_payload_bytes_written"`
	MaxCheckpointBytes int                         `json:"max_checkpoint_payload_bytes"`
	EOFPasses          int                         `json:"eof_passes"`
	Superseded         int                         `json:"superseded_attempts_before_next_page"`
	DiscardedRows      int64                       `json:"discarded_checkpoint_rows_lower_bound"`
	CatalogSteps       int                         `json:"catalog_steps"`
	CatalogPending     int                         `json:"catalog_pending_attempts"`
	CatalogReady       int                         `json:"catalog_ready_attempts"`
	CatalogWallMS      int64                       `json:"catalog_step_wall_ms"`
	Errors             []string                    `json:"errors,omitempty"`
}

type profileStageCost struct {
	Calls   int   `json:"calls"`
	TotalUS int64 `json:"total_us"`
	MaxUS   int64 `json:"max_us"`
}

type profileLoadMeter struct {
	mu   sync.Mutex
	cost profileLoadCost
}

func (m *profileLoadMeter) snapshot() profileLoadCost {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.cost
	c.Errors = append([]string(nil), c.Errors...)
	c.Stages = make(map[string]profileStageCost, len(m.cost.Stages))
	for k, v := range m.cost.Stages {
		c.Stages[k] = v
	}
	return c
}

func (m *profileLoadMeter) hooks() profileHooks {
	return profileHooks{
		StageMeasured: func(name string, elapsed time.Duration) {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.cost.Stages == nil {
				m.cost.Stages = map[string]profileStageCost{}
			}
			v := m.cost.Stages[name]
			v.Calls++
			v.TotalUS += elapsed.Microseconds()
			v.MaxUS = max(v.MaxUS, elapsed.Microseconds())
			m.cost.Stages[name] = v
		},
		CatalogMeasured: func(step catalogStepMeasurement) {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.cost.CatalogSteps++
			m.cost.CatalogWallMS += step.WallMS
			if step.Status == "pending" {
				m.cost.CatalogPending++
			}
			if step.Status == "ready" {
				m.cost.CatalogReady++
			}
		},
		UnitMeasured: func(u profileUnitMeasurement) {
			m.mu.Lock()
			defer m.mu.Unlock()
			c := &m.cost
			c.NativeUnits += u.Units
			c.NativeDataRows += u.DataRows
			c.NativeDeleteRows += u.DeleteRows
			c.NativeObjectBytes += u.ObjectBytes
			c.ReturnedRows += u.LiveRows
			c.DecodedBytes += u.DecodedBytes
			c.CheckpointBytes += int64(u.CheckpointBytes)
			c.MaxCheckpointBytes = max(c.MaxCheckpointBytes, u.CheckpointBytes)
		},
		Measured: func(p profilePageMeasurement) {
			m.mu.Lock()
			defer m.mu.Unlock()
			c := &m.cost
			c.Pages++
			c.ReturnedRows += int64(p.Rows)
			c.DecodedBytes += p.DecodedBytes
			c.ProcessedRows += p.Stats.ProcessedRows
			c.ProcessedBytes += p.Stats.ProcessedBytes
			c.CPUTimeMS += p.Stats.CPUTimeMillis
			c.WallTimeMS += p.Stats.WallTimeMillis
			c.CheckpointBytes += int64(p.CheckpointBytes)
			c.MaxCheckpointBytes = max(c.MaxCheckpointBytes, p.CheckpointBytes)
			if p.EOF {
				c.EOFPasses++
			}
		},
		Superseded: func(a *profileAttempt) {
			var env profileProgressEnvelope
			var progress profileProgress
			_ = json.Unmarshal(a.Checkpoint, &env)
			_ = json.Unmarshal(env.Payload, &progress)
			m.mu.Lock()
			defer m.mu.Unlock()
			m.cost.Superseded++
			m.cost.DiscardedRows += progress.Rows
		},
	}
}

func (m *profileLoadMeter) onError(e error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.cost.Errors) < 16 {
		m.cost.Errors = append(m.cost.Errors, e.Error())
	}
}

func loadQuantiles(values []int64) map[string]int64 {
	if len(values) == 0 {
		return nil
	}
	v := append([]int64(nil), values...)
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	return map[string]int64{"p50": v[(len(v)-1)/2], "p95": v[int(math.Ceil(float64(len(v))*0.95))-1], "max": v[len(v)-1]}
}

func TestProfileLoadMetrics(t *testing.T) {
	m := &profileLoadMeter{}
	h := m.hooks()
	h.Measured(profilePageMeasurement{Stats: trino.Stats{ProcessedRows: 100, ProcessedBytes: 1000}, Rows: 64, DecodedBytes: 400, CheckpointBytes: 80})
	h.Measured(profilePageMeasurement{EOF: true})
	payload, _ := json.Marshal(profileProgress{Rows: 64})
	b, _ := json.Marshal(profileProgressEnvelope{Payload: payload})
	h.Superseded(&profileAttempt{Checkpoint: b})
	h.CatalogMeasured(catalogStepMeasurement{Status: "pending", WallMS: 3})
	h.CatalogMeasured(catalogStepMeasurement{Status: "ready", WallMS: 2})
	h.StageMeasured("claim", 2*time.Millisecond)
	h.StageMeasured("claim", 3*time.Millisecond)
	c := m.snapshot()
	if c.Stages["claim"] != (profileStageCost{2, 5000, 3000}) {
		t.Fatal(c.Stages)
	}
	c.Stages["claim"] = profileStageCost{}
	if m.snapshot().Stages["claim"].Calls != 2 {
		t.Fatal("snapshot aliases meter")
	}
	if c.Pages != 2 || c.ReturnedRows != 64 || c.ProcessedRows != 100 || c.CheckpointBytes != 80 || c.EOFPasses != 1 || c.DiscardedRows != 64 {
		t.Fatal(c)
	}
	if c.CatalogSteps != 2 || c.CatalogPending != 1 || c.CatalogReady != 1 || c.CatalogWallMS != 5 {
		t.Fatal("catalog accounting", c)
	}
	q := loadQuantiles([]int64{5, 1, 3, 2, 4})
	if q["p50"] != 3 || q["p95"] != 5 || loadQuantiles(nil) != nil {
		t.Fatal(q)
	}
}

func loadBody(i int, revision int64) string {
	tag := "target"
	if i%2 != 0 {
		tag = "other"
	}
	return fmt.Sprintf(` {"owner":"shared","entries":[{"tag":%q,"revision":"1"}],"serial":%d,"generation":%d,"marker":true}`+"\n", tag, i, revision)
}

func loadWrite(ctx context.Context, p *Plane, ns, op string, ms []CollectionMutation) error {
	return loadWriteTraced(ctx, p, ns, op, ms, nil)
}

type loadWriteTrace struct {
	Revision         int64                       `json:"revision"`
	Attempts         int                         `json:"attempts"`
	Backpressure     int                         `json:"backpressure_retries"`
	AdmissionRetries int                         `json:"admission_retries"`
	Stages           map[string]profileStageCost `json:"stage_wall_us"`
}

func (t *loadWriteTrace) measure(name string, elapsed time.Duration) {
	if t.Stages == nil {
		t.Stages = map[string]profileStageCost{}
	}
	v := t.Stages[name]
	v.Calls++
	v.TotalUS += elapsed.Microseconds()
	v.MaxUS = max(v.MaxUS, elapsed.Microseconds())
	t.Stages[name] = v
}

func loadWriteTraced(ctx context.Context, p *Plane, ns, op string, ms []CollectionMutation, trace *loadWriteTrace) error {
	var measured func(string, time.Duration)
	if trace != nil {
		measured = trace.measure
	}
	h := profileHooks{StageMeasured: measured}
	defer h.stage("total_with_retries_and_close")()
	for {
		done := h.stage("base_lookup")
		base, err := soakBases(ctx, p, ns)
		done()
		if err != nil {
			return err
		}
		if trace != nil {
			trace.Attempts++
		}
		_, err = p.writeCollectionMeasured(ctx, CollectionPlan{ns, op, base, ms}, 1, measured)
		if errors.Is(err, ErrIngestBackpressure) || errors.Is(err, ErrCollectionAdmission) {
			if trace != nil {
				if errors.Is(err, ErrIngestBackpressure) {
					trace.Backpressure++
				} else {
					trace.AdmissionRetries++
				}
			}
			done = h.stage("retry_wait")
			select {
			case <-ctx.Done():
				done()
				return ctx.Err()
			case <-time.After(25 * time.Millisecond):
				done()
				continue
			}
		}
		if err != nil {
			return err
		}
		done = h.stage("lifecycle_close")
		_, err = p.CloseLifecycleOperation(ctx, ns, op, 1)
		done()
		return err
	}
}

func loadSeed(l *live, size int) (string, int64) {
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	defs := []StringProjection{
		{jsonprofile.Collection{TenantID: "load", CollectionID: "objects"}, []string{`$["owner"]`, `$["entries"][]["tag"]`, `$["entries"][]["revision"]`}, `$["entries"]`},
		{jsonprofile.Collection{TenantID: "load", CollectionID: "owners"}, []string{`$["key"]`}, ""},
	}
	_, err := l.p.CreateProjectedCollectionDomain(l.ctx, ns, []string{"load"}, 0, defs)
	l.must(err)
	l.must(l.p.EnableLifecycle(l.ctx, ns))
	l.must(l.p.RegisterCollections(l.ctx, ns, []jsonprofile.Collection{defs[0].Scope, defs[1].Scope}))
	ms := []CollectionMutation{{Tenant: "load", Collection: "owners", ID: "owner", Revision: 1, Body: ` {"key":"shared","label":"original owner"}` + "\n"}}
	var bodyBytes int64 = int64(len(ms[0].Body))
	for i := 0; i < size-1; i++ {
		body := loadBody(i, 1)
		bodyBytes += int64(len(body))
		ms = append(ms, CollectionMutation{Tenant: "load", Collection: "objects", ID: fmt.Sprintf("object-%05d", i), Revision: 1, Body: body})
	}
	// Bound the existing selected-column emission budget; two ordinary source
	// publications at 4K, not a hidden one-shot SQL or raised write limit.
	for start := 0; start < len(ms); start += 2048 {
		l.must(loadWrite(l.ctx, l.p, ns, fmt.Sprintf("seed-%d", start), ms[start:min(start+2048, len(ms))]))
	}
	return ns, bodyBytes
}

func loadWaitReady(ctx context.Context, p *Plane, ns string) error {
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		var pending, refused, maintenance int
		// One snapshot: checking jobs before a split and maintenance after it
		// can otherwise report a quiescent state that never actually existed.
		err := p.DB.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending')+
 (SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='pending')+
 (SELECT count(*) FROM qualification.file_catalog_splits WHERE namespace=$1),
 (SELECT count(*) FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='refused')+
 (SELECT count(*) FROM qualification.file_catalog_nodes WHERE namespace=$1 AND status='refused'),
 (SELECT count(*) FROM qualification.file_ingest_rebuilds WHERE namespace=$1)+
 (SELECT count(*) FROM qualification.file_ingest_maintenance_queue WHERE namespace=$1)`, ns).Scan(&pending, &refused, &maintenance)
		if err != nil {
			return err
		}
		if refused != 0 {
			return fmt.Errorf("profile/catalog refused: %d", refused)
		}
		if pending == 0 && maintenance == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	return errors.New("profile/catalog did not settle in 45 seconds")
}

func loadWorker(l *live, ns string, meter *profileLoadMeter) func() {
	workerCtx, cancel := context.WithCancel(l.ctx)
	done := make(chan error, 1)
	go func() {
		done <- l.p.runCollectionProfiler(workerCtx, l.q, ns, 25*time.Millisecond, func(e error) {
			// Quiescent worker shutdown may cancel an idle catalog poll; this
			// is not a load failure. Do not suppress deadlines or live errors.
			if workerCtx.Err() != nil && errors.Is(e, context.Canceled) {
				return
			}
			if len(meter.snapshot().Errors) < 16 {
				l.t.Logf("PROFILE_WORKER_ERROR %v", e)
			}
			meter.onError(e)
		}, meter.hooks())
	}()
	return func() { cancel(); <-done }
}

func loadWAL(ctx context.Context, p *Plane) (string, error) {
	var lsn string
	err := p.DB.QueryRowContext(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&lsn)
	return lsn, err
}

func loadWALDelta(ctx context.Context, p *Plane, before string) (int64, error) {
	var n int64
	err := p.DB.QueryRowContext(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint`, before).Scan(&n)
	return n, err
}

func TestComposeProfileLoad(t *testing.T) {
	if os.Getenv("FILEPLANE_PROFILE_LOAD") != "1" {
		t.Skip("explicit profiler load measurement")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	q, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: q}
	report := map[string]any{"profile": "profile-cost-and-freshness-v1", "scale_qualified": false, "model_calls": 0, "phase_seconds": 60, "page_records": profilePageRows, "page_bytes": profilePageBytes, "maintenance": "explicit test-only active-slice rebuilds; not production automation", "wal_scope": "cluster-wide LSN delta, includes all concurrent database activity"}
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["checks"] = l.checks
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	report["profile"] = "native-profile-and-autonomous-ingest-v1"
	report["maintenance"] = "durable autonomous active-ingestion controller; no fixture rebuilds"
	l.must(p.Bootstrap(ctx))
	var baseline []map[string]any
	var small, large string
	for _, size := range []int{256, 1024, 4096} {
		ns, bodyBytes := loadSeed(l, size)
		if size == 256 {
			small = ns
		}
		if size == 4096 {
			large = ns
		}
		pair, e := p.PinRoutedCurrent(ctx, ns, "scan-baseline")
		l.must(e)
		base, e := soakBases(ctx, p, ns)
		l.must(e)
		inv, e := p.PartitionInventory(ctx, MaintenancePlan{ns, "profile-baseline", routeSlice("load", ""), base}, "raw")
		l.must(e)
		result, e := q.Query(ctx, fmt.Sprintf(`SELECT count(*),sum(length(to_utf8(collection))+length(to_utf8(id))+length(to_utf8(body))) FROM lake.%s.raw FOR VERSION AS OF %d WHERE tenant='load' AND slice=%s`, ns, pair.RawSnapshot, sqlString(routeSlice("load", ""))))
		l.must(e)
		if len(result.Rows) != 1 || len(result.Rows[0]) != 2 || string(result.Rows[0][0]) != fmt.Sprint(size) {
			t.Fatal("scan oracle", result)
		}
		l.must(p.ReleasePin(ctx, ns, "scan-baseline"))
		meter := &profileLoadMeter{}
		wal, e := loadWAL(ctx, p)
		l.must(e)
		start := time.Now()
		stop := loadWorker(l, ns, meter)
		e = loadWaitReady(ctx, p, ns)
		stop()
		l.must(e)
		cost := meter.snapshot()
		if cost.ReturnedRows != int64(size) || cost.EOFPasses != 1 || len(cost.Errors) != 0 || cost.NativeDataRows != int64(size) || cost.NativeUnits < 1 || cost.ProcessedRows != 0 {
			t.Fatal("profile measurement coverage", cost)
		}
		walBytes, e := loadWALDelta(ctx, p, wal)
		l.must(e)
		entry := map[string]any{"records": size, "namespace": ns, "raw_body_bytes": bodyBytes, "selected_raw_files": inv.Data + inv.Deletes, "selected_raw_file_bytes": inv.FileBytes, "single_full_scan": result.Stats, "profiling": cost, "ready_ms": time.Since(start).Milliseconds(), "cluster_wal_bytes": walBytes}
		if result.Stats.ProcessedBytes <= 0 || result.Stats.ProcessedRows <= 0 {
			t.Fatal("missing engine cost statistics")
		}
		entry["native_data_row_amplification"] = float64(cost.NativeDataRows) / float64(size)
		entry["profile_reader"] = "native immutable file/delete units; object bytes are not Trino processed bytes"
		baseline = append(baseline, entry)
		report["baseline"] = baseline
		t.Logf("PROFILE_BASELINE %s", mustJSON(entry))
	}
	l.check("256_1024_4096_record_profiles_have_exact_coverage_and_measured_engine_scan_checkpoint_and_wal_cost")
	// Establish the unassisted active-ingestion limit separately; do not disguise
	// fixture maintenance as a production background capacity implementation.
	for revision := int64(2); revision <= 10; revision++ {
		l.must(loadWrite(ctx, p, small, fmt.Sprintf("unassisted-%d", revision), []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: revision, Body: loadBody(0, revision)}}))
		base, e := soakBases(ctx, p, small)
		l.must(e)
		inv, e := p.PartitionInventory(ctx, MaintenancePlan{small, "unassisted", routeSlice("load", ""), base}, "raw")
		if e != nil {
			report["unassisted_active_ingest"] = map[string]any{"replacement_writes": revision - 1, "observed_files_lower_bound": inv.Data + inv.Deletes, "reason": e.Error()}
			_, e = p.profileStep(ctx, nil, small, profileHooks{}) // refusal before engine
			l.must(e)
			status, _, reason, e := p.ReadSliceProfile(ctx, small, routeSlice("load", ""))
			l.must(e)
			if status != "refused" || reason != "inventory unavailable or admission budget" {
				t.Fatal("unassisted overflow not refused", status, reason)
			}
			break
		}
	}
	if report["unassisted_active_ingest"] == nil {
		t.Fatal("unassisted boundary not observed")
	}
	l.check("unassisted_active_ingest_file_growth_is_reported_separately_and_refuses_before_profile_engine_submission")
	var phases []map[string]any
	l.must(p.EnableIngestionMaintenance(ctx, large))
	revision := int64(1)
	for _, cadence := range []time.Duration{10 * time.Second, time.Second} {
		phase := runProfileMixedPhase(l, large, cadence, &revision)
		phases = append(phases, phase)
		report["mixed_phases"] = phases
		t.Logf("PROFILE_MIXED %s", mustJSON(phase))
	}
	var automaticRebuilds int
	l.must(p.DB.QueryRowContext(ctx, `SELECT rebuilds FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, large).Scan(&automaticRebuilds))
	report["automatic_rebuilds"] = automaticRebuilds
	var profilesPreserved, unitsPreserved, splits int
	l.must(p.DB.QueryRowContext(ctx, `SELECT profiles_preserved,units_preserved,splits FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1`, large).Scan(&profilesPreserved, &unitsPreserved, &splits))
	report["compaction_profiles_preserved"], report["compaction_units_preserved"], report["automatic_splits"] = profilesPreserved, unitsPreserved, splits
	if automaticRebuilds < 1 {
		t.Fatal("automatic maintenance was not exercised")
	}
	l.check("two_60_second_ingest_profile_and_query_phases_preserve_exact_pinned_and_admitted_fresh_answers_and_recover_current_catalog_after_writes_stop")
	var pins int
	l.must(p.DB.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=ANY($1::text[])`, []string{small, large}).Scan(&pins))
	if pins != 0 {
		t.Fatal("load fixture pin leak", pins)
	}
}

type loadQueryResult struct {
	FreshOK        int      `json:"fresh_query_successes"`
	FreshRefused   int      `json:"fresh_query_refusals"`
	PinnedOK       int      `json:"historical_pinned_query_successes"`
	FreshLatency   []int64  `json:"-"`
	PinnedLatency  []int64  `json:"-"`
	RefusalLatency []int64  `json:"-"`
	Errors         []string `json:"errors,omitempty"`
}

func runProfileMixedPhase(l *live, ns string, cadence time.Duration, revision *int64) map[string]any {
	p, q, ctx := l.p, l.q, l.ctx
	field := func(col, path string) string {
		page, e := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "load", Collections: []string{col}, Limit: 16})
		l.must(e)
		for _, f := range page.Fields {
			if f.Field.Path == path {
				return f.Field.ID
			}
		}
		l.t.Fatal("missing load field", col, path)
		return ""
	}
	relation := CollectionRelation{ID: "load-owner", Left: "objects", Right: "owners", LeftField: field("objects", `$["owner"]`), RightField: field("owners", `$["key"]`)}
	proposal := CollectionQueryProposal{Status: "ready", Relation: relation.ID, Result: "left_count", Predicates: []CollectionPredicate{{field("objects", `$["entries"][]["tag"]`), "target"}, {field("objects", `$["entries"][]["revision"]`), "1"}}}
	c, e := p.ReadRelationalContext(ctx, ns, "load", relation)
	l.must(e)
	pinned, e := p.PrepareCollectionQuery(ctx, ns, "load", "load-historical", c.View, relation, proposal)
	l.must(e)
	defer p.ReleasePin(ctx, ns, "load-historical")
	meter := &profileLoadMeter{}
	stopProfile := loadWorker(l, ns, meter)
	defer stopProfile()
	wal, e := loadWAL(ctx, p)
	l.must(e)
	stopQueries := make(chan struct{})
	queriesDrained := false // owned by the test goroutine; never replace the shared channel
	queriesDone := make(chan loadQueryResult, 1)
	go func() {
		out := loadQueryResult{}
		defer func() { queriesDone <- out }()
		for {
			select {
			case <-stopQueries:
				return
			default:
			}
			start := time.Now()
			r, e := p.ExecuteCollectionQuery(ctx, q, pinned)
			if e != nil || r.Count == nil || *r.Count != 2048 || !r.Complete {
				out.Errors = append(out.Errors, fmt.Sprintf("pinned count oracle: %v", e))
				return
			}
			out.PinnedOK++
			out.PinnedLatency = append(out.PinnedLatency, time.Since(start).Milliseconds())
			start = time.Now()
			c, e := p.ReadRelationalContext(ctx, ns, "load", relation)
			var prepared *PreparedCollectionQuery
			freshProposal := proposal
			freshProposal.Result = "right_records"
			if e == nil {
				prepared, e = p.PrepareCollectionQuery(ctx, ns, "load", "load-fresh", c.View, relation, freshProposal)
			}
			if errors.Is(e, ErrRelational) {
				out.FreshRefused++
				out.RefusalLatency = append(out.RefusalLatency, time.Since(start).Milliseconds())
			} else if e != nil {
				out.Errors = append(out.Errors, "fresh preparation: "+e.Error())
				return
			} else {
				r, e := p.ExecuteCollectionQuery(ctx, q, prepared)
				releaseErr := p.ReleasePin(ctx, ns, "load-fresh")
				if e != nil || releaseErr != nil || !r.Complete || len(r.Records) != 1 || r.Records[0].ID != "owner" || r.Records[0].Body != ` {"key":"shared","label":"original owner"}`+"\n" {
					out.Errors = append(out.Errors, fmt.Sprintf("fresh raw join oracle: %v / %v", e, releaseErr))
					return
				}
				out.FreshOK++
				out.FreshLatency = append(out.FreshLatency, time.Since(start).Milliseconds())
			}
			select {
			case <-stopQueries:
				return
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				out.Errors = append(out.Errors, ctx.Err().Error())
				return
			}
		}
	}()
	// Always drain queries before releasing their old source pin, even on a
	// failed assertion. Their contexts are bounded by this qualification run.
	defer func() {
		if !queriesDrained {
			close(stopQueries)
			<-queriesDone
		}
	}()
	start := time.Now()
	end := start.Add(time.Minute)
	stopSampler := startFreshnessSampler(ctx, p, ns)
	defer stopSampler()
	var acknowledgements []freshnessAck
	nextWrite := start
	lastWrite := start
	var writeLatency, maintenanceLatency []int64
	var writeTraces []loadWriteTrace
	writes, rebuilds, missed := 0, 0, 0
	for time.Now().Before(end) {
		if !time.Now().Before(nextWrite) {
			lag := time.Since(nextWrite)
			missed += int(lag / cadence)
			nextWrite = nextWrite.Add((lag/cadence + 1) * cadence)
			// Only normal writes/retries. The background controller owns packing.
			*revision++
			at := time.Now()
			// A stuck retry must fail this capacity probe, not consume the entire
			// ten-minute outer context while hiding the first failed write.
			writeCtx, writeCancel := context.WithTimeout(ctx, 15*time.Second)
			trace := loadWriteTrace{Revision: *revision}
			writeErr := loadWriteTraced(writeCtx, p, ns, fmt.Sprintf("load-write-%d", *revision), []CollectionMutation{{Tenant: "load", Collection: "objects", ID: "object-00000", Revision: *revision, Body: loadBody(0, *revision)}}, &trace)
			writeCancel()
			if len(writeTraces) >= 64 {
				l.t.Fatal("write trace budget")
			}
			writeTraces = append(writeTraces, trace)
			if writeErr != nil {
				l.t.Logf("FAILED_WRITE_TRACE %s", mustJSON(trace))
			}
			l.must(writeErr)
			lastWrite = time.Now()
			acknowledgements = append(acknowledgements, freshnessAck{*revision, lastWrite})
			writeLatency = append(writeLatency, time.Since(at).Milliseconds())
			writes++
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			l.must(ctx.Err())
		}
	}
	elapsed := time.Since(start)
	trace := stopSampler()
	l.must(trace.Err)
	if len(trace.Samples) == 0 {
		l.t.Fatal("no independent freshness samples")
	}
	close(stopQueries)
	queryResult := <-queriesDone
	queriesDrained = true
	if len(queryResult.Errors) != 0 || queryResult.PinnedOK == 0 {
		l.t.Fatal("mixed query failures", queryResult)
	}
	loadCost := meter.snapshot()
	loadWALBytes, e := loadWALDelta(ctx, p, wal)
	l.must(e)
	// Freshness is measured separately after ingestion stops; eventual recovery
	// must not be reported as fresh-query availability during continuous writes.
	drainStart := time.Now()
	l.must(loadWaitReady(ctx, p, ns))
	drainMS := time.Since(drainStart).Milliseconds()
	lastWriteToReadyMS := time.Since(lastWrite).Milliseconds()
	// Growth may have retired the original root route. Validate the complete
	// collection roots rather than assuming data still resides in one slice.
	page, e := p.ReadCatalog(ctx, ns, CatalogRequest{Tenant: "load", Collections: []string{"objects", "owners"}, Match: "marker", Limit: 16})
	l.must(e)
	var profiled int64
	found := false
	for _, s := range page.Scopes {
		if s.Status != "ready" || !s.Complete {
			l.t.Fatal("incomplete post-load collection", s)
		}
		profiled += s.RecordsProfiled
	}
	for _, f := range page.Fields {
		found = found || f.Field.Path == `$["marker"]`
	}
	if profiled != 4096 || !found {
		l.t.Fatal("final current schema oracle", profiled, found)
	}
	current, e := p.ReadRelationalContext(ctx, ns, "load", relation)
	l.must(e)
	final, e := p.PrepareCollectionQuery(ctx, ns, "load", "load-final", current.View, relation, proposal)
	l.must(e)
	result, e := p.ExecuteCollectionQuery(ctx, q, final)
	l.must(e)
	l.must(p.ReleasePin(ctx, ns, "load-final"))
	if result.Count == nil || *result.Count != 2048 {
		l.t.Fatal("post-load count oracle", result)
	}
	key := jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "load", CollectionID: "objects"}, RecordID: "object-00000"}
	_, e = p.PinCollectionRecord(ctx, ns, "load-final-raw", key)
	l.must(e)
	base, e := soakBases(ctx, p, ns)
	l.must(e)
	pointSlices, e := p.migrationSlices(ctx, ns, []CollectionMutation{{Tenant: key.TenantID, Collection: key.CollectionID, ID: key.RecordID}})
	l.must(e)
	if len(pointSlices) != 1 {
		l.t.Fatal("ambiguous final point route", pointSlices)
	}
	_, e = p.PartitionInventory(ctx, MaintenancePlan{ns, "load-final-raw", pointSlices[0], base}, "raw")
	l.must(e)
	raw, e := p.ReadCollectionRecord(ctx, q, ns, "load-final-raw", key)
	l.must(e)
	l.must(p.ReleasePin(ctx, ns, "load-final-raw"))
	if raw == nil || raw.PayloadRevision != *revision || raw.Body != loadBody(0, *revision) {
		l.t.Fatal("final replacement raw-byte/revision oracle", raw)
	}
	if errors := meter.snapshot().Errors; len(errors) != 0 {
		l.t.Fatal("profile errors", errors)
	}
	return map[string]any{"namespace": ns, "replacement_shape": "fixed fields/types; unselected generation value changes", "write_interval_ms": cadence.Milliseconds(), "elapsed_ms": elapsed.Milliseconds(), "writes": writes, "write_traces": writeTraces, "missed_write_slots": missed, "write_latency_ms": loadQuantiles(writeLatency), "fixture_rebuilds": rebuilds, "fixture_rebuild_latency_ms": loadQuantiles(maintenanceLatency), "freshness_sampler": summarizeFreshness(trace.Samples, acknowledgements), "queries": queryResult, "fresh_query_latency_ms": loadQuantiles(queryResult.FreshLatency), "fresh_refusal_latency_ms": loadQuantiles(queryResult.RefusalLatency), "historical_query_latency_ms": loadQuantiles(queryResult.PinnedLatency), "profiling_during_load": loadCost, "profiling_including_drain": meter.snapshot(), "cluster_wal_bytes_during_load": loadWALBytes, "post_write_stop_drain_ms": drainMS, "last_write_to_ready_ms": lastWriteToReadyMS, "final_records_profiled": profiled, "final_revision": *revision}
}
