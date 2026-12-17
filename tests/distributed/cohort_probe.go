package distributed

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"jsonstorage/internal/execution/trino"
)

const cohortBackground = 16 * 512

type CohortEvidence struct {
	Cases             []CohortCase `json:"cases"`
	Checks            []string     `json:"checks"`
	ScaleQualified    bool         `json:"scale_qualified"`
	ClientRaceEnabled bool         `json:"client_race_detector_enabled"`
}
type cohortConfig struct {
	Name          string `json:"name"`
	BatchRecords  int    `json:"batch_records"`
	Producers     int    `json:"producers"`
	Readers       int    `json:"readers"`
	Requests      int    `json:"offered_requests"`
	IntervalMS    int    `json:"offered_interval_ms"`
	Safety        bool   `json:"forced_partial_commit_barrier"`
	GroupRequests int    `json:"max_group_requests"`
	Fanout        int    `json:"array_elements_per_new_record"`
	SinglePass    bool   `json:"single_pass_verification"`
	Profile       bool   `json:"capture_first_group_profiles"`
	PackedInputs  bool   `json:"packed_raw_input"`
	Receipts      bool   `json:"atomic_group_receipts"`
	HeavyEvery    int    `json:"fanout_32_every_n_requests,omitempty"`
}
type CohortCase struct {
	Config                    cohortConfig          `json:"config"`
	Accepted                  int                   `json:"accepted_batches"`
	Rejected                  int                   `json:"rejected_batches"`
	Published                 int                   `json:"published_batches"`
	PublishedGroups           int                   `json:"published_groups"`
	PublishedRecords          int                   `json:"published_record_operations"`
	PublishedBytes            int                   `json:"published_input_bytes"`
	ElapsedMS                 int64                 `json:"elapsed_ms"`
	ArrivalMS                 int64                 `json:"arrival_window_ms"`
	DrainMS                   int64                 `json:"drain_ms"`
	PublishedRecordsPerSecond float64               `json:"published_record_operations_per_second"`
	PublishedBytesPerSecond   float64               `json:"published_input_bytes_per_second"`
	AcceptP95MS               int64                 `json:"accept_p95_ms"`
	SubmitLateMaxMS           int64                 `json:"submit_late_max_ms"`
	ServiceP95MS              int64                 `json:"service_p95_ms"`
	PublicationLagP95MS       float64               `json:"publication_lag_p95_ms"`
	ReadP95MS                 int64                 `json:"read_p95_ms"`
	Peak                      cohortBacklog         `json:"peak_backlog"`
	AtArrivalEnd              cohortBacklog         `json:"backlog_at_arrival_end"`
	AtEnd                     cohortBacklog         `json:"backlog_after_drain"`
	Batches                   []cohortBatchEvidence `json:"batches"`
	Reads                     []cohortRead          `json:"reads"`
	RawFiles                  FileEvidence          `json:"raw_files"`
	ItemFiles                 FileEvidence          `json:"items_files"`
}
type cohortBatchEvidence struct {
	Seq           int64                `json:"sequence"`
	Through       int64                `json:"published_through"`
	Requests      int                  `json:"request_count"`
	Operations    int                  `json:"record_operations"`
	EffectiveKeys int                  `json:"effective_keys"`
	InputBytes    int                  `json:"input_bytes"`
	ServiceMS     int64                `json:"service_ms"`
	RawMS         int64                `json:"raw_commit_and_attribution_ms"`
	ArrayMS       int64                `json:"array_commit_and_attribution_ms"`
	VerifyMS      int64                `json:"changed_key_verification_ms"`
	ActivateMS    int64                `json:"activation_ms"`
	BarrierMS     int64                `json:"forced_barrier_ms"`
	DiagnosticsMS int64                `json:"diagnostics_ms"`
	Steps         []cohortStepEvidence `json:"steps,omitempty"`
}
type cohortRead struct {
	Seq       int64     `json:"sequence"`
	PinAt     time.Time `json:"pinned_at"`
	ElapsedMS int64     `json:"elapsed_ms"`
	QueryID   string    `json:"query_id"`
}
type cohortReaderResult struct {
	Reads  []cohortRead
	Checks []Check
	Err    error
}
type cohortAdmission struct {
	Accepted          bool
	Rejected          bool
	LatencyMS, LateMS int64
	Err               error
}

func RunCohort(ctx context.Context, endpoint, dsn string) (report Report) {
	return runCohort(ctx, endpoint, dsn, false)
}
func RunCohortCapacity(ctx context.Context, endpoint, dsn string) (report Report) {
	return runCohort(ctx, endpoint, dsn, true)
}
func RunCohortSoak(ctx context.Context, endpoint, dsn string) Report {
	return runCohortProfile(ctx, endpoint, dsn, true, true)
}
func runCohort(ctx context.Context, endpoint, dsn string, capacity bool) (report Report) {
	return runCohortProfile(ctx, endpoint, dsn, capacity, false)
}
func runCohortProfile(ctx context.Context, endpoint, dsn string, capacity, soak bool) (report Report) {
	at := time.Now()
	report = Report{Started: at.UTC().Format(time.RFC3339), Status: "failed", Fixture: fmt.Sprintf("dq_%d", at.UnixNano()), Cohort: &CohortEvidence{ClientRaceEnabled: cohortRaceEnabled}}
	defer func() { report.ElapsedMS = time.Since(at).Milliseconds() }()
	c, err := trino.New(endpoint)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		report.Reason = err.Error()
		return
	}
	defer db.Close()
	db.SetMaxOpenConns(12)
	p := &probe{ctx: ctx, client: c, pg: db, dsn: dsn, report: &report}
	if err = p.expect("cohort_engine", "SELECT version()", `[["483"]]`); err != nil {
		report.Reason = err.Error()
		return
	}
	if err = p.expect("cohort_workers", `SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state='active'`, `[[2]]`); err != nil {
		report.Reason = err.Error()
		return
	}
	// Crossed tenant, partition and ID combinations must not expand a scope.
	scope := cohortScope(cohortBatch{Changes: []cohortChange{{Slice: "s0", Tenant: "a", ID: "x"}, {Slice: "s1", Tenant: "b", ID: "y"}}}, "r.")
	if err = p.expect("cohort_scope_exactness", `SELECT slice,tenant,id FROM (VALUES ('s0','a','x'),('s1','b','y'),('s0','a','y'),('s1','b','x'),('s0','b','x'),('s1','a','y')) r(slice,tenant,id) WHERE `+scope+` ORDER BY slice`, `[["s0","a","x"],["s1","b","y"]]`); err != nil {
		report.Reason = err.Error()
		return
	}
	configs := []cohortConfig{
		{Name: "safety", BatchRecords: 8, Producers: 1, Readers: 2, Requests: 2, IntervalMS: 500, Safety: true, GroupRequests: 1},
		{Name: "grouped_safety", BatchRecords: 8, Producers: 1, Readers: 2, Requests: 4, Safety: true, GroupRequests: 4},
		{Name: "small_batches", BatchRecords: 8, Producers: 1, Requests: 6, IntervalMS: 2000, GroupRequests: 1},
		{Name: "larger_batches", BatchRecords: 128, Producers: 1, Requests: 6, IntervalMS: 2000, GroupRequests: 1},
		{Name: "concurrent_overload", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 16, IntervalMS: 250, GroupRequests: 1},
		{Name: "grouped_overload", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 16, IntervalMS: 250, GroupRequests: 4},
		{Name: "grouped_low_rate", BatchRecords: 8, Producers: 1, Requests: 3, IntervalMS: 3000, GroupRequests: 4},
		{Name: "single_longer_burst", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 48, IntervalMS: 250, GroupRequests: 1},
		{Name: "grouped_longer_burst", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 48, IntervalMS: 250, GroupRequests: 4},
	}
	if capacity {
		configs = cohortCapacityCases()
		if err = p.cohortDifferenceQualification(); err != nil {
			report.Reason = err.Error()
			return
		}
	}
	if soak {
		// One growing table pair for 15 minutes, not repeated fresh fixtures.
		configs = []cohortConfig{{Name: "sustained_receipt_mixed_arrays", BatchRecords: 128, Producers: 4, Readers: 2, Requests: 226, IntervalMS: 4000, GroupRequests: 4, Fanout: 2, SinglePass: true, Receipts: true, HeavyEvery: 5}}
		r, e1 := p.run("cohort_soak_retry_policy", "SELECT 1")
		if e1 != nil {
			report.Reason = e1.Error()
			return
		}
		if e1 = c.RetryDisabled(ctx, r.ID); e1 != nil {
			report.Reason = e1.Error()
			return
		}
	}
	for index, cfg := range configs {
		report.Cohort.Cases = append(report.Cohort.Cases, CohortCase{Config: cfg})
		cp := &probe{ctx: ctx, client: c, pg: db, dsn: dsn, report: &report, prefix: fmt.Sprintf("lake.%s_cohort%d", report.Fixture, index)}
		if err = cp.cohortCase(&report.Cohort.Cases[len(report.Cohort.Cases)-1]); err != nil {
			report.Reason = cfg.Name + ": " + err.Error()
			return
		}
	}
	semantic := &probe{ctx: ctx, client: c, pg: db, dsn: dsn, report: &report, prefix: fmt.Sprintf("lake.%s_group_semantics", report.Fixture)}
	if err = semantic.cohortGroupSemantics(capacity); err != nil {
		report.Reason = "group semantics: " + err.Error()
		return
	}
	report.Cohort.Checks = []string{"bounded_commit_ordered_concurrent_acceptance", "whole_cohort_claim_blocks_competing_publishers", "pinned_readers_correct_during_partial_raw_commit", "journal_confirmed_raw_array_vector_activates_atomically", "changed_key_verification_not_full_data_per_batch", "overload_refused_and_accepted_work_drained", "duplicate_acceptance_idempotent_payload_changes_refused"}
	report.Cohort.Checks = append(report.Cohort.Checks, "frozen_contiguous_group_selection_reopens_unchanged", "ordered_group_replacement_delete_revision_and_tenant_oracles", "atomic_group_watermark_and_request_statuses", "no_wait_for_group_fill")
	if capacity {
		report.Cohort.Checks = append(report.Cohort.Checks, "single_pass_exact_bag_difference_equivalence", "byte_bounded_larger_work_units", "actual_array_element_work_budget")
	}
	if soak {
		report.Cohort.Checks = []string{"fixed_cadence_fifteen_minute_growing_table_pair", "receipt_bearing_native_group_mutations", "concurrent_pinned_join_aggregate_oracles", "accepted_work_drained_with_bounded_admission", "mixed_two_and_32_element_arrays", "final_full_projection_oracle", "ordered_group_semantics_reference"}
	}
	report.Status = "capabilities_passed"
	return
}
func cohortFixtureBatch(request, size int) cohortBatch {
	return cohortFixtureFanout(request, size, 2)
}
func cohortFixtureFanout(request, size, fanout int) cohortBatch {
	if fanout == 0 {
		fanout = 2
	}
	n := 1 + request%2
	item := `{"label":"tool","version":"1","price":1.25}`
	body := func(kind, owner string, elements int) string {
		padding := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d/%s/%s", request, kind, owner))))
		return fmt.Sprintf(`{"kind":%q,"account":"acct","owner":%q,"padding":%q,"items":[%s]}`, kind, owner, padding, strings.TrimSuffix(strings.Repeat(item+",", elements), ","))
	}
	b := cohortBatch{Added: size - 2, ReplaceElements: n, Changes: []cohortChange{{"s0", "a", "replace", body("replacement", "owner0", n), false}, {"s1", "a", "delete", "{}", true}}}
	for i := 0; i < size-2; i++ {
		b.Changes = append(b.Changes, cohortChange{fmt.Sprintf("s%d", i%4), "a", fmt.Sprintf("job%04d-record%03d", request, i), body("generated", fmt.Sprintf("owner%d", i%4), fanout), false})
	}
	if fanout != 2 {
		b.AddedElements = b.Added * fanout
	}
	return b
}
func (p *probe) cohortSeed() (map[string]int64, error) {
	for _, s := range []string{"CREATE SCHEMA " + p.prefix, "CREATE TABLE " + p.table("raw") + ` (slice VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,body VARCHAR) WITH(format='PARQUET',format_version=2,partitioning=ARRAY['slice'])`, "CREATE TABLE " + p.table("items") + ` (slice VARCHAR,tenant VARCHAR,id VARCHAR,revision BIGINT,ordinal BIGINT,label VARCHAR,version VARCHAR,price DECIMAL(30,2)) WITH(format='PARQUET',format_version=2,partitioning=ARRAY['slice'])`} {
		if _, err := p.run("cohort_create", s); err != nil {
			return nil, err
		}
	}
	v := map[string]int64{"added": 0, "replace_elements": 2}
	var err error
	v["raw"], err = p.write("cohort_seed_raw", "raw", "INSERT INTO "+p.table("raw")+` SELECT format('s%s',s),'a',format('background-%s-%s',s,n),BIGINT '1',format('{"ordinal":%s,"items":[]}',n) FROM UNNEST(sequence(0,15)) a(s) CROSS JOIN UNNEST(sequence(0,511)) b(n)
 UNION ALL SELECT 'owners','a',format('owner%s',n),BIGINT '1','{"account":"acct","items":[]}' FROM UNNEST(sequence(0,3)) a(n)
 UNION ALL SELECT * FROM (VALUES
 ('s0','a','replace',BIGINT '1','{"items":[{"label":"tool","version":"1","price":1.25},{"label":"tool","version":"1","price":1.25}]}'),
 ('s1','a','delete',BIGINT '1','{"items":[{"label":"tool","version":"1","price":1.25}]}'),
 ('s0','b','replace',BIGINT '1','{"items":[{"label":"tool","version":"1","price":99}]}'))`)
	if err != nil {
		return nil, err
	}
	v["items"], err = p.write("cohort_seed_items", "items", "INSERT INTO "+p.table("items")+" "+p.nativeProjection(v, "true"))
	v["source_raw"] = v["raw"]
	return v, err
}
func (p *probe) cohortReadQuery(v map[string]int64) string {
	raw, items := p.pinned("raw", v), p.pinned("items", v)
	return `WITH r AS (SELECT * FROM ` + raw + ` WHERE tenant='a'),i AS (SELECT * FROM ` + items + ` WHERE tenant='a'),o AS (SELECT * FROM ` + raw + ` WHERE tenant='a' AND slice='owners')
 SELECT count(DISTINCT r.id),count(i.id),CAST(coalesce(sum(i.price),DECIMAL '0.00') AS VARCHAR),
 count_if(r.id IS NULL OR (i.id IS NOT NULL AND (r.revision<>i.revision OR r.slice<>i.slice))),count_if(r.id='delete'),
 count_if(json_extract_scalar(r.body,'$.kind')='generated' AND o.id IS NULL)
 FROM r FULL OUTER JOIN i ON r.tenant=i.tenant AND r.id=i.id
 LEFT JOIN o ON r.tenant=o.tenant AND json_extract_scalar(r.body,'$.owner')=o.id AND json_extract_scalar(r.body,'$.account')=json_extract_scalar(o.body,'$.account')`
}
func cohortReadExpected(seq int64, v map[string]int64) string {
	deleted := int64(0)
	if seq == 0 {
		deleted = 1
	}
	parents := int64(cohortBackground+5) + v["added"] + deleted
	elements := cohortAddedItems(v) + v["replace_elements"] + deleted
	cents := elements * 125
	return fmt.Sprintf(`[[%d,%d,"%d.%02d",0,%d,0]]`, parents, elements, cents/100, cents%100, deleted)
}
func (p *probe) cohortReaderBudget(q *cohortQueue, stop <-chan struct{}, observations chan<- cohortRead, budget int) (out cohortReaderResult) {
	// Each goroutine owns a separate report; no concurrent append into p.report.
	report := &Report{}
	rp := &probe{ctx: p.ctx, client: p.client, pg: p.pg, report: report, prefix: p.prefix, dsn: p.dsn}
	defer func() { out.Checks = report.Checks }()
	var last int64
	for len(out.Reads) < budget {
		select {
		case <-stop:
			return
		case <-p.ctx.Done():
			out.Err = p.ctx.Err()
			return
		default:
		}
		seq, v, err := q.current(p.ctx)
		if err != nil {
			out.Err = err
			return
		}
		pin := time.Now()
		if seq < last {
			out.Err = errors.New("reader publication sequence regressed")
			return
		}
		last = seq
		if err = rp.expect("cohort_pinned_reader", rp.cohortReadQuery(v), cohortReadExpected(seq, v)); err != nil {
			out.Err = err
			return
		}
		c := report.Checks[len(report.Checks)-1]
		ob := cohortRead{seq, pin, c.ElapsedMS, c.QueryID}
		out.Reads = append(out.Reads, ob)
		select {
		case observations <- ob:
		default:
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-stop:
			timer.Stop()
			return
		case <-p.ctx.Done():
			timer.Stop()
			out.Err = p.ctx.Err()
			return
		case <-timer.C:
		}
	}
	out.Err = errors.New("reader observation budget exceeded")
	return
}
func cohortAddedItems(v map[string]int64) int64 {
	if n, ok := v["added_items"]; ok {
		return n
	}
	return 2 * v["added"]
}
func (p *probe) cohortRawDelta(job cohortJob, v map[string]int64, singlePass bool) error {
	// Forward ordered reference model is independent of the reverse coalescer.
	state := cohortReference(job)
	var expected []string
	var scope cohortBatch
	for _, c := range state {
		scope.Changes = append(scope.Changes, c.Change)
		if !c.Change.Delete {
			expected = append(expected, fmt.Sprintf("(%s,%s,%s,BIGINT '%d',%s)", quote(c.Change.Slice), quote(c.Change.Tenant), quote(c.Change.ID), c.Revision, quote(c.Change.Body)))
		}
	}
	want := "SELECT * FROM (VALUES " + strings.Join(expected, ",") + ")"
	if len(expected) == 0 {
		want = "SELECT CAST(NULL AS VARCHAR),CAST(NULL AS VARCHAR),CAST(NULL AS VARCHAR),CAST(NULL AS BIGINT),CAST(NULL AS VARCHAR) WHERE false"
	}
	actual := "SELECT slice,tenant,id,revision,body FROM " + p.pinned("raw", v) + " WHERE " + cohortScope(scope, "")
	difference := func(want, actual string, n int) string {
		if singlePass {
			return cohortSinglePassDifference(want, actual, n)
		}
		return multisetDifference(want, actual)
	}
	return p.expect("cohort_changed_raw_oracle", difference(want, actual, 5), `[[0]]`)
}
func (p *probe) cohortDelta(job cohortJob, v map[string]int64, singlePass bool) error {
	if err := p.cohortRawDelta(job, v, singlePass); err != nil {
		return err
	}
	var scope cohortBatch
	for _, c := range cohortReference(job) {
		scope.Changes = append(scope.Changes, c.Change)
	}
	want := p.nativeProjection(v, cohortScope(scope, "r."))
	actual := "SELECT slice,tenant,id,revision,ordinal,label,version,price FROM " + p.pinned("items", v) + " WHERE " + cohortScope(scope, "")
	difference := multisetDifference(want, actual)
	if singlePass {
		difference = cohortSinglePassDifference(want, actual, 8)
	}
	return p.expect("cohort_changed_array_oracle", difference, `[[0]]`)
}
func (p *probe) cohortApplyOptions(q *cohortQueue, job cohortJob, safety bool, observations <-chan cohortRead, singlePass, profile, packed bool) (e cohortBatchEvidence, err error) {
	at := time.Now()
	firstCheck := len(p.report.Checks)
	e.Seq = job.Seq
	e.Through = job.through()
	e.Requests = len(job.inputs())
	e.Operations = job.operations()
	for _, b := range job.inputs() {
		raw, encodeErr := b.encoded()
		if encodeErr != nil {
			return e, encodeErr
		}
		e.InputBytes += len(raw)
	}
	defer func() { e.ServiceMS = time.Since(at).Milliseconds() }()
	selected, err := q.selected(p.ctx)
	if err != nil {
		return e, err
	}
	_, frozenHash, err := selected.identity()
	if err != nil {
		return e, err
	}
	_, inputHash, err := job.identity()
	if err != nil {
		return e, err
	}
	if frozenHash != inputHash {
		return e, errors.New("group input differs before write")
	}
	batch, _, err := job.effective()
	if err != nil {
		return e, err
	}
	e.EffectiveKeys = len(batch.Changes)
	if _, err = q.claim(p.ctx); !errors.Is(err, errOwnership) {
		return e, fmt.Errorf("competing cohort claim not refused: %v", err)
	}
	j, err := newJournal(p.ctx, p.pg, job.Journal)
	if err != nil {
		return e, err
	}
	statement, err := cohortRawSQLInput(p.table("raw"), job, packed)
	if err != nil {
		return e, err
	}
	if err = j.prepare(p.ctx, "raw", statement); err != nil {
		return e, err
	}
	rawAt := time.Now()
	raw, err := p.journalWrite(j, "raw", 1)
	e.RawMS = time.Since(rawAt).Milliseconds()
	if err != nil {
		return e, err
	}
	v := map[string]int64{"raw": raw, "items": job.Base["items"], "source_raw": raw, "added": job.Base["added"] + int64(batch.Added), "added_items": cohortAddedItems(job.Base) + int64(batch.addedElements()), "replace_elements": int64(batch.ReplaceElements)}
	if safety {
		if err = q.activate(p.ctx, job, j, v); err == nil {
			return e, errors.New("partial raw-only activation accepted")
		}
		if _, err = q.claim(p.ctx); !errors.Is(err, errOwnership) {
			return e, errors.New("claim became available between raw/array commits")
		}
		// A successful pinned read must start AFTER raw committed and BEFORE the
		// array statement is submitted. This is a correctness barrier, not a benchmark.
		barrier := time.Now()
		deadline := time.NewTimer(45 * time.Second)
		observed := false
		for !observed {
			select {
			case ob := <-observations:
				observed = ob.PinAt.After(barrier) && ob.Seq == job.Seq-1
			case <-deadline.C:
				return e, errors.New("no reader proved partial-commit isolation")
			case <-p.ctx.Done():
				deadline.Stop()
				return e, p.ctx.Err()
			}
		}
		deadline.Stop()
		e.BarrierMS = time.Since(barrier).Milliseconds()
	}
	arraySQL, err := p.cohortArraySQL(job, raw)
	if err != nil {
		return e, err
	}
	if err = j.prepare(p.ctx, "items", arraySQL); err != nil {
		return e, err
	}
	arrayAt := time.Now()
	v["items"], err = p.journalWrite(j, "items", 1)
	e.ArrayMS = time.Since(arrayAt).Milliseconds()
	if err != nil {
		return e, err
	}
	verifyAt := time.Now()
	if err = p.cohortDelta(job, v, singlePass); err != nil {
		return e, err
	}
	e.VerifyMS = time.Since(verifyAt).Milliseconds()
	if err = p.cohortStepDiagnostics(&e, firstCheck, profile); err != nil {
		return e, err
	}
	if safety {
		badJob := job
		badJob.Base = map[string]int64{}
		for k, x := range job.Base {
			badJob.Base[k] = x
		}
		badJob.Base["unexpected"] = 1
		if err = q.activate(p.ctx, badJob, j, v); err == nil {
			return e, errors.New("modified group selection activated")
		}
		bad := map[string]int64{}
		for k, x := range v {
			bad[k] = x
		}
		bad["source_raw"] = job.Base["raw"]
		if err = q.activate(p.ctx, job, j, bad); !errors.Is(err, errIncompleteProjection) {
			return e, errors.New("wrong-source activation not refused")
		}
	}
	publishAt := time.Now()
	if err = q.activate(p.ctx, job, j, v); err != nil {
		return e, err
	}
	e.ActivateMS = time.Since(publishAt).Milliseconds()
	if safety {
		if err = q.activate(p.ctx, job, j, v); !errors.Is(err, errOwnership) {
			return e, errors.New("duplicate/stale activation not refused")
		}
	}
	return e, nil
}

func (p *probe) cohortCase(out *CohortCase) (resultErr error) {
	base, err := p.cohortSeed()
	if err != nil {
		return err
	}
	domain := strings.TrimPrefix(p.prefix, "lake.")
	q, err := newCohortQueue(p.ctx, p.pg, domain, base)
	if err != nil {
		return err
	}
	if err = p.expect("cohort_seed_oracle", p.nativeDifference(base), `[[0]]`); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(p.ctx)
	defer cancel()
	parent := p.ctx
	cp := *p
	cp.ctx = ctx
	p = &cp
	start := time.Now()
	stop := make(chan struct{})
	observations := make(chan cohortRead, 64)
	readerResults := make(chan cohortReaderResult, out.Config.Readers)
	readerBudget := 1000
	if out.Config.Receipts {
		readerBudget = 10000
	}
	for i := 0; i < out.Config.Readers; i++ {
		go func() { readerResults <- p.cohortReaderBudget(q, stop, observations, readerBudget) }()
	}
	admissions := make(chan cohortAdmission, out.Config.Requests)
	arrivalsDone := make(chan struct{})
	var producers sync.WaitGroup
	for producer := 0; producer < out.Config.Producers; producer++ {
		producers.Add(1)
		go func(producer int) {
			defer producers.Done()
			for request := producer; request < out.Config.Requests; request += out.Config.Producers {
				due := start.Add(time.Duration(request*out.Config.IntervalMS) * time.Millisecond)
				timer := time.NewTimer(time.Until(due))
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				at := time.Now()
				fanout := out.Config.Fanout
				if out.Config.HeavyEvery > 0 && request%out.Config.HeavyEvery == 0 {
					fanout = 32
				}
				_, _, e := q.enqueue(ctx, fmt.Sprintf("request%d", request), cohortFixtureFanout(request, out.Config.BatchRecords, fanout))
				admissions <- cohortAdmission{Accepted: e == nil, Rejected: errors.Is(e, errCohortFull), LatencyMS: time.Since(at).Milliseconds(), LateMS: max(0, at.Sub(due).Milliseconds()), Err: e}
			}
		}(producer)
	}
	var arrivalEnd time.Time
	var arrivalBacklog cohortBacklog
	var arrivalErr error
	go func() {
		producers.Wait()
		arrivalEnd = time.Now()
		arrivalBacklog, arrivalErr = q.backlog(parent)
		close(arrivalsDone)
	}()
	// Observation sampling is bounded and independent of publisher progress.
	type sample struct {
		b   cohortBacklog
		err error
	}
	sampleBudget := 8192
	if out.Config.Receipts {
		sampleBudget = 20000
	}
	samples := make(chan sample, sampleBudget)
	sampleDone := make(chan struct{})
	go func() {
		defer close(sampleDone)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				b, e := q.backlog(parent)
				select {
				case samples <- sample{b, e}:
				case <-stop:
					return
				}
			}
		}
	}()
	if out.Config.Safety && out.Config.GroupRequests > 1 {
		// Deterministically exercise a multi-request partial-commit barrier.
		// This preload is safety-only, never part of a throughput comparison.
		<-arrivalsDone
	}
	for {
		job, e := q.claimGroup(ctx, out.Config.GroupRequests)
		if errors.Is(e, errOwnership) && out.Config.Receipts {
			job, e = q.selected(ctx)
		}
		if errors.Is(e, sql.ErrNoRows) {
			select {
			case <-arrivalsDone:
				// A last enqueue can commit between the empty claim and this
				// close. Re-read AFTER the producers' completion barrier.
				b, pendingErr := q.backlog(ctx)
				if pendingErr != nil {
					resultErr = pendingErr
					goto drained
				}
				if b.Pending == 0 {
					goto drained
				}
				continue
			default:
			}
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				resultErr = ctx.Err()
				goto drained
			case <-timer.C:
			}
			continue
		}
		if e != nil {
			resultErr = e
			break
		}
		var ev cohortBatchEvidence
		if out.Config.Receipts {
			ev, e = p.cohortReceiptApply(q)
		} else {
			ev, e = p.cohortApplyOptions(q, job, out.Config.Safety && job.Seq == 1, observations, out.Config.SinglePass, out.Config.Profile && out.PublishedGroups == 0, out.Config.PackedInputs)
		}
		out.Batches = append(out.Batches, ev)
		if e != nil {
			resultErr = e
			break
		}
		out.Published += len(job.inputs())
		out.PublishedGroups++
		out.PublishedRecords += job.operations()
		out.PublishedBytes += ev.InputBytes
	}
drained:
	publishEnd := time.Now()
	if resultErr != nil {
		cancel()
	}
	<-arrivalsDone
	close(stop)
	<-sampleDone
	out.ArrivalMS = arrivalEnd.Sub(start).Milliseconds()
	out.DrainMS = max(0, publishEnd.Sub(arrivalEnd).Milliseconds())
	out.ElapsedMS = publishEnd.Sub(start).Milliseconds()
	out.AtArrivalEnd = arrivalBacklog
	if arrivalErr != nil && resultErr == nil {
		resultErr = arrivalErr
	}
	close(admissions)
	var acceptTimes, services, reads []int64
	for a := range admissions {
		if a.Accepted {
			out.Accepted++
			acceptTimes = append(acceptTimes, a.LatencyMS)
		} else if a.Rejected {
			out.Rejected++
		} else if resultErr == nil {
			resultErr = a.Err
		}
		out.SubmitLateMaxMS = max(out.SubmitLateMaxMS, a.LateMS)
	}
	for i := 0; i < out.Config.Readers; i++ {
		r := <-readerResults
		out.Reads = append(out.Reads, r.Reads...)
		p.report.Checks = append(p.report.Checks, r.Checks...)
		if r.Err != nil && resultErr == nil {
			resultErr = r.Err
		}
	}
	close(samples)
	for s := range samples {
		if s.err != nil && resultErr == nil {
			resultErr = s.err
		}
		out.Peak.Pending = max(out.Peak.Pending, s.b.Pending)
		out.Peak.Bytes = max(out.Peak.Bytes, s.b.Bytes)
		out.Peak.OldestMS = max(out.Peak.OldestMS, s.b.OldestMS)
	}
	out.AtEnd, err = q.backlog(parent)
	if err != nil && resultErr == nil {
		resultErr = err
	}
	for _, b := range out.Batches {
		services = append(services, b.ServiceMS)
	}
	for _, r := range out.Reads {
		reads = append(reads, r.ElapsedMS)
	}
	out.AcceptP95MS = cohortPercentile(acceptTimes)
	out.ServiceP95MS = cohortPercentile(services)
	out.ReadP95MS = cohortPercentile(reads)
	if out.ElapsedMS > 0 {
		out.PublishedRecordsPerSecond = float64(out.PublishedRecords) * 1000 / float64(out.ElapsedMS)
		out.PublishedBytesPerSecond = float64(out.PublishedBytes) * 1000 / float64(out.ElapsedMS)
	}
	err = q.db.QueryRowContext(parent, `SELECT coalesce(percentile_cont(0.95) WITHIN GROUP(ORDER BY extract(epoch FROM published_at-accepted_at)*1000),0) FROM qualification.cohort_jobs WHERE domain=$1 AND state='published'`, domain).Scan(&out.PublicationLagP95MS)
	if err != nil && resultErr == nil {
		resultErr = err
	}
	if resultErr != nil {
		return resultErr
	}
	if out.Accepted+out.Rejected != out.Config.Requests || out.Accepted != out.Published || out.AtEnd.Pending != 0 || out.AtEnd.Bytes != 0 || out.Peak.Pending > cohortQueueLimit || out.Peak.Bytes > cohortQueueBytes {
		return errors.New("accepted work lost or queue budget violated")
	}
	if out.Config.Readers > 0 && len(out.Reads) == 0 {
		return errors.New("concurrent reads not exercised")
	}
	if out.Config.Name == "concurrent_overload" && out.Rejected == 0 {
		return errors.New("overload admission refusal not exercised")
	}
	if out.Config.GroupRequests > 1 && out.Config.Readers > 0 && out.Config.IntervalMS <= 250 && len(out.Batches) >= out.Published {
		return errors.New("cross-request grouping not exercised")
	}
	// Reopen the read side after drain, and run a whole-data oracle OUTSIDE all
	// throughput timings. Normal publication validated only changed keys.
	seq, v, err := q.current(parent)
	if err != nil {
		return err
	}
	if seq != int64(out.Published) {
		return errors.New("published sequence differs from durable queue")
	}
	if err = p.expect("cohort_final_reader", p.cohortReadQuery(v), cohortReadExpected(seq, v)); err != nil {
		return err
	}
	difference := p.nativeDifference(v)
	if out.Config.Receipts {
		difference = p.cohortReceiptFullDifference(v)
	}
	if err = p.expect("cohort_final_full_oracle", difference, `[[0]]`); err != nil {
		return err
	}
	if err = p.expect("cohort_other_tenant", "SELECT CAST(sum(price) AS VARCHAR) FROM "+p.pinned("items", v)+` WHERE tenant='b'`, `[["99.00"]]`); err != nil {
		return err
	}
	out.RawFiles, err = p.pruningFiles("raw")
	if err != nil {
		return err
	}
	out.ItemFiles, err = p.pruningFiles("items")
	if err != nil {
		return err
	}
	if out.Config.Safety {
		b := cohortFixtureBatch(0, out.Config.BatchRecords)
		s, duplicate, e := q.enqueue(parent, "request0", b)
		if e != nil || !duplicate || s != 1 {
			return errors.New("idempotent accepted retry failed")
		}
		b.Changes[0].Body = `{"changed":true}`
		if _, _, e = q.enqueue(parent, "request0", b); e == nil {
			return errors.New("changed retry payload accepted")
		}
	}
	return nil
}
func cohortPercentile(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	s := append([]int64(nil), values...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[(95*len(s)+99)/100-1]
}
