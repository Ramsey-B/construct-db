package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

const ingestDuration = 45 * time.Second

func TestLakeQuestionIngest(t *testing.T)     { runIngestLanes(t, false) }
func TestLakeQuestionIngestLive(t *testing.T) { runIngestLanes(t, true) }
func runIngestLanes(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit isolated qualification")
	}
	rate, err := strconv.Atoi(os.Getenv("LAKE_INGEST_RATE"))
	if err != nil || (rate != 1 && rate != 2 && rate != 4) {
		t.Fatal("LAKE_INGEST_RATE must be 1, 2 or 4")
	}
	build, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("missing build evidence")
	}
	for _, v := range build.Settings {
		if v.Key == "-race" && v.Value == "true" {
			t.Fatal("capacity requires a release build; run race safety separately")
		}
	}
	if capacityFile("cpu.max") != "200000 100000" {
		t.Fatal("fixed-rate baseline requires the existing 2-CPU quota")
	}
	t.Logf("ingest_resources rate=%d cpu=%s memory=%s race=false go=%s", rate, capacityFile("cpu.max"), capacityFile("memory.max"), build.GoVersion)
	if !t.Run("literal", func(t *testing.T) { runLakeQuestionWideFields(t, live, "ingest") }) {
		return
	}
	t.Run("described", func(t *testing.T) { runLakeQuestionWideFields(t, live, "ingest-described") })
}

type ingestAck struct {
	mutation       acceptanceMutation
	lag, admission time.Duration
	at             time.Time
	err            error
}
type ingestAnswer struct {
	name    string
	reply   sustainedReply
	minimum ingestMinimum
	wave    int
	started time.Time
}

func ingestRaw(raw, col string, epoch int, opaque bool) (string, error) {
	var d map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		return "", err
	}
	key := func(k string) string {
		if opaque {
			return strings.NewReplacer("zzCost", "p9", "zzReadings", "z7", "zzEnabled", "e2").Replace(k)
		}
		return k
	}
	switch col {
	case "parcels":
		d[key("zzCost")] = json.RawMessage(fmt.Sprintf("%d", int64(9007199254740993)+int64(epoch)))
		v := fmt.Sprintf(`[{"sensor":"alpha","value":%d}]`, 5+20*(epoch%2))
		if opaque {
			v = strings.NewReplacer("sensor", "k", "value", "v").Replace(v)
		}
		d[key("zzReadings")] = json.RawMessage(v)
	case "routes":
		team := "t"
		if epoch%2 == 1 {
			team = "off"
		}
		d["zzTeam"], _ = json.Marshal(team)
	case "teams":
		d[key("zzEnabled")] = json.RawMessage(fmt.Sprint(epoch%2 == 0))
	default:
		return "", fmt.Errorf("unknown fixture collection")
	}
	b, err := json.Marshal(d)
	return " " + string(b) + "\n", err
}

func ingestHTTP(ctx context.Context, endpoint, col, id, method, suffix, raw, op string, want int) ([]byte, error) {
	r, err := http.NewRequestWithContext(ctx, method, endpoint+"/v2/collections/"+col+"/records/"+id+suffix, strings.NewReader(raw))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer primary")
	if op != "" {
		r.Header.Set("Idempotency-Key", op)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil {
		return nil, err
	}
	if len(b) > 65536 || resp.StatusCode != want {
		return nil, fmt.Errorf("admission HTTP %d, want %d", resp.StatusCode, want)
	}
	return b, nil
}

// Absolute deadlines, not a dropping ticker. A slow admission sender fails the
// offered-rate gate; it cannot quietly turn this back into a closed-loop test.
func ingestOffers(ctx context.Context, endpoint string, docs map[string]map[string]string, opaque bool, rate int, start time.Time, acks chan<- ingestAck) error {
	for i := 0; i < int(ingestDuration/time.Second)*rate; i++ {
		due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		if err := workloadWait(ctx, due); err != nil {
			return err
		}
		lag := time.Since(due)
		if lag > 250*time.Millisecond {
			return fmt.Errorf("offer schedule lag %s exceeds 250ms", lag)
		}
		col, id := []string{"parcels", "routes", "teams"}[i%3], []string{"p1", "r1", "t1"}[i%3]
		raw, err := ingestRaw(docs[col][id], col, i/3+1, opaque)
		if err != nil {
			return err
		}
		m := acceptanceMutation{tenant: "primary", col: col, id: id, raw: raw}
		admit, cancel := context.WithTimeout(ctx, 2*time.Second)
		began := time.Now()
		b, err := ingestHTTP(admit, endpoint, col, id, "POST", "/operations", "", "", 201)
		var token struct {
			Operation string `json:"operation_id"`
		}
		if err == nil {
			err = json.Unmarshal(b, &token)
			if token.Operation == "" {
				err = fmt.Errorf("missing operation token")
			}
		}
		m.op = token.Operation
		if err == nil {
			b, err = ingestHTTP(admit, endpoint, col, id, "PUT", "", raw, m.op, 202)
		}
		var receipt collectionapi.Receipt
		if err == nil {
			err = json.Unmarshal(b, &receipt)
			if receipt.Revision != int64(i/3+2) {
				err = fmt.Errorf("unexpected admitted revision %d", receipt.Revision)
			}
		}
		m.revision = receipt.Revision
		cancel()
		acks <- ingestAck{mutation: m, lag: lag, admission: time.Since(began), at: time.Now(), err: err}
		if err != nil {
			return err
		}
	}
	return nil
}

type ingestQueueAge struct {
	requested, completed int64
	pending              map[int64]time.Time
}

func (q *ingestQueueAge) observe(requested, completed int64, now time.Time) (time.Duration, error) {
	if requested < q.requested || completed < q.completed || completed > requested {
		return 0, fmt.Errorf("schema work counters regressed")
	}
	if q.pending == nil {
		q.pending = map[int64]time.Time{}
	}
	for n := q.requested + 1; n <= requested; n++ {
		if n > completed {
			q.pending[n] = now
		}
	}
	q.requested, q.completed = requested, completed
	var age time.Duration
	for n, at := range q.pending {
		if n <= completed {
			delete(q.pending, n)
		} else if now.Sub(at) > age {
			age = now.Sub(at)
		}
	}
	return age, nil
}

type ingestBacklog struct {
	Pending          int
	PublicationAgeMS float64
	SchemaPending    int64
	SchemaAgeMS      int64
}

func sampleIngest(ctx context.Context, h *acceptanceHTTP, ages map[string]*ingestQueueAge) (ingestBacklog, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rows, err := h.db.QueryContext(ctx, `SELECT c.collection,c.pending,
COALESCE((SELECT extract(epoch FROM clock_timestamp()-min(r.created_at))*1000 FROM lake_admission.receipts r WHERE r.namespace=c.namespace AND r.scope=c.scope AND NOT r.complete),0),
COALESCE(w.requested,0),COALESCE(w.completed,0)
FROM lake_admission.collections c LEFT JOIN lake_admission.schema_work w USING(namespace,scope)
WHERE c.namespace=$1 AND c.tenant='acceptance-primary'`, h.warehouse)
	if err != nil {
		return ingestBacklog{}, err
	}
	defer rows.Close()
	var out ingestBacklog
	for rows.Next() {
		var col string
		var pending int
		var age float64
		var requested, completed int64
		if err = rows.Scan(&col, &pending, &age, &requested, &completed); err != nil {
			return out, err
		}
		if ages[col] == nil {
			ages[col] = &ingestQueueAge{}
		}
		profileAge, e := ages[col].observe(requested, completed, time.Now())
		if e != nil {
			return out, e
		}
		out.Pending += pending
		out.PublicationAgeMS = max(out.PublicationAgeMS, age)
		out.SchemaPending += requested - completed
		out.SchemaAgeMS = max(out.SchemaAgeMS, profileAge.Milliseconds())
	}
	return out, rows.Err()
}

func runWideIngest(t *testing.T, h *acceptanceHTTP, p *capacityPlanner, docs map[string]map[string]string, generations map[string]collectionapi.Schema, work []capacityCase, questionOnly ...bool) {
	onlyQuestion := len(questionOnly) > 0 && questionOnly[0]
	request := func(ctx context.Context, question string, index int) sustainedReply {
		if onlyQuestion {
			return retrievalQuestion(ctx, h.server.URL, question)
		}
		return sustainedRequest(h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: question}, Discover: true}, index)
	}
	rate, _ := strconv.Atoi(os.Getenv("LAKE_INGEST_RATE"))
	history := ingestHistory{}
	for col, records := range docs {
		history[col] = map[string]map[int64]ingestVersion{}
		for id, raw := range records {
			history[col][id] = map[int64]ingestVersion{1: {raw: raw}}
		}
	}
	// The independently encoded snapshot identity must match a real ready header.
	h.ingestEvidence.mu.Lock()
	identityOK := true
	for col, g := range generations {
		if _, ok := h.ingestEvidence.native[col][g.Source]; !ok {
			identityOK = false
		}
	}
	h.ingestEvidence.mu.Unlock()
	if !identityOK {
		t.Fatal("source identity contract mismatch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	offerCtx, stopOffers := context.WithCancel(ctx)
	defer stopOffers()
	acks := make(chan ingestAck, 181)
	writerDone := make(chan error, 1)
	answers := make(chan ingestAnswer, 8)
	clients := make(chan struct{}, 4)
	start := time.Now()
	beforeDB, beforeCPU := h.db.Stats(), capacityCPU()
	m := h.measureCatalog
	headers, pages, exact, ns := m.schemas.Load(), m.pages.Load(), m.exact.Load(), m.nanos.Load()
	go func() { writerDone <- ingestOffers(offerCtx, h.server.URL, docs, p.opaque, rate, start, acks) }()
	waveTimer := time.NewTimer(0)
	defer waveTimer.Stop()
	waveC := waveTimer.C
	endTimer := time.NewTimer(ingestDuration)
	defer endTimer.Stop()
	endC := endTimer.C
	poll := time.NewTicker(200 * time.Millisecond)
	defer poll.Stop()
	ages := map[string]*ingestQueueAge{}
	var saved []ingestAnswer
	var peak ingestBacklog
	var admissionMS, lagMS []float64
	var admittedAt []time.Time
	var memoryPeak int64
	submitted, inflight, wave := 0, 0, 0
	phaseDone, failed := false, false
	fail := func(err error) {
		if !failed {
			t.Errorf("fixed-rate stop: %v", err)
		}
		failed = true
		stopOffers()
		phaseDone = true
		endC = nil
		waveC = nil
	}
	accept := func(a ingestAck) {
		if a.err != nil {
			fail(a.err)
			return
		}
		v := a.mutation
		history[v.col][v.id][v.revision] = ingestVersion{raw: v.raw, op: v.op}
		submitted++
		admittedAt = append(admittedAt, a.at)
		admissionMS = append(admissionMS, float64(a.admission.Microseconds())/1000)
		lagMS = append(lagMS, float64(a.lag.Microseconds())/1000)
	}
	lastLog := time.Time{}
	for !phaseDone || writerDone != nil || inflight > 0 {
		select {
		case a := <-acks:
			accept(a)
		case err := <-writerDone:
			writerDone = nil
			if err != nil && !errors.Is(err, context.Canceled) {
				fail(err)
			}
		case <-waveC:
			for i, c := range work {
				inflight++
				go func(i, w int, c capacityCase) {
					clients <- struct{}{}
					defer func() { <-clients }()
					minimum, err := ingestCompleted(ctx, h.db, h.warehouse)
					if err != nil || time.Since(start) >= ingestDuration {
						answers <- ingestAnswer{name: c.name, wave: w, reply: sustainedReply{err: fmt.Errorf("question could not start within offered-load phase: %v", err)}}
						return
					}
					began := time.Now()
					reply := request(ctx, c.question, i)
					answers <- ingestAnswer{name: c.name, reply: reply, minimum: minimum, wave: w, started: began}
				}(i, wave, c)
			}
			wave++
			if wave == 1 {
				waveTimer.Reset(time.Until(start.Add(12 * time.Second)))
			} else {
				waveC = nil
			}
		case a := <-answers:
			inflight--
			saved = append(saved, a)
			var out collectionapi.QuestionResult
			decode := json.Unmarshal(a.reply.body, &out)
			var failure struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(a.reply.body, &failure)
			t.Logf("ingest_answer wave=%d case=%s status=%d answer=%s error=%s reason=%s clarification=%q elapsed_ms=%d attempts=%d", a.wave, a.name, a.reply.status, out.Status, failure.Error, out.Reason, out.Clarification, a.reply.elapsed.Milliseconds(), out.Attempts)
			if a.reply.err != nil || a.reply.status != 200 || decode != nil || out.Status != "answered" {
				fail(fmt.Errorf("supported question unavailable: %s", a.name))
			}
		case <-endC:
			phaseDone = true
			endC = nil
		case <-poll.C:
			memory, _ := strconv.ParseInt(capacityFile("memory.current"), 10, 64)
			memoryPeak = max(memoryPeak, memory)
			b, err := sampleIngest(ctx, h, ages)
			if err != nil {
				fail(err)
				continue
			}
			peak.Pending = max(peak.Pending, b.Pending)
			peak.PublicationAgeMS = max(peak.PublicationAgeMS, b.PublicationAgeMS)
			peak.SchemaPending = max(peak.SchemaPending, b.SchemaPending)
			peak.SchemaAgeMS = max(peak.SchemaAgeMS, b.SchemaAgeMS)
			if time.Since(lastLog) >= time.Second {
				wire, _ := json.Marshal(b)
				t.Logf("ingest_backlog elapsed_ms=%d submitted=%d %s", time.Since(start).Milliseconds(), submitted, wire)
				lastLog = time.Now()
			}
			if b.Pending > 32 || b.PublicationAgeMS > 10000 || b.SchemaAgeMS > 10000 {
				fail(fmt.Errorf("backlog stop bound: %+v", b))
			}
		case <-ctx.Done():
			t.Fatal("finite ingest deadline", ctx.Err())
		}
	}
	for len(acks) > 0 {
		accept(<-acks)
	}
	loaded := time.Since(start)
	afterDB, afterCPU := h.db.Stats(), capacityCPU()
	delta := maps.Clone(afterCPU)
	for k, v := range beforeCPU {
		delta[k] -= v
	}
	metrics, _ := json.Marshal(map[string]any{"rate": rate, "submitted": submitted, "scheduled": 45 * rate, "loaded_ms": loaded.Milliseconds(), "peak_backlog": peak, "admission_p95_ms": workloadP95(admissionMS), "schedule_lag_p95_ms": workloadP95(lagMS), "model_calls": p.calls.Load(), "model_ms": p.nanos.Load() / int64(time.Millisecond), "provider_peak": p.peak.Load(), "executor_calls": h.measureExecution.calls.Load(), "executor_ms": h.measureExecution.nanos.Load() / int64(time.Millisecond), "catalog_ms": (m.nanos.Load() - ns) / int64(time.Millisecond), "schema_reads": m.schemas.Load() - headers, "field_pages": m.pages.Load() - pages, "exact_fields": m.exact.Load() - exact, "db_wait_ms": (afterDB.WaitDuration - beforeDB.WaitDuration).Milliseconds(), "cpu": delta})
	t.Logf("ingest_summary %s", metrics)
	t.Logf("ingest_sampled_memory_peak_bytes=%d question_only=%t", memoryPeak, onlyQuestion)
	if submitted != 45*rate || len(saved) != 8 || p.peak.Load() != 4 {
		t.Errorf("offered workload/overlap incomplete: writes=%d answers=%d peak=%d", submitted, len(saved), p.peak.Load())
	}
	drainStart := time.Now()
	drained := false
	for time.Since(drainStart) < 15*time.Second {
		b, err := sampleIngest(ctx, h, ages)
		if err != nil {
			t.Error(err)
			break
		}
		if b.Pending == 0 && b.SchemaPending == 0 {
			drained = true
			break
		}
		if workloadWait(ctx, time.Now().Add(200*time.Millisecond)) != nil {
			break
		}
	}
	t.Logf("ingest_drain complete=%t elapsed_ms=%d", drained, time.Since(drainStart).Milliseconds())
	if !drained {
		t.Error("backlog did not drain within 15 seconds")
	}
	if drained {
		for _, c := range work[:2] {
			minimum, err := ingestCompleted(ctx, h.db, h.warehouse)
			if err != nil {
				t.Fatal(err)
			}
			reply := request(ctx, c.question, 0)
			saved = append(saved, ingestAnswer{name: c.name, reply: reply, minimum: minimum, wave: 2})
		}
	}
	// No extra native scans compete with timed traffic. All snapshots are retained
	// in these fresh warehouses; no expiration/cleanup worker is enabled.
	oracleCtx, oracleCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer oracleCancel()
	db, err := recordOpener(h.warehouse)(oracleCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, a := range saved {
		if onlyQuestion && a.wave < 2 {
			overlap := 0
			for _, at := range admittedAt {
				if at.After(a.started) && at.Before(a.started.Add(a.reply.elapsed)) {
					overlap++
				}
			}
			t.Logf("retrieval_overlap case=%s wave=%d admitted_writes=%d", a.name, a.wave, overlap)
			if overlap == 0 {
				t.Error("loaded question did not overlap admitted writes")
			}
		}
		var out collectionapi.QuestionResult
		if a.reply.err != nil || a.reply.status != 200 || json.Unmarshal(a.reply.body, &out) != nil {
			t.Errorf("cannot grade %s wave=%d HTTP=%d", a.name, a.wave, a.reply.status)
			continue
		}
		if out.Status != "answered" {
			t.Errorf("supported answer unavailable %s wave=%d: %s %s", a.name, a.wave, out.Reason, out.Clarification)
			continue
		}
		if err = h.ingestEvidence.grade(oracleCtx, db, history, a.name, out, a.minimum, p.opaque); err != nil {
			t.Errorf("wrong answer %s wave=%d: %v", a.name, a.wave, err)
			continue
		}
		if a.wave == 2 {
			assertQuestionReplay(t, h, out)
		}
		t.Logf("ingest_exact case=%s wave=%d replay=%t", a.name, a.wave, a.wave == 2)
	}
	if p.usage != nil {
		p.usage.mu.Lock()
		t.Logf("ingest_usage calls=%d input_tokens=%d output_tokens=%d", p.usage.calls, p.usage.input, p.usage.output)
		p.usage.mu.Unlock()
	}
}

func TestIngestQueueAge(t *testing.T) {
	q := &ingestQueueAge{}
	start := time.Now()
	if age, err := q.observe(4, 3, start); err != nil || age != 0 {
		t.Fatal(age, err)
	}
	if age, err := q.observe(6, 4, start.Add(time.Second)); err != nil || age != 0 {
		t.Fatal(age, err)
	}
	if age, err := q.observe(7, 4, start.Add(3*time.Second)); err != nil || age != 2*time.Second {
		t.Fatal(age, err)
	}
	if age, err := q.observe(7, 7, start.Add(4*time.Second)); err != nil || age != 0 || len(q.pending) != 0 {
		t.Fatal(age, err)
	}
	if _, err := q.observe(6, 6, start); err == nil {
		t.Fatal("regression accepted")
	}
}

func TestIngestMutation(t *testing.T) {
	for _, opaque := range []bool{false, true} {
		for _, col := range []string{"parcels", "routes", "teams"} {
			a, err := ingestRaw(`{"stable":1}`, col, 1, opaque)
			if err != nil {
				t.Fatal(err)
			}
			b, err := ingestRaw(`{"stable":1}`, col, 2, opaque)
			if err != nil || a == b || !json.Valid([]byte(a)) || !strings.Contains(a, `"stable":1`) {
				t.Fatal("mutation lost fields or no change", err)
			}
		}
	}
}
