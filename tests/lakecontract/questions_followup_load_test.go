package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

func TestLakeFollowUpLoad(t *testing.T)     { runCrossDomainFollowUpMode(t, false, true) }
func TestLakeFollowUpLoadLive(t *testing.T) { runCrossDomainFollowUpMode(t, true, true) }

type followupLoadPlanner struct {
	provider            collectionapi.ModelProvider
	enabled             atomic.Bool
	calls, active, peak atomic.Int64
	plans               map[string]queryspec.Plan // immutable before enabled.Store(true)
}

func (p *followupLoadPlanner) ProposeStructured(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
	p.calls.Add(1)
	capacityPeak(&p.peak, p.active.Add(1))
	defer p.active.Add(-1)
	if p.provider != nil {
		return p.provider.ProposeStructured(ctx, instructions, body, schema)
	}
	if err := workloadWait(ctx, time.Now().Add(1600*time.Millisecond)); err != nil {
		return nil, err
	}
	var meta collectionapi.QuestionContext
	if err := json.Unmarshal(body, &meta); err != nil {
		return nil, err
	}
	plan, ok := p.plans[meta.Question]
	if !ok {
		return nil, fmt.Errorf("unknown loaded question")
	}
	return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
}

type followupLoadFixture struct {
	root, people, teams, group, amount, members, sumField string
	selected                                              collectionapi.QuestionFollowUp
	base                                                  queryspec.Plan
	original, originalPeople                              map[string]string
	currentA1, currentA6                                  string
	deletions                                             map[string]acceptanceMutation
	mutate                                                func(int) string
}
type followupLoadCase struct {
	name    string
	request collectionapi.QuestionRequest
}
type followupLoadAnswer struct {
	name         string
	wave         int
	reply        sustainedReply
	minimum      ingestMinimum
	writesDuring int64
}

func followupLoadRequest(ctx context.Context, endpoint string, in any) sustainedReply {
	start := time.Now()
	wire, err := json.Marshal(in)
	if err != nil {
		return sustainedReply{err: err}
	}
	r, err := http.NewRequestWithContext(ctx, "POST", endpoint+"/v2/questions", bytes.NewReader(wire))
	if err != nil {
		return sustainedReply{err: err}
	}
	r.Header.Set("Authorization", "Bearer primary")
	r.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 35 * time.Second}).Do(r)
	out := sustainedReply{err: err}
	if err == nil {
		defer resp.Body.Close()
		out.status = resp.StatusCode
		out.body, out.err = io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	}
	out.elapsed = time.Since(start)
	return out
}

func runFollowupLoad(t *testing.T, h *acceptanceHTTP, p *followupLoadPlanner, f followupLoadFixture) {
	t.Helper()
	if capacityFile("cpu.max") != "200000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("requires unchanged 2CPU/2GiB isolated runner")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	p.plans = map[string]queryspec.Plan{}
	work := []followupLoadCase{}
	for _, name := range []string{"records", "count", "sum", "related", "current"} {
		prior := f.selected
		plan := f.base
		plan.Mode = "count"
		question := "How many records are in the entire selected group?"
		rows := 100
		switch name {
		case "records":
			question = "Return the original records in the selected group."
			plan.Mode = "records"
			rows = 1
		case "sum":
			question = fmt.Sprintf("What is the exact sum of %s across that selected group, counting each %s once?", f.amount, f.root)
			plan.Mode = "sum"
			plan.SumField = f.sumField
		case "related":
			question = fmt.Sprintf("Return the original %s records connected through the matching active %s elements of that selected group.", f.people, f.members)
			plan.Mode = "records"
			plan.Collection = f.people
			plan.Output = f.people
		case "current":
			question = "Using current data, how many records now match that selected group?"
			prior.DataPolicy = "current"
			prior.Snapshot = nil
		}
		p.plans[question] = plan
		work = append(work, followupLoadCase{name, collectionapi.QuestionRequest{Question: question, FollowUp: &prior, Scope: []collectionapi.QuestionScope{{Collection: f.root}, {Collection: f.people}, {Collection: f.teams}}, Limits: queryspec.Limits{Rows: rows, Bytes: 1 << 20}}})
	}
	p.enabled.Store(true)
	start := time.Now()
	beforeCPU, beforeDB := capacityCPU(), h.db.Stats()
	acks := make(chan ingestAck, 30)
	answers := make(chan followupLoadAnswer, 10)
	writerResult := make(chan error, 1)
	var submitted, active, peak atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		writerResult <- func() error {
			for i := 0; i < 30; i++ {
				due := start.Add(time.Duration(i) * time.Second)
				if err := workloadWait(ctx, due); err != nil {
					return err
				}
				lag := time.Since(due)
				if lag > 250*time.Millisecond {
					return fmt.Errorf("offered write lag %s", lag)
				}
				m := acceptanceMutation{col: f.root, id: "a6", raw: f.mutate(i + 1)}
				began := time.Now()
				admit, stop := context.WithTimeout(ctx, 2*time.Second)
				b, err := ingestHTTP(admit, h.server.URL, m.col, m.id, "POST", "/operations", "", "", 201)
				var op struct {
					Operation string `json:"operation_id"`
				}
				if err == nil {
					err = json.Unmarshal(b, &op)
					if op.Operation == "" {
						err = fmt.Errorf("missing operation")
					}
				}
				m.op = op.Operation
				if err == nil {
					b, err = ingestHTTP(admit, h.server.URL, m.col, m.id, "PUT", "", m.raw, m.op, 202)
				}
				var receipt collectionapi.Receipt
				if err == nil {
					err = json.Unmarshal(b, &receipt)
					m.revision = receipt.Revision
					if m.revision != int64(i+2) {
						err = fmt.Errorf("revision %d", m.revision)
					}
				}
				stop()
				acks <- ingestAck{mutation: m, lag: lag, admission: time.Since(began), err: err}
				if err != nil {
					return err
				}
				submitted.Add(1)
			}
			return workloadWait(ctx, start.Add(30*time.Second))
		}()
	}()
	for wave := 0; wave < 2; wave++ {
		for _, c := range work {
			wg.Add(1)
			go func(wave int, c followupLoadCase) {
				defer wg.Done()
				if err := workloadWait(ctx, start.Add(time.Duration(2+13*wave)*time.Second)); err != nil {
					answers <- followupLoadAnswer{name: c.name, wave: wave, reply: sustainedReply{err: err}}
					return
				}
				minimum, err := ingestCompleted(ctx, h.db, h.warehouse)
				if err != nil {
					answers <- followupLoadAnswer{name: c.name, wave: wave, reply: sustainedReply{err: err}}
					return
				}
				capacityPeak(&peak, active.Add(1))
				defer active.Add(-1)
				before := submitted.Load()
				reply := followupLoadRequest(ctx, h.server.URL, c.request)
				answers <- followupLoadAnswer{name: c.name, wave: wave, reply: reply, minimum: minimum, writesDuring: submitted.Load() - before}
			}(wave, c)
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	ages := map[string]*ingestQueueAge{}
	var backlog ingestBacklog
	var memoryPeak int64
	finished := false
	for !finished {
		select {
		case <-done:
			finished = true
		case <-ticker.C:
			b, err := sampleIngest(ctx, h, ages)
			if err != nil {
				t.Error(err)
				cancel()
				continue
			}
			backlog.Pending = max(backlog.Pending, b.Pending)
			backlog.PublicationAgeMS = max(backlog.PublicationAgeMS, b.PublicationAgeMS)
			backlog.SchemaPending = max(backlog.SchemaPending, b.SchemaPending)
			backlog.SchemaAgeMS = max(backlog.SchemaAgeMS, b.SchemaAgeMS)
			memory, _ := strconv.ParseInt(capacityFile("memory.current"), 10, 64)
			memoryPeak = max(memoryPeak, memory)
			if b.Pending > 32 || b.PublicationAgeMS > 10000 || b.SchemaAgeMS > 10000 {
				t.Errorf("backlog stop bound %+v", b)
				cancel()
			}
		}
	}
	if err := <-writerResult; err != nil {
		t.Error("writer", err)
	}
	close(acks)
	close(answers)
	history := map[int64]ingestVersion{1: {raw: f.currentA6}}
	var admissionMS, lagMS []float64
	for ack := range acks {
		if ack.err != nil {
			t.Error(ack.err)
			continue
		}
		history[ack.mutation.revision] = ingestVersion{raw: ack.mutation.raw, op: ack.mutation.op}
		admissionMS = append(admissionMS, float64(ack.admission.Microseconds())/1000)
		lagMS = append(lagMS, float64(ack.lag.Microseconds())/1000)
	}
	var saved []followupLoadAnswer
	for answer := range answers {
		saved = append(saved, answer)
	}
	deltaCPU := capacityCPU()
	for key, value := range beforeCPU {
		deltaCPU[key] -= value
	}
	metrics, _ := json.Marshal(map[string]any{"domain": f.root, "scheduled": 30, "admitted": submitted.Load(), "answers": len(saved), "request_peak": peak.Load(), "provider_peak": p.peak.Load(), "calls": p.calls.Load(), "loaded_ms": time.Since(start).Milliseconds(), "peak_backlog": backlog, "memory_peak_bytes": memoryPeak, "cpu": deltaCPU, "db_wait_ms": (h.db.Stats().WaitDuration - beforeDB.WaitDuration).Milliseconds(), "admission_p95_ms": workloadP95(admissionMS), "schedule_lag_p95_ms": workloadP95(lagMS)})
	t.Logf("followup_load_summary %s", metrics)
	if submitted.Load() != 30 || len(saved) != 10 || peak.Load() < 5 || p.peak.Load() < 5 {
		t.Error("incomplete offered workload or overlap")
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
	t.Logf("followup_load_drain domain=%s complete=%t elapsed_ms=%d", f.root, drained, time.Since(drainStart).Milliseconds())
	if !drained {
		t.Error("queue did not drain within 15s")
	}
	if drained {
		minimum, err := ingestCompleted(ctx, h.db, h.warehouse)
		if err != nil {
			t.Fatal(err)
		}
		saved = append(saved, followupLoadAnswer{name: "current", wave: 2, minimum: minimum, reply: followupLoadRequest(ctx, h.server.URL, work[4].request)})
	}
	oracle, err := recordOpener(h.warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer oracle.Close()
	exact := 0
	for _, answer := range saved {
		var out collectionapi.QuestionResult
		decode := json.Unmarshal(answer.reply.body, &out)
		t.Logf("followup_load_answer domain=%s wave=%d case=%s http=%d status=%s reason=%s elapsed_ms=%d writes_during=%d", f.root, answer.wave, answer.name, answer.reply.status, out.Status, out.Reason, answer.reply.elapsed.Milliseconds(), answer.writesDuring)
		if answer.reply.err != nil || answer.reply.status != 200 || decode != nil || out.Status != "answered" || out.FollowUp == nil || len(out.ExecutedQueries) != 1 {
			t.Errorf("unavailable answer: %s %v %s", answer.name, answer.reply.err, out.Clarification)
			continue
		}
		if answer.wave < 2 && answer.writesDuring < 1 {
			t.Errorf("answer %s did not overlap admitted writes", answer.name)
		}
		if err = gradeFollowupLoad(ctx, oracle, h, f, history, answer, out); err != nil {
			t.Errorf("wrong answer %s wave=%d: %v", answer.name, answer.wave, err)
			continue
		}
		exact++
	}
	t.Logf("followup_load_exact domain=%s exact=%d/%d calls=%d", f.root, exact, len(saved), p.calls.Load())
	h.expect("primary", f.root, "POST", "/queries/snapshots/close", map[string]string{"token": f.selected.Snapshot.Token}, "", 204)
}

func gradeFollowupLoad(ctx context.Context, db *sql.DB, h *acceptanceHTTP, f followupLoadFixture, history map[int64]ingestVersion, a followupLoadAnswer, out collectionapi.QuestionResult) error {
	ref := *f.selected.Snapshot
	if a.name == "current" {
		if out.Result == nil || !out.Result.Complete || out.FollowUp.DataPolicy != "current" {
			return fmt.Errorf("missing current whole result")
		}
		return gradeFollowupCurrent(ctx, db, h.ingestEvidence, f, history, a.minimum, out)
	}
	if out.FollowUp.Snapshot == nil || *out.FollowUp.Snapshot != ref {
		return fmt.Errorf("historical reference changed")
	}
	if a.name == "records" {
		page := out.Page
		if page == nil || !page.PageComplete || !page.HasMore || !reflect.DeepEqual(page.Records, []collectionapi.QueryRecord{{ID: "a1", Raw: f.original["a1"]}}) || page.Snapshot == nil || *page.Snapshot != ref {
			return fmt.Errorf("historical first-page oracle")
		}
		b := h.expect("primary", ref.Collection, "POST", "/queries/pages/continue", map[string]string{"cursor": page.NextCursor}, "", 200)
		var tail collectionapi.RecordPage
		if json.Unmarshal(b, &tail) != nil || !tail.PageComplete || tail.HasMore || !tail.ExpiresAt.Equal(ref.ExpiresAt) || !reflect.DeepEqual(tail.Records, []collectionapi.QueryRecord{{ID: "a2", Raw: f.original["a2"]}}) {
			return fmt.Errorf("historical page tail oracle")
		}
		return nil
	}
	if out.Result == nil || !out.Result.Complete || out.Result.Count != 2 {
		return fmt.Errorf("whole historical count")
	}
	if a.name == "sum" && (out.Result.Sum == nil || *out.Result.Sum != "9007199254741000") {
		return fmt.Errorf("exact integer sum")
	}
	if a.name == "related" && !reflect.DeepEqual(out.Result.Records, []collectionapi.QueryRecord{{ID: "p1", Raw: f.originalPeople["p1"]}, {ID: "p2", Raw: f.originalPeople["p2"]}}) {
		return fmt.Errorf("historical related bytes")
	}
	b := h.expect("primary", ref.Collection, "POST", "/queries/snapshots/execute", map[string]any{"token": ref.Token, "query": out.ExecutedQueries[0]}, "", 200)
	var replay collectionapi.Result
	if json.Unmarshal(b, &replay) != nil {
		return fmt.Errorf("replay decode")
	}
	replay.ExecutedQueries = nil
	if !reflect.DeepEqual(replay, *out.Result) {
		return fmt.Errorf("historical replay differs")
	}
	return nil
}

// Independent current oracle: native snapshot identity/membership is matched to
// original submitted bytes, never the proposed plan or generated predicate SQL.
func gradeFollowupCurrent(ctx context.Context, db *sql.DB, e *ingestEvidence, f followupLoadFixture, history map[int64]ingestVersion, minimum ingestMinimum, out collectionapi.QuestionResult) error {
	expected := map[string]map[string]string{f.root: maps.Clone(f.original), f.people: maps.Clone(f.originalPeople), f.teams: {"t1": `{"id":"t1","enabled":true}`, "t2": `{"id":"t2","enabled":false}`}}
	expected[f.root]["a1"] = f.currentA1
	expected[f.root]["a2"] = ""
	expected[f.root]["a6"] = f.currentA6
	expected[f.people]["p2"] = ""
	seenCols := map[string]bool{}
	want := int64(0)
	for _, binding := range out.Result.Collections {
		if seenCols[binding.Collection] || expected[binding.Collection] == nil {
			return fmt.Errorf("unexpected/duplicate bound collection")
		}
		seenCols[binding.Collection] = true
		e.mu.Lock()
		snap, ok := e.native[binding.Collection][binding.Source]
		e.mu.Unlock()
		if !ok {
			return fmt.Errorf("unobserved bound snapshot")
		}
		rows, err := db.QueryContext(ctx, `SELECT tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes FROM iceberg_scan(?,snapshot_from_id:=?)`, snap.MetadataLocation, snap.SnapshotID)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for rows.Next() {
			var tenant, col, id, op string
			var revision int64
			var deleted bool
			var raw []byte
			if err = rows.Scan(&tenant, &col, &id, &revision, &op, &deleted, &raw); err != nil {
				break
			}
			if removal, ok := f.deletions[binding.Collection]; ok && id == removal.id {
				if err = validateFollowupDeletion(removal, tenant, col, op, revision, minimum[col][id], deleted, seen[id], raw); err != nil {
					break
				}
				seen[id] = true
				continue
			}
			original, exists := expected[binding.Collection][id]
			v := ingestVersion{raw: original}
			if binding.Collection == f.root && id == "a6" {
				v, exists = history[revision]
			}
			if err = ingestValidateRow(v, exists, seen[id], deleted, tenant, col, binding.Collection, op, revision, minimum[col][id], raw); err != nil {
				break
			}
			seen[id] = true
			if col == f.root && id == "a6" {
				var doc map[string]json.RawMessage
				if err = json.Unmarshal([]byte(v.raw), &doc); err != nil {
					break
				}
				if string(doc[f.group]) == `"west"` {
					want = 1
				}
			}
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return err
		}
		if len(seen) != len(expected[binding.Collection]) {
			return fmt.Errorf("snapshot omitted input records")
		}
	}
	if len(seenCols) != 3 || out.Result.Count != want {
		return fmt.Errorf("current source-ledger count got=%d want=%d collections=%d", out.Result.Count, want, len(seenCols))
	}
	return nil
}

func validateFollowupDeletion(want acceptanceMutation, tenant, col, op string, revision, minimum int64, deleted, duplicate bool, raw []byte) error {
	if tenant != "acceptance-primary" || col != want.col || op != want.op || want.op == "" || revision != want.revision || revision < minimum || !deleted || duplicate || len(raw) != 0 {
		return fmt.Errorf("native delete does not match submitted delete receipt")
	}
	return nil
}

func TestFollowupDeletionOracle(t *testing.T) {
	want := acceptanceMutation{col: "records", id: "gone", op: "delete-op", revision: 2}
	for _, name := range []string{"valid", "tenant", "collection", "operation", "revision", "minimum", "live", "duplicate", "payload"} {
		t.Run(name, func(t *testing.T) {
			tenant, col, op := "acceptance-primary", want.col, want.op
			rev, minimum := int64(2), int64(2)
			deleted, duplicate := true, false
			var raw []byte
			switch name {
			case "tenant":
				tenant = "other"
			case "collection":
				col = "other"
			case "operation":
				op = "other"
			case "revision":
				rev = 3
			case "minimum":
				minimum = 3
			case "live":
				deleted = false
			case "duplicate":
				duplicate = true
			case "payload":
				raw = []byte(`{}`)
			}
			err := validateFollowupDeletion(want, tenant, col, op, rev, minimum, deleted, duplicate, raw)
			if (err == nil) != (name == "valid") {
				t.Fatal("incorrect deletion verdict", err)
			}
		})
	}
}
