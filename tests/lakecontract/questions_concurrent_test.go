package lakecontract

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
)

type questionWriteBarrier struct{ entered, release chan struct{} }

// Delay only the model return, never production storage/freshness checks. The
// controller publishes a real API mutation while the model request is in flight.
// Even a very fast provider cannot let the old plan escape before that mutation.
func TestLakeQuestionConcurrent(t *testing.T)     { runQuestionConcurrent(t, false) }
func TestLakeQuestionConcurrentLive(t *testing.T) { runQuestionConcurrent(t, true) }

func runQuestionConcurrent(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || (live && os.Getenv("LAKE_LIVE_MODEL") != "1") {
		t.Skip("explicit qualification opt-in")
	}
	const col = "changing_samples"
	var mu sync.Mutex
	var next *questionWriteBarrier
	var actual collectionapi.ModelProvider
	var usage *questionUsageTransport
	var scoreID string
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &questionUsageTransport{base: p.Client().Transport}
		p.Client().Transport = usage
		actual = p
		t.Logf("model=%s provider=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	} else {
		actual = lakeProposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: col, Output: col, Mode: "records", Predicates: []queryspec.Predicate{{Side: col, Field: scoreID, Op: "gt", Value: json.RawMessage("9")}}}}})
		})
	}
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		mu.Lock()
		b := next
		next = nil
		mu.Unlock()
		if b != nil {
			close(b.entered)
		}
		raw, err := actual.ProposeStructured(ctx, instructions, body, schema)
		if b != nil {
			select {
			case <-b.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return raw, err
	})
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	docs := map[string]string{"r1": ` {"score":1,"note":"preserve bytes"} `, "r2": `{"score":20,"note":"original"}`}
	tree.seed(col, docs)
	tree.seed("other_stream", map[string]string{"w": `{"seq":0}`})
	scoreID = tree.fields[col][`$["score"]`]
	in := collectionapi.QuestionRequest{Question: "Return original changing_samples records whose score is greater than 9.", Scope: []collectionapi.QuestionScope{{Collection: col}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	type reply struct {
		status int
		body   []byte
		err    error
	}
	request := func(endpoint string) reply {
		body, err := json.Marshal(in)
		if err != nil {
			return reply{err: err}
		}
		r, err := http.NewRequest("POST", endpoint+"/v2/questions", bytes.NewReader(body))
		if err != nil {
			return reply{err: err}
		}
		r.Header.Set("Authorization", "Bearer primary")
		r.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: 35 * time.Second}).Do(r)
		if err != nil {
			return reply{err: err}
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		return reply{resp.StatusCode, data, err}
	}
	check := func(t *testing.T, r reply, ids []string) {
		t.Helper()
		if r.err != nil || r.status != 200 {
			t.Fatalf("current question failed: status=%d error=%v body=%s", r.status, r.err, r.body)
		}
		var out collectionapi.QuestionResult
		if json.Unmarshal(r.body, &out) != nil {
			t.Fatal("invalid answer")
		}
		if out.Attempts != 1 {
			t.Fatalf("compatible publication spent extra inference: %d", out.Attempts)
		}
		c := holdoutCase{Name: "current", Collection: col, Mode: "records", IDs: ids}
		if err := gradeHoldout(holdoutFixture{Records: map[string]map[string]string{col: docs}}, c, out); err != nil {
			t.Fatalf("%v; synthetic response=%s", err, r.body)
		}
		assertQuestionReplay(t, h, out)
	}
	for _, phase := range []struct {
		name, id, raw string
		del           bool
		ids           []string
	}{
		{"insert", "r3", ` {"score":30,"note":"inserted"} `, false, []string{"r2", "r3"}},
		{"replace", "r2", `{"score":2,"note":"replacement"}`, false, []string{"r3"}},
		{"delete", "r3", "", true, []string{}},
		{"unrelated", "w", `{"seq":1}`, false, []string{}},
	} {
		if !t.Run(phase.name, func(t *testing.T) {
			parent := h.t
			h.t = t
			defer func() { h.t = parent }()
			b := &questionWriteBarrier{make(chan struct{}), make(chan struct{})}
			var once sync.Once
			release := func() { once.Do(func() { close(b.release) }) }
			defer release()
			mu.Lock()
			next = b
			mu.Unlock()
			start := time.Now()
			done := make(chan reply, 1)
			endpoint := h.server.URL
			go func() { done <- request(endpoint) }()
			select {
			case <-b.entered:
			case r := <-done:
				t.Fatalf("request ended before overlap: %+v", r)
			case <-time.After(15 * time.Second):
				t.Fatal("model entry deadline")
			}
			writeCol := col
			if phase.name == "unrelated" {
				writeCol = "other_stream"
			}
			writeStart := time.Now()
			w := h.write("primary", writeCol, phase.id, phase.raw, phase.del)
			g := h.ready("primary", writeCol, []collectionapi.After{{RecordID: phase.id, OperationID: w.op}})
			writeMS := time.Since(writeStart).Milliseconds()
			if g.Source == tree.generations[writeCol].Source {
				t.Fatal("write did not publish a new source")
			}
			tree.generations[writeCol] = g
			if writeCol == col {
				if phase.del {
					delete(docs, phase.id)
				} else {
					docs[phase.id] = phase.raw
				}
			}
			release()
			r := <-done
			if phase.name == "unrelated" {
				check(t, r, phase.ids)
				t.Logf("concurrent_trial phase=unrelated live=%t status=200 exact=true write_ready_ms=%d elapsed_ms=%d", live, writeMS, time.Since(start).Milliseconds())
				return
			}
			check(t, r, phase.ids)
			t.Logf("concurrent_trial phase=%s-rebound live=%t status=200 exact=true attempts=1 write_ready_ms=%d elapsed_ms=%d", phase.name, live, writeMS, time.Since(start).Milliseconds())
			start = time.Now()
			check(t, request(h.server.URL), phase.ids)
			t.Logf("concurrent_trial phase=%s-current live=%t status=200 exact=true elapsed_ms=%d", phase.name, live, time.Since(start).Milliseconds())
		}) {
			return
		}
	}
	h.close()
	h.open()
	start := time.Now()
	check(t, request(h.server.URL), []string{})
	t.Logf("concurrent_trial phase=restart live=%t status=200 exact=true elapsed_ms=%d", live, time.Since(start).Milliseconds())
	if usage != nil {
		t.Logf("concurrent_usage input_tokens=%d output_tokens=%d", usage.input, usage.output)
	}
}
