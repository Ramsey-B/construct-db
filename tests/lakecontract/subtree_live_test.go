package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
)

func TestSubtreeLiveOracle(t *testing.T) {
	// Literal answers are independent of the query builder and SQL executor.
	sum := "9007199389069334"
	for _, mode := range []string{"count", "sum", "records"} {
		want := collectionapi.Result{Complete: true, Count: 8196}
		if mode == "sum" {
			want.Sum = &sum
		}
		if mode == "records" {
			want.Count = 1
			want.Records = []collectionapi.QueryRecord{{ID: "r000000", Raw: coldArrayRaw(0)}}
		}
		if err := gradeColdVolume(32780, mode, coldArrayRaw, want); err != nil {
			t.Fatal(mode, err)
		}
		bad := want
		switch mode {
		case "count":
			bad.Count = 8192 // The old pre-write population is not current truth.
		case "sum":
			rounded := "9007199389069336"
			bad.Sum = &rounded
		case "records":
			bad.Records = []collectionapi.QueryRecord{{ID: "r000000", Raw: strings.TrimSpace(coldArrayRaw(0))}}
		}
		if gradeColdVolume(32780, mode, coldArrayRaw, bad) == nil {
			t.Fatal("invalid answer accepted", mode)
		}
	}
}

// Endpoint regression, not a new holdout or another volume/load experiment.
// No seed, writes, expected plans, or expected answers enter model context.
func TestLakeSubtreeVolumeLive(t *testing.T) {
	warehouse := os.Getenv("LAKE_LAYOUT_CAPACITY_WAREHOUSE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LIVE_MODEL") != "1" || warehouse == "" {
		t.Skip("explicit retained-fixture live qualification")
	}
	if capacityFile("cpu.max") != "600000 100000" || capacityFile("memory.max") != "2147483648" {
		t.Fatal("frozen resource mismatch")
	}
	p, err := modelwire.FromEnv(os.Getenv)
	if err != nil || p == nil {
		t.Fatal("configured provider required")
	}
	defer p.Client().CloseIdleConnections()
	usage := &sustainedUsage{base: p.Client().Transport}
	p.Client().Transport = usage
	t.Logf("subtree_live_model model=%s backend=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	db := queueControl(t)
	requireLayoutPopulation(t, context.Background(), db, warehouse, 32780)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	var calls, caseCalls atomic.Int64
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		if caseCalls.Add(1) > 8 || calls.Add(1) > 24 {
			return nil, fmt.Errorf("frozen provider-call budget exhausted")
		}
		return p.ProposeStructured(ctx, instructions, body, schema)
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.open()
	defer h.close()
	var peak atomic.Int64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			if n, err := strconv.ParseInt(capacityFile("memory.current"), 10, 64); err == nil {
				for old := peak.Load(); n > old; old = peak.Load() {
					if peak.CompareAndSwap(old, n) {
						break
					}
				}
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	defer func() { close(stop); <-done }()
	defer func() {
		usage.mu.Lock()
		defer usage.mu.Unlock()
		t.Logf("subtree_live_usage calls=%d input_tokens=%d output_tokens=%d memory_peak_sampled=%d memory_events=%q", usage.calls, usage.input, usage.output, peak.Load(), capacityFile("memory.events"))
	}()
	t.Logf("layout_workload_boundary start unix_ms=%d", time.Now().UnixMilli())
	defer func() { t.Logf("layout_workload_boundary end unix_ms=%d", time.Now().UnixMilli()) }()
	condition := "exhibitions at accessible venues with active sponsors and oil artifacts, with a check whose kind is approved and active is true in that same check element. Match venues by both country and code."
	questions := []struct{ mode, text string }{
		{"count", "How many distinct " + condition},
		{"sum", "What is the exact sum of cost across " + condition + " Count each exhibition once."},
		{"records", "Return original " + condition + " Also require recordKey equal to r000000."},
	}
	for _, question := range questions {
		caseCalls.Store(0)
		beforeCPU, beforeCalls, start := capacityCPU(), calls.Load(), time.Now()
		b := h.metadata("primary", "POST", "questions", map[string]any{"question": question.text}, 200)
		questionMS := time.Since(start).Milliseconds()
		var out collectionapi.QuestionResult
		if json.Unmarshal(b, &out) != nil || out.Result == nil || out.Plan == nil || out.Status != "answered" || len(out.ExecutedQueries) != 1 {
			t.Fatalf("subtree_live_unavailable mode=%s status=%s reason=%s elapsed_ms=%d calls=%d", question.mode, out.Status, out.Reason, questionMS, calls.Load()-beforeCalls)
		}
		if out.Plan.Mode != question.mode || out.Plan.Collection != "exhibitions" {
			t.Fatal("wrong output mode or root", question.mode)
		}
		if err := gradeColdVolume(32780, question.mode, coldArrayRaw, *out.Result); err != nil {
			t.Fatal(err)
		}
		questionCPU := capacityCPU()["usage_usec"] - beforeCPU["usage_usec"]
		replayStart, replayCPU, replayCalls := time.Now(), capacityCPU(), calls.Load()
		q := assertQuestionReplay(t, h, out)
		if calls.Load() != replayCalls {
			t.Fatal("query replay invoked model")
		}
		metric := map[string]any{"mode": question.mode, "rows": 32780, "exact": true, "question_ms": questionMS, "question_cpu_us": questionCPU, "replay_ms": time.Since(replayStart).Milliseconds(), "replay_cpu_us": capacityCPU()["usage_usec"] - replayCPU["usage_usec"], "model_calls": calls.Load() - beforeCalls, "context_bytes": out.ContextBytes, "query": q}
		wire, _ := json.Marshal(metric)
		t.Logf("subtree_live_answer %s", wire)
	}
	requireLayoutPopulation(t, context.Background(), db, warehouse, 32780)
	t.Log("subtree_live_complete exact_answers=3 exact_replays=3 records_unchanged=true")
}
