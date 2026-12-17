package readcapacity

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

// A real HTTP retry with a scripted proposal. No timing guess: the retry
// cannot return until a concurrent writer verifies the changed snapshot.
func pauseQuestion(t *testing.T, c client, before cut) func(cut) {
	t.Helper()
	secret := os.Getenv("LIVE_RELAY_TOKEN")
	if len(secret) < 32 {
		t.Fatal("local relay token required")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:19197")
	if err != nil {
		t.Fatal(err)
	}
	retry, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	resume := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	server := http.Server{ReadHeaderTimeout: 3 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer "+secret {
			w.WriteHeader(403)
			return
		}
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(503)
			return
		case 2:
			close(retry)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		default:
			w.WriteHeader(400)
			return
		}
		const proposal = `{"version":"collection-discovery-v1","decision":{"action":"query","collections":["items","owners","groups"],"plan":{"version":"join_tree_v1","relations":["edge0","edge1"],"collection":"items","output":"items","mode":"count","predicates":[{"side":"items","field":"$[\"links\"][][\"enabled\"]","op":"eq","value":true},{"side":"groups","field":"$[\"active\"]","op":"eq","value":true}]}}}`
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]string{"role": "assistant", "content": proposal}}}})
	})}
	ctx, cancel := context.WithCancel(c.ctx)
	t.Cleanup(func() { cancel(); resume(); server.Close() })
	go server.Serve(listener)
	var answer collectionapi.QuestionResult
	c.ctx = ctx
	go func() {
		done <- c.call("POST", "questions", map[string]any{"question": "Count distinct items with an enabled link to an owner whose team is an active group. Match principal and realm on the same link.", "agent_budget": map[string]any{"calls": 4, "output_tokens": 8192, "effort": "default"}}, "", &answer)
	}()
	select {
	case <-retry:
	case e := <-done:
		t.Fatalf("question returned before retry %v %s", e, answer.Reason)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	began := time.Now()
	return func(after cut) {
		t.Helper()
		resume()
		if e := <-done; e != nil {
			t.Fatal(e)
		}
		o := liveObservation{ExpectedCount: int64(len(before.Raw))}
		o.grade(1, answer, before)
		t.Logf("calls=%d burst_ms=%d before=%d after=%d actual=%d status=%s reason=%s plan=%t pinned=%t exact=%t", calls.Load(), time.Since(began).Milliseconds(), len(before.Raw), len(after.Raw), o.ActualCount, o.Status, o.Reason, o.PlanCorrect, o.SourceVerified, o.Exact)
		if calls.Load() != 2 || len(before.Raw) == len(after.Raw) || liveSources(before.Sources, after.Sources) || !o.Available || !o.PlanCorrect || !o.SourceVerified || !o.Exact {
			t.Fatal("question failed the protected starting-cut oracle")
		}
	}
}
