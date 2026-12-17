package ingest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLearnRaisesAfterCleanResponsesAndCutsOnThrottle(t *testing.T) {
	if next, streak, cut := learn(8, 2, http.StatusOK); next != 8 || streak != 3 || cut {
		t.Fatalf("streak %d %d %v", next, streak, cut)
	}
	if next, streak, cut := learn(8, 3, http.StatusOK); next != 12 || streak != 0 || cut {
		t.Fatalf("raise %d %d %v", next, streak, cut)
	}
	if next, _, cut := learn(12, 1, http.StatusTooManyRequests); next != 6 || !cut {
		t.Fatalf("cut %d %v", next, cut)
	}
	if next, _, cut := learn(1, 0, http.StatusServiceUnavailable); next != 1 || !cut {
		t.Fatalf("floor %d %v", next, cut)
	}
	if next, streak, cut := learn(12, 1, http.StatusNotFound); next != 12 || streak != 1 || cut {
		t.Fatalf("other status %d %d %v", next, streak, cut)
	}

	secret := []byte("simulator-secret-value")
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if hits > 4 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	learned := &memLearner{}
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetClass("sync")
	proxy.SetBudget(&memBudget{}, 0, 0)
	proxy.SetLearner(learned)
	for i := 0; i < 4; i++ {
		resp, err := proxy.Client().Get(server.URL + "/v1")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("clean %d status %d", i, resp.StatusCode)
		}
	}
	if learned.limit != 12 {
		t.Fatalf("raised %d", learned.limit)
	}
	held, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	held.Body.Close()
	if held.StatusCode != http.StatusTooManyRequests || learned.limit != 6 || learned.cuts != 1 {
		t.Fatalf("throttled %d limit %d cuts %d", held.StatusCode, learned.limit, learned.cuts)
	}
	again, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(again.Body)
	again.Body.Close()
	if again.StatusCode != http.StatusTooManyRequests || hits != 5 || strings.Contains(string(body), string(secret)) {
		t.Fatalf("stopped %d hits %d body %q", again.StatusCode, hits, body)
	}

	quiet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer quiet.Close()
	fixed, err := NewProxy(quiet.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer fixed.Wipe()
	fixed.SetBudget(&memBudget{}, 10, time.Minute)
	fixed.SetLearner(failLearner{})
	resp, err := fixed.Client().Get(quiet.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("configured %d", resp.StatusCode)
	}
}

func TestLearnedLimitSurvivesReopen(t *testing.T) {
	db, namespace, _ := openQueue(t)
	learned, err := NewLearned(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	scope := "127.0.0.1:9"
	limit, window, err := learned.Limit(context.Background(), scope)
	if err != nil || limit != learnedStart || window != learnedWindow {
		t.Fatalf("start %d %v %v", limit, window, err)
	}
	for i := 0; i < learnedStride; i++ {
		if err = learned.Observe(context.Background(), scope, http.StatusOK); err != nil {
			t.Fatal(err)
		}
	}
	limit, _, err = learned.Limit(context.Background(), scope)
	if err != nil || limit != 12 {
		t.Fatalf("raised %d %v", limit, err)
	}
	if err = learned.Observe(context.Background(), scope, http.StatusTooManyRequests); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewLearned(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	limit, _, err = reopened.Limit(context.Background(), scope)
	if err != nil || limit != 6 {
		t.Fatalf("reopened %d %v", limit, err)
	}
	var cuts, status int64
	if err = db.QueryRow(`SELECT cuts, last_status FROM lake_ingest.learned WHERE namespace=$1 AND scope=$2`, namespace, scope).Scan(&cuts, &status); err != nil {
		t.Fatal(err)
	}
	if cuts != 1 || status != http.StatusTooManyRequests {
		t.Fatalf("evidence cuts %d status %d", cuts, status)
	}
}

type memLearner struct {
	limit      int64
	successes  int64
	cuts       int64
	lastStatus int
}

func (m *memLearner) Limit(context.Context, string) (int64, time.Duration, error) {
	if m.limit == 0 {
		m.limit = learnedStart
	}
	return m.limit, learnedWindow, nil
}

func (m *memLearner) Observe(_ context.Context, _ string, status int) error {
	next, streak, cut := learn(m.limit, m.successes, status)
	m.limit = next
	m.successes = streak
	m.lastStatus = status
	if cut {
		m.cuts++
	}
	return nil
}

type failLearner struct{}

func (failLearner) Limit(context.Context, string) (int64, time.Duration, error) {
	return learnedStart, learnedWindow, nil
}

func (failLearner) Observe(context.Context, string, int) error {
	return errLearned
}

var errLearned = errorsNew("learned")

type errorsNew string

func (e errorsNew) Error() string { return string(e) }
