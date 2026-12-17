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

func TestBudgetStopsAtNinetyPercentOfTheLimit(t *testing.T) {
	if rateCeiling(10) != 9 || rateCeiling(1) != 1 || rateCeiling(100) != 90 || rateReserve(90) != 18 || rateReserve(9) != 1 || rateReserve(4) != 0 {
		t.Fatalf("ceiling %d reserve %d", rateCeiling(100), rateReserve(90))
	}
	secret := []byte("simulator-secret-value")
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.Header.Get("Authorization") != "Bearer "+string(secret) {
			t.Errorf("auth %q", r.Header.Get("Authorization"))
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	budget := &memBudget{}
	pace := &memPace{}
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(pace)
	proxy.SetClass("sync")
	proxy.SetBudget(budget, 10, time.Minute)
	for i := 0; i < 8; i++ {
		resp, err := proxy.Client().Get(server.URL + "/v1")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("request %d status %d", i, resp.StatusCode)
		}
	}
	held, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(held.Body)
	held.Body.Close()
	scope := hostScope(mustURL(t, server.URL))
	if held.StatusCode != http.StatusTooManyRequests || hits != 8 || strings.Contains(string(body), string(secret)) || !pace.until[scope].IsZero() {
		t.Fatalf("sync held %d hits %d until %v body %q", held.StatusCode, hits, pace.until[scope], body)
	}
	chat, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer chat.Wipe()
	chat.SetPace(pace)
	chat.SetClass("interactive")
	chat.SetBudget(budget, 10, time.Minute)
	resp, err := chat.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || hits != 9 {
		t.Fatalf("interactive %d hits %d", resp.StatusCode, hits)
	}
	full, err := chat.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	full.Body.Close()
	if full.StatusCode != http.StatusTooManyRequests || hits != 9 || pace.until[scope].Before(time.Now().Add(30*time.Second)) {
		t.Fatalf("full %d hits %d until %v", full.StatusCode, hits, pace.until[scope])
	}

	var others int
	open := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		others++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer open.Close()
	free, err := NewProxy(open.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer free.Wipe()
	free.SetBudget(budget, 10, time.Minute)
	resp, err = free.Client().Get(open.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || others != 1 {
		t.Fatalf("other host %d hits %d", resp.StatusCode, others)
	}
}

func TestBudgetOpensAgainAfterTheWindow(t *testing.T) {
	db, namespace, _ := openQueue(t)
	budgets, err := NewBudgets(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	scope := "127.0.0.1:9"
	for i := 0; i < 8; i++ {
		_, ok, full, err := budgets.Allow(context.Background(), scope, 10, time.Hour, "sync")
		if err != nil || !ok || full {
			t.Fatalf("allow %d %v %v %v", i, ok, full, err)
		}
	}
	until, ok, full, err := budgets.Allow(context.Background(), scope, 10, time.Hour, "background")
	if err != nil || ok || full || until.Before(time.Now().Add(30*time.Minute)) {
		t.Fatalf("background %v %v %v %v", until, ok, full, err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), scope, 10, time.Hour, "interactive")
	if err != nil || !ok || full {
		t.Fatalf("interactive %v %v %v", ok, full, err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), scope, 10, time.Hour, "interactive")
	if err != nil || ok || !full {
		t.Fatalf("full %v %v %v", ok, full, err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:10", 10, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatalf("other scope %v %v %v", ok, full, err)
	}
	if _, err = db.Exec(`UPDATE lake_ingest.budgets SET window_start=transaction_timestamp() - interval '2 hours' WHERE namespace=$1 AND scope=$2`, namespace, scope); err != nil {
		t.Fatal(err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), scope, 10, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatalf("reopened %v %v %v", ok, full, err)
	}
}

func TestSyncBorrowsTheIdleShareUntilInteractiveArrives(t *testing.T) {
	if rateFloor(90) != 1 || rateFloor(9) != 1 || rateFloor(4) != 0 {
		t.Fatalf("floor %d %d %d", rateFloor(90), rateFloor(9), rateFloor(4))
	}
	budget := &memBudget{}
	allowN(t, budget, "127.0.0.1:9", 100, 89, "sync")
	_, ok, full, err := budget.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "sync")
	if err != nil || ok || full {
		t.Fatalf("borrowed sync %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "interactive")
	if err != nil || !ok || full {
		t.Fatalf("last interactive %v %v %v", ok, full, err)
	}

	allowN(t, budget, "127.0.0.1:10", 100, 80, "sync")
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:10", 100, time.Hour, "interactive")
	if err != nil || !ok || full {
		t.Fatalf("chat %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:10", 100, time.Hour, "sync")
	if err != nil || ok || full {
		t.Fatalf("yield %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:10", 100, time.Hour, "interactive")
	if err != nil || !ok || full {
		t.Fatalf("chat continues %v %v %v", ok, full, err)
	}
	budget.start["127.0.0.1:10"] = time.Now().Add(-2 * time.Hour)
	allowN(t, budget, "127.0.0.1:10", 100, 89, "sync")
}

func TestTheProxyLetsSyncBorrowAndStillAdmitsInteractive(t *testing.T) {
	secret := []byte("simulator-secret-value")
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	budget := &memBudget{}
	pace := &memPace{}
	scope := hostScope(mustURL(t, server.URL))
	allowN(t, budget, scope, 100, 88, "sync")
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(pace)
	proxy.SetClass("sync")
	proxy.SetBudget(budget, 100, time.Hour)
	resp, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	held, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(held.Body)
	held.Body.Close()
	if resp.StatusCode != http.StatusNoContent || held.StatusCode != http.StatusTooManyRequests || hits != 1 || !pace.until[scope].IsZero() || strings.Contains(string(body), string(secret)) {
		t.Fatalf("sync %d held %d hits %d until %v", resp.StatusCode, held.StatusCode, hits, pace.until[scope])
	}
	chat, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer chat.Wipe()
	chat.SetPace(pace)
	chat.SetClass("interactive")
	chat.SetBudget(budget, 100, time.Hour)
	resp, err = chat.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || hits != 2 {
		t.Fatalf("interactive %d hits %d", resp.StatusCode, hits)
	}
}

func TestSyncBorrowingIsSharedAcrossConnections(t *testing.T) {
	db, namespace, _ := openQueue(t)
	budgets, err := NewBudgets(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	allowN(t, budgets, "127.0.0.1:9", 100, 89, "sync")
	_, ok, full, err := budgets.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "sync")
	if err != nil || ok || full {
		t.Fatalf("borrowed %v %v %v", ok, full, err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "interactive")
	if err != nil || !ok || full {
		t.Fatalf("interactive %v %v %v", ok, full, err)
	}
	allowN(t, budgets, "127.0.0.1:10", 100, 80, "sync")
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:10", 100, time.Hour, "interactive")
	if err != nil || !ok || full {
		t.Fatal(err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:10", 100, time.Hour, "background")
	if err != nil || ok || full {
		t.Fatalf("yield %v %v %v", ok, full, err)
	}
	if _, err = db.Exec(`UPDATE lake_ingest.budgets SET window_start=transaction_timestamp() - interval '2 hours' WHERE namespace=$1 AND scope=$2`, namespace, "127.0.0.1:10"); err != nil {
		t.Fatal(err)
	}
	allowN(t, budgets, "127.0.0.1:10", 100, 89, "sync")
}

func TestBackgroundStopsOnceSyncHasSent(t *testing.T) {
	budget := &memBudget{}
	allowN(t, budget, "127.0.0.1:9", 100, 88, "background")
	_, ok, full, err := budget.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "background")
	if err != nil || ok || full {
		t.Fatalf("backfill %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatalf("sync %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:9", 100, time.Hour, "background")
	if err != nil || ok || full {
		t.Fatalf("after sync %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:11", 100, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatal(err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:11", 100, time.Hour, "background")
	if err != nil || ok || full {
		t.Fatalf("sync first %v %v %v", ok, full, err)
	}
	_, ok, full, err = budget.Allow(context.Background(), "127.0.0.1:11", 100, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatalf("sync continues %v %v %v", ok, full, err)
	}
}

func TestBackgroundLeavesRoomForSync(t *testing.T) {
	secret := []byte("simulator-secret-value")
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	budget := &memBudget{}
	pace := &memPace{}
	scope := hostScope(mustURL(t, server.URL))
	allowN(t, budget, scope, 100, 87, "background")
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(pace)
	proxy.SetClass("background")
	proxy.SetBudget(budget, 100, time.Hour)
	resp, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	held, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(held.Body)
	held.Body.Close()
	if resp.StatusCode != http.StatusNoContent || held.StatusCode != http.StatusTooManyRequests || hits != 1 || !pace.until[scope].IsZero() || strings.Contains(string(body), string(secret)) {
		t.Fatalf("background %d held %d hits %d", resp.StatusCode, held.StatusCode, hits)
	}
	sync, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer sync.Wipe()
	sync.SetClass("sync")
	sync.SetBudget(budget, 100, time.Hour)
	resp, err = sync.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || hits != 2 {
		t.Fatalf("sync %d hits %d", resp.StatusCode, hits)
	}
}

func TestBackgroundYieldIsShared(t *testing.T) {
	db, namespace, _ := openQueue(t)
	budgets, err := NewBudgets(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	allowN(t, budgets, "127.0.0.1:12", 100, 88, "background")
	_, ok, full, err := budgets.Allow(context.Background(), "127.0.0.1:12", 100, time.Hour, "background")
	if err != nil || ok || full {
		t.Fatalf("backfill %v %v %v", ok, full, err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:12", 100, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatalf("sync %v %v %v", ok, full, err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:13", 100, time.Hour, "sync")
	if err != nil || !ok || full {
		t.Fatal(err)
	}
	_, ok, full, err = budgets.Allow(context.Background(), "127.0.0.1:13", 100, time.Hour, "background")
	if err != nil || ok || full {
		t.Fatalf("yield %v %v %v", ok, full, err)
	}
	if _, err = db.Exec(`UPDATE lake_ingest.budgets SET window_start=transaction_timestamp() - interval '2 hours' WHERE namespace=$1 AND scope=$2`, namespace, "127.0.0.1:13"); err != nil {
		t.Fatal(err)
	}
	allowN(t, budgets, "127.0.0.1:13", 100, 88, "background")
}

func allowN(t *testing.T, budget Budget, scope string, limit int64, n int, class string) {
	t.Helper()
	for i := 0; i < n; i++ {
		_, ok, full, err := budget.Allow(context.Background(), scope, limit, time.Hour, class)
		if err != nil || !ok || full {
			t.Fatalf("%s %s %d %v %v %v", scope, class, i, ok, full, err)
		}
	}
}
