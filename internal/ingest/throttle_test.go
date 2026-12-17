package ingest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRetryAfterPausesTheHostBeforeAnotherRequest(t *testing.T) {
	secret := []byte("simulator-secret-value")
	now := time.Now()
	if until, ok := retryUntil(now, "60"); !ok || until.Sub(now) < 59*time.Second || until.Sub(now) > 61*time.Second {
		t.Fatalf("seconds %v %v", until, ok)
	}
	if _, ok := retryUntil(now, "0"); ok {
		t.Fatal("accepted a zero delay")
	}
	if _, ok := retryUntil(now, now.Add(-time.Minute).UTC().Format(http.TimeFormat)); ok {
		t.Fatal("accepted a past date")
	}

	var hits int
	var saw string
	blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		saw = r.Header.Get("Authorization")
		w.Header().Set("Retry-After", now.Add(90*time.Second).UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer blocked.Close()
	pace := &memPace{}
	proxy, err := NewProxy(blocked.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(pace)
	first, err := proxy.Client().Get(blocked.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	first.Body.Close()
	if first.StatusCode != http.StatusTooManyRequests || hits != 1 || saw != "Bearer "+string(secret) {
		t.Fatalf("first %d hits %d auth %q", first.StatusCode, hits, saw)
	}
	held, ok := pace.until[hostScope(mustURL(t, blocked.URL))]
	if !ok || held.Before(time.Now().Add(time.Minute)) {
		t.Fatalf("pause %v", held)
	}
	second, err := proxy.Client().Get(blocked.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(second.Body)
	second.Body.Close()
	if second.StatusCode != http.StatusTooManyRequests || hits != 1 || strings.Contains(string(body), string(secret)) || second.Header.Get("Retry-After") == "" {
		t.Fatalf("second %d hits %d body %q", second.StatusCode, hits, body)
	}

	var others int
	open := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		others++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer open.Close()
	again, err := NewProxy(open.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Wipe()
	again.SetPace(pace)
	resp, err := again.Client().Get(open.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || others != 1 {
		t.Fatalf("other host %d hits %d", resp.StatusCode, others)
	}
}

func TestRemainingCountPausesBeforeTheWindowResets(t *testing.T) {
	now := time.Now()
	if _, ok := reportedUntil(now, limitHeader("0", "", "")); ok {
		t.Fatal("paused without a reset time")
	}
	if _, ok := reportedUntil(now, limitHeader("50", "100", "60")); ok {
		t.Fatal("paused while half the window remained")
	}
	until, ok := reportedUntil(now, limitHeader("10", "100", "60"))
	if !ok || until.Sub(now) < 59*time.Second || until.Sub(now) > 61*time.Second {
		t.Fatalf("floor %v %v", until, ok)
	}
	epoch := now.Add(45 * time.Second).Unix()
	until, ok = reportedUntil(now, limitHeader("0", "", strconv.FormatInt(epoch, 10)))
	if !ok || until.Unix() != epoch {
		t.Fatalf("epoch %v %v", until, ok)
	}

	secret := []byte("simulator-secret-value")
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("X-RateLimit-Limit", "100")
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", "60")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(&memPace{})
	first, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	first.Body.Close()
	second, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(second.Body)
	second.Body.Close()
	if first.StatusCode != http.StatusNoContent || second.StatusCode != http.StatusTooManyRequests || hits != 1 || strings.Contains(string(body), string(secret)) {
		t.Fatalf("first %d second %d hits %d body %q", first.StatusCode, second.StatusCode, hits, body)
	}
}

func TestIETFRateLimitUsesTheSameFloor(t *testing.T) {
	now := time.Now()
	header := make(http.Header)
	header.Set("RateLimit-Policy", `"default";q=100;w=60`)
	header.Set("RateLimit", `"default";r=50;t=30`)
	if _, ok := reportedUntil(now, header); ok {
		t.Fatal("paused while half the quota remained")
	}
	header.Set("RateLimit", `"default";r=10;t=45, "low";r=0;t=10`)
	until, ok := reportedUntil(now, header)
	if !ok || until.Sub(now) < 44*time.Second || until.Sub(now) > 46*time.Second {
		t.Fatalf("floor %v %v", until, ok)
	}
	header = make(http.Header)
	header.Set("RateLimit", `"api, west";r=0;t=15`)
	until, ok = reportedUntil(now, header)
	if !ok || until.Sub(now) < 14*time.Second || until.Sub(now) > 16*time.Second {
		t.Fatalf("quoted comma %v %v", until, ok)
	}
	broken := make(http.Header)
	broken.Set("RateLimit", `"broken`)
	if _, ok = reportedUntil(now, broken); ok {
		t.Fatal("paused on a broken header")
	}

	secret := []byte("simulator-secret-value")
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("RateLimit-Policy", `"default";q=100;w=60`)
		w.Header().Set("RateLimit", `"default";r=0;t=60`)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	proxy, err := NewProxy(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(&memPace{})
	first, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	first.Body.Close()
	second, err := proxy.Client().Get(server.URL + "/v1")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(second.Body)
	second.Body.Close()
	if first.StatusCode != http.StatusNoContent || second.StatusCode != http.StatusTooManyRequests || hits != 1 || strings.Contains(string(body), string(secret)) {
		t.Fatalf("first %d second %d hits %d body %q", first.StatusCode, second.StatusCode, hits, body)
	}
}

func limitHeader(remaining, limit, reset string) http.Header {
	header := make(http.Header)
	if remaining != "" {
		header.Set("X-RateLimit-Remaining", remaining)
	}
	if limit != "" {
		header.Set("X-RateLimit-Limit", limit)
	}
	if reset != "" {
		header.Set("X-RateLimit-Reset", reset)
	}
	return header
}

func TestAStatusWithoutRetryAfterDoesNotPause(t *testing.T) {
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	proxy, err := NewProxy(server.URL, []byte("simulator-secret-value"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Wipe()
	proxy.SetPace(&memPace{})
	for i := 0; i < 2; i++ {
		resp, err := proxy.Client().Get(server.URL + "/v1")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
	if hits != 2 {
		t.Fatalf("hits %d", hits)
	}
}

type memPace struct {
	until map[string]time.Time
}

func (m *memPace) Until(_ context.Context, scope string) (time.Time, error) {
	until := m.until[scope]
	if !until.After(time.Now()) {
		return time.Time{}, nil
	}
	return until, nil
}

func (m *memPace) Set(_ context.Context, scope string, until time.Time) error {
	until, ok := clampUntil(time.Now(), until)
	if !validScope(scope) || !ok {
		return errors.New("invalid ingest pause")
	}
	if m.until == nil {
		m.until = map[string]time.Time{}
	}
	if have := m.until[scope]; have.After(until) {
		until = have
	}
	m.until[scope] = until
	return nil
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}
