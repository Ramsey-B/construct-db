package lakecontract

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Counts response body bytes actually forwarded, not Content-Length promises.
// Unwrap preserves ReverseProxy's ResponseController streaming/flush behavior.
type scaleoutMeterWriter struct {
	http.ResponseWriter
	bytes int64
}

func (w *scaleoutMeterWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func (w *scaleoutMeterWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func TestScaleoutMeterWriter(t *testing.T) {
	r := httptest.NewRecorder()
	w := &scaleoutMeterWriter{ResponseWriter: r}
	_, _ = w.Write([]byte("abc"))
	_, _ = w.Write([]byte("de"))
	if err := http.NewResponseController(w).Flush(); err != nil {
		t.Fatal(err)
	}
	if w.bytes != 5 || !r.Flushed || strings.TrimSpace(r.Body.String()) != "abcde" {
		t.Fatal("byte/flush accounting")
	}
}

// Test-only, explicitly enabled private meter fault. Never hold another origin,
// never hold indefinitely, and never alter the production bucket client.
type scaleoutBucketFault struct {
	mu      sync.Mutex
	origin  string
	release chan struct{}
	entered int
}

func TestScaleoutBucketFault(t *testing.T) {
	f := &scaleoutBucketFault{}
	control := func(method string, code int) {
		t.Helper()
		w := httptest.NewRecorder()
		if !f.control(w, httptest.NewRequest(method, "/__qualification/fault", nil)) || w.Code != code {
			t.Fatalf("control %s status=%d", method, w.Code)
		}
	}
	control("POST", 403)
	f.origin = "192.0.2.1"
	control("POST", 200)
	control("POST", 409)
	for _, tc := range []struct{ addr, method string }{{"192.0.2.2:1234", "GET"}, {"192.0.2.1:1234", "PUT"}} {
		r := httptest.NewRequest(tc.method, "/data", nil)
		r.RemoteAddr = tc.addr
		done := make(chan struct{})
		go func() { f.wait(r); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("unrelated bucket traffic held")
		}
	}
	for _, cancelRequest := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		r := httptest.NewRequest("GET", "/data", nil).WithContext(ctx)
		r.RemoteAddr = "192.0.2.1:1234"
		done := make(chan struct{})
		go func() { f.wait(r); close(done) }()
		until := time.Now().Add(time.Second)
		for {
			f.mu.Lock()
			entered := f.entered
			f.mu.Unlock()
			if entered > 0 {
				break
			}
			if time.Now().After(until) {
				cancel()
				t.Fatal("fault not entered")
			}
			time.Sleep(time.Millisecond)
		}
		select {
		case <-done:
			cancel()
			t.Fatal("fault did not hold request")
		default:
		}
		if cancelRequest {
			cancel()
		} else {
			control("DELETE", 200)
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("fault not released")
		}
		cancel()
		control("DELETE", 200)
		if !cancelRequest {
			control("POST", 200)
		}
	}
}

func (f *scaleoutBucketFault) control(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.Path != "/__qualification/fault" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if net.ParseIP(f.origin) == nil {
		http.Error(w, "fault disabled", 403)
		return true
	}
	switch r.Method {
	case "POST":
		if f.release != nil {
			http.Error(w, "already armed", 409)
			return true
		}
		f.release = make(chan struct{})
		f.entered = 0
	case "DELETE":
		if f.release != nil {
			close(f.release)
			f.release = nil
		}
	case "GET":
	default:
		w.WriteHeader(405)
		return true
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"armed": f.release != nil, "entered": f.entered, "origin": f.origin})
	return true
}

func (f *scaleoutBucketFault) wait(r *http.Request) {
	origin, _, _ := net.SplitHostPort(r.RemoteAddr)
	f.mu.Lock()
	release := f.release
	if release == nil || origin != f.origin || r.Method != "GET" {
		f.mu.Unlock()
		return
	}
	f.entered++
	f.mu.Unlock()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-release:
	case <-r.Context().Done():
	case <-timer.C:
	}
}
