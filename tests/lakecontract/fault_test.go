package lakecontract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

// dropCatalogCommitResponse preserves the server-side commit and disconnects the
// caller exactly once. Read-only reconciliation goes through normally.
func dropCatalogCommitResponse(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	var count atomic.Int32
	endpoint := catalogProxy(t, nil, func(resp *http.Response) error {
		if resp.Request.Method == "POST" && strings.HasSuffix(resp.Request.URL.Path, "/transactions/commit") && resp.StatusCode == 200 && count.CompareAndSwap(0, 1) {
			resp.Body.Close()
			return fmt.Errorf("injected lost commit response")
		}
		return nil
	})
	return endpoint, &count
}

// Callbacks must be concurrency safe. Configuration rewriting keeps subsequent
// requests on this proxy without changing bucket endpoints or credentials.
func catalogProxy(t *testing.T, before func(http.ResponseWriter, *http.Request) bool, after func(*http.Response) error) string {
	t.Helper()
	target, _ := url.Parse("http://catalog:8181")
	proxy := httputil.NewSingleHostReverseProxy(target)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		// This proxy rewrites config JSON. Let its transport negotiate/decode
		// compression, instead of forwarding a client's gzip negotiation and
		// trying to parse compressed bytes as JSON (Go clients request gzip).
		r.Header.Del("Accept-Encoding")
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if before == nil || before(w, r) {
			proxy.ServeHTTP(w, r)
		}
	}))
	endpoint := "http://" + server.Listener.Addr().String() + "/catalog"
	proxy.ModifyResponse = func(resp *http.Response) error {
		if strings.HasSuffix(resp.Request.URL.Path, "/config") && resp.StatusCode == 200 {
			var cfg map[string]any
			if err := json.NewDecoder(resp.Body).Decode(&cfg); err != nil {
				return err
			}
			resp.Body.Close()
			overrides, ok := cfg["overrides"].(map[string]any)
			if !ok {
				return fmt.Errorf("missing catalog overrides")
			}
			overrides["uri"] = endpoint
			body, err := json.Marshal(cfg)
			if err != nil {
				return err
			}
			resp.Body = io.NopCloser(bytes.NewReader(body))
			resp.ContentLength = int64(len(body))
			resp.Header.Set("Content-Length", fmt.Sprint(len(body)))
		}
		if after != nil {
			return after(resp)
		}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if h, ok := w.(http.Hijacker); ok {
			c, _, e := h.Hijack()
			if e == nil {
				c.Close()
				return
			}
		}
		http.Error(w, "injected response loss", 502)
	}
	server.Start()
	t.Cleanup(server.Close)
	return endpoint
}
