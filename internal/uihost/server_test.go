package uihost

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type fakeHealthDB struct{ err error }

func (db fakeHealthDB) PingContext(context.Context) error { return db.err }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func testServer(t *testing.T, db fakeHealthDB, upstream http.Handler) (*Server, string) {
	t.Helper()
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "index.html"), []byte("<main>ConstructDB</main>"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "asset.js"), []byte("export {}"), 0o600); err != nil {
		t.Fatal(err)
	}
	upstreamURL, err := url.Parse("http://constructdb.test")
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		ConstructDBURL: upstreamURL,
		Token:          "01234567890123456789012345678901",
		TenantID:       "tenant-a",
		UserID:         "user-a",
		StaticDir:      directory,
	}
	handler, err := NewServer(config, db)
	if err != nil {
		t.Fatal(err)
	}
	handler.proxy.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		response := httptest.NewRecorder()
		upstream.ServeHTTP(response, request)
		return response.Result(), nil
	})
	return handler, config.Token
}

func TestSessionRequiresServerDerivedIdentity(t *testing.T) {
	server, token := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
	for name, auth := range map[string]struct {
		auth string
		want int
	}{
		"missing": {want: http.StatusUnauthorized},
		"wrong":   {auth: "wrong", want: http.StatusUnauthorized},
		"valid":   {auth: token, want: http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/ui/session", nil)
			if auth.auth != "" {
				request.Header.Set("Authorization", "Bearer "+auth.auth)
			}
			response := httptest.NewRecorder()
			server.ServeHTTP(response, request)
			if response.Code != auth.want {
				t.Fatalf("status = %d, want %d: %s", response.Code, auth.want, response.Body.String())
			}
			if name == "valid" && response.Body.String() != "{\"tenant_id\":\"tenant-a\",\"user_id\":\"user-a\"}\n" {
				t.Fatalf("session identity came from an unexpected source: %s", response.Body.String())
			}
		})
	}
}

func TestProxyPreservesBearerAndRemovesSpoofedIdentityHeaders(t *testing.T) {
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/collections/search" || r.Method != http.MethodPost {
			t.Errorf("unexpected proxy request: %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") == "" {
			t.Error("authorization was not forwarded")
		}
		if r.Header.Get("X-UI-Tenant") != "" || r.Header.Get("X-UI-User") != "" {
			t.Error("client-supplied identity headers reached ConstructDB")
		}
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	server, token := testServer(t, fakeHealthDB{}, upstream)
	request := httptest.NewRequest(http.MethodPost, "/v2/collections/search", strings.NewReader(`{"prefix":"users"}`))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-UI-Tenant", "other")
	request.Header.Set("X-UI-User", "other")
	response := httptest.NewRecorder()
	server.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Body.String() != `{"prefix":"users"}` {
		t.Fatalf("proxy response: %d %s", response.Code, response.Body.String())
	}
}

func TestReadyAndStaticSPAFallback(t *testing.T) {
	server, _ := testServer(t, fakeHealthDB{}, http.NotFoundHandler())
	for route, wantStatus := range map[string]struct {
		status int
		body   string
	}{
		"/readyz":        {status: http.StatusNoContent},
		"/asset.js":      {status: http.StatusOK, body: "export {}"},
		"/catalog/users": {status: http.StatusOK, body: "<main>ConstructDB</main>"},
		"/livez":         {status: http.StatusNoContent},
	} {
		t.Run(route, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, route, nil)
			response := httptest.NewRecorder()
			server.ServeHTTP(response, request)
			if response.Code != wantStatus.status || (wantStatus.body != "" && response.Body.String() != wantStatus.body) {
				t.Fatalf("response: %d %q", response.Code, response.Body.String())
			}
			if response.Header().Get("Content-Security-Policy") == "" {
				t.Fatal("missing content security policy")
			}
		})
	}
}

func TestReadyFailsClosedWhenDatabaseIsUnavailable(t *testing.T) {
	server, _ := testServer(t, fakeHealthDB{err: errors.New("offline")}, http.NotFoundHandler())
	response := httptest.NewRecorder()
	server.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), "not_ready") {
		t.Fatalf("response: %d %s", response.Code, response.Body.String())
	}
}

type auditCall struct{ args []any }
type recordingDB struct {
	mu    sync.Mutex
	calls []auditCall
}

func (*recordingDB) PingContext(context.Context) error { return nil }
func (db *recordingDB) ExecContext(_ context.Context, _ string, args ...any) (sql.Result, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.calls = append(db.calls, auditCall{args: append([]any(nil), args...)})
	return fakeResult(1), nil
}

type fakeResult int64

func (r fakeResult) LastInsertId() (int64, error) { return int64(r), nil }
func (r fakeResult) RowsAffected() (int64, error) { return int64(r), nil }

func TestMeaningMutationsAppendRedactedSuccessAndDeniedAuditEvents(t *testing.T) {
	db := &recordingDB{}
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "stale") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"conflict"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"revision":2,"tags":["security"]}`))
	})
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "index.html"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	upstreamURL, _ := url.Parse("http://constructdb.test")
	config := Config{ConstructDBURL: upstreamURL, Token: "01234567890123456789012345678901", TenantID: "tenant-a", UserID: "user-a", StaticDir: directory}
	server, err := NewServer(config, db)
	if err != nil {
		t.Fatal(err)
	}
	server.proxy.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		response := httptest.NewRecorder()
		upstream.ServeHTTP(response, request)
		return response.Result(), nil
	})

	for _, tc := range []struct {
		path       string
		wantStatus int
		wantResult string
	}{
		{path: "/v2/collections/endpoints/tags", wantStatus: http.StatusOK, wantResult: "ok"},
		{path: "/v2/collections/stale/tags", wantStatus: http.StatusConflict, wantResult: "denied"},
	} {
		request := httptest.NewRequest(http.MethodPut, tc.path, strings.NewReader(`{"expected_revision":1,"tags":["security"]}`))
		request.Header.Set("Authorization", "Bearer "+config.Token)
		response := httptest.NewRecorder()
		server.ServeHTTP(response, request)
		if response.Code != tc.wantStatus {
			t.Fatalf("%s status = %d", tc.path, response.Code)
		}
	}

	if len(db.calls) != 2 {
		t.Fatalf("audit calls = %d", len(db.calls))
	}
	for index, result := range []string{"ok", "denied"} {
		args := db.calls[index].args
		if len(args) != 7 || args[0] != "tenant-a" || args[1] != "user-a" || args[2] != "collection.tags.replace" || args[3] != "collection_tags" || args[6] != result {
			t.Fatalf("audit %d = %#v", index, args)
		}
		if diff, ok := args[5].(string); !ok || strings.Contains(diff, "security") {
			t.Fatalf("audit diff was not redacted: %#v", args[5])
		}
	}
}
