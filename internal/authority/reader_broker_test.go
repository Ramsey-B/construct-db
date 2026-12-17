package authority

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"jsonstorage/internal/records"
)

func TestRemoteReaderConfiguration(t *testing.T) {
	s := &Store{Binding: "lake"}
	for _, endpoint := range []string{"", "file:///tmp", "http://localhost", "https://a:b@localhost", "https://localhost/other", "https://localhost/?key=x", "https://localhost/#x"} {
		if _, err := NewRemoteReader(s, endpoint, strings.Repeat("x", 32), 1, false); err == nil {
			t.Fatal("invalid endpoint accepted", endpoint)
		}
	}
	if _, err := NewRemoteReader(s, "https://localhost", "short", 1, false); err == nil {
		t.Fatal("short token")
	}
	var nilReader *RemoteReader
	if _, err := Read(context.Background(), s, nilReader, "a", "r"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := InitializeCapabilities(context.Background(), nil, "jsrole_test"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestRemoteReaderResponses(t *testing.T) {
	for _, mode := range []string{"ok", "mismatch", "overflow", "malformed", "capacity", "drain", "timeout", "failure", "redirect"} {
		t.Run(mode, func(t *testing.T) {
			var redirected atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
			defer target.Close()
			token := strings.Repeat("a", 48)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token || r.URL.Path != "/query" || r.Method != http.MethodPost {
					t.Error("wrong protocol")
				}
				body, _ := io.ReadAll(r.Body)
				switch mode {
				case "overflow":
					_, _ = io.WriteString(w, strings.Repeat("x", readerResponseBytes+1))
					return
				case "malformed":
					_, _ = io.WriteString(w, "{}")
					return
				case "capacity":
					w.WriteHeader(429)
					return
				case "drain":
					w.WriteHeader(503)
					return
				case "timeout":
					w.WriteHeader(504)
					return
				case "failure":
					w.WriteHeader(502)
					return
				case "redirect":
					http.Redirect(w, r, target.URL, 307)
					return
				}
				out := ReaderQueryResult{Version: readerQueryVersion, RequestHash: records.Hash(body), Point: &ReaderPointResult{}}
				if mode == "mismatch" {
					out.RequestHash = "wrong"
				}
				_ = json.NewEncoder(w).Encode(out)
			}))
			defer server.Close()
			reader, err := NewRemoteReader(&Store{Binding: "lake"}, server.URL, token, 1, true)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			q := ReaderQuery{Point: &ReaderPointQuery{ID: "r", Revision: 1}}
			out, err := reader.Query(context.Background(), "a", q)
			if mode == "ok" {
				if err != nil || out.Point == nil || out.Point.Found {
					t.Fatal(out, err)
				}
			} else if err == nil || out.Point != nil {
				t.Fatal("partial/untrusted response accepted", out, err)
			}
			if redirected.Load() != 0 {
				t.Fatal("followed redirect with service credentials")
			}
			reader.slots <- struct{}{}
			if _, err = reader.Query(context.Background(), "a", q); !errors.Is(err, ErrCapacity) {
				t.Fatal(err)
			}
			<-reader.slots
		})
	}
}

func TestBrokerRejectsBeforeWorker(t *testing.T) {
	pool := &ReaderPool{guard: &ReaderGuard{s: &Store{Binding: "lake"}}}
	token := strings.Repeat("a", 48)
	broker, err := NewReaderBroker(pool, token, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		auth, path, body string
		status           int
	}{
		{"", "/query", "", 401},
		{"Bearer wrong", "/query", "", 401},
		{"Bearer " + token, "/query?sql=1", "", 400},
		{"Bearer " + token, "/query", "{}", 400},
		{"Bearer " + token, "/query", strings.Repeat("x", readerRequestBytes+1), 400},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		broker.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatal(w.Code, tc.status)
		}
	}
	broker.slots <- struct{}{}
	req := httptest.NewRequest(http.MethodPost, "/query", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	broker.ServeHTTP(w, req)
	if w.Code != 429 {
		t.Fatal(w.Code)
	}
}
