package trino

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRegisteredQueryRecovery(t *testing.T) {
	for _, loseCancel := range []bool{false, true} {
		t.Run(fmt.Sprint(loseCancel), func(t *testing.T) {
			cancelled, final := false, false
			advances, posts := 0, 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/info":
					fmt.Fprint(w, `{"nodeVersion":{"version":"483"},"coordinator":true}`)
				case r.Method == http.MethodPost:
					posts++
					w.WriteHeader(500)
				case r.URL.Path == "/v1/query/q1":
					if !final {
						w.WriteHeader(404)
						return
					}
					fmt.Fprint(w, `{"queryId":"q1","state":"FAILED","finalQueryInfo":true,"retryPolicy":"NONE"}`)
				case r.URL.Path == "/v1/statement/queued/q1/secret/1":
					if r.Method == http.MethodDelete {
						cancelled = true
						if loseCancel {
							loseCancel = false
							conn, _, _ := w.(http.Hijacker).Hijack()
							conn.Close()
							return
						}
						w.WriteHeader(204)
						return
					}
					if !cancelled {
						t.Error("advanced before cancellation")
					}
					advances++
					final = true
					fmt.Fprint(w, `{"id":"q1","stats":{"state":"FAILED"}}`)
				default:
					t.Error(r.Method, r.URL)
					w.WriteHeader(500)
				}
			}))
			defer s.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := NewQueuedClient(ctx, s.URL)
			if err != nil {
				t.Fatal(err)
			}
			registration := QueryRegistration{ID: "q1", URI: s.URL + "/v1/statement/queued/q1/secret/1"}
			lost := loseCancel
			if proof, err := c.RetireRegistered(ctx, registration); err == nil || proof.Valid("q1") {
				t.Fatal("cancellation was treated as proof")
			}
			if lost {
				if advances != 0 {
					t.Fatal("advanced after lost cancellation reply")
				}
				if _, err = c.RetireRegistered(ctx, registration); err == nil {
					t.Fatal("advance was treated as proof")
				}
			}
			proof, err := c.RetireRegistered(ctx, registration)
			if err != nil || !proof.Valid("q1") || posts != 0 || advances != 1 {
				t.Fatal(proof, err, posts, advances)
			}
		})
	}
}

func TestRegisteredQueryRecoveryRejectsCapabilities(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/info" {
			fmt.Fprint(w, `{"nodeVersion":{"version":"483"},"coordinator":true}`)
			return
		}
		if r.URL.Path != "/v1/query/q1" {
			t.Error("unsafe recovery request", r.Method, r.URL)
		}
		w.WriteHeader(404)
	}))
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewQueuedClient(ctx, s.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, uri := range []string{"", "http://other/v1/statement/queued/q1/secret/1", s.URL + "/v1/statement/queued/other/secret/1", s.URL + "/v1/statement/executing/q1/secret/1", s.URL + "/v1/statement/queued/q1/secret/2", s.URL + "/v1/statement/queued/q1/secret/1?x=1"} {
		if proof, err := c.RetireRegistered(ctx, QueryRegistration{ID: "q1", URI: uri}); err == nil || proof.Valid("q1") {
			t.Fatal("invalid capability accepted")
		}
	}
}
