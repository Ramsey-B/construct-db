package distributed

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

func TestHiddenResponseDrainUsesOnlyGetAndPreservesIdentity(t *testing.T) {
	for _, terminal := range []struct {
		body string
		pass bool
	}{
		{`{"id":"q","stats":{"state":"FINISHED"}}`, true},
		{`{"id":"other","stats":{"state":"FINISHED"}}`, false},
		{`{"id":"q","stats":{"state":"RUNNING"}}`, false},
		{`{"id":"q","stats":{"state":"FINISHED"},"error":{"errorName":"BAD"}}`, false},
	} {
		var gets atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || r.Header.Get("X-Trino-User") != "qualification" {
				t.Error("incorrect continuation request")
			}
			gets.Add(1)
			fmt.Fprint(w, terminal.body)
		}))
		u, _ := url.Parse(s.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		first := fmt.Sprintf(`{"id":"q","nextUri":%q,"stats":{"state":"RUNNING"}}`, s.URL+"/v1/statement/q")
		err := drainHiddenResponse(ctx, u, []byte(first))
		if (err == nil) != terminal.pass || gets.Load() != 1 {
			t.Error(terminal, err, gets.Load())
		}
		cancel()
		s.Close()
	}
}

func TestHiddenResponseDrainRejectsUntrustedContinuation(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, next := range []string{"http://elsewhere/v1/statement/q", "http://127.0.0.1:1/not-statement", "http://user@127.0.0.1:1/v1/statement/q"} {
		first := fmt.Sprintf(`{"id":"q","nextUri":%q}`, next)
		if err := drainHiddenResponse(ctx, target, []byte(first)); err == nil {
			t.Fatal("unsafe continuation accepted")
		}
	}
}
