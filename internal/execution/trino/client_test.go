package trino

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientPagesPreserveNumbers(t *testing.T) {
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Trino-Session") != "retry_policy=NONE" {
			t.Error("backend retry policy not pinned")
		}
		if r.Method == "POST" {
			fmt.Fprintf(w, `{"id":"q","nextUri":%q,"stats":{"state":"RUNNING"}}`, server.URL+"/v1/statement/executing/q/1")
			return
		}
		fmt.Fprint(w, `{"id":"q","columns":[{"name":"n","type":"bigint"}],"data":[[9007199254740993]],"stats":{"state":"FINISHED","nodes":2}}`)
	}))
	defer server.Close()
	c, _ := New(server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := c.Query(ctx, "SELECT 1")
	if err != nil || len(r.Rows) != 1 || string(r.Rows[0][0]) != "9007199254740993" || r.Stats.Nodes != 2 {
		t.Fatal(r, err)
	}
}

func TestClientDistinguishesEmptyUpdateFromMissingEvidence(t *testing.T) {
	for _, value := range []string{"null", "0", "9007199254740993"} {
		t.Run(value, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"id":"q","updateCount":%s,"stats":{"state":"FINISHED"}}`, value)
			}))
			defer s.Close()
			c, _ := New(s.URL)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			r, err := c.Query(ctx, "INSERT fixture")
			if err != nil {
				t.Fatal(err)
			}
			if value == "null" {
				if r.UpdateCount != nil {
					t.Fatal("missing count became proof")
				}
			} else if r.UpdateCount == nil || fmt.Sprint(*r.UpdateCount) != value {
				t.Fatal("update count lost", r.UpdateCount)
			}
		})
	}
}

func TestObserverPersistsBeforeFetchingAndIsCalledOnce(t *testing.T) {
	var saved atomic.Bool
	var calls atomic.Int32
	var s *httptest.Server
	s = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			fmt.Fprintf(w, `{"id":"q","nextUri":%q,"stats":{"state":"RUNNING"}}`, s.URL+"/v1/statement/q")
			return
		}
		if !saved.Load() {
			t.Error("fetched results before durable identity")
		}
		fmt.Fprint(w, `{"id":"q","stats":{"state":"FINISHED"}}`)
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := c.QueryObserved(ctx, "INSERT fixture", func(id string) error {
		if id != "q" {
			return errors.New("wrong identity")
		}
		calls.Add(1)
		saved.Store(true)
		return nil
	})
	if err != nil || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
}

func TestObserverFailureCancelsButDoesNotResubmit(t *testing.T) {
	var posts, gets, deletes atomic.Int32
	var s *httptest.Server
	s = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "POST":
			posts.Add(1)
			fmt.Fprintf(w, `{"id":"q","nextUri":%q,"stats":{"state":"RUNNING"}}`, s.URL+"/v1/statement/q")
		case "GET":
			gets.Add(1)
		case "DELETE":
			deletes.Add(1)
			w.WriteHeader(204)
		}
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := c.QueryObserved(ctx, "INSERT fixture", func(string) error { return errors.New("journal unavailable") })
	if err == nil || posts.Load() != 1 || gets.Load() != 0 || deletes.Load() != 1 {
		t.Fatal(err, posts.Load(), gets.Load(), deletes.Load())
	}
}

func TestFinishedRequiresExactTerminalEvidence(t *testing.T) {
	for _, tc := range []struct {
		code int
		body string
		pass bool
	}{
		{200, `{"queryId":"q","state":"FINISHED"}`, true},
		{200, `{"queryId":"q","state":"RUNNING"}`, false},
		{200, `{"queryId":"q","state":"FAILED"}`, false},
		{200, `{"queryId":"other","state":"FINISHED"}`, false},
		{410, `{}`, false},
		{200, `{"queryId":"q","state":"FINISHED"} {}`, false},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/query/q" || r.Method != "GET" || r.URL.RawQuery != "pruned=true" {
				t.Error("incorrect status route")
			}
			w.WriteHeader(tc.code)
			fmt.Fprint(w, tc.body)
		}))
		c, _ := New(s.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := c.Finished(ctx, "q")
		if (err == nil) != tc.pass {
			t.Error(tc, err)
		}
		for _, id := range []string{"", "..", "a/b", "a?x", "a b"} {
			if err = c.Finished(ctx, id); err == nil {
				t.Error("invalid identity accepted", id)
			}
		}
		cancel()
		s.Close()
	}
}

func TestClientRefusals(t *testing.T) {
	for _, reply := range []string{
		`{"id":"q","nextUri":"http://elsewhere/v1/statement/x"}`,
		`{"id":"q","stats":{"state":"RUNNING"}}`,
		`{"id":"q","stats":{"state":"FINISHED"},"error":{"errorName":"BAD_QUERY"}}`,
		`{"id":"q","stats":{"state":"FINISHED"},"columns":[{"name":"a"}],"data":[[1,2]]}`,
		`{"id":"q","stats":{"state":"FINISHED"}} {}`,
		strings.Repeat(" ", (2<<20)+1),
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, reply) }))
		c, _ := New(s.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if _, err := c.Query(ctx, "SELECT 1"); err == nil {
			t.Fatal("invalid response accepted")
		}
		cancel()
		s.Close()
	}
}

func TestClientEmptyResult(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"q","columns":[{"name":"n","type":"bigint"}],"stats":{"state":"FINISHED"}}`)
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := c.Query(ctx, "SELECT 1 WHERE false")
	if err != nil || r.Rows == nil || len(r.Rows) != 0 {
		t.Fatal("empty rows must be an empty set", r, err)
	}
}

func TestRetryPolicyRequiresRecordedNone(t *testing.T) {
	for _, policy := range []string{"NONE", "TASK", ""} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"queryId":"q","state":"FINISHED","session":{"systemProperties":{"retry_policy":%q}}}`, policy)
		}))
		c, _ := New(s.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := c.RetryDisabled(ctx, "q")
		if (err == nil) != (policy == "NONE") {
			t.Error(policy, err)
		}
		cancel()
		s.Close()
	}
}

func TestClientDeadlineCancelsWithoutResubmit(t *testing.T) {
	var posts, deletes atomic.Int32
	var s *httptest.Server
	s = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "POST":
			posts.Add(1)
			fmt.Fprintf(w, `{"id":"q","nextUri":%q,"stats":{"state":"RUNNING"}}`, s.URL+"/v1/statement/executing/q/1")
		case "DELETE":
			deletes.Add(1)
			w.WriteHeader(204)
		default:
			<-r.Context().Done()
		}
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	r, err := c.Query(ctx, "INSERT INTO something VALUES (1)")
	if err == nil || !r.CancelAcknowledged || posts.Load() != 1 || deletes.Load() != 1 {
		t.Fatal(r, err, posts.Load(), deletes.Load())
	}
	if _, err = c.Query(context.Background(), "SELECT 1"); err == nil {
		t.Fatal("unbounded context accepted")
	}
}

func TestClientContinuationMismatchCancelsLastSafeURI(t *testing.T) {
	for _, response := range []string{
		`{"id":"another","stats":{"state":"FINISHED"}}`,
		`{"id":"q","nextUri":"http://elsewhere/v1/statement/q"}`,
		`{"id":"q","columns":[{"name":"changed","type":"bigint"}],"stats":{"state":"FINISHED"}}`,
	} {
		var posts, deletes atomic.Int32
		var s *httptest.Server
		s = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case "POST":
				posts.Add(1)
				fmt.Fprintf(w, `{"id":"q","columns":[{"name":"original","type":"bigint"}],"nextUri":%q,"stats":{"state":"RUNNING"}}`, s.URL+"/v1/statement/executing/q/1")
			case "DELETE":
				deletes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				fmt.Fprint(w, response)
			}
		}))
		c, _ := New(s.URL)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		r, err := c.Query(ctx, "SELECT 1")
		cancel()
		s.Close()
		if err == nil || !r.CancelAcknowledged || posts.Load() != 1 || deletes.Load() != 1 {
			t.Fatal(r, err, posts.Load(), deletes.Load())
		}
	}
}

func TestClientDoesNotFollowRedirect(t *testing.T) {
	var reached atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
	}))
	defer target.Close()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer s.Close()
	c, _ := New(s.URL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.Query(ctx, "SELECT 1"); err == nil || reached.Load() != 0 {
		t.Fatal("redirect was not refused", err, reached.Load())
	}
}
