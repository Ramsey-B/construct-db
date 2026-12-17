package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/volumeworld"
)

func testQuery() collectionapi.Query {
	return collectionapi.Query{
		Collections: []collectionapi.CollectionVersion{{Collection: "things", Generation: 7}},
		Generation:  7,
		Plan:        queryspec.Plan{Collection: "things", Output: "left", Mode: "count"},
		Limits:      queryspec.Limits{Rows: 100, Bytes: 1 << 20},
	}
}

func TestRunExactCountAndReplay(t *testing.T) {
	q := testQuery()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token-with-24-bytes" {
			t.Fatal("missing authorization")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/questions":
			_ = json.NewEncoder(w).Encode(collectionapi.QuestionResult{Version: collectionapi.QuestionVersion, Status: "answered", Attempts: 1, Result: &collectionapi.Result{Generation: 7, Complete: true, Count: 42}, ExecutedQueries: []collectionapi.Query{q}})
		case "/v2/collections/things/queries/execute":
			_ = json.NewEncoder(w).Encode(collectionapi.Result{Generation: 7, Complete: true, Count: 42, ExecutedQueries: []collectionapi.Query{q}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c := client{endpoint: server.URL, token: "test-token-with-24-bytes", http: &http.Client{Timeout: time.Second}}
	question := volumeworld.Question{ID: "count", Split: "development-v1", ExpectedCollections: []string{"things"}, Outcome: "exact"}
	got := c.run(context.Background(), question, 0, "How many things?", nil, int64(42))
	if !got.Passed || !got.ReplayPassed || got.Error != "" || got.Count == nil || *got.Count != 42 {
		t.Fatalf("unexpected result: %+v", got)
	}
}

func TestRunFollowUpUsesCountProjection(t *testing.T) {
	q := testQuery()
	q.Plan.Version, q.Plan.Output, q.Plan.Mode = queryspec.JoinTreeV1, "things", "records"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/questions":
			var body map[string]json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&body)
			if len(body["follow_up"]) == 0 || len(body["scope"]) != 0 || len(body["limits"]) != 0 {
				t.Fatal("runner changed autonomous follow-up request shape")
			}
			_ = json.NewEncoder(w).Encode(collectionapi.QuestionResult{Version: collectionapi.QuestionVersion, Status: "answered", Page: &collectionapi.RecordPage{PageComplete: true, Returned: 1, Records: []collectionapi.QueryRecord{{ID: "a", Raw: `{}`}}, Collections: q.Collections, ExecutedQueries: []collectionapi.Query{q}}, ExecutedQueries: []collectionapi.Query{q}})
		case "/v2/collections/things/queries/execute":
			var replay collectionapi.Query
			_ = json.NewDecoder(r.Body).Decode(&replay)
			switch replay.Plan.Mode {
			case "records":
				_ = json.NewEncoder(w).Encode(collectionapi.Result{Generation: 7, Complete: false, Records: []collectionapi.QueryRecord{{ID: "a", Raw: `{}`}}, Collections: q.Collections})
			case "count":
				if len(replay.Plan.GroupBy) != 0 || replay.Plan.SumField != "" {
					t.Fatal("follow-up count projection changed incorrectly")
				}
				_ = json.NewEncoder(w).Encode(collectionapi.Result{Generation: 7, Complete: true, Count: 7})
			default:
				t.Fatalf("unexpected replay mode %q", replay.Plan.Mode)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c := client{endpoint: server.URL, token: "test-token-with-24-bytes", http: &http.Client{Timeout: time.Second}}
	question := volumeworld.Question{ID: "notepad-users-followup", ExpectedCollections: []string{"things"}, Outcome: "oracle_exact"}
	prior := &collectionapi.QuestionFollowUp{DataPolicy: "current", Query: q}
	got := c.run(context.Background(), question, 0, "Which users?", prior, int64(7))
	if !got.Passed || !got.ReplayPassed || got.Count == nil || *got.Count != 7 {
		t.Fatalf("unexpected result: %+v", got)
	}
}

func TestRunUnsupportedOperatorRequiresExplicitAbstention(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(collectionapi.QuestionResult{Version: collectionapi.QuestionVersion, Status: "abstained", Reason: "unsupported_request"})
	}))
	defer server.Close()
	c := client{endpoint: server.URL, token: "test-token-with-24-bytes", http: &http.Client{Timeout: time.Second}}
	question := volumeworld.Question{ID: "cidr", Outcome: "exact_or_unsupported"}
	got := c.run(context.Background(), question, 0, "Which IPs?", nil, nil)
	if !got.Passed || got.ReplayPassed || got.Reason != "unsupported_request" {
		t.Fatalf("unexpected result: %+v", got)
	}
}

func TestRunCrossSourceAggregateReplaysEveryReturnedQuery(t *testing.T) {
	left, right := testQuery(), testQuery()
	left.Collections = []collectionapi.CollectionVersion{{Collection: "alerts_a", Generation: 2}}
	left.Generation, left.Plan.Collection = 2, "alerts_a"
	left.Plan.Predicates = []queryspec.Predicate{{Side: "alerts_a", Field: "severity-a", Op: "eq", Value: json.RawMessage(`"high"`)}}
	right.Collections = []collectionapi.CollectionVersion{{Collection: "alerts_b", Generation: 3}}
	right.Generation, right.Plan.Collection = 3, "alerts_b"
	right.Plan.Predicates = []queryspec.Predicate{{Side: "alerts_b", Field: "severity-b", Op: "eq", Value: json.RawMessage(`"high"`)}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/questions":
			_ = json.NewEncoder(w).Encode(collectionapi.QuestionResult{Version: collectionapi.QuestionVersion, Status: "answered", Result: &collectionapi.Result{Complete: true, Count: 7}, ExecutedQueries: []collectionapi.Query{left, right}, Combination: &collectionapi.QuestionCombination{Operator: "sum_counts", QueryCount: 2}})
		case "/v2/collections/alerts_a/queries/execute":
			_ = json.NewEncoder(w).Encode(collectionapi.Result{Complete: true, Count: 3})
		case "/v2/collections/alerts_b/queries/execute":
			_ = json.NewEncoder(w).Encode(collectionapi.Result{Complete: true, Count: 4})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c := client{endpoint: server.URL, token: "test-token-with-24-bytes", http: &http.Client{Timeout: time.Second}}
	question := volumeworld.Question{ID: "high-severity-alerts", ExpectedCollections: []string{"alerts_a", "alerts_b"}, Outcome: "exact"}
	got := c.run(context.Background(), question, 0, "Count high alerts across every source.", nil, int64(7))
	if !got.Passed || !got.ReplayPassed || len(got.ExecutedQueries) != 2 || got.Count == nil || *got.Count != 7 {
		t.Fatalf("unexpected result: %+v", got)
	}
}

func TestExpectedScopeRejectsUnrelatedCollection(t *testing.T) {
	if expectedScope([]string{"devices", "users"}, []string{"devices"}) != nil {
		t.Fatal("valid subset rejected")
	}
	if expectedScope([]string{"devices"}, []string{"unrelated"}) == nil {
		t.Fatal("unrelated collection accepted")
	}
}
