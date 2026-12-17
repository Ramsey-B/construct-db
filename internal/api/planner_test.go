package api

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/planner"
	"jsonstorage/internal/records"
)

type testPlanner func(context.Context, planner.Context) ([]byte, error)

func (p testPlanner) Propose(ctx context.Context, in planner.Context) ([]byte, error) {
	return p(ctx, in)
}

func TestPlannerHTTPContract(t *testing.T) {
	s, err := records.Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Write(context.Background(), "t", []records.Input{{RecordID: "r", Data: json.RawMessage(`{"n":1}`)}}, false, ""); err != nil {
		t.Fatal(err)
	}
	call := func(handler *Server, path, body string, status int) map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
		if w.Code != status {
			t.Fatalf("%d != %d: %s", w.Code, status, w.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	defaultServer := New(s)
	out := call(defaultServer, "/v1/queries/plan", `{"tenant_id":"t","question":"how many records"}`, 503)
	if out["error"].(map[string]any)["code"] != "planner_unavailable" {
		t.Fatal(out)
	}
	call(defaultServer, "/v1/queries/plan", `{"tenant_id":"t","question":""}`, 400)
	call(defaultServer, "/v1/queries/plan", `{"tenant_id":"t","question":"count","sql":"select 1"}`, 400)
	call(defaultServer, "/v1/queries/plan", `{"tenant_id":"t","question":"count records","require_aggregate":false}`, 400)
	server := NewWithPlanner(s, testPlanner(func(ctx context.Context, in planner.Context) ([]byte, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("missing provider deadline")
		}
		return []byte(`{"status":"proposed","query":{"aggregate":{"op":"record_count"}}}`), nil
	}))
	out = call(server, "/v1/queries/plan", `{"tenant_id":"t","question":"how many records","limits":{"max_rows":7}}`, 200)
	if out["status"] != "planned" || out["count"] != nil {
		t.Fatal("plan executed", out)
	}
	v := out["validation"].(map[string]any)
	p := v["plan"].(map[string]any)
	if p["tenant_id"] != "t" || p["limits"].(map[string]any)["max_rows"] != float64(7) {
		t.Fatal(p)
	}
	raw, _ := json.Marshal(p)
	answer := call(server, "/v1/queries/execute", string(raw), 200)
	if answer["count"] != float64(1) {
		t.Fatal(answer)
	}
	server = NewWithPlanner(s, testPlanner(func(context.Context, planner.Context) ([]byte, error) {
		return []byte(`{"status":"abstained","reason":"ambiguous_request","clarification":"Which field?"}`), nil
	}))
	out = call(server, "/v1/queries/plan", `{"tenant_id":"t","question":"count active"}`, 200)
	if out["status"] != "abstained" || out["validation"] != nil {
		t.Fatal(out)
	}
	for _, tc := range []struct {
		question, reason string
		numeric          bool
	}{
		{"How many records?", "result_domain_mismatch", false},
		{"How many records have n greater than 0.123456789123456782?", "ungrounded_number", true},
	} {
		server = NewWithPlanner(s, testPlanner(func(_ context.Context, in planner.Context) ([]byte, error) {
			q := planner.Query{Records: true}
			if tc.numeric {
				for _, field := range in.Fields {
					if field.Path == `$["n"]` {
						q = planner.Query{Aggregate: &records.Aggregate{Op: "record_count"}, Where: &records.Predicate{FieldID: field.FieldID, Op: "gt", Value: json.RawMessage(`0.12345678912345678`)}}
					}
				}
			}
			return json.Marshal(planner.Proposal{Status: "proposed", Query: &q})
		}))
		raw, _ := json.Marshal(planner.Request{TenantID: "t", Question: tc.question})
		out = call(server, "/v1/queries/plan", string(raw), 200)
		if out["status"] != "abstained" || out["reason"] != tc.reason || out["validation"] != nil || out["context"].(map[string]any)["require_aggregate"] != true {
			t.Fatal(out)
		}
	}
}
