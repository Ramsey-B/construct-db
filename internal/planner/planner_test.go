package planner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/records"
)

type providerFunc func(context.Context, Context) ([]byte, error)

func (f providerFunc) Propose(ctx context.Context, in Context) ([]byte, error) { return f(ctx, in) }
func fixture(t *testing.T) *records.Store {
	t.Helper()
	s, err := records.Open(filepath.Join(t.TempDir(), "catalog.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	write(t, s, "a", `{"groups":[{"name":"Finance","role":"User","n":0.123456789123456781},{"name":"Other","role":"Admin","n":0.123456789123456782}]}`)
	write(t, s, "b", `{"groups":[{"name":"Finance","role":"Admin","n":0.123456789123456782}]}`)
	return s
}
func write(t *testing.T, s *records.Store, id, raw string) {
	t.Helper()
	if _, err := s.Write(context.Background(), "tenant", []records.Input{{RecordID: id, Data: json.RawMessage(raw)}}, false, ""); err != nil {
		t.Fatal(err)
	}
}
func ids(in Context) map[string]string {
	out := map[string]string{}
	for _, f := range in.Fields {
		out[f.Path] = f.FieldID
	}
	return out
}
func encoded(p Proposal) []byte    { raw, _ := json.Marshal(p); return raw }
func queryProposal(q Query) []byte { return encoded(Proposal{Status: "proposed", Query: &q}) }
func pair(in Context, independent bool) Query {
	f := ids(in)
	array := f[`$["groups"]`]
	name := &records.Predicate{FieldID: f[`$["groups"][*]["name"]`], Op: "eq", Value: json.RawMessage(`"Finance"`)}
	role := &records.Predicate{FieldID: f[`$["groups"][*]["role"]`], Op: "eq", Value: json.RawMessage(`"Admin"`)}
	q := Query{Aggregate: &records.Aggregate{Op: "record_count"}, Where: &records.Predicate{ArrayAny: &records.ArrayPredicate{ArrayFieldID: array, Where: &records.Predicate{And: []*records.Predicate{name, role}}}}}
	if independent {
		q.Where = &records.Predicate{And: []*records.Predicate{{ArrayAny: &records.ArrayPredicate{ArrayFieldID: array, Where: name}}, {ArrayAny: &records.ArrayPredicate{ArrayFieldID: array, Where: role}}}}
	}
	return q
}
func request() Request { return Request{TenantID: "tenant", Question: "groups name role"} }
func code(t *testing.T, err error, want string) {
	t.Helper()
	var e *records.Error
	if !errors.As(err, &e) || e.Code != want {
		t.Fatalf("%v != %s", err, want)
	}
}

func TestPlannerValidatedBoundaryAndNoExecution(t *testing.T) {
	s := fixture(t)
	if err := s.ConfigureOptimizer(records.OptimizerConfig{Enabled: true, MinQueries: 1}); err != nil {
		t.Fatal(err)
	}
	service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
		raw, _ := json.Marshal(in)
		for _, secret := range []string{"Finance", "Admin", "tenant", "0.123456789"} {
			if strings.Contains(string(raw), secret) {
				t.Fatal("raw data/identity leaked", string(raw))
			}
		}
		return queryProposal(pair(in, false)), nil
	}))
	out, err := service.Plan(context.Background(), request())
	if err != nil || out.Status != "planned" || out.Validation == nil {
		t.Fatal(out, err)
	}
	if out.Validation.Plan.TenantID != "tenant" || out.Validation.Plan.SnapshotID == "" || out.Validation.Plan.Limits.MaxRows != 100 {
		t.Fatal(out)
	}
	status, err := s.Status(context.Background())
	if err != nil || status.Optimizer.Queries != 0 {
		t.Fatal("planning executed/trained", status, err)
	}
	answer, err := s.ExecuteQuery(context.Background(), out.Validation.Plan)
	if err != nil || answer.Count == nil || *answer.Count != 1 {
		t.Fatal(answer, err)
	}
}

func TestPlannerRejectsUntrustedProposals(t *testing.T) {
	s := fixture(t)
	for _, raw := range []string{
		`{"status":"proposed","query":{"records":true,"tenant_id":"other"}}`,
		`{"status":"proposed","query":{"records":true},"limits":{"max_rows":1000}}`,
		`{"status":"proposed","query":{"records":true,"scope":{}}}`,
		`{"status":"proposed","query":{"sql":"select * from heads"}}`,
		`{"status":"proposed","status":"abstained","query":{"records":true}}`,
		`{"status":"proposed","query":{}}`, `{"status":"proposed","query":{"records":true,"aggregate":{"op":"record_count"}}}`,
		`{"status":"abstained","reason":"ambiguous_request","query":{"records":true}}`,
		`{"status":"abstained","reason":"invented"}`, "```json\n{}\n```", `{} {}`,
		strings.Repeat(" ", MaxProposalBytes+1),
	} {
		service := New(s, providerFunc(func(context.Context, Context) ([]byte, error) { return []byte(raw), nil }))
		out, err := service.Plan(context.Background(), request())
		if err != nil || out.Reason != "invalid_proposal" || out.Validation != nil {
			t.Fatal(raw, out, err)
		}
	}
	for _, op := range []string{"unknown-id", "wrong-array", "unsafe-number"} {
		service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
			f := ids(in)
			q := pair(in, false)
			switch op {
			case "unknown-id":
				q.Where.Not = &records.Predicate{FieldID: "hidden", Op: "exists"}
			case "wrong-array":
				q.Where = &records.Predicate{FieldID: f[`$["groups"][*]["role"]`], Op: "eq", Value: json.RawMessage(`"Admin"`)}
			case "unsafe-number":
				q.Where.ArrayAny.Where = &records.Predicate{FieldID: f[`$["groups"][*]["n"]`], Op: "eq", Value: json.RawMessage(`1e100`)}
			}
			return queryProposal(q), nil
		}))
		out, err := service.Plan(context.Background(), request())
		if err != nil || out.Status != "abstained" || out.Validation != nil {
			t.Fatal(op, out, err)
		}
	}
}

func TestPlannerAmbiguitySnapshotAndAuthority(t *testing.T) {
	s := fixture(t)
	service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) { return queryProposal(pair(in, false)), nil }))
	// A structurally unrelated schema reuses the path; silently merging meanings
	// is forbidden for generated plans, although explicit plans retain that option.
	write(t, s, "unrelated", `{"groups":[{"name":"Finance","role":"Admin"}],"policy":{"enabled":true},"extra":[1,2]}`)
	out, err := service.Plan(context.Background(), request())
	if err != nil || out.Reason != "ambiguous_request" {
		t.Fatal(out, err)
	}
	var cohort string
	for _, f := range out.Context.Fields {
		if f.Path == `$["groups"][*]["n"]` {
			cohort = f.CohortID
		}
	}
	req := request()
	req.Scope.CohortIDs = []string{cohort}
	service = New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
		filtered := in
		filtered.Fields = nil
		for _, f := range in.Fields {
			if f.CohortID == cohort {
				filtered.Fields = append(filtered.Fields, f)
			}
		}
		return queryProposal(pair(filtered, false)), nil
	}))
	out, err = service.Plan(context.Background(), req)
	if err != nil || out.Status != "planned" {
		t.Fatal(out, err)
	}
	service = New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
		write(t, s, "new", `{"x":1}`)
		return queryProposal(pair(in, false)), nil
	}))
	_, err = service.Plan(context.Background(), request())
	code(t, err, "stale_snapshot")
	// Mutating an in-process provider's copied context must not mutate the gate.
	service = New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
		in.Fields[0].FieldID = "forged"
		in.Scope.CohortIDs[0] = "other"
		return queryProposal(Query{Where: &records.Predicate{FieldID: "forged", Op: "exists"}, Aggregate: &records.Aggregate{Op: "record_count"}}), nil
	}))
	out, err = service.Plan(context.Background(), req)
	if err != nil || out.Reason != "unknown_candidate" || req.Scope.CohortIDs[0] != cohort {
		t.Fatal(out, err)
	}
}

func TestPlannerAdmissionCancellationAndUnavailable(t *testing.T) {
	s := fixture(t)
	_, err := New(s, nil).Plan(context.Background(), request())
	code(t, err, "planner_unavailable")
	bad := request()
	bad.Question = " "
	_, err = New(s, nil).Plan(context.Background(), bad)
	code(t, err, "invalid_request")
	started := make(chan struct{})
	release := make(chan struct{})
	service := New(s, providerFunc(func(ctx context.Context, _ Context) ([]byte, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("secret provider detail")
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := service.Plan(ctx, request()); done <- err }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not start")
	}
	_, err = service.Plan(context.Background(), request())
	code(t, err, "server_busy")
	// Inference must not hold the database gate.
	pingCtx, pingCancel := context.WithTimeout(context.Background(), time.Second)
	defer pingCancel()
	if err = s.Ping(pingCtx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err = <-done; err != context.Canceled {
		t.Fatal(err)
	}
	service = New(s, providerFunc(func(context.Context, Context) ([]byte, error) { return nil, fmt.Errorf("secret provider detail") }))
	_, err = service.Plan(context.Background(), request())
	code(t, err, "planner_unavailable")
	if strings.Contains(err.Error(), "secret") {
		t.Fatal(err)
	}
}

func TestPlannerContextBounds(t *testing.T) {
	parent := records.Field{FieldID: "parent", CohortID: "c", Path: `$["groups"]`, Types: map[string]int64{"array": 1}}
	cat := records.Catalog{Complete: true, Fields: []records.Field{}}
	for i := 0; i < 150; i++ {
		cat.Fields = append(cat.Fields, records.Field{FieldID: fmt.Sprint(i), CohortID: "c", Path: strings.Repeat("x", 1800), ParentArrayID: "parent", ArrayDepth: 1, Types: map[string]int64{"number": 1}})
	}
	cat.Fields = append(cat.Fields, parent)
	in, err := makeContext(request(), cat)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(in)
	if len(raw) > MaxContextBytes || len(in.Fields) > MaxCandidates || !in.Truncated {
		t.Fatal(len(raw), len(in.Fields), in.Truncated)
	}
	seen := map[string]bool{}
	for _, f := range in.Fields {
		seen[f.FieldID] = true
	}
	for _, f := range in.Fields {
		if f.ParentArrayID != "" && !seen[f.ParentArrayID] {
			t.Fatal("lost ancestry")
		}
	}
}

func TestPlannerEvaluationHarness(t *testing.T) {
	s := fixture(t)
	service := New(s, providerFunc(func(_ context.Context, in Context) ([]byte, error) {
		if strings.Contains(in.Question, "ambiguous") {
			return encoded(Proposal{Status: "abstained", Reason: "ambiguous_request", Clarification: "Which role field?"}), nil
		}
		return queryProposal(pair(in, strings.Contains(in.Question, "independent"))), nil
	}))
	cat, err := s.SearchFields(context.Background(), records.CatalogRequest{TenantID: "tenant", Query: "groups name role"})
	if err != nil {
		t.Fatal(err)
	}
	in, err := makeContext(request(), cat)
	if err != nil {
		t.Fatal(err)
	}
	same, independent := pair(in, false), pair(in, true)
	one, two := int64(1), int64(2)
	cases := []EvaluationCase{
		{ID: "same-element", Request: request(), Expected: &same, ExpectedCount: &one},
		{ID: "independent-elements", Request: Request{TenantID: "tenant", Question: "groups name role independent"}, Expected: &independent, ExpectedCount: &two},
		{ID: "ambiguous", Request: Request{TenantID: "tenant", Question: "groups role ambiguous"}, Abstention: "ambiguous_request"},
		// A wrong grouping is a failure even if the provider's plan is valid.
		{ID: "wrong-scope-negative-control", Request: request(), Expected: &independent, ExpectedCount: &two},
	}
	report, err := Evaluate(context.Background(), service, "scripted-fixture-not-a-model", cases)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range report.Cases {
		switch r.ID {
		case "same-element", "independent-elements":
			if !r.QueryMatch || !r.CountMatch || r.ActualCount == nil {
				t.Fatal(r)
			}
		case "ambiguous":
			if !r.AbstentionMatch || r.Reason != "ambiguous_request" || r.ActualCount != nil {
				t.Fatal(r)
			}
		case "wrong-scope-negative-control":
			if r.QueryMatch || r.CountMatch {
				t.Fatal(r)
			}
		}
	}
	raw, _ := json.Marshal(report)
	t.Log(string(raw))
}
