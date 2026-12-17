package trinoapplication

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Only inference is scripted. The production question orchestrator reads real
// published metadata and executes against the separately built HTTP application.
// Mutations are injected after the orchestrator's final compatibility check, so
// this is a deterministic publication race, not a timing-dependent sleep test.
type questionHTTPPorts struct {
	collectionapi.Records // Any unexpected record-port use fails the test.
	f                     fixture
	beforeExecute         func()
	executions, conflicts int
	readGenerations       []int64
}

func (p *questionHTTPPorts) Schema(ctx context.Context, c jsonprofile.Collection, after []collectionapi.After) (collectionapi.Schema, error) {
	f := p.f
	f.ctx = ctx
	var out collectionapi.Schema
	err := json.Unmarshal(f.expect(c.CollectionID, "POST", "/schema", map[string]any{"after": after}, "", 200), &out)
	p.readGenerations = append(p.readGenerations, out.Generation)
	return out, err
}

func (p *questionHTTPPorts) Fields(ctx context.Context, c jsonprofile.Collection, search collectionapi.FieldSearch) (collectionapi.FieldPage, error) {
	f := p.f
	f.ctx = ctx
	var out collectionapi.FieldPage
	err := json.Unmarshal(f.expect(c.CollectionID, "POST", "/fields/search", search, "", 200), &out)
	return out, err
}

func (p *questionHTTPPorts) Execute(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.Result, error) {
	p.executions++
	if p.executions == 1 {
		p.beforeExecute()
	}
	f := p.f
	f.ctx = ctx
	status, wire := f.call(c.CollectionID, "POST", "/queries/execute", q, "")
	var out collectionapi.Result
	if status == 200 {
		err := json.Unmarshal(wire, &out)
		return out, err
	}
	var failure struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(wire, &failure) == nil && status == 409 && failure.Error == "conflict" {
		p.conflicts++
		return out, collectionapi.ErrConflict
	}
	return out, fmt.Errorf("unexpected application response %d: %s", status, wire)
}

type scriptedQuestion func(context.Context, string, []byte, map[string]any) ([]byte, error)

func (p scriptedQuestion) ProposeStructured(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
	return p(ctx, instructions, body, schema)
}

func TestApplicationQuestionPublicationRace(t *testing.T) {
	for _, changedType := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed_type_%t", changedType), func(t *testing.T) {
			f := applicationFixture(t)
			col := fmt.Sprintf("%s_replan_%t", f.prefix, changedType)
			records := map[string]string{"r1": `{"cost":7}`}
			old, ids := f.schema(col, []collectionapi.After{f.write(col, "r1", records["r1"])}, records)
			ports := &questionHTTPPorts{f: f}
			var current collectionapi.Schema
			ports.beforeExecute = func() {
				records["r1"] = `{"cost":9}`
				if changedType {
					records["r1"] = `{"cost":"nine"}`
				}
				after := f.write(col, "r1", records["r1"])
				current, _ = f.schema(col, []collectionapi.After{after}, records)
				if current.Generation <= old.Generation {
					t.Fatal("publication did not advance")
				}
			}
			calls := 0
			provider := scriptedQuestion(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				calls++
				return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{
					"status": "query", "plan": queryspec.Plan{Collection: col, Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: ids[`$["cost"]`], Op: "not_null"}}},
				}})
			})
			s, err := collectionapi.NewWithOptions(ports, ports, ports, func(*http.Request) (string, error) { return f.tenant, nil }, collectionapi.Options{Planner: provider})
			if err != nil {
				t.Fatal(err)
			}
			body, _ := json.Marshal(collectionapi.QuestionRequest{Question: "How many records have a non-null cost?", Scope: []collectionapi.QuestionScope{{Collection: col}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}})
			request := httptest.NewRequest("POST", "/v2/questions", strings.NewReader(string(body))).WithContext(f.ctx)
			response := httptest.NewRecorder()
			before := f.remoteReads()
			s.ServeHTTP(response, request)
			var out collectionapi.QuestionResult
			wantCalls := 1
			if changedType {
				wantCalls = 2
			}
			if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &out) != nil || out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != 1 || out.Result.Generation != current.Generation || out.Attempts != wantCalls || calls != wantCalls || ports.executions != 2 || ports.conflicts != 1 {
				t.Fatalf("response=%d %s calls=%d executions=%d conflicts=%d generations=%v", response.Code, response.Body.String(), calls, ports.executions, ports.conflicts, ports.readGenerations)
			}
			if os.Getenv("TRINO_APPLICATION_EXPECT_QUERY_EXECUTOR") == "trino" && !hasNewRemoteRead(before, f.remoteReads()) {
				t.Fatal("question bypassed selected Trino executor")
			}
			t.Logf("real publication conflict recovered: model calls=%d, execution attempts=%d, generation=%d -> %d", calls, ports.executions, old.Generation, current.Generation)
		})
	}
}
