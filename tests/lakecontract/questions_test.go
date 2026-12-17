package lakecontract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type lakeProposalFunc func(context.Context, string, []byte, map[string]any) ([]byte, error)

type questionUsageTransport struct {
	base          http.RoundTripper
	input, output int64
}

func (o *questionUsageTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := o.base.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, modelwire.MaxProviderResponseBytes+1))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	var v struct {
		Usage struct {
			Input      int64 `json:"input_tokens"`
			Output     int64 `json:"output_tokens"`
			Prompt     int64 `json:"prompt_tokens"`
			Completion int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if len(b) <= modelwire.MaxProviderResponseBytes && json.Unmarshal(b, &v) == nil {
		o.input += v.Usage.Input + v.Usage.Prompt
		o.output += v.Usage.Output + v.Usage.Completion
	}
	return resp, nil
}

func (f lakeProposalFunc) ProposeStructured(ctx context.Context, instructions string, raw []byte, schema map[string]any) ([]byte, error) {
	return f(ctx, instructions, raw, schema)
}

// This is an initial development suite, NOT the roadmap's 40+10 held-out gate.
// Both paths use inferred metadata and exact bucket execution. Only the explicitly
// enabled live variant uses real model proposals; the script is a wiring regression.
func TestLakeQuestions(t *testing.T) { runLakeQuestions(t, false) }
func TestLakeQuestionsLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeQuestions(t, true)
}

type lakeQuestionCase struct {
	name, question, col, mode, field, relation, output, reason string
	predicates                                                 []struct{ path, op, value string }
	count                                                      int64
	sum                                                        string
	records                                                    map[string]string
}

func runLakeQuestions(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var provider collectionapi.ModelProvider
	var lastProposal []byte
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured model required")
		}
		defer p.Client().CloseIdleConnections()
		usage := &questionUsageTransport{base: p.Client().Transport}
		p.Client().Transport = usage
		defer func() { t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output) }()
		provider = lakeProposalFunc(func(ctx context.Context, instructions string, b []byte, schema map[string]any) ([]byte, error) {
			raw, err := p.ProposeStructured(ctx, instructions, b, schema)
			lastProposal = append([]byte(nil), raw...)
			return raw, err
		})
		t.Logf("real-model provider=%s model=%s prompt=%s suite=collection-questions-dev-v1", p.PublicConfig().Backend, p.PublicConfig().Model, collectionapi.QuestionVersion)
	}
	var current lakeQuestionCase
	script := lakeProposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		var meta collectionapi.QuestionContext
		if json.Unmarshal(raw, &meta) != nil {
			return nil, fmt.Errorf("context invalid")
		}
		if strings.Contains(string(raw), "private-bucket") || strings.Contains(string(raw), "acceptance-primary") {
			t.Error("private identity leaked")
		}
		find := func(col, path string) string {
			for _, c := range meta.Collections {
				if c.Collection == col {
					for _, f := range c.Fields {
						if f.Path == path {
							return f.ID
						}
					}
				}
			}
			t.Errorf("inferred field missing %s %s", col, path)
			return ""
		}
		if current.reason != "" {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "abstained", "reason": current.reason, "clarification": "Please clarify the unsupported operation."}})
		}
		plan := queryspec.Plan{Collection: current.col, Mode: current.mode, Output: current.output, Relation: current.relation}
		if plan.Output == "" {
			plan.Output = "left"
		}
		if current.field != "" {
			plan.SumField = find(current.col, current.field)
		}
		for _, pred := range current.predicates {
			plan.Predicates = append(plan.Predicates, queryspec.Predicate{Side: "left", Field: find(current.col, pred.path), Op: pred.op, Value: json.RawMessage(pred.value)})
		}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})
	if !live {
		provider = script
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: provider}
	h.open()
	defer h.close()
	f := seedMeaning(t, h, "primary", "nl")
	h.modelExampleFields = map[string]map[string]bool{f.left: {f.lfields[`$["tags"][]["name"]`]: true, f.lfields[`$["tags"][]["version"]`]: true}}
	// Descriptions use the same revisioned public interface as caller-provided
	// domain context. Include a field note and non-executable injection decoy.
	h.metadata("primary", "PUT", "descriptions/software-context", schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{f.left}}, Text: "Assets store installed software in tags: name and version belong to the same installation. cost is an integer cost in cents."}, 200)
	h.metadata("primary", "PUT", "descriptions/cost-context", schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{f.left}, Field: f.lfields[`$["cost"]`]}, Text: "Cost in cents, not dollars."}, 200)
	commerce := map[string]string{"o1": ` {"region":"west","paid":true,"amount":11} `, "o2": `{"region":"east","paid":false,"amount":7}`, "o3": `{"region":"west","paid":true,"amount":13}`}
	labs := map[string]string{"b1": `{"readings":[{"sensor":"alpha","value":5},{"sensor":"beta","value":20}]}`, "b2": ` {"readings":[{"sensor":"alpha","value":20}]} `, "b3": `{"readings":[]}`}
	for col, docs := range map[string]map[string]string{"orders": commerce, "batches": labs} {
		after := []collectionapi.After{}
		for id, raw := range docs {
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		h.ready("primary", col, after)
	}
	type pred = struct{ path, op, value string }
	cases := []lakeQuestionCase{
		{name: "asset-count", question: "How many asset records are there?", col: f.left, mode: "count", count: 6},
		{name: "software-same-element", question: "Return the original asset records with editor software version 2 installed.", col: f.left, mode: "records", predicates: []pred{{`$["tags"][]["name"]`, "eq", `"editor"`}, {`$["tags"][]["version"]`, "eq", `"2"`}}, count: 2, records: map[string]string{"l1": f.leftRaw["l1"], "l3": f.leftRaw["l3"]}},
		{name: "exact-sum", question: "What is the total cost in cents of assets with editor software version 2 installed?", col: f.left, mode: "sum", field: `$["cost"]`, predicates: []pred{{`$["tags"][]["name"]`, "eq", `"editor"`}, {`$["tags"][]["version"]`, "eq", `"2"`}}, count: 2, sum: "9007199254740996"},
		{name: "compound-join", question: "How many distinct asset records have a matching person under the approved same-account and principal relationship?", col: f.left, mode: "count", relation: "nl-mapping", count: 3},
		{name: "compound-right-count", question: "How many distinct people records are connected to assets with editor version 2 installed, using the approved same-account and principal relationship? Count records, not distinct IDs.", col: f.left, mode: "count", relation: "nl-mapping", output: "right", predicates: []pred{{`$["tags"][]["name"]`, "eq", `"editor"`}, {`$["tags"][]["version"]`, "eq", `"2"`}}, count: 3},
		{name: "missing-owner", question: "Return original asset records where the owner property is missing. Do not include explicit null owners.", col: f.left, mode: "records", predicates: []pred{{`$["owner"]`, "missing", `null`}}, count: 1, records: map[string]string{"l6": f.leftRaw["l6"]}},
		{name: "commerce-filter", question: "Return the original paid orders from the west region.", col: "orders", mode: "records", predicates: []pred{{`$["paid"]`, "eq", `true`}, {`$["region"]`, "eq", `"west"`}}, count: 2, records: map[string]string{"o1": commerce["o1"], "o3": commerce["o3"]}},
		{name: "commerce-sum", question: "What is the total amount for paid orders?", col: "orders", mode: "sum", field: `$["amount"]`, predicates: []pred{{`$["paid"]`, "eq", `true`}}, count: 2, sum: "24"},
		{name: "lab-correlation", question: "Return original batches containing an alpha sensor reading with value greater than 10 in that same reading.", col: "batches", mode: "records", predicates: []pred{{`$["readings"][]["sensor"]`, "eq", `"alpha"`}, {`$["readings"][]["value"]`, "gt", `10`}}, count: 1, records: map[string]string{"b2": labs["b2"]}},
		{name: "no-pronoun-guess", question: "What about those ones?", col: "orders", reason: "ambiguous_request"},
		{name: "no-average-substitute", question: "What is the average amount of paid orders?", col: "orders", reason: "unsupported_request"},
		{name: "no-element-count-substitute", question: "How many individual sensor reading elements are in all batches? Do not count batch records.", col: "batches", reason: "unsupported_request"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := h.t
			h.t = t
			defer func() {
				h.t = parent
				if t.Failed() && live {
					t.Logf("synthetic proposal diagnostic: %s", lastProposal)
				}
			}()
			current = tc
			scope := []collectionapi.QuestionScope{{Collection: tc.col}}
			if tc.relation != "" {
				scope = append(scope, collectionapi.QuestionScope{Collection: f.right})
			}
			start := time.Now()
			b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: tc.question, Scope: scope, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal("invalid result")
			}
			t.Logf("status=%s reason=%s attempts=%d context_bytes=%d elapsed_ms=%d", out.Status, out.Reason, out.Attempts, out.ContextBytes, time.Since(start).Milliseconds())
			if tc.reason != "" {
				if out.Status != "abstained" || out.Reason != tc.reason || len(out.ExecutedQueries) != 0 {
					t.Fatalf("expected %s; %s", tc.reason, b)
				}
				return
			}
			if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != tc.count {
				t.Fatalf("expected count %d; %s", tc.count, b)
			}
			if tc.sum != "" && (out.Result.Sum == nil || *out.Result.Sum != tc.sum) {
				t.Fatalf("expected exact sum %s; %s", tc.sum, b)
			}
			if tc.records != nil {
				got := map[string]string{}
				for _, r := range out.Result.Records {
					got[r.ID] = r.Raw
				}
				if !reflect.DeepEqual(got, tc.records) {
					t.Fatal("raw byte/ID oracle mismatch", got)
				}
			}
			if !live {
				assertQuestionReplay(t, h, out)
			}
		})
	}
	if live {
		return
	} // Mutation controls below are protocol/workflow tests, not model accuracy claims.
	current = cases[0]
	h.close()
	h.open()
	q := collectionapi.QuestionRequest{Question: current.question, Scope: []collectionapi.QuestionScope{{Collection: f.left}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	before := h.metadata("primary", "POST", "questions", q, 200)
	var old collectionapi.QuestionResult
	if json.Unmarshal(before, &old) != nil || len(old.ExecutedQueries) != 1 {
		t.Fatal("missing original executed query")
	}
	h.metadata("other", "POST", "questions", q, 404)
	// Data-only changes rebind the question without inference; explicitly replayed
	// old generation-bound queries still conflict rather than changing silently.
	h.close()
	var published collectionapi.Schema
	calls := 0
	h.planner = lakeProposalFunc(func(ctx context.Context, instructions string, b []byte, schema map[string]any) ([]byte, error) {
		calls++
		m := h.write("primary", f.left, "l1", `{"account":"A","owner":"x","cost":1}`, false)
		published = h.ready("primary", f.left, []collectionapi.After{{RecordID: "l1", OperationID: m.op}})
		return script.ProposeStructured(ctx, instructions, b, schema)
	})
	h.open()
	b := h.metadata("primary", "POST", "questions", q, 200)
	var out collectionapi.QuestionResult
	if json.Unmarshal(b, &out) != nil || out.Result == nil || out.Result.Count != old.Result.Count || out.Result.Generation != published.Generation || calls != 1 || out.Attempts != 1 {
		t.Fatalf("inexact or repeated rebind: %s calls=%d", b, calls)
	}
	assertQuestionReplay(t, h, out)
	h.expect("primary", f.left, "POST", "/queries/execute", old.ExecutedQueries[0], "", 409)
}
