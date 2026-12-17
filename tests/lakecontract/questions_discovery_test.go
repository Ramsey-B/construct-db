package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeQuestionDiscovery(t *testing.T) { runLakeQuestionDiscovery(t, false, false) }
func TestLakeQuestionDiscoveryLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeQuestionDiscovery(t, true, false)
}

func TestLakeQuestionDiscoveryHandoff(t *testing.T) { runLakeQuestionDiscovery(t, false, true) }
func TestLakeQuestionDiscoveryHandoffLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeQuestionDiscovery(t, true, true)
}

// New discovery development probes; expected data is independent of which search
// terms or equivalent plan the model chooses. Not the broad held-out growth gate.
func runLakeQuestionDiscovery(t *testing.T, live, handoff bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var current string
	var plan queryspec.Plan
	step, calls := 0, 0
	var provider collectionapi.ModelProvider
	var usage *questionUsageTransport
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured model required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &questionUsageTransport{base: p.Client().Transport}
		p.Client().Transport = usage
		defer func() { t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output) }()
		t.Logf("provider=%s model=%s discovery=collection-discovery-v1", p.PublicConfig().Backend, p.PublicConfig().Model)
		provider = p
	}
	script := lakeProposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		var in struct {
			Version       string                         `json:"version"`
			QueryMetadata *collectionapi.QuestionContext `json:"query_metadata"`
		}
		json.Unmarshal(body, &in)
		if in.Version == collectionapi.QuestionVersion {
			if current == "missing-predicate" {
				return json.Marshal(map[string]any{"version": in.Version, "decision": map[string]any{"status": "abstained", "reason": "insufficient_context", "clarification": "The selected collection has no inferred absentTelemetryCode field."}})
			}
			return json.Marshal(map[string]any{"version": in.Version, "decision": map[string]any{"status": "query", "plan": plan}})
		}
		step++
		teamsAvailable := false
		if in.QueryMetadata != nil {
			for _, col := range in.QueryMetadata.Collections {
				teamsAvailable = teamsAvailable || col.Collection == "teams"
			}
		}
		var decision map[string]any
		switch {
		case current == "exhaustive":
			decision = map[string]any{"action": "abstained", "reason": "insufficient_context", "clarification": "Specify the collections; published catalog search is not exhaustive."}
		case current == "ambiguous" && step > 1:
			decision = map[string]any{"action": "abstained", "reason": "ambiguous_request", "clarification": "Several collections contain quantity. Which collection do you mean?"}
		case current == "missing" && step > 1:
			decision = map[string]any{"action": "abstained", "reason": "insufficient_context", "clarification": "No published candidate was found. Specify a collection or wait for its schema."}
		case current == "missing-predicate" && step > 1 && in.QueryMetadata != nil:
			decision = map[string]any{"action": "abstained", "reason": "insufficient_context", "clarification": "The selected collection has no inferred absentTelemetryCode field."}
		case step == 1:
			text := ""
			field := ""
			if current == "join" || current == "branch" || current == "missing-predicate" {
				text = "assets"
			}
			if current == "named-zero" {
				text = "opaque-q7"
			}
			if current == "ambiguous" {
				field = "quantity"
			}
			if current == "opaque" {
				field = "parcelTag"
			}
			if current == "missing" {
				field = "absentTelemetryCode"
			}
			decision = map[string]any{"action": "search", "search": schemacatalog.CollectionSearch{Limit: 20, Text: text, FieldText: field}}
		case step == 2 && (current == "join" || current == "branch") && !teamsAvailable:
			decision = map[string]any{"action": "inspect", "collection": "people"}
		default:
			cols := []string{"opaque-q7"}
			if current == "join" {
				cols = []string{"assets", "people", "teams"}
			}
			if current == "branch" {
				cols = []string{"assets", "people", "teams", "departments"}
			}
			if current == "missing-predicate" {
				cols = []string{"assets"}
			}
			decision = map[string]any{"action": "select", "collections": cols}
			if in.QueryMetadata == nil {
				t.Errorf("scripted query must fit combined metadata: case=%s bytes=%d", current, len(body))
				return nil, fmt.Errorf("combined metadata unavailable")
			}
			decision["action"], decision["plan"] = "query", plan
		}
		return json.Marshal(map[string]any{"version": "collection-discovery-v1", "decision": decision})
	})
	if !live {
		provider = script
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		if strings.Contains(string(body), "acceptance-primary") || strings.Contains(string(body), "private-value") {
			t.Error("private discovery context")
		}
		start := time.Now()
		var beforeInput, beforeOutput int64
		if usage != nil {
			beforeInput, beforeOutput = usage.input, usage.output
		}
		deadlineRemaining := int64(-1)
		if deadline, ok := ctx.Deadline(); ok {
			deadlineRemaining = time.Until(deadline).Milliseconds()
		}
		raw, err := provider.ProposeStructured(ctx, instructions, body, schema)
		if live {
			schemaBytes, _ := json.Marshal(schema)
			var metadata struct {
				QueryMetadata *collectionapi.QuestionContext `json:"query_metadata"`
			}
			json.Unmarshal(body, &metadata)
			t.Logf("model_timing case=%s call=%d elapsed_ms=%d deadline_remaining_ms=%d instructions_bytes=%d context_bytes=%d schema_bytes=%d proposal_bytes=%d combined_available=%t input_tokens=%d output_tokens=%d failed=%t",
				current, calls, time.Since(start).Milliseconds(), deadlineRemaining, len(instructions), len(body), len(schemaBytes), len(raw), metadata.QueryMetadata != nil, usage.input-beforeInput, usage.output-beforeOutput, err != nil)
		}
		if live && err == nil {
			t.Logf("synthetic decision: %s", raw)
		}
		if live && err != nil {
			// Only fixed classes or a numeric HTTP status; never provider bodies,
			// schema diagnostics, URLs, credentials or arbitrary error strings.
			classification := "unclassified"
			status := 0
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				classification = "deadline"
			case errors.Is(err, modelwire.ErrTransportTimeout):
				classification = "transport_timeout"
			case errors.Is(err, modelwire.ErrTransport):
				classification = "transport"
			default:
				if n, _ := fmt.Sscanf(err.Error(), "planner returned unsuccessful status %d", &status); n == 1 && status >= 100 && status <= 599 {
					classification = "http_status"
				} else {
					status = 0
				}
			}
			t.Logf("provider_failure class=%s http_status=%d", classification, status)
		}
		return raw, err
	})}
	h.open()
	defer h.close()
	f := seedJoinTree(h)
	raw := ` {"parcelTag":"P-2","quantity":7} `
	f.seed("opaque-q7", map[string]string{"r1": raw, "r2": `{"parcelTag":"P-1","quantity":9}`})
	for i := 0; i < 8; i++ {
		f.seed(fmt.Sprintf("unrelated-%02d", i), map[string]string{"r1": `{"status":"active","quantity":99}`})
	}
	h.metadata("primary", "PUT", "descriptions/navigation-context", schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{"assets"}}, Text: "Assets have member entries; an approved owner mapping leads to people and their teams. Do not infer membership from status."}, 200)
	type discoveryCase struct {
		name, question string
		count          int64
		refusal        string
	}
	cases := []discoveryCase{
		{"opaque", "Return original records from the collection whose records contain parcelTag equal to 'P-2'.", 1, ""},
		{"join", "How many distinct assets have a member connected to a person whose team is enabled?", 3, ""},
		{"exhaustive", "Count matching records across every collection in this tenant, including data whose schema has not been published yet.", 0, "insufficient_context"},
		{"ambiguous", "Return records from the collection with a quantity field where quantity is 99.", 0, "ambiguous_request"},
		{"missing", "Return records from the collection with an absentTelemetryCode field equal to 'R-8'.", 0, "insufficient_context"},
	}
	if handoff {
		// Counterchecks for premature selection: retain every requested branch,
		// do not widen explicit scope based on shared fields/values, and leave
		// absent predicate verification to the final planner without inventing it.
		cases = []discoveryCase{
			{"branch", "Return the original asset records having at least one active member whose person belongs to an enabled team and whose department is enabled. All conditions must refer to that same member.", 1, ""},
			{"named-zero", "How many records in opaque-q7 have quantity equal to 99?", 0, ""},
			{"missing-predicate", "How many assets have absentTelemetryCode equal to 'R-8'?", 0, "insufficient_context"},
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := h.t
			h.t = t
			defer func() { h.t = old }()
			current, step, calls = tc.name, 0, 0
			plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "opaque-q7", Output: "opaque-q7", Mode: "records", Predicates: []queryspec.Predicate{f.pred("opaque-q7", `$["parcelTag"]`, "eq", `"P-2"`)}}
			if current == "join" {
				plan = f.query("assets", []string{"assets", "people", "teams"}, []string{"owners", "teams"}).Plan
				plan.Mode = "count"
				plan.Predicates = []queryspec.Predicate{f.pred("teams", `$["enabled"]`, "eq", "true")}
			}
			if current == "branch" {
				plan = f.query("assets", []string{"assets", "people", "teams", "departments"}, []string{"owners", "teams", "departments"}).Plan
				plan.Predicates = []queryspec.Predicate{f.pred("assets", `$["members"][]["active"]`, "eq", "true"), f.pred("teams", `$["enabled"]`, "eq", "true"), f.pred("departments", `$["enabled"]`, "eq", "true")}
			}
			if current == "named-zero" {
				plan.Mode = "count"
				plan.Predicates = []queryspec.Predicate{f.pred("opaque-q7", `$["quantity"]`, "eq", "99")}
			}
			start := time.Now()
			b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Question: tc.question, Discover: true, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal(string(b))
			}
			t.Logf("status=%s reason=%s attempts=%d context_bytes=%d latency_ms=%d", out.Status, out.Reason, out.Attempts, out.ContextBytes, time.Since(start).Milliseconds())
			if out.Discovery == nil || out.Discovery.Exhaustive || out.Discovery.Coverage != "published_schemas_only" || out.Discovery.ScopePolicy != "published_candidates" || out.Attempts != calls || calls > 7 || out.ContextBytes > 192<<10 {
				t.Fatal("discovery bounds", string(b))
			}
			if tc.refusal != "" {
				if out.Status != "abstained" || out.Reason != tc.refusal || out.Result != nil || len(out.ExecutedQueries) > 0 {
					t.Fatal("unjustified scope or refusal", string(b))
				}
				return
			}
			if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != tc.count || len(out.ExecutedQueries) != 1 {
				t.Fatal("wrong discovery answer", string(b))
			}
			if !live && (!out.Discovery.CombinedPlanning || calls != 2) {
				t.Fatal("combined handoff did not remove planning round trip", string(b))
			}
			if current == "opaque" && (len(out.Result.Records) != 1 || out.Result.Records[0].ID != "r1" || out.Result.Records[0].Raw != raw) {
				t.Fatal("raw oracle", string(b))
			}
			if current == "branch" && (len(out.Result.Records) != 1 || out.Result.Records[0].ID != "a1" || out.Result.Records[0].Raw != treeAssetRaw) {
				t.Fatal("same-member branch raw oracle", string(b))
			}
			if current == "named-zero" && (len(out.Discovery.SelectedScope) != 1 || out.Discovery.SelectedScope[0].Collection != "opaque-q7") {
				t.Fatal("explicitly named scope was widened", string(b))
			}
			assertQuestionReplay(t, h, out)
		})
	}
}
