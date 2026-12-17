package collectionapi

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestQuestionFieldHandlesPreserveLiteralsAndScope(t *testing.T) {
	id := strings.Repeat("a", 64)
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: id, Fields: []QuestionField{{ID: id}}}}}
	forward, reverse := discoveryFieldHandles(meta)
	handle := forward[id]
	if handle == "" || reverse[handle] != id {
		t.Fatal("missing handle")
	}
	newForward, _ := discoveryFieldHandles(meta)
	if newForward[id] == handle {
		t.Fatal("handle reused across calls")
	}
	context := map[string]any{
		"question": id, "text": id, "path": id, "collection": id,
		"value": id, "examples": map[string]any{"field": id},
		"fields":     []any{map[string]any{"field_id": id, "definition_ref": id, "path": id}},
		"scope":      map[string]any{"field": id, "collections": []string{id}},
		"transform":  map[string]any{"fields": []string{id}, "prefix": id, "suffix": id},
		"predicates": []any{map[string]any{"side": id, "field": id, "value": 9007199254740993}},
	}
	b, _ := json.Marshal(context)
	wire, err := fieldHandleContext(b, forward)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := fieldHandleContext(wire, reverse)
	if err != nil || string(restored) != string(b) {
		t.Fatal("lossy handle view", err, string(restored))
	}
	var got map[string]json.RawMessage
	_ = json.Unmarshal(wire, &got)
	for _, key := range []string{"question", "text", "path", "collection", "value"} {
		if string(got[key]) != `"`+id+`"` {
			t.Fatal("literal or scope translated", key)
		}
	}
	if !strings.Contains(string(got["examples"]), id) || !strings.Contains(string(got["transform"]), `"prefix":"`+id+`"`) || !strings.Contains(string(got["predicates"]), "9007199254740993") {
		t.Fatal("value evidence changed")
	}
	schema := fieldHandleSchema(questionSchema(meta), forward)
	w, _ := json.Marshal(schema)
	if !strings.Contains(string(w), id) || !strings.Contains(string(w), handle) {
		t.Fatal("collection/field enums conflated")
	}
	meta.Question = "Use field " + id
	if handles, _ := discoveryFieldHandles(meta); len(handles) != 0 {
		t.Fatal("explicit field identity disappeared from metadata")
	}
}

func TestQuestionHandleExpansionKeepsStrictPlanValidation(t *testing.T) {
	id := strings.Repeat("a", 64)
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "c", Fields: []QuestionField{{ID: id}}}}}
	fwd, rev := discoveryFieldHandles(meta)
	h := fwd[id]
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "c", Output: "c", Mode: "sum", SumField: h, GroupBy: []string{h}, Predicates: []queryspec.Predicate{{Side: "c", Field: h, Op: "eq", Value: json.RawMessage(`9007199254740993`)}}, AnyOf: []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "c", Field: h, Op: "eq", Value: json.RawMessage(`"` + h + `"`)}}}}}
	b, _ := json.Marshal(p)
	expanded, err := expandQuestionHandles(b, rev)
	if err != nil {
		t.Fatal(err)
	}
	got, err := queryspec.Decode(expanded)
	if err != nil || got.SumField != id || got.GroupBy[0] != id || got.Predicates[0].Field != id || got.AnyOf[0].Predicates[0].Field != id || string(got.Predicates[0].Value) != "9007199254740993" || string(got.AnyOf[0].Predicates[0].Value) != `"`+h+`"` {
		t.Fatal("literal or reference changed", got, err)
	}
	_, other := discoveryFieldHandles(meta)
	if _, err := expandQuestionHandles(b, other); err == nil {
		t.Fatal("stale handle accepted")
	}
	for _, bad := range [][]byte{[]byte(strings.Replace(string(b), `"mode":"sum"`, `"mode":"sum","mode":"count"`, 1)), []byte(strings.Replace(string(b), `"mode":"sum"`, `"mode":"sum","extra":true`, 1))} {
		if _, err := expandQuestionHandles(bad, rev); err == nil {
			t.Fatal("malformed plan sanitized")
		}
	}
	meta.Collections[0].Fields[0].ID = "@f0"
	if forward, _ := discoveryFieldHandles(meta); forward != nil {
		t.Fatal("opaque namespace collision")
	}
}

func TestPlanHandlesConstrainCollectionsFieldsAndRelations(t *testing.T) {
	field := strings.Repeat("b", 64)
	prepared := &preparedQuestion{metadata: QuestionContext{
		Collections: []QuestionCollection{
			{Collection: "devices", Fields: []QuestionField{{ID: field, ExactInt64: true}}},
			{Collection: "users"},
		},
		Relations: []QuestionRelation{{ID: "device-user"}},
	}}
	if err := prepared.refreshPlanHandles(); err != nil {
		t.Fatal(err)
	}
	collection := prepared.planHandles.forward["c"]["devices"]
	fieldHandle := prepared.planHandles.forward["f"][field]
	relation := prepared.planHandles.forward["r"]["device-user"]
	plan := queryspec.Plan{
		Version: queryspec.JoinTreeV1, Collection: collection, Output: collection,
		Mode: "count", Relations: []string{relation},
		Predicates: []queryspec.Predicate{{Side: collection, Field: fieldHandle, Op: "eq", Value: json.RawMessage(`7`)}},
	}
	raw, _ := json.Marshal(plan)
	expanded, err := expandPlanHandles(raw, prepared.planHandles)
	if err != nil {
		t.Fatal(err)
	}
	got, err := queryspec.Decode(expanded)
	if err != nil || got.Collection != "devices" || got.Output != "devices" ||
		!reflect.DeepEqual(got.Relations, []string{"device-user"}) ||
		got.Predicates[0].Side != "devices" || got.Predicates[0].Field != field {
		t.Fatal(got, err)
	}
	plan.Collection = "devices"
	raw, _ = json.Marshal(plan)
	if _, err = expandPlanHandles(raw, prepared.planHandles); err == nil {
		t.Fatal("stable collection ID bypassed request handle")
	}
	other := &preparedQuestion{metadata: prepared.metadata}
	other.metadata.PlanHandles = nil
	if err = other.refreshPlanHandles(); err != nil {
		t.Fatal(err)
	}
	plan.Collection = collection
	raw, _ = json.Marshal(plan)
	if _, err = expandPlanHandles(raw, other.planHandles); err == nil {
		t.Fatal("stale request handles accepted")
	}
	schema, _ := json.Marshal(questionSchema(prepared.metadata))
	for _, handle := range []string{collection, prepared.planHandles.forward["c"]["users"], fieldHandle, relation} {
		if !strings.Contains(string(schema), handle) {
			t.Fatal("schema omitted plan handle", handle)
		}
	}
}

func TestQuestionPlanDerivesTreeRootFromSingleOutputChoice(t *testing.T) {
	raw := []byte(`{"version":"join_tree_v1","relations":[],"output":"devices","mode":"count","sum_field":"","group_by":[],"predicates":[],"any_of":[]}`)
	canonical, err := canonicalQuestionPlan(raw)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := queryspec.Decode(canonical)
	if err != nil || plan.Collection != "devices" || plan.Output != "devices" {
		t.Fatal(plan, err)
	}
	for _, invalid := range [][]byte{
		[]byte(`{"version":"join_tree_v1","collection":"users","relations":[],"output":"devices","mode":"count","sum_field":"","group_by":[],"predicates":[],"any_of":[]}`),
		[]byte(`{"version":"join_tree_v1","relations":[],"mode":"count","sum_field":"","group_by":[],"predicates":[],"any_of":[]}`),
	} {
		if _, err := canonicalQuestionPlan(invalid); err == nil {
			t.Fatal("invalid or conflicting output choice accepted", string(invalid))
		}
	}
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "devices"}, {Collection: "users"}}}
	schema := questionSchema(meta)
	decision := schema["properties"].(map[string]any)["decision"].(map[string]any)
	query := decision["anyOf"].([]any)[0].(map[string]any)
	planSchema := query["properties"].(map[string]any)["plan"].(map[string]any)
	for _, variant := range planSchema["anyOf"].([]any) {
		properties := variant.(map[string]any)["properties"].(map[string]any)
		if properties["output"] == nil || properties["collection"] != nil {
			t.Fatal("structured contract retained redundant collection choice", properties)
		}
	}
}

func TestSelectedDiscoveryScopePreservesIssuedPlanHandles(t *testing.T) {
	prepared := &preparedQuestion{
		metadata:  QuestionContext{Collections: []QuestionCollection{{Collection: "devices"}, {Collection: "users"}}},
		schemas:   map[string]Schema{"devices": {}, "users": {}},
		scopes:    map[string]QuestionScope{"devices": {Collection: "devices"}, "users": {Collection: "users"}},
		fields:    map[string]map[string]bool{"devices": {}, "users": {}},
		relations: map[string]QuestionRelation{},
	}
	if err := prepared.refreshPlanHandles(); err != nil {
		t.Fatal(err)
	}
	subset := prepared.selectScope([]QuestionScope{{Collection: "devices"}})
	if subset.planHandles != prepared.planHandles {
		t.Fatal("combined discovery query lost its request-local handles")
	}
	handle := prepared.planHandles.forward["c"]["devices"]
	raw, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: handle, Output: handle, Mode: "count"})
	expanded, err := expandPlanHandles(raw, subset.planHandles)
	if err != nil || !strings.Contains(string(expanded), `"collection":"devices"`) {
		t.Fatal(err, string(expanded))
	}
}

func TestQuestionExecutionRequiresIssuedPlanHandles(t *testing.T) {
	for _, useStable := range []bool{false, true} {
		t.Run(map[bool]string{false: "issued", true: "stable-bypass"}[useStable], func(t *testing.T) {
			ports, _ := questionFixture(t)
			server := questionServer(t, ports, proposalFunc(func(_ context.Context, instructions string, body []byte, _ map[string]any) ([]byte, error) {
				if !strings.Contains(instructions, "plan_handles") {
					t.Fatal("handle contract absent")
				}
				var metadata QuestionContext
				if json.Unmarshal(body, &metadata) != nil || metadata.PlanHandles == nil || len(metadata.PlanHandles.Collections) != 1 {
					t.Fatal("handle map absent", string(body))
				}
				collection := metadata.PlanHandles.Collections[0].Handle
				if useStable {
					collection = metadata.PlanHandles.Collections[0].ID
				}
				return queryProposal(queryspec.Plan{
					Version: queryspec.JoinTreeV1, Collection: collection, Output: collection, Mode: "count",
				}), nil
			}))
			server.options.UsePlanHandles = true
			response := request(server, http.MethodPost, "/v2/questions", questionBody, nil)
			var result QuestionResult
			if json.Unmarshal(response.Body.Bytes(), &result) != nil {
				t.Fatal(response.Body.String())
			}
			if useStable {
				if result.Status != "abstained" || result.Reason != "invalid_proposal" || ports.executions != 0 {
					t.Fatal("stable IDs bypassed handles", result, ports.executions)
				}
			} else if result.Status != "answered" || result.Result == nil || result.Result.Count != 42 || ports.executions != 1 {
				t.Fatal("issued handles did not execute", result, ports.executions)
			}
		})
	}
}
