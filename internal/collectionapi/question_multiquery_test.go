package collectionapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestAdditiveAggregateSchemaAndDiscoveryEnvelope(t *testing.T) {
	meta := QuestionContext{Question: "How many high severity alerts are there across all tools?", Collections: []QuestionCollection{
		{Collection: "defender_alerts", Fields: []QuestionField{{ID: "defender-severity", Path: `$["severity"]`, Types: map[string]int64{"string": 1}}}},
		{Collection: "crowdstrike_detections", Fields: []QuestionField{{ID: "crowdstrike-severity", Path: `$["severity"]`, Types: map[string]int64{"string": 1}}}},
	}}
	encoded, _ := json.Marshal(questionSchema(meta))
	if !json.Valid(encoded) || !containsAll(string(encoded), `"aggregate"`, `"sum_counts"`, `"plans"`) {
		t.Fatal("aggregate contract missing from scoped schema", string(encoded))
	}
	discovery := discoveryQuerySchema(map[string]int64{"defender_alerts": 1, "crowdstrike_detections": 1}, nil, nil, meta)
	encoded, _ = json.Marshal(discovery)
	if !containsAll(string(encoded), `"aggregate"`, `"sum_counts"`, `"plans"`) {
		t.Fatal("aggregate contract missing from discovery schema", string(encoded))
	}
	wide := discoveryWideQuerySchema(discoverySchema(map[string]int64{"defender_alerts": 1, "crowdstrike_detections": 1}, nil, nil), discovery)
	encoded, _ = json.Marshal(wide)
	if !containsAll(string(encoded), `"aggregate"`, `"sum_counts"`, `"plans"`) {
		t.Fatal("aggregate contract missing from wide discovery schema", string(encoded))
	}
	plans := []json.RawMessage{
		json.RawMessage(`{"version":"join_tree_v1","output":"defender_alerts","mode":"count","sum_field":"","group_by":[],"predicates":[],"any_of":[],"relations":[]}`),
		json.RawMessage(`{"version":"join_tree_v1","output":"crowdstrike_detections","mode":"count","sum_field":"","group_by":[],"predicates":[],"any_of":[],"relations":[]}`),
	}
	raw := discoveryProposal(discoveryDecision{Action: "aggregate", Collections: []string{"defender_alerts", "crowdstrike_detections"}, Combine: "sum_counts", Plans: plans})
	decision, ok := decodeDiscovery(raw)
	if !ok || decision.Action != "aggregate" || decision.Combine != "sum_counts" || len(decision.Plans) != 2 {
		t.Fatal("strict discovery aggregate envelope rejected", string(raw))
	}
}

func TestRequirementDraftExpandsEveryAdditiveSource(t *testing.T) {
	draft := &requirementDraft{
		question: "How many high severity alerts are there across all tools?",
		fields: map[string]map[string]jsonprofile.Field{
			"defender_alerts":        {`$["severity"]`: {ID: "defender-severity", Path: `$["severity"]`, Types: map[string]int64{"string": 1}}},
			"crowdstrike_detections": {`$["severity"]`: {ID: "crowdstrike-severity", Path: `$["severity"]`, Types: map[string]int64{"string": 1}}},
		},
		relations: map[string]QuestionRelation{},
	}
	makePlan := func(collection string) json.RawMessage {
		raw, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Output: collection, Mode: "count", Predicates: []queryspec.Predicate{{Side: collection, Field: `$["severity"]`, Op: queryspec.OpEqual, Value: json.RawMessage(`"high"`)}}})
		return raw
	}
	expanded, err := draft.expandAggregate([]json.RawMessage{makePlan("defender_alerts"), makePlan("crowdstrike_detections")}, []string{"defender_alerts", "crowdstrike_detections"})
	if err != nil || len(expanded) != 2 {
		t.Fatal(err, len(expanded))
	}
	for i, raw := range expanded {
		plan, err := queryspec.Decode(raw)
		if err != nil || len(plan.Predicates) != 1 || plan.Predicates[0].Field == `$["severity"]` {
			t.Fatal(i, err, string(raw))
		}
	}
	if _, err := draft.expandAggregate([]json.RawMessage{makePlan("defender_alerts"), makePlan("defender_alerts")}, []string{"defender_alerts", "crowdstrike_detections"}); err == nil {
		t.Fatal("aggregate draft silently omitted a selected source")
	}
}

func TestRequirementDraftHydratesAdditivePlans(t *testing.T) {
	ports, fieldID := questionFixture(t)
	var field jsonprofile.Field
	for _, candidate := range ports.page.Fields {
		if candidate.ID == fieldID {
			field = candidate
		}
	}
	draft := &requirementDraft{
		question: "How many records have n equal to 9007199254740993 across all tools?",
		fields: map[string]map[string]jsonprofile.Field{
			"source_a": {field.Path: field},
			"source_b": {field.Path: field},
		},
		relations: map[string]QuestionRelation{},
	}
	makePlan := func(collection string) json.RawMessage {
		raw, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Output: collection, Mode: "count", Predicates: []queryspec.Predicate{{Side: collection, Field: field.Path, Op: queryspec.OpEqual, Value: json.RawMessage(`9007199254740993`)}}})
		return raw
	}
	selected := []string{"source_a", "source_b"}
	expanded, err := draft.expandAggregate([]json.RawMessage{makePlan(selected[0]), makePlan(selected[1])}, selected)
	if err != nil {
		t.Fatal(err)
	}
	server := questionServer(t, ports, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) { return nil, nil }))
	in := QuestionRequest{Question: draft.question, Scope: []QuestionScope{{Collection: selected[0]}, {Collection: selected[1]}}, Limits: queryspec.Limits{Rows: 100, Bytes: 100000}}
	prepared, err := draft.hydrateAggregate(context.Background(), server, "tenant", in, expanded)
	if err != nil || len(prepared.scopes) != 2 || !prepared.requireGrounding {
		t.Fatal(err, prepared)
	}
	plans := make([]queryspec.Plan, 0, len(expanded))
	for _, raw := range expanded {
		plan, err := queryspec.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		plans = append(plans, plan)
	}
	out, err := server.executeQuestionProposal(context.Background(), "tenant", in, prepared, aggregateProposal(plans...), 1, 0)
	if err != nil || out.Status != "answered" || out.Result == nil || out.Result.Count != 84 || len(out.ExecutedQueries) != 2 {
		t.Fatal(err, out)
	}
}

func TestAdditiveWorkloadFingerprintDoesNotRetainLiterals(t *testing.T) {
	answer := func(value string) QuestionResult {
		queries := []Query{}
		for _, collection := range []string{"source_a", "source_b"} {
			queries = append(queries, Query{Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: collection, Output: collection, Mode: "count", Predicates: []queryspec.Predicate{{Side: collection, Field: "severity", Op: queryspec.OpEqual, Value: json.RawMessage(value)}}}})
		}
		return QuestionResult{ExecutedQueries: queries}
	}
	a, b := workloadQueryFingerprint(answer(`"private-a"`)), workloadQueryFingerprint(answer(`"private-b"`))
	if a == "" || a != b {
		t.Fatal("aggregate workload fingerprint retained literal", a, b)
	}
}

func containsAll(value string, wanted ...string) bool {
	for _, one := range wanted {
		if !strings.Contains(value, one) {
			return false
		}
	}
	return true
}
