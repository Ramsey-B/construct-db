package collectionapi

import (
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
)

func TestQuestionSchemaOffersOnlyQueryablePredicateTypes(t *testing.T) {
	stringOnly := QuestionContext{Collections: []QuestionCollection{{
		Collection: "licenses",
		Fields:     []QuestionField{{ID: "lifecycle", Types: map[string]int64{"string": 1}}},
	}}}
	wire, err := json.Marshal(questionSchema(stringOnly))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), `"boolean"`) {
		t.Fatal("boolean predicate values advertised without boolean fields", string(wire))
	}
	if !strings.Contains(string(wire), `"type":["string","null"]`) {
		t.Fatal("string-only schema omitted string predicate values", string(wire))
	}
	mixed := stringOnly
	mixed.Collections[0].Fields = append(mixed.Collections[0].Fields, QuestionField{ID: "flag", Types: map[string]int64{"boolean": 1}})
	if wire, err = json.Marshal(questionSchema(mixed)); err != nil || !strings.Contains(string(wire), `"boolean"`) {
		t.Fatal("boolean fields must remain queryable", string(wire), err)
	}
}

func TestQuestionSchemaBindsPredicateFieldsToTheirCollectionSide(t *testing.T) {
	meta := QuestionContext{Question: "Which devices owned by active users?", Collections: []QuestionCollection{
		{Collection: "devices", Fields: []QuestionField{{ID: "device-name", Types: map[string]int64{"string": 1}}}},
		{Collection: "users", Fields: []QuestionField{{ID: "user-active", Types: map[string]int64{"boolean": 1}}}},
	}}
	decision := questionSchema(meta)["properties"].(map[string]any)["decision"].(map[string]any)
	query := decision["anyOf"].([]any)[0].(map[string]any)
	plan := query["properties"].(map[string]any)["plan"].(map[string]any)
	predicate := plan["properties"].(map[string]any)["predicates"].(map[string]any)["items"].(map[string]any)
	branches := predicate["anyOf"].([]any)
	if len(branches) != 2 {
		t.Fatal("predicate side branches missing", branches)
	}
	want := map[string]string{"devices": "device-name", "users": "user-active"}
	for _, raw := range branches {
		properties := raw.(map[string]any)["properties"].(map[string]any)
		side := properties["side"].(map[string]any)["enum"].([]string)[0]
		fields := properties["field"].(map[string]any)["enum"].([]string)
		if len(fields) != 1 || fields[0] != want[side] {
			t.Fatal("predicate field escaped its selected side", side, fields)
		}
	}
}

func TestQuestionSchemaConstrainsModeSpecificAggregateShape(t *testing.T) {
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "things", Fields: []QuestionField{
		{ID: "name", Types: map[string]int64{"string": 1}},
		{ID: "amount", Types: map[string]int64{"number": 1}, ExactInt64: true},
	}}}}
	schema := questionSchema(meta)
	decision := schema["properties"].(map[string]any)["decision"].(map[string]any)
	query := decision["anyOf"].([]any)[0].(map[string]any)
	plan := query["properties"].(map[string]any)["plan"].(map[string]any)
	variants := plan["anyOf"].([]any)
	if len(variants) != 3 {
		t.Fatal("expected records/count/sum plan variants", len(variants))
	}
	seen := map[string]bool{}
	for _, variant := range variants {
		properties := variant.(map[string]any)["properties"].(map[string]any)
		mode := properties["mode"].(map[string]any)["enum"].([]string)[0]
		seen[mode] = true
		groups := properties["group_by"].(map[string]any)["maxItems"].(int)
		sums := properties["sum_field"].(map[string]any)["enum"].([]string)
		switch mode {
		case "records":
			if groups != 0 || len(sums) != 1 || sums[0] != "" {
				t.Fatal("records schema admitted aggregate fields", groups, sums)
			}
		case "count":
			if groups != 4 || len(sums) != 1 || sums[0] != "" {
				t.Fatal("count schema admitted sum field", groups, sums)
			}
		case "sum":
			if groups != 4 || len(sums) != 1 || sums[0] != "amount" {
				t.Fatal("sum schema omitted exact scalar field", groups, sums)
			}
		}
	}
	if !seen["records"] || !seen["count"] || !seen["sum"] {
		t.Fatal("missing plan mode", seen)
	}
}

func TestQuestionSchemaConstrainsExplicitNaturalLanguageShape(t *testing.T) {
	base := QuestionContext{Collections: []QuestionCollection{{Collection: "things", Fields: []QuestionField{
		{ID: "name", Path: `$["name"]`, Types: map[string]int64{"string": 1}},
		{ID: "amount", Path: `$["amount"]`, Types: map[string]int64{"number": 1}, ExactInt64: true},
	}}}}
	for _, tc := range []struct {
		question    string
		mode        string
		groups, ors int
	}{
		{"Which things have name alpha?", "records", 0, 0},
		{"How many things are in alpha or beta, by name?", "count", 4, 8},
		{"Sum of amount for things", "sum", 0, 0},
		{"Sum amount once per thing where active is true", "sum", 0, 0},
		{"How many things are owned by an account?", "count", 0, 0},
		{"Count by name", "count", 4, 0},
		{"Count endpoint records grouped by platform.", "count", 4, 0},
		{"Return endpoints that belong to an active device group.", "records", 0, 0},
	} {
		meta := base
		meta.Question = tc.question
		decision := questionSchema(meta)["properties"].(map[string]any)["decision"].(map[string]any)
		query := decision["anyOf"].([]any)[0].(map[string]any)
		plan := query["properties"].(map[string]any)["plan"].(map[string]any)
		if _, wrapped := plan["anyOf"]; wrapped {
			t.Fatal(tc.question, "single plan retained unnecessary anyOf")
		}
		props := plan["properties"].(map[string]any)
		if got := props["mode"].(map[string]any)["enum"].([]string)[0]; got != tc.mode ||
			props["group_by"].(map[string]any)["maxItems"].(int) != tc.groups ||
			props["any_of"].(map[string]any)["maxItems"].(int) != tc.ors {
			t.Fatal(tc.question, got, props["group_by"], props["any_of"])
		}
	}
}

func TestUnsupportedAggregateVocabularyIsNotDowngraded(t *testing.T) {
	for _, question := range []string{
		"What is the average order total?",
		"Return the median latency.",
		"What is the 95th percentile?",
		"Show maximum cost.",
	} {
		if !questionRequestsUnsupportedAggregate(question) {
			t.Fatal("unsupported aggregate not recognized", question)
		}
	}
	for _, question := range []string{
		"Sum total once per order.",
		"How many records are there?",
		"Return records where maxUsers is greater than 5.",
	} {
		if questionRequestsUnsupportedAggregate(question) {
			t.Fatal("supported query misclassified", question)
		}
	}
}

func TestQuestionPlanGroundingRejectsInventedSemantics(t *testing.T) {
	question := "Which workforce accounts own endpoints where Notepad++ release 8.6.2 is present?"
	meta := QuestionContext{Question: question, Collections: []QuestionCollection{
		{Collection: "software", Fields: []QuestionField{
			{ID: "product", Path: `$["packages"][]["productName"]`, Types: map[string]int64{"string": 1}},
			{ID: "version", Path: `$["packages"][]["releaseVersion"]`, Types: map[string]int64{"string": 1}},
		}},
		{Collection: "accounts", Fields: []QuestionField{{ID: "enabled", Path: `$["accountEnabled"]`, Types: map[string]int64{"boolean": 1}}}},
	}}
	base := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "accounts", Output: "accounts", Mode: "records", Predicates: []queryspec.Predicate{
		{Side: "software", Field: "product", Op: "eq", Value: json.RawMessage(`"Notepad++"`)},
		{Side: "software", Field: "version", Op: "eq", Value: json.RawMessage(`"8.6.2"`)},
	}}
	if !questionPlanGrounded(base, question, meta) {
		t.Fatal("explicit record filters were rejected")
	}
	bad := base
	bad.Mode = "count"
	if questionPlanGrounded(bad, question, meta) {
		t.Fatal("invented aggregate was accepted")
	}
	bad = base
	bad.Predicates = append(append([]queryspec.Predicate(nil), base.Predicates...), queryspec.Predicate{Side: "accounts", Field: "enabled", Op: "eq", Value: json.RawMessage(`true`)})
	if questionPlanGrounded(bad, question, meta) {
		t.Fatal("invented status filter was accepted")
	}
	// The literal true grounds only the explicitly named boolean field. It
	// must not authorize a second, unrelated flag exposed in the same schema.
	meta.Collections[0].Fields = append(meta.Collections[0].Fields,
		QuestionField{ID: "open", Path: `$["open"]`, Types: map[string]int64{"boolean": 1}})
	boolQuestion := "Return alerts where severity is high and compliant is true."
	boolPlan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "software", Output: "software", Mode: "records", Predicates: []queryspec.Predicate{
		{Side: "software", Field: "open", Op: "eq", Value: json.RawMessage(`true`)},
	}}
	if questionPlanGrounded(boolPlan, boolQuestion, meta) {
		t.Fatal("bare true authorized an unrelated boolean predicate")
	}
	bad = base
	bad.AnyOf = []queryspec.FilterBranch{{Predicates: base.Predicates}, {Predicates: base.Predicates}}
	if questionPlanGrounded(bad, question, meta) {
		t.Fatal("unrequested duplicate alternatives were accepted")
	}
}

func TestQuestionPlanGroundingRetainsExplicitShortBooleanField(t *testing.T) {
	question := "Return original studies containing a sample whose role is primary and qc is true on the same sample."
	meta := QuestionContext{Question: question, Collections: []QuestionCollection{{Collection: "studies", Fields: []QuestionField{
		{ID: "role", Path: `$["samples"][]["role"]`, Arrays: []string{`$["samples"]`}, Types: map[string]int64{"string": 1}},
		{ID: "qc", Path: `$["samples"][]["qc"]`, Arrays: []string{`$["samples"]`}, Types: map[string]int64{"boolean": 1}},
	}}}}
	plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "studies", Output: "studies", Mode: "records", Predicates: []queryspec.Predicate{
		{Side: "studies", Field: "role", Op: "eq", Value: json.RawMessage(`"primary"`)},
		{Side: "studies", Field: "qc", Op: "eq", Value: json.RawMessage(`true`)},
	}}
	if !questionPlanGrounded(plan, question, meta) {
		t.Fatal("explicit short boolean field was rejected")
	}
}

func TestQuestionPlanGroundingRejectsOmittedExplicitBooleanCondition(t *testing.T) {
	question := "Count devices where active is true and whose owner account enabled is true."
	meta := QuestionContext{Question: question, Collections: []QuestionCollection{
		{Collection: "devices", Fields: []QuestionField{{ID: "active", Path: `$["active"]`, Types: map[string]int64{"boolean": 1}}}},
		{Collection: "accounts", Fields: []QuestionField{{ID: "enabled", Path: `$["enabled"]`, Types: map[string]int64{"boolean": 1}}}},
	}}
	plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "devices", Output: "devices", Mode: "count", Predicates: []queryspec.Predicate{
		{Side: "devices", Field: "active", Op: "eq", Value: json.RawMessage(`true`)},
	}}
	if questionPlanGrounded(plan, question, meta) {
		t.Fatal("plan silently omitted an explicitly named boolean condition")
	}
	plan.Predicates = append(plan.Predicates, queryspec.Predicate{Side: "accounts", Field: "enabled", Op: "eq", Value: json.RawMessage(`true`)})
	if !questionPlanGrounded(plan, question, meta) {
		t.Fatal("complete explicit boolean conditions were rejected")
	}
}

func TestQuestionPlanGroundingRejectsOmittedAdjectivalBooleanCondition(t *testing.T) {
	question := "How many reporting energy meter readings map to a registered site?"
	meta := QuestionContext{Question: question, Collections: []QuestionCollection{
		{Collection: "energy_meter_readings", Fields: []QuestionField{{ID: "reporting", Path: `$["reporting"]`, Types: map[string]int64{"boolean": 1}}}},
		{Collection: "registered_sites"},
	}}
	plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "energy_meter_readings", Output: "energy_meter_readings", Mode: "count"}
	if questionPlanGrounded(plan, question, meta) {
		t.Fatal("plan silently omitted an adjectival boolean condition")
	}
	plan.Predicates = []queryspec.Predicate{{Side: "energy_meter_readings", Field: "reporting", Op: "eq", Value: json.RawMessage(`true`)}}
	if !questionPlanGrounded(plan, question, meta) {
		t.Fatal("explicit adjectival boolean condition was rejected")
	}

	identityMeta := QuestionContext{Question: "Count reporting events", Collections: []QuestionCollection{{
		Collection: "reporting_events", Fields: []QuestionField{{ID: "reporting", Path: `$["reporting"]`, Types: map[string]int64{"boolean": 1}}},
	}}}
	identityPlan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "reporting_events", Output: "reporting_events", Mode: "count"}
	if !questionPlanGrounded(identityPlan, identityMeta.Question, identityMeta) {
		t.Fatal("collection identity was mistaken for a boolean condition")
	}

	negativeMeta := QuestionContext{Question: "Count inactive devices", Collections: []QuestionCollection{{
		Collection: "devices", Fields: []QuestionField{{ID: "active", Path: `$["active"]`, Types: map[string]int64{"boolean": 1}}},
	}}}
	negative := explicitBooleanPredicates(negativeMeta.Question, negativeMeta)
	if len(negative) != 1 || string(negative[0].Value) != "false" {
		t.Fatal("negative adjectival boolean was not compiled", negative)
	}
}

func TestQuestionPlanGroundingRequiresExplicitLogicalShape(t *testing.T) {
	meta := QuestionContext{Question: "How many distinct endpoints have platform Windows OR cost less than 0?", Collections: []QuestionCollection{
		{Collection: "endpoints", Fields: []QuestionField{
			{ID: "platform", Path: `$["platform"]`, Types: map[string]int64{"string": 1}},
			{ID: "cost", Path: `$["cost"]`, Types: map[string]int64{"number": 1}, ExactInt64: true},
		}},
	}}
	platform := queryspec.Predicate{Side: "endpoints", Field: "platform", Op: "eq", Value: json.RawMessage(`"Windows"`)}
	cost := queryspec.Predicate{Side: "endpoints", Field: "cost", Op: "lt", Value: json.RawMessage(`0`)}
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "endpoints", Output: "endpoints", Mode: "count", Predicates: []queryspec.Predicate{platform, cost}}
	if questionPlanGrounded(p, meta.Question, meta) {
		t.Fatal("explicit OR was accepted as common AND")
	}
	p.Predicates = nil
	p.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{platform}}, {Predicates: []queryspec.Predicate{cost}}}
	if !questionPlanGrounded(p, meta.Question, meta) {
		t.Fatal("grounded explicit OR was rejected")
	}

	meta.Question = "Count endpoints grouped by platform."
	p.AnyOf = nil
	p.Predicates = nil
	p.GroupBy = nil
	if questionPlanGrounded(p, meta.Question, meta) {
		t.Fatal("explicit grouping was accepted without group keys")
	}
	p.GroupBy = []string{"platform"}
	if !questionPlanGrounded(p, meta.Question, meta) {
		t.Fatal("grounded explicit grouping was rejected")
	}
}

func TestBindRewritesBareBooleanOnUnambiguousStringField(t *testing.T) {
	field := QuestionField{ID: "lifecycle", Types: map[string]int64{"string": 1}}
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "licenses", Fields: []QuestionField{field}}}}
	p := queryspec.Plan{
		Version: queryspec.JoinTreeV1, Collection: "licenses", Output: "licenses", Mode: "records",
		Predicates: []queryspec.Predicate{{Side: "licenses", Field: "lifecycle", Op: queryspec.OpEqual, Value: json.RawMessage(`true`)}},
	}
	q, ok := bindQuestionTree(&p, QuestionRequest{Scope: []QuestionScope{{Collection: "licenses"}}},
		map[string]Schema{"licenses": {Generation: 1}},
		map[string]QuestionScope{"licenses": {Collection: "licenses"}},
		map[string]map[string]bool{"licenses": {"lifecycle": true}},
		nil, meta)
	if !ok || string(q.Plan.Predicates[0].Value) != `"true"` {
		t.Fatal("boolean token was not bound as the string spelling", ok, q.Plan.Predicates)
	}
	mixed := field
	mixed.Types["boolean"] = 1
	meta.Collections[0].Fields[0] = mixed
	p.Predicates[0].Value = json.RawMessage(`true`)
	q, ok = bindQuestionTree(&p, QuestionRequest{Scope: []QuestionScope{{Collection: "licenses"}}},
		map[string]Schema{"licenses": {Generation: 1}},
		map[string]QuestionScope{"licenses": {Collection: "licenses"}},
		map[string]map[string]bool{"licenses": {"lifecycle": true}},
		nil, meta)
	if !ok || string(q.Plan.Predicates[0].Value) != `true` {
		t.Fatal("mixed string/boolean field was silently coerced", ok, q.Plan.Predicates)
	}
}

func TestQuestionPlannerAdvertisesTypedOperators(t *testing.T) {
	meta := QuestionContext{Question: "Return things whose name is not null.", Collections: []QuestionCollection{{
		Collection: "things",
		Fields: []QuestionField{
			{ID: "name", Types: map[string]int64{"string": 1}},
			{ID: "count", Types: map[string]int64{"number": 1}, ExactInt64: true},
		},
	}}}
	wire, err := json.Marshal(questionSchema(meta))
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{queryspec.OpNotEqual, queryspec.OpNotNull, queryspec.OpContains, queryspec.OpPrefix} {
		if !strings.Contains(string(wire), `"`+op+`"`) {
			t.Fatal("schema omitted operator", op)
		}
		if !strings.Contains(questionInstructions, op) {
			t.Fatal("instructions omitted operator", op)
		}
	}
	for _, forbidden := range []string{"never an answer or SQL", "unrestricted NOT"} {
		if !strings.Contains(questionInstructions, forbidden) {
			t.Fatal("instructions lost refusal boundary", forbidden)
		}
	}
}

func TestExplicitQuestionModeFindsTrailingRecordsCommand(t *testing.T) {
	question := "Require the approved relationship and enabled true. Return the original matching device records."
	if got := explicitQuestionMode(question); got != "records" {
		t.Fatalf("mode=%q", got)
	}
}

func TestExplicitQuestionModeRecognizesDirectTotalAggregate(t *testing.T) {
	for _, question := range []string{
		"What is the total acquisition cost of operational assets?",
		"What is total insured value for matching parcels?",
		"What's the total amount for enabled accounts?",
	} {
		if got := explicitQuestionMode(question); got != "sum" {
			t.Fatalf("%q: mode=%q", question, got)
		}
	}
	if got := explicitQuestionMode("What assets have a total field?"); got != "records" {
		t.Fatalf("non-aggregate total changed mode: %q", got)
	}
}

func TestMultiplicityDoesNotReplaceOutputMode(t *testing.T) {
	for question, want := range map[string]string{
		"Sum invoice amounts and count each invoice once.":                                    "sum",
		"What is the total premium for open policies? Count every matching policy only once.": "sum",
		"Return orders with paid lines. Count each order once.":                               "records",
		"Count each patient once.":                                                            "count",
		"How many accounts have a positive sum? Count each once.":                             "count",
		"Count shipments, count each shipment once.":                                          "count",
		"What is the total number of charges?":                                                "count",
	} {
		meta := QuestionContext{Question: question, Collections: []QuestionCollection{{
			Collection: "reports", Fields: []QuestionField{{ID: "amount", Types: map[string]int64{"number": 1}, ExactInt64: true}},
		}}}
		wire, err := json.Marshal(questionSchema(meta))
		if err != nil || explicitQuestionMode(question) != want || !strings.Contains(string(wire), `"mode":{"enum":["`+want+`"]`) {
			t.Errorf("%q: expected %s schema, got %s (%v)", question, want, wire, err)
		}
	}
}

func TestExplicitBooleanPredicatesCompileEveryNamedCondition(t *testing.T) {
	meta := QuestionContext{Question: "Count devices where active is true and whose owner account enabled is true.", Collections: []QuestionCollection{
		{Collection: "devices", Fields: []QuestionField{{ID: "active", Path: `$["active"]`, Types: map[string]int64{"boolean": 1}}}},
		{Collection: "accounts", Fields: []QuestionField{{ID: "enabled", Path: `$["enabled"]`, Types: map[string]int64{"boolean": 1}}}},
	}}
	predicates := explicitBooleanPredicates(meta.Question, meta)
	if len(predicates) != 2 || predicates[0].Side != "devices" || predicates[0].Field != "active" || predicates[1].Side != "accounts" || predicates[1].Field != "enabled" {
		t.Fatal("explicit conditions not compiled", predicates)
	}
	meta.Question = "Count node00 records where active is true and node11.enabled is true."
	meta.Collections = append(meta.Collections,
		QuestionCollection{Collection: "node10", Fields: []QuestionField{{ID: "enabled10", Path: `$["enabled"]`, Types: map[string]int64{"boolean": 1}}}},
		QuestionCollection{Collection: "node11", Fields: []QuestionField{{ID: "enabled11", Path: `$["enabled"]`, Types: map[string]int64{"boolean": 1}}}},
	)
	predicates = explicitBooleanPredicates(meta.Question, meta)
	if len(predicates) != 2 || predicates[0].Field != "active" || predicates[1].Side != "node11" || predicates[1].Field != "enabled11" {
		t.Fatal("repeated boolean field was not collection-qualified", predicates)
	}
}

func TestFollowUpPredicateKeysPreserveTypedOperators(t *testing.T) {
	for _, p := range []queryspec.Predicate{
		{Side: "things", Field: "name", Op: queryspec.OpNotEqual, Value: json.RawMessage(`"x"`)},
		{Side: "things", Field: "name", Op: queryspec.OpContains, Value: json.RawMessage(`"._%' --"`)},
		{Side: "things", Field: "name", Op: queryspec.OpPrefix, Value: json.RawMessage(`"pre"`)},
		{Side: "things", Field: "name", Op: queryspec.OpNotNull, Value: json.RawMessage(`null`)},
	} {
		if _, ok := followUpPredicateKey(p); !ok {
			t.Fatal("follow-up rejected supported operator", p.Op)
		}
	}
}

func TestQuestionTreeNormalizesNotNullValue(t *testing.T) {
	p := queryspec.Plan{
		Version:    queryspec.JoinTreeV1,
		Collection: "things",
		Output:     "things",
		Mode:       "count",
		Predicates: []queryspec.Predicate{{
			Side: "things", Field: "name", Op: queryspec.OpNotNull, Value: json.RawMessage(`null`),
		}},
	}
	in := QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}
	q, ok := bindQuestionTree(
		&p,
		in,
		map[string]Schema{"things": {Generation: 1}},
		map[string]QuestionScope{"things": {Collection: "things"}},
		map[string]map[string]bool{"things": {"name": true}},
		nil,
		QuestionContext{},
	)
	if !ok || len(q.Plan.Predicates) != 1 || len(q.Plan.Predicates[0].Value) != 0 {
		t.Fatal("not_null planner value was not normalized", ok, q.Plan.Predicates)
	}
}

func TestWorkloadFingerprintDoesNotRetainLiterals(t *testing.T) {
	plan := func(value string) *queryspec.Plan {
		return &queryspec.Plan{
			Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "records",
			Predicates: []queryspec.Predicate{{Side: "things", Field: "name", Op: queryspec.OpEqual, Value: json.RawMessage(value)}},
		}
	}
	if a, b := workloadPlanFingerprint(plan(`"private-a"`)), workloadPlanFingerprint(plan(`"private-b"`)); a == "" || a != b {
		t.Fatal("literal changed privacy-bounded plan fingerprint", a, b)
	}
}
