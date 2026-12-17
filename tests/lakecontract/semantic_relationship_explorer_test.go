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

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeSemanticRelationshipExplorer(t *testing.T) {
	runLakeSemanticRelationshipExplorer(t, false, 0, 1, false)
}

func TestLakeSemanticRelationshipCatalogGrowth(t *testing.T) {
	runLakeSemanticRelationshipExplorer(t, false, 100, 1, false)
}

func TestLakeSemanticRelationshipExplorerLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeSemanticRelationshipExplorer(t, true, 0, 1, false)
}

func TestLakeSemanticRelationshipHeldout(t *testing.T) {
	runLakeSemanticRelationshipExplorer(t, false, 0, 1, true)
}

func TestLakeSemanticRelationshipHeldoutCatalogGrowth(t *testing.T) {
	runLakeSemanticRelationshipExplorer(t, false, 100, 1, true)
}

func TestLakeSemanticRelationshipHeldoutLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeSemanticRelationshipExplorer(t, true, 100, 3, true)
}

func runLakeSemanticRelationshipExplorer(t *testing.T, live bool, distractors, repeats int, heldout bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	type promptField struct {
		ID   string `json:"field_id"`
		Path string `json:"path"`
	}
	type promptCollection struct {
		Collection string        `json:"collection"`
		Generation int64         `json:"generation"`
		Fields     []promptField `json:"fields"`
	}
	type prompt struct {
		Version          string             `json:"version"`
		TargetCollection string             `json:"target_collection"`
		Collections      []promptCollection `json:"collections"`
	}
	type unfamiliarCase struct {
		question, left, right, fieldSearch, mode, boolPath, stringPath, stringValue, sumPath, operator     string
		leftPaths                                                                                          []string
		rightPath, separator, prefix, descriptionID, description, directQuestion, examplePath, expectedSum string
		leftValue, rightValue                                                                              func(int) string
		confidence                                                                                         float64
	}
	type negativeCase struct {
		left, right, descriptionID, description, operator, rightPath, separator, prefix string
		leftPaths                                                                       []string
		leftValue, rightValue                                                           func(int) string
		confidence                                                                      float64
	}
	fixtureVersion := "semantic-relationship-regression-v2"
	unfamiliarCases := []unfamiliarCase{
		{
			question: "How many managed endpoint inventory items are associated with a fleet grouping code derived from the prefix of their assigned name?",
			left:     "semantic_devices", right: "semantic_groups", fieldSearch: "managed", mode: "count",
			boolPath: `$["managed"]`, operator: schemacatalog.DelimiterPrefixV1, leftPaths: []string{`$["name"]`}, rightPath: `$["device_group_name"]`, separator: "-", confidence: 0.94,
			descriptionID: "semantic-device-prefix", description: "Managed endpoint inventory. The fleet grouping code is the text before '-' in the assigned name; this is a name-based association, not observed membership.",
			directQuestion: "How many device records have a matching fleet group by name prefix?",
			leftValue:      func(i int) string { return fmt.Sprintf(`{"name":"P%02d-device","managed":%t}`, i, i%2 == 0) }, rightValue: func(i int) string { return fmt.Sprintf(`{"device_group_name":"P%02d"}`, i) },
		},
		{
			question: "Which enabled editor application inventory entries map to a package identity dictionary through the constructed publisher and product key?",
			left:     "semantic_software", right: "semantic_dictionary", fieldSearch: "product", mode: "records",
			boolPath: `$["enabled"]`, stringPath: `$["product"]`, stringValue: "editor", operator: schemacatalog.SegmentKeyV1, leftPaths: []string{`$["software_vendor"]`, `$["product"]`}, rightPath: `$["software_key"]`, separator: ":", prefix: "cpe:", confidence: 0.92, examplePath: `$["product"]`,
			descriptionID: "semantic-software-key", description: "Application inventory. software_vendor is the publisher. Build the package identity dictionary software_key as literal cpe: followed by software_vendor and product separated by ':'.",
			directQuestion: "How many application inventory records have a matching package identity dictionary key?",
			leftValue: func(i int) string {
				product := "browser"
				if i%2 == 0 {
					product = "editor"
				}
				return fmt.Sprintf(`{"software_vendor":"vendor%02d","product":"%s","enabled":%t}`, i, product, i%2 == 0)
			},
			rightValue: func(i int) string {
				product := "browser"
				if i%2 == 0 {
					product = "editor"
				}
				return fmt.Sprintf(`{"software_key":"cpe:vendor%02d:%s"}`, i, product)
			},
		},
		{
			question: "What is the total acquisition cost of operational manufacturing assets that resolve to an authoritative machine registration using plant and machine code?",
			left:     "factory_assets", right: "factory_registry", fieldSearch: "machine_code", mode: "sum",
			boolPath: `$["operational"]`, sumPath: `$["cost"]`, operator: schemacatalog.SegmentKeyV1, leftPaths: []string{`$["plant"]`, `$["machine_code"]`}, rightPath: `$["machine_ref"]`, separator: ":", prefix: "urn:machine:", confidence: 0.91, expectedSum: "36028797018963984",
			descriptionID: "factory-machine-key", description: "Manufacturing assets and acquisition cost. The authoritative machine registration machine_ref is urn:machine: followed by plant and machine_code separated by ':'.",
			directQuestion: "How many manufacturing asset records have a matching authoritative machine registration?",
			leftValue: func(i int) string {
				return fmt.Sprintf(`{"plant":"north","machine_code":"m%02d","operational":%t,"cost":%d}`, i, i%2 == 0, int64(9007199254740993)+int64(i))
			}, rightValue: func(i int) string { return fmt.Sprintf(`{"machine_ref":"urn:machine:north:m%02d"}`, i) },
		},
		{
			question: "How many retained research samples resolve to an experimental cohort by the prefix of their specimen label?",
			left:     "lab_samples", right: "lab_cohorts", fieldSearch: "sample_label", mode: "count",
			boolPath: `$["retained"]`, operator: schemacatalog.DelimiterPrefixV1, leftPaths: []string{`$["sample_label"]`}, rightPath: `$["cohort_code"]`, separator: "-", confidence: 0.90,
			descriptionID: "lab-cohort-prefix", description: "Retained research samples. The experimental cohort code is the text before '-' in the specimen sample_label; this is a name-based association, not observed membership.",
			directQuestion: "How many research sample records have a matching experimental cohort code?",
			leftValue: func(i int) string {
				return fmt.Sprintf(`{"sample_label":"cohort%02d-S%02d","retained":%t}`, i, i, i%2 == 0)
			}, rightValue: func(i int) string { return fmt.Sprintf(`{"cohort_code":"cohort%02d"}`, i) },
		},
	}
	negativeCases := []negativeCase{
		{left: "semantic_noise_left", right: "semantic_noise_right", descriptionID: "noise-prefix-control", description: "Test the text before '-' in noise_name as a possible noise_code association.", operator: schemacatalog.DelimiterPrefixV1, leftPaths: []string{`$["noise_name"]`}, rightPath: `$["noise_code"]`, separator: "-", confidence: 0.99, leftValue: func(i int) string { return fmt.Sprintf(`{"noise_name":"P%02d-device"}`, i) }, rightValue: func(i int) string { return fmt.Sprintf(`{"noise_code":"Q%02d"}`, i) }},
		{left: "shipping_packages", right: "shipping_manifest", descriptionID: "shipping-key-control", description: "Test manifest_ref as literal shipment: followed by carrier and tracking separated by ':'.", operator: schemacatalog.SegmentKeyV1, leftPaths: []string{`$["carrier"]`, `$["tracking"]`}, rightPath: `$["manifest_ref"]`, separator: ":", prefix: "shipment:", confidence: 0.98, leftValue: func(i int) string { return fmt.Sprintf(`{"carrier":"carrier%02d","tracking":"track%02d"}`, i, i) }, rightValue: func(i int) string { return fmt.Sprintf(`{"manifest_ref":"shipment:other%02d:missing"}`, i) }},
	}
	if heldout {
		fixtureVersion = "semantic-relationship-heldout-v1"
		unfamiliarCases = []unfamiliarCase{
			{question: "How many viable biospecimen observations resolve to an enrolled trial using the leading segment of their specimen code?", left: "biospecimen_observations", right: "trial_enrollment_registry", fieldSearch: "specimen_code", mode: "count", boolPath: `$["viable"]`, operator: schemacatalog.DelimiterPrefixV1, leftPaths: []string{`$["specimen_code"]`}, rightPath: `$["trial_key"]`, separator: "/", confidence: 0.93, descriptionID: "heldout-trial-prefix", description: "Biospecimen observations and viability. Associate trial_key with the portion before '/' in specimen_code; this is a naming convention rather than observed enrollment.", directQuestion: "How many biospecimen observations have a matching trial enrollment?", leftValue: func(i int) string {
				return fmt.Sprintf(`{"specimen_code":"trial%02d/sample%02d","viable":%t}`, i, i, i%2 == 0)
			}, rightValue: func(i int) string { return fmt.Sprintf(`{"trial_key":"trial%02d"}`, i) }},
			{question: "What is the total billed amount for billable retail line items that resolve to master SKU entries through a composed store and part identifier?", left: "retail_line_items", right: "master_sku_entries", fieldSearch: "part", mode: "sum", boolPath: `$["billable"]`, sumPath: `$["amount"]`, operator: schemacatalog.SegmentKeyV1, leftPaths: []string{`$["store"]`, `$["part"]`}, rightPath: `$["sku_ref"]`, separator: "|", prefix: "sku|", confidence: 0.91, expectedSum: "36028797018963984", descriptionID: "heldout-sku-key", description: "Retail line items and billed amount. Form master SKU sku_ref as literal sku| using store and part separated by '|'.", directQuestion: "How many retail line items have a matching master SKU entry?", leftValue: func(i int) string {
				return fmt.Sprintf(`{"store":"market","part":"p%02d","billable":%t,"amount":%d}`, i, i%2 == 0, int64(9007199254740993)+int64(i))
			}, rightValue: func(i int) string { return fmt.Sprintf(`{"sku_ref":"sku|market|p%02d"}`, i) }},
			{question: "Which priority freight assignments handled by swift resolve to a route directory entry composed from region and lane?", left: "freight_assignments", right: "route_directory", fieldSearch: "lane", mode: "records", boolPath: `$["priority"]`, stringPath: `$["carrier"]`, stringValue: "swift", operator: schemacatalog.SegmentKeyV1, leftPaths: []string{`$["region"]`, `$["lane"]`}, rightPath: `$["route_ref"]`, separator: "/", prefix: "route/", confidence: 0.92, examplePath: `$["carrier"]`, descriptionID: "heldout-route-key", description: "Freight assignments and carriers. Produce route directory route_ref as literal route/ using region and lane separated by '/'.", directQuestion: "How many freight assignments have a matching route directory entry?", leftValue: func(i int) string {
				carrier := "slow"
				if i%2 == 0 {
					carrier = "swift"
				}
				return fmt.Sprintf(`{"region":"west","lane":"l%02d","priority":%t,"carrier":"%s"}`, i, i%2 == 0, carrier)
			}, rightValue: func(i int) string { return fmt.Sprintf(`{"route_ref":"route/west/l%02d"}`, i) }},
			{question: "How many reporting energy meter readings map to a registered site using the prefix of the meter label?", left: "energy_meter_readings", right: "registered_sites", fieldSearch: "meter_label", mode: "count", boolPath: `$["reporting"]`, operator: schemacatalog.DelimiterPrefixV1, leftPaths: []string{`$["meter_label"]`}, rightPath: `$["site_code"]`, separator: "_", confidence: 0.90, descriptionID: "heldout-site-prefix", description: "Energy meter readings. The registered site_code is the text before '_' in meter_label; this is a label convention, not proof of ownership.", directQuestion: "How many energy meter readings have a matching registered site?", leftValue: func(i int) string {
				return fmt.Sprintf(`{"meter_label":"site%02d_meter%02d","reporting":%t}`, i, i, i%2 == 0)
			}, rightValue: func(i int) string { return fmt.Sprintf(`{"site_code":"site%02d"}`, i) }},
		}
		negativeCases = []negativeCase{
			{left: "audit_event_labels", right: "audit_region_codes", descriptionID: "heldout-audit-control", description: "Test the portion before ':' in event_label as a possible region_code association.", operator: schemacatalog.DelimiterPrefixV1, leftPaths: []string{`$["event_label"]`}, rightPath: `$["region_code"]`, separator: ":", confidence: 0.99, leftValue: func(i int) string { return fmt.Sprintf(`{"event_label":"zone%02d:event"}`, i) }, rightValue: func(i int) string { return fmt.Sprintf(`{"region_code":"other%02d"}`, i) }},
			{left: "invoice_line_fragments", right: "invoice_directory", descriptionID: "heldout-invoice-control", description: "Test invoice_ref as literal invoice/ using company and number separated by '/'.", operator: schemacatalog.SegmentKeyV1, leftPaths: []string{`$["company"]`, `$["number"]`}, rightPath: `$["invoice_ref"]`, separator: "/", prefix: "invoice/", confidence: 0.98, leftValue: func(i int) string { return fmt.Sprintf(`{"company":"co%02d","number":"n%02d"}`, i, i) }, rightValue: func(i int) string { return fmt.Sprintf(`{"invoice_ref":"invoice/different%02d/missing"}`, i) }},
		}
	}
	caseForQuestion := func(question string) (unfamiliarCase, bool) {
		for _, candidate := range unfamiliarCases {
			if question == candidate.question {
				return candidate, true
			}
		}
		return unfamiliarCase{}, false
	}
	questionPlan := func(metadata collectionapi.QuestionContext, test unfamiliarCase) (queryspec.Plan, bool) {
		field := func(collection, path string) string {
			for _, candidate := range metadata.Collections {
				if candidate.Collection != collection {
					continue
				}
				for _, f := range candidate.Fields {
					if f.Path == path {
						return f.ID
					}
				}
			}
			return ""
		}
		relation := ""
		for _, candidate := range metadata.Relations {
			definition := candidate.Definition
			if definition.Left.Collection == test.left && definition.Right.Collection == test.right || definition.Left.Collection == test.right && definition.Right.Collection == test.left {
				relation = candidate.ID
				break
			}
		}
		booleanField := field(test.left, test.boolPath)
		if relation == "" || booleanField == "" {
			return queryspec.Plan{}, false
		}
		plan := queryspec.Plan{
			Version: queryspec.JoinTreeV1, Output: test.left, Mode: test.mode, Relations: []string{relation},
			Predicates: []queryspec.Predicate{{Side: test.left, Field: booleanField, Op: queryspec.OpEqual, Value: json.RawMessage("true")}},
			AnyOf:      []queryspec.FilterBranch{}, GroupBy: []string{},
		}
		if test.stringPath != "" {
			stringField := field(test.left, test.stringPath)
			if stringField == "" {
				return queryspec.Plan{}, false
			}
			value, _ := json.Marshal(test.stringValue)
			plan.Predicates = append(plan.Predicates, queryspec.Predicate{Side: test.left, Field: stringField, Op: queryspec.OpEqual, Value: value})
		}
		if test.sumPath != "" {
			plan.SumField = field(test.left, test.sumPath)
			if plan.SumField == "" {
				return queryspec.Plan{}, false
			}
		}
		return plan, true
	}
	proposalFor := func(p prompt, left, right string, leftPaths []string, rightPath, operator, separator, prefix string, confidence float64) map[string]any {
		byCollection := map[string]promptCollection{}
		for _, collection := range p.Collections {
			byCollection[collection.Collection] = collection
		}
		field := func(collection, path string) string {
			for _, candidate := range byCollection[collection].Fields {
				if candidate.Path == path {
					return candidate.ID
				}
			}
			return ""
		}
		rightField := field(right, rightPath)
		leftFields := make([]string, 0, len(leftPaths))
		for _, path := range leftPaths {
			leftField := field(left, path)
			if leftField == "" {
				return nil
			}
			leftFields = append(leftFields, leftField)
		}
		if len(leftFields) == 0 || rightField == "" {
			return nil
		}
		transform := map[string]any{"operator": operator, "fields": leftFields, "separator": separator}
		if prefix != "" {
			transform["prefix"] = prefix
		}
		return map[string]any{
			"definition": map[string]any{
				"left":  map[string]any{"collection": left, "generation": byCollection[left].Generation},
				"right": map[string]any{"collection": right, "generation": byCollection[right].Generation},
				"pairs": []any{map[string]any{"type": "string", "right": rightField, "left_transform": transform}},
			},
			"rationale":  "A bounded typed expression is suggested by the supplied schema and user context; protected data must validate it.",
			"confidence": confidence, "alternatives": []string{"an explicit identifier may exist"},
			"counterexamples": []string{"similar names can be unrelated"},
		}
	}
	scripted := lakeProposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		var p prompt
		if json.Unmarshal(body, &p) != nil {
			return nil, fmt.Errorf("invalid semantic prompt")
		}
		if p.Version == "collection-enrichment-v1" {
			return json.Marshal(map[string]any{"version": p.Version, "decision": map[string]any{"description": "Generated structural retrieval hint", "aliases": []string{}}})
		}
		if p.Version == "collection-discovery-v1" {
			var discovery struct {
				Version       string                         `json:"version"`
				Question      string                         `json:"question"`
				QueryMetadata *collectionapi.QuestionContext `json:"query_metadata"`
			}
			if json.Unmarshal(body, &discovery) != nil {
				return nil, fmt.Errorf("invalid discovery prompt")
			}
			test, ok := caseForQuestion(discovery.Question)
			if !ok {
				return json.Marshal(map[string]any{"version": discovery.Version, "decision": map[string]any{"action": "abstained", "reason": "insufficient_context", "clarification": "No unfamiliar semantic fixture matched."}})
			}
			if discovery.QueryMetadata != nil {
				if plan, grounded := questionPlan(*discovery.QueryMetadata, test); grounded {
					t.Logf("unfamiliar scripted discovery plan left=%s mode=%s relation=%v predicates=%v", test.left, plan.Mode, plan.Relations, plan.Predicates)
					return json.Marshal(map[string]any{"version": discovery.Version, "decision": map[string]any{"action": "query", "collections": []string{test.left, test.right}, "plan": plan}})
				}
			}
			return json.Marshal(map[string]any{"version": discovery.Version, "decision": map[string]any{"action": "search", "search": schemacatalog.CollectionSearch{Limit: 20, FieldText: test.fieldSearch}}})
		}
		if p.Version == collectionapi.QuestionVersion {
			var metadata collectionapi.QuestionContext
			if json.Unmarshal(body, &metadata) != nil {
				return nil, fmt.Errorf("invalid question metadata")
			}
			if test, ok := caseForQuestion(metadata.Question); ok {
				if plan, grounded := questionPlan(metadata, test); grounded {
					t.Logf("unfamiliar scripted final plan left=%s mode=%s relation=%v predicates=%v", test.left, plan.Mode, plan.Relations, plan.Predicates)
					return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
				}
				return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "abstained", "reason": "insufficient_context", "clarification": "The intended constructed relationship was not supplied."}})
			}
			left, right := "", ""
			for _, test := range unfamiliarCases {
				if metadata.Question == test.directQuestion {
					left, right = test.left, test.right
					break
				}
			}
			selected := ""
			for _, relationship := range metadata.Relations {
				definition := relationship.Definition
				if (definition.Left.Collection == left && definition.Right.Collection == right) || (definition.Left.Collection == right && definition.Right.Collection == left) {
					selected = relationship.ID
					break
				}
			}
			if left == "" || selected == "" {
				return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "abstained", "reason": "insufficient_context", "clarification": "The intended constructed relationship was not supplied."}})
			}
			plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Output: left, Mode: "count", Relations: []string{selected}, Predicates: []queryspec.Predicate{}, AnyOf: []queryspec.FilterBranch{}, GroupBy: []string{}}
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
		}
		if p.Version != "semantic-relationship-proposal-v1" {
			return nil, fmt.Errorf("unexpected prompt %q", p.Version)
		}
		proposals := []any{}
		for _, test := range unfamiliarCases {
			if p.TargetCollection != test.left && p.TargetCollection != test.right {
				continue
			}
			if proposal := proposalFor(p, test.left, test.right, test.leftPaths, test.rightPath, test.operator, test.separator, test.prefix, test.confidence); proposal != nil {
				proposals = append(proposals, proposal)
			}
		}
		for _, test := range negativeCases {
			if p.TargetCollection != test.left && p.TargetCollection != test.right {
				continue
			}
			if proposal := proposalFor(p, test.left, test.right, test.leftPaths, test.rightPath, test.operator, test.separator, test.prefix, test.confidence); proposal != nil {
				proposals = append(proposals, proposal)
			}
		}
		return json.Marshal(map[string]any{"version": p.Version, "decision": map[string]any{"proposals": proposals}})
	})
	var planner collectionapi.ModelProvider = scripted
	if live {
		provider, providerErr := modelwire.FromEnv(os.Getenv)
		if providerErr != nil || provider == nil {
			t.Fatal("configured model required", providerErr)
		}
		defer provider.Client().CloseIdleConnections()
		planner = provider
		t.Logf("real-model provider=%s model=%s semantic_prompt=semantic-relationship-proposal-v1 question_prompt=%s", provider.PublicConfig().Backend, provider.PublicConfig().Model, collectionapi.QuestionVersion)
	}

	warehouse, db, _, admission, _ := queueFixture(t)
	modelExampleFields := map[string]map[string]bool{}
	for _, test := range unfamiliarCases {
		if test.examplePath != "" {
			modelExampleFields[test.left] = map[string]bool{}
		}
	}
	h := &acceptanceHTTP{
		t: t, warehouse: warehouse, db: db, a: admission, planner: planner,
		modelExampleFields: modelExampleFields,
	}
	h.open()
	defer h.close()
	gateStarted := time.Now()
	writes := func(collection string, values func(int) string) collectionapi.Schema {
		after := []collectionapi.After{}
		for i := 0; i < 8; i++ {
			id := fmt.Sprintf("r%02d", i)
			mutation := h.write("primary", collection, id, values(i), false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: mutation.op})
		}
		return h.ready("primary", collection, after)
	}
	// Put semantically unhelpful collections ahead of the useful families. Their
	// boolean/date/number-only shapes deliberately cannot produce ordinary value-
	// overlap relationships, but they still create realistic schema/enrichment
	// backlog. Expert-scoped guided work must not wait for this backlog to drain.
	for i := 0; i < distractors; i++ {
		collection := fmt.Sprintf("archive_%03d", i)
		mutation := h.write("primary", collection, "r00", fmt.Sprintf(`{"enabled":%t,"observed_at":"2026-10-%02dT00:00:00Z","ratio":0.5}`, i%2 == 0, i%28+1), false)
		h.ready("primary", collection, []collectionapi.After{{RecordID: "r00", OperationID: mutation.op}})
	}
	generation := map[string]collectionapi.Schema{}
	for _, test := range unfamiliarCases {
		generation[test.left] = writes(test.left, test.leftValue)
		generation[test.right] = writes(test.right, test.rightValue)
	}
	for _, test := range negativeCases {
		generation[test.left] = writes(test.left, test.leftValue)
		generation[test.right] = writes(test.right, test.rightValue)
	}
	// Force one real obsolete semantic revision before any model worker starts.
	// The replacement preserves the record population and query oracle while a
	// newly observed irrelevant field changes the semantic fingerprint. The old
	// enrichment/exploration jobs must be canceled during their durable quiet
	// period and must never reach the provider.
	lateCollection := unfamiliarCases[0].left
	lateRaw := strings.TrimSuffix(unfamiliarCases[0].leftValue(7), "}") + `,"late_observation":"coalesce-me"}`
	late := h.write("primary", lateCollection, "r07", lateRaw, false)
	generation[lateCollection] = h.ready("primary", lateCollection, []collectionapi.After{{RecordID: "r07", OperationID: late.op}})
	for _, test := range unfamiliarCases {
		if test.examplePath == "" {
			continue
		}
		for _, field := range h.fields("primary", test.left, generation[test.left]) {
			if field.Path == test.examplePath {
				h.modelExampleFields[test.left][field.ID] = true
			}
		}
	}
	for _, test := range unfamiliarCases {
		h.metadata("primary", "PUT", "descriptions/"+test.descriptionID, schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{test.left}}, Text: test.description}, 200)
	}
	if distractors > 0 {
		// Attractive but false constructions take the same guided lane. Exact
		// protected-data validation—not queue position or prose confidence—must
		// keep them non-executable while useful guided work becomes ready.
		for _, test := range negativeCases {
			h.metadata("primary", "PUT", "descriptions/"+test.descriptionID, schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{test.left}}, Text: test.description}, 200)
		}
	}
	handlers, err := lakerecords.AutomationHandlers(h.ports, h.repo, planner)
	if err != nil {
		t.Fatal(err)
	}
	stepTimeout := 30 * time.Second
	if live {
		// A semantic exploration step intentionally permits a broad proposal and
		// one independent compiler pass. Hosted reasoning models can use the full
		// per-call timeout twice; keep the integrated gate finite without killing
		// the second valid call at the old aggregate 30-second ceiling.
		stepTimeout = time.Minute
	}
	runner := backgroundwork.Runner{
		Store: h.repo, Handlers: handlers,
		Budget: backgroundwork.Budget{WallTime: stepTimeout, ScanBytes: 512 << 20, MetadataReads: 256, OutputBytes: 256 << 10, ModelCalls: 2, InputTokens: 100_000, OutputTokens: 16_000},
		Lease:  stepTimeout + time.Minute, StepTimeout: stepTimeout, PollInterval: 10 * time.Millisecond,
		CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 10 * time.Millisecond, MaxBackoff: time.Second,
	}
	constructed := map[string]schemacatalog.AutomaticRelationshipRecord{}
	supportedIDs := map[string]map[string]schemacatalog.AutomaticRelationshipRecord{}
	expectedPeer := map[string]string{}
	controlPeer := map[string]string{}
	scanCollections := []string{}
	for _, test := range unfamiliarCases {
		expectedPeer[test.left] = test.right
		scanCollections = append(scanCollections, test.left)
	}
	for _, test := range negativeCases {
		controlPeer[test.left] = test.right
		scanCollections = append(scanCollections, test.left)
	}
	controlStates := func() (int, int) {
		rows, queryErr := db.Query(`SELECT state,
 payload#>>'{evidence,definition,left,collection}',
 payload#>>'{evidence,definition,right,collection}'
FROM json_schema.automatic_relationships
WHERE namespace=$1 AND tenant='acceptance-primary'
 AND payload#>>'{evidence,kind}'=$2
 AND payload#>'{evidence,semantic_exploration}' IS NOT NULL`, warehouse, schemacatalog.AutomaticConstructed)
		if queryErr != nil {
			t.Fatal(queryErr)
		}
		defer rows.Close()
		internalPairs, inferredPairs := map[string]bool{}, map[string]bool{}
		for rows.Next() {
			var state, left, right string
			if scanErr := rows.Scan(&state, &left, &right); scanErr != nil {
				t.Fatal(scanErr)
			}
			for controlLeft, controlRight := range controlPeer {
				if (left == controlLeft && right == controlRight) || (left == controlRight && right == controlLeft) {
					if state == schemacatalog.AutomaticInternal {
						internalPairs[controlLeft] = true
					}
					if state == schemacatalog.AutomaticInferredState {
						inferredPairs[controlLeft] = true
					}
				}
			}
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			t.Fatal(rowsErr)
		}
		return len(internalPairs), len(inferredPairs)
	}
	internal, negativeInferred, nominations, active, supersededClaims := 0, 0, 0, 0, 0
	guidedReadyCalls, guidedReadyActive := int64(-1), int64(0)
	guidedReadyElapsed := time.Duration(0)
	// Hosted proposals can produce more independently validated variants than the
	// deterministic provider. Keep a finite catalog-scaled bound while allowing
	// the four high-signal guided groups to take their fair scheduler turns.
	maxDrainSteps := 512 + distractors*32
	for step := 0; step < maxDrainSteps; step++ {
		if err = runner.RunOnce(context.Background()); err != nil {
			if errors.Is(err, backgroundwork.ErrStaleClaim) {
				supersededClaims++
				continue
			}
			t.Fatal(err)
		}
		for _, collection := range scanCollections {
			page, listErr := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", collection, "", 32)
			if listErr != nil {
				continue
			}
			for _, relationship := range page.Relations {
				if relationship.Evidence.Exploration == nil {
					continue
				}
				definition := relationship.Evidence.Definition
				peer := expectedPeer[collection]
				intendedPair := (definition.Left.Collection == collection && definition.Right.Collection == peer) ||
					(definition.Right.Collection == collection && definition.Left.Collection == peer)
				if intendedPair && relationship.State == schemacatalog.AutomaticInferredState && relationship.Evidence.Inference != nil && relationship.Evidence.Inference.Version == schemacatalog.ConstructedInferredRelationshipVersion {
					if supportedIDs[collection] == nil {
						supportedIDs[collection] = map[string]schemacatalog.AutomaticRelationshipRecord{}
					}
					supportedIDs[collection][relationship.ID] = relationship
					// Refresh the representative on every list pass. Exploration may
					// revise the same relationship while jobs are still draining.
					constructed[collection] = relationship
				}
			}
		}
		// Internal-only relationships are deliberately absent from the public
		// executable listing. Inspect them only once the useful graph is ready;
		// polling JSON payloads on every scheduler step creates avoidable catalog
		// pressure in the large-distractor arm.
		if len(constructed) == len(unfamiliarCases) {
			internal, negativeInferred = controlStates()
		}
		if err = db.QueryRow(`SELECT count(*) FROM json_schema.background_jobs
WHERE namespace=$1 AND state IN ('pending','leased','retry','checkpoint')`, warehouse).Scan(&active); err != nil {
			t.Fatal(err)
		}
		if distractors > 0 && len(constructed) == len(unfamiliarCases) && guidedReadyCalls < 0 {
			if err = db.QueryRow(`SELECT COALESCE(sum(model_calls_started),0) FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant='acceptance-primary'
 AND kind IN ('semantic_enrichment','semantic_relationship_explore','semantic_relationship_guided')`, warehouse).Scan(&guidedReadyCalls); err != nil {
				t.Fatal(err)
			}
			guidedReadyActive = int64(active)
			guidedReadyElapsed = time.Since(gateStarted)
		}
		if len(constructed) == len(unfamiliarCases) && (distractors > 0 && internal >= len(negativeCases) || active == 0 && (live || internal == len(negativeCases))) {
			break
		}
		if active > 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	var semanticCalls, semanticInputUnits, semanticCanceledBeforeClaim, semanticSupersededAfterClaim, semanticSupersededAfterCall int64
	if err = db.QueryRow(`SELECT
 COALESCE(sum(model_calls_started),0),
 COALESCE(sum(model_input_units_started),0),
 count(*) FILTER (WHERE state='canceled' AND last_error='superseded before claim by newer input revisions'),
 count(*) FILTER (WHERE state='canceled' AND last_error='superseded after claim by newer input revisions'),
 count(*) FILTER (WHERE state='canceled' AND model_calls_started>0)
FROM json_schema.background_jobs
WHERE namespace=$1 AND tenant='acceptance-primary'
 AND kind IN ('semantic_enrichment','semantic_relationship_explore','semantic_relationship_guided')`, warehouse).Scan(
		&semanticCalls, &semanticInputUnits, &semanticCanceledBeforeClaim, &semanticSupersededAfterClaim, &semanticSupersededAfterCall); err != nil {
		t.Fatal(err)
	}
	if (distractors == 0 && active != 0) || (distractors > 0 && active == 0) || semanticCalls == 0 || semanticCanceledBeforeClaim < 2 || semanticSupersededAfterCall != 0 {
		t.Fatalf("semantic work did not coalesce before provider calls active=%d calls=%d input_units=%d canceled_before_claim=%d superseded_after_claim=%d superseded_after_call=%d guided_ready_calls=%d guided_ready_active=%d", active, semanticCalls, semanticInputUnits, semanticCanceledBeforeClaim, semanticSupersededAfterClaim, semanticSupersededAfterCall, guidedReadyCalls, guidedReadyActive)
	}
	if distractors > 0 && (guidedReadyCalls < 1 || guidedReadyCalls > 32 || guidedReadyActive == 0) {
		t.Fatalf("guided semantic work did not bypass catalog backlog calls_at_ready=%d active_at_ready=%d elapsed=%s constructed=%v internal_controls=%d negative_inferred=%d final_active=%d calls=%d input_units=%d", guidedReadyCalls, guidedReadyActive, guidedReadyElapsed, constructed, internal, negativeInferred, active, semanticCalls, semanticInputUnits)
	}
	t.Logf("semantic_work fixture=%s catalog_collections=%d calls_started=%d input_units=%d canceled_before_claim=%d superseded_after_claim=%d superseded_after_call=%d drain_steps<=%d", fixtureVersion, distractors+len(unfamiliarCases)*2+len(negativeCases)*2, semanticCalls, semanticInputUnits, semanticCanceledBeforeClaim, semanticSupersededAfterClaim, semanticSupersededAfterCall, maxDrainSteps)
	if distractors > 0 {
		t.Logf("semantic_guided_ready calls_started=%d active_backlog=%d elapsed=%s", guidedReadyCalls, guidedReadyActive, guidedReadyElapsed)
	}
	if err = db.QueryRow(`SELECT count(*) FROM json_schema.automatic_relationships
WHERE namespace=$1 AND tenant='acceptance-primary'
 AND payload#>'{evidence,semantic_exploration}' IS NOT NULL`, warehouse).Scan(&nominations); err != nil {
		t.Fatal(err)
	}
	validInternalControls := internal == len(negativeCases)
	if distractors > 0 {
		validInternalControls = internal >= len(negativeCases)
	}
	if len(constructed) != len(unfamiliarCases) || negativeInferred != 0 || (!live && !validInternalControls) {
		t.Fatal("autonomous proposals did not separate supported and contradicted expressions", constructed, internal, dumpAutomaticStates(t, db, warehouse))
	}
	type executedQuery struct {
		endpoint string
		query    collectionapi.Query
	}
	queries := map[string]executedQuery{}
	foregroundMax := time.Duration(0)
	var concurrentMutation acceptanceMutation
	if distractors > 0 {
		concurrentMutation = h.write("primary", "archive_099", "r00", `{"enabled":false,"observed_at":"2026-10-16T00:00:00Z","ratio":0.75}`, false)
	}
	for collection, relationship := range constructed {
		definition := relationship.Evidence.Definition
		left := definition.Left.Collection
		query := collectionapi.Query{
			Generation:           definition.Left.Generation,
			RightGeneration:      definition.Right.Generation,
			RelationshipRevision: relationship.Revision,
			Plan:                 queryspec.Plan{Collection: left, Relation: relationship.ID, Output: "left", Mode: "count"},
			Limits:               queryspec.Limits{Rows: 100, Bytes: 1 << 20},
		}
		body := h.expect("primary", left, "POST", "/queries/execute", query, "", 200)
		var result collectionapi.Result
		if json.Unmarshal(body, &result) != nil || result.Count != 8 || !result.Complete {
			t.Fatal(collection, string(body))
		}
		queries[collection] = executedQuery{endpoint: left, query: query}
	}
	for _, test := range unfamiliarCases {
		questionStarted := time.Now()
		body := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{
			Question: test.directQuestion,
			Scope:    []collectionapi.QuestionScope{{Collection: test.left}, {Collection: test.right}},
			Limits:   queryspec.Limits{Rows: 100, Bytes: 1 << 20},
		}, 200)
		foregroundMax = max(foregroundMax, time.Since(questionStarted))
		var answer collectionapi.QuestionResult
		decodeErr := json.Unmarshal(body, &answer)
		selectedPair := false
		if len(answer.SelectedRelationships) == 1 {
			selected := answer.SelectedRelationships[0]
			definition := selected.Definition
			selectedPair = selected.Origin == schemacatalog.AutomaticInferredState && selected.Inference != nil && ((definition.Left.Collection == test.left && definition.Right.Collection == test.right) || (definition.Left.Collection == test.right && definition.Right.Collection == test.left))
		}
		if decodeErr != nil || answer.Status != "answered" || answer.Result == nil || answer.Result.Count != 8 || len(answer.SelectedRelationships) != 1 || !selectedPair || len(answer.ExecutedQueries) != 1 {
			t.Fatal("semantic relationship selection", test.left, string(body))
		}
		assertQuestionReplay(t, h, answer)
	}
	fieldIDs := map[string]map[string]string{}
	for _, test := range unfamiliarCases {
		if fieldIDs[test.left] != nil {
			continue
		}
		fieldIDs[test.left] = map[string]string{}
		for _, field := range h.fields("primary", test.left, generation[test.left]) {
			fieldIDs[test.left][field.Path] = field.ID
		}
	}
	repeatMax := make([]time.Duration, repeats)
	for repeat := 0; repeat < repeats; repeat++ {
		for _, test := range unfamiliarCases {
			questionStarted := time.Now()
			body := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{
				Question: test.question, Discover: true, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20},
			}, 200)
			elapsed := time.Since(questionStarted)
			foregroundMax = max(foregroundMax, elapsed)
			repeatMax[repeat] = max(repeatMax[repeat], elapsed)
			var answer collectionapi.QuestionResult
			if json.Unmarshal(body, &answer) != nil || answer.Status != "answered" || answer.Result == nil || !answer.Result.Complete ||
				answer.Result.Count != 4 || len(answer.ExecutedQueries) != 1 || answer.Discovery == nil {
				t.Fatal("unfamiliar semantic answer", repeat, test.left, string(body))
			}
			if len(answer.SelectedRelationships) != 1 {
				t.Fatal("unfamiliar semantic relationship cardinality", repeat, test.left, string(body))
			}
			selected := answer.SelectedRelationships[0]
			if _, registered := supportedIDs[test.left][selected.ID]; !registered ||
				selected.Origin != schemacatalog.AutomaticInferredState || selected.Inference == nil {
				t.Fatal("unfamiliar semantic relationship", repeat, test.left, string(body))
			}
			selectedOperator := ""
			for _, pair := range selected.Definition.Pairs {
				if pair.LeftTransform != nil {
					selectedOperator = pair.LeftTransform.Operator
				}
				if pair.RightTransform != nil {
					selectedOperator = pair.RightTransform.Operator
				}
			}
			if selectedOperator != test.operator {
				t.Fatalf("wrong unfamiliar transform for %s: got=%s want=%s response=%s", test.left, selectedOperator, test.operator, body)
			}
			selectedScope := map[string]bool{}
			for _, scope := range answer.Discovery.SelectedScope {
				selectedScope[scope.Collection] = true
			}
			if len(selectedScope) != 2 || !selectedScope[test.left] || !selectedScope[test.right] {
				t.Fatal("wrong unfamiliar graph scope", repeat, test.left, selectedScope, string(body))
			}
			candidateRecall := false
			for _, candidate := range answer.Discovery.Candidates {
				candidateRecall = candidateRecall || candidate.Collection == test.left
			}
			for _, search := range answer.Discovery.Searches {
				for _, candidate := range search.Page.Collections {
					candidateRecall = candidateRecall || candidate.Collection == test.left
				}
			}
			if !candidateRecall {
				t.Fatal("unfamiliar output collection was not retrieved as a candidate", repeat, test.left, string(body))
			}
			plan := answer.ExecutedQueries[0].Plan
			if plan.Version != queryspec.JoinTreeV1 || plan.Output != test.left || plan.Mode != test.mode ||
				len(plan.Relations) != 1 || plan.Relations[0] != selected.ID || len(plan.AnyOf) != 0 || len(plan.GroupBy) != 0 {
				t.Fatal("wrong unfamiliar plan shape", repeat, test.left, string(body))
			}
			expectedPredicates := map[string]string{fieldIDs[test.left][test.boolPath]: "true"}
			if test.stringPath != "" {
				encoded, _ := json.Marshal(test.stringValue)
				expectedPredicates[fieldIDs[test.left][test.stringPath]] = string(encoded)
			}
			if len(plan.Predicates) != len(expectedPredicates) {
				t.Fatal("wrong unfamiliar predicate count", repeat, test.left, string(body))
			}
			for _, predicate := range plan.Predicates {
				if predicate.Side != test.left || predicate.Op != queryspec.OpEqual || expectedPredicates[predicate.Field] != string(predicate.Value) {
					t.Fatal("wrong unfamiliar predicate", repeat, test.left, predicate, string(body))
				}
				delete(expectedPredicates, predicate.Field)
			}
			if len(expectedPredicates) != 0 {
				t.Fatal("missing unfamiliar predicates", repeat, test.left, expectedPredicates, string(body))
			}
			switch test.mode {
			case "count":
				if answer.Result.Sum != nil || len(answer.Result.Records) != 0 {
					t.Fatal("count returned the wrong result shape", repeat, test.left, string(body))
				}
			case "records":
				if len(answer.Result.Records) != 4 {
					t.Fatal("record result cardinality", repeat, test.left, string(body))
				}
				for _, record := range answer.Result.Records {
					var index int
					if _, err := fmt.Sscanf(record.ID, "r%02d", &index); err != nil || index%2 != 0 {
						t.Fatal("unexpected unfamiliar record", record, string(body))
					}
					want := test.leftValue(index)
					if record.Raw != want {
						t.Fatal("unfamiliar raw bytes changed", record.ID, record.Raw, want)
					}
				}
			case "sum":
				if plan.SumField != fieldIDs[test.left][test.sumPath] || answer.Result.Sum == nil || *answer.Result.Sum != test.expectedSum {
					t.Fatal("unfamiliar exact sum", repeat, test.left, string(body))
				}
			}
			assertQuestionReplay(t, h, answer)
		}
		t.Logf("semantic_question_repeat fixture=%s repeat=%d/%d max_latency=%s exact=%d/%d", fixtureVersion, repeat+1, repeats, repeatMax[repeat], len(unfamiliarCases), len(unfamiliarCases))
	}
	if distractors > 0 {
		h.ready("primary", "archive_099", []collectionapi.After{{RecordID: "r00", OperationID: concurrentMutation.op}})
		t.Logf("semantic_foreground active_backlog_at_ready=%d replacement_operation=%s question_latency_max=%s", guidedReadyActive, concurrentMutation.op, foregroundMax)
	}
	overrideCase := unfamiliarCases[0]
	overrideRelationship := constructed[overrideCase.left]
	h.metadata("primary", "PUT", "relationships/user-semantic-override", schemacatalog.RelationWrite{Definition: overrideRelationship.Evidence.Definition}, 200)
	overrideQuery := queries[overrideCase.left]
	h.expect("primary", overrideQuery.endpoint, "POST", "/queries/execute", overrideQuery.query, "", 409)
	totalQuestionRuns := len(unfamiliarCases) * repeats
	t.Logf("semantic relationship scoreboard fixture=%s live=%t nominations=%d supported_nominations=%d/%d internal_negatives=%d negative_inferred=0 scoped_selection=%d/%d unfamiliar_discovery=%d/%d strict_transform_predicate_answer_replay=%d/%d direct_execution=%d/%d user_override_fence=1/1 foreground_max=%s superseded_claims=%d; warehouse=%s", fixtureVersion, live, nominations, len(constructed), len(unfamiliarCases), internal, len(unfamiliarCases), len(unfamiliarCases), totalQuestionRuns, totalQuestionRuns, totalQuestionRuns, totalQuestionRuns, len(queries), len(unfamiliarCases), foregroundMax, supersededClaims, warehouse)
}
