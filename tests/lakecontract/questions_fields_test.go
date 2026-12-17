package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeQuestionWideFields(t *testing.T) { runLakeQuestionWideFields(t, false) }
func TestLakeQuestionWideWrites(t *testing.T) { runLakeQuestionWideFields(t, false, "mutation") }
func TestLakeQuestionDiscoveryWrites(t *testing.T) {
	runLakeQuestionWideFields(t, false, "discovery-mutation")
}
func TestLakeQuestionDiscoveryWritesLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runLakeQuestionWideFields(t, true, "discovery-mutation")
}
func TestLakeQuestionWideWritesLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runLakeQuestionWideFields(t, true, "mutation")
}
func TestLakeQuestionDescribedFields(t *testing.T) {
	runLakeQuestionWideFields(t, false, "descriptions")
}
func TestLakeQuestionPagedDescriptions(t *testing.T) { runLakeQuestionWideFields(t, false, "paged") }
func TestLakeQuestionPagedDescriptionsLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runLakeQuestionWideFields(t, true, "paged")
}
func TestLakeQuestionDescribedFieldsLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runLakeQuestionWideFields(t, true, "descriptions")
}
func TestLakeQuestionWideFieldsLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runLakeQuestionWideFields(t, true)
}

// Protocol probe, NOT a natural-language accuracy trial: force one ordinary
// enumeration page so the provider must accept nonempty field/cursor enums.
func TestLakeQuestionWideFieldPageProtocolLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runLakeQuestionWideFields(t, true, "enumeration")
}

// Scripted recovery control, not live-model accuracy: a failed first lookup
// must still allow a useful lookup and an exact bucket-backed array answer.
func TestLakeQuestionWideFieldRecovery(t *testing.T) {
	runLakeQuestionWideFields(t, false, "recovery")
}

// New development fixture: keys needed for answers sort after 180 irrelevant
// fields. Result oracles are independent of the model's search terms/plans.
func runLakeQuestionWideFields(t *testing.T, live bool, controls ...string) {
	control := ""
	if len(controls) > 0 {
		control = controls[0]
	}
	sustained := control == "sustained" || control == "sustained-described"
	diagnostic := control == "retrieval-diagnostic" || control == "retrieval-diagnostic-described"
	retrievalLoad := control == "retrieval-load" || control == "retrieval-load-described" || diagnostic
	ingest := control == "ingest" || control == "ingest-described" || retrievalLoad
	capacity := control == "capacity" || control == "capacity-described" || ingest
	paged := control == "paged" || control == "sustained-described" || control == "capacity-described" || control == "ingest-described" || control == "retrieval-load-described" || control == "retrieval-diagnostic-described"
	descriptions := control == "descriptions" || paged
	mutation := control == "mutation" || control == "discovery-mutation"
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	if live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	warehouse, db, store, a, _ := queueFixture(t)
	if retrievalLoad {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		a, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	var provider collectionapi.ModelProvider
	var usage *questionUsageTransport
	concurrent := &capacityPlanner{opaque: descriptions}
	if retrievalLoad {
		concurrent.trace = t.Logf
	}
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		if capacity {
			concurrent.usage = &sustainedUsage{base: p.Client().Transport}
			p.Client().Transport = concurrent.usage
		} else {
			usage = &questionUsageTransport{base: p.Client().Transport}
			p.Client().Transport = usage
			defer func() { t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output) }()
		}
		t.Logf("model=%s provider=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
		provider = p
	}
	var current string
	var plan queryspec.Plan
	var lookups []collectionapi.QuestionFieldLookup
	step := 0
	script := lakeProposalFunc(func(_ context.Context, _ string, b []byte, outputSchema map[string]any) ([]byte, error) {
		var meta struct {
			collectionapi.QuestionContext
			Navigation    *collectionapi.QuestionFieldNavigation `json:"field_navigation"`
			QueryMetadata *collectionapi.QuestionContext         `json:"query_metadata"`
			Searches      []any                                  `json:"searches"`
			Inspections   []struct {
				Collection string `json:"collection"`
			} `json:"inspections"`
		}
		if json.Unmarshal(b, &meta) != nil {
			return nil, fmt.Errorf("invalid metadata")
		}
		if meta.Version == "collection-discovery-v1" {
			routesAllowed := discoverySchemaOffersCollection(outputSchema, "routes")
			teamsAllowed := discoverySchemaOffersCollection(outputSchema, "teams")
			queryMetadataReady := questionMetadataHasCollection(meta.QueryMetadata, "parcels")
			if current == "multi-join-sum" {
				queryMetadataReady = queryMetadataReady && questionMetadataHasCollection(meta.QueryMetadata, "routes") && questionMetadataHasCollection(meta.QueryMetadata, "teams")
			}
			if queryMetadataReady && meta.Navigation != nil && current != "unknown" {
				scope := []string{"parcels"}
				if current == "multi-join-sum" {
					scope = []string{"parcels", "routes", "teams"}
				}
				return json.Marshal(map[string]any{"version": meta.Version, "decision": map[string]any{"action": "query", "collections": scope, "plan": plan}})
			}
			decision := map[string]any{"action": "select_fields", "collections": []string{"parcels"}, "field_searches": lookups}
			if current == "multi-join-sum" {
				decision["collections"] = []string{"parcels", "routes", "teams"}
				if meta.QueryMetadata != nil && !questionMetadataHasCollection(meta.QueryMetadata, "routes") {
					decision = map[string]any{"action": "resolve", "collection": "routes"}
				} else if meta.QueryMetadata != nil && !questionMetadataHasCollection(meta.QueryMetadata, "teams") {
					decision = map[string]any{"action": "resolve", "collection": "teams"}
				} else if !routesAllowed {
					decision = map[string]any{"action": "resolve", "collection": "routes"}
				} else if discoverySchemaOffersActionCollection(outputSchema, "inspect", "routes") {
					decision = map[string]any{"action": "inspect", "collection": "routes"}
				} else if !teamsAllowed {
					decision = map[string]any{"action": "resolve", "collection": "teams"}
				}
			}
			action, _ := decision["action"].(string)
			if paged && action != "inspect" && action != "search" && action != "resolve" {
				decision = map[string]any{"action": "select_descriptions", "collections": []string{"parcels"}, "description_searches": []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "measurement"}}}
				if sustained && current == "multi-join-sum" {
					decision["collections"] = []string{"parcels", "routes", "teams"}
					decision["description_searches"] = []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "measurement"}, {Collection: "parcels", Text: "insured"}, {Collection: "teams", Text: "operational"}}
				}
				if sustained && current == "zero" {
					decision["description_searches"] = []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "insured"}}
				}
			}
			if len(meta.Searches) == 0 && current != "multi-join-sum" {
				decision = map[string]any{"action": "search", "search": map[string]any{"text": "parcels", "field_text": "", "after_collection": "", "limit": 20}}
			}
			if sustained && len(meta.Searches) > 0 {
				// A stale profile may prevent optional handoff preparation. Scripted
				// providers must obey the actual offered actions, just like real ones.
				encoded, _ := json.Marshal(outputSchema)
				action, _ := decision["action"].(string)
				if (action == "select_fields" || action == "select_descriptions") && !strings.Contains(string(encoded), `"`+action+`"`) {
					decision = map[string]any{"action": "select", "collections": decision["collections"]}
				}
			}
			return json.Marshal(map[string]any{"version": meta.Version, "decision": decision})
		}
		if meta.Navigation == nil {
			t.Error("wide schema bypassed navigation")
		}
		step++
		if paged && step == 1 && (meta.DescriptionNavigation == nil || len(meta.DescriptionNavigation.Searches) == 0) {
			terms := []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "measurement"}}
			switch current {
			case "multi-join-sum":
				terms = append(terms, collectionapi.QuestionDescriptionLookup{Collection: "parcels", Text: "insured"}, collectionapi.QuestionDescriptionLookup{Collection: "teams", Text: "operational"})
			case "zero":
				terms = []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "insured"}}
			case "unknown":
				terms = []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "absentTelemetryCode"}}
			case "ambiguous":
				terms = []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "charge"}}
			}
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "descriptions", "searches": terms}})
		}
		if step == 1 && len(meta.Navigation.Searches) == 0 {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "fields", "searches": lookups}})
		}
		if current == "unknown" {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "abstained", "reason": "insufficient_context", "clarification": "The required field is unresolved."}})
		}
		if current == "ambiguous" {
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "abstained", "reason": "ambiguous_request", "clarification": "Which charge do you mean?"}})
		}
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": plan}})
	})
	if !live {
		provider = script
	}
	calls := 0
	var mutateDuringPlanning func()
	measured := lakeProposalFunc(func(ctx context.Context, instructions string, b []byte, schema map[string]any) ([]byte, error) {
		calls++
		if control == "enumeration" && calls == 1 {
			t.Log("protocol probe: scripted first-page enumeration, not model navigation")
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "fields", "searches": []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: ""}}}})
		}
		if control == "recovery" && calls <= 2 {
			text := "absentFieldAlias"
			if calls == 2 {
				text = "zzReadings"
			}
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "fields", "searches": []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: text}}}})
		}
		started := time.Now()
		if sustained && !live {
			timer := time.NewTimer(1600 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		var inputBefore, outputBefore int64
		if usage != nil {
			inputBefore, outputBefore = usage.input, usage.output
		}
		if live && sustained {
			var metadata struct {
				Searches []struct {
					Page struct {
						Collections    []json.RawMessage `json:"collections"`
						NextCollection string            `json:"next_collection"`
					} `json:"page"`
				} `json:"searches"`
				Inspections   []json.RawMessage `json:"inspections"`
				QueryMetadata json.RawMessage   `json:"query_metadata"`
			}
			if json.Unmarshal(b, &metadata) == nil {
				candidates, partial := 0, false
				for _, search := range metadata.Searches {
					candidates += len(search.Page.Collections)
					partial = partial || search.Page.NextCollection != ""
				}
				t.Logf("discovery_stage searches=%d candidates=%d partial=%t inspections=%d query_metadata=%t", len(metadata.Searches), candidates, partial, len(metadata.Inspections), len(metadata.QueryMetadata) > 0)
			}
		}
		out, err := provider.ProposeStructured(ctx, instructions, b, schema)
		providerElapsed := time.Since(started)
		writeStarted := time.Now()
		// Controlled overlap: publish through the real API after every provider
		// call and before its decision is consumed. This is not sustained-load
		// qualification or model latency: the measured wrapper includes the write.
		if err == nil && mutateDuringPlanning != nil {
			mutateDuringPlanning()
		}
		writeElapsed := time.Since(writeStarted)
		// Log only bounded application-owned categories and counts, never the
		// question, raw provider body, metadata, reasoning text or credentials.
		var decision struct {
			Decision struct{ Action, Status string } `json:"decision"`
		}
		_ = json.Unmarshal(out, &decision)
		action := decision.Decision.Action
		if action == "" {
			action = decision.Decision.Status
		}
		switch action {
		case "resolve", "search", "inspect", "select", "select_fields", "select_descriptions", "fields", "descriptions", "query", "abstained":
		default:
			action = "unavailable"
		}
		encodedSchema, _ := json.Marshal(schema)
		var inputTokens, outputTokens int64
		if usage != nil {
			inputTokens, outputTokens = usage.input-inputBefore, usage.output-outputBefore
		}
		t.Logf("stage_timing case=%s call=%d action=%s provider_ms=%d write_ms=%d instructions_bytes=%d schema_bytes=%d proposal_bytes=%d input_tokens=%d output_tokens=%d", current, calls, action, providerElapsed.Milliseconds(), writeElapsed.Milliseconds(), len(instructions), len(encodedSchema), len(out), inputTokens, outputTokens)
		if live && descriptions {
			// Synthetic fixture only: log the extracted lookup decision, never
			// provider response bodies, headers, credentials or raw input records.
			var d struct {
				Version  string `json:"version"`
				Decision struct {
					Status        string                              `json:"status"`
					Action        string                              `json:"action"`
					Searches      []collectionapi.QuestionFieldLookup `json:"searches"`
					FieldSearches []collectionapi.QuestionFieldLookup `json:"field_searches"`
					Search        *schemacatalog.CollectionSearch     `json:"search,omitempty"`
					Collection    string                              `json:"collection,omitempty"`
				} `json:"decision"`
			}
			if json.Unmarshal(out, &d) == nil {
				safe, _ := json.Marshal(d)
				t.Logf("lookup_decision=%s", safe)
			}
		}
		t.Logf("model_timing case=%s call=%d elapsed_ms=%d context_bytes=%d failed=%t", current, calls, time.Since(started).Milliseconds(), len(b), err != nil)
		if err != nil {
			// modelwire redacts transport errors and exposes only HTTP status or
			// bounded application-owned schema diagnostics, never response bodies.
			t.Logf("provider_diagnostic: %v", err)
		}
		return out, err
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: measured}
	if sustained || capacity {
		h.measureCatalog = &measuredQuestionCatalog{}
	}
	if capacity {
		if live {
			concurrent.provider = provider
		}
		h.planner = concurrent
		h.measureExecution = &capacityExecutor{}
		if retrievalLoad {
			h.measureExecution.trace = t.Logf
		}
	}
	if ingest {
		h.ingestEvidence = newIngestEvidence()
		h.measureCatalog.observe = h.ingestEvidence.schema
	}
	h.open()
	defer h.close()
	if retrievalLoad {
		defer func() { b, _ := json.Marshal(h.api.QuestionPreparationStats()); t.Logf("preparation_summary %s", b) }()
	}
	docs := map[string]map[string]string{
		"parcels": {
			"p1": `{"zzAccount":"A","zzRoute":"r","zzCost":9007199254740993,"zzReadings":[{"sensor":"alpha","value":20}]}`,
			"p2": `{"zzAccount":"A","zzRoute":"r","zzCost":3,"zzReadings":[{"sensor":"alpha","value":5},{"sensor":"beta","value":20}]}`,
			"p3": `{"zzAccount":"B","zzRoute":"r","zzCost":7,"zzReadings":[{"sensor":"alpha","value":30}]}`,
		},
		"routes": {
			"r1": `{"zzAccount":"A","zzRoute":"r","zzTeam":"t"}`,
			"r2": `{"zzAccount":"A","zzRoute":"r","zzTeam":"t"}`,
			"r3": `{"zzAccount":"B","zzRoute":"r","zzTeam":"off"}`,
		},
		"teams": {
			"t1": `{"zzID":"t","zzEnabled":true}`,
			"t2": `{"zzID":"off","zzEnabled":false}`,
		},
	}
	generations := map[string]collectionapi.Schema{}
	fields := map[string]map[string]string{}
	opaque := strings.NewReplacer("zzReadings", "z7", "sensor", "k", "value", "v", "zzCost", "p9", "zzEnabled", "e2")
	for _, col := range []string{"parcels", "routes", "teams"} {
		after := []collectionapi.After{}
		for id, raw := range docs[col] {
			if descriptions {
				raw = opaque.Replace(raw)
			}
			var doc map[string]any
			// Preserve exact integers while adding irrelevant schema width.
			var data map[string]json.RawMessage
			if json.Unmarshal([]byte(raw), &data) != nil {
				t.Fatal("fixture")
			}
			doc = map[string]any{}
			for k, v := range data {
				doc[k] = v
			}
			padding := 180
			if retrievalLoad {
				padding = 512
			}
			for i := 0; i < padding; i++ {
				doc[fmt.Sprintf("attr%03d", i)] = i
			}
			b, _ := json.Marshal(doc)
			raw = " " + string(b) + "\n"
			docs[col][id] = raw
			m := h.write("primary", col, id, raw, false)
			after = append(after, collectionapi.After{RecordID: id, OperationID: m.op})
		}
		g := h.ready("primary", col, after)
		generations[col] = g
		fields[col] = map[string]string{}
		fs := h.fields("primary", col, g)
		if len(fs) < 180 {
			t.Fatal("fixture not wide")
		}
		if retrievalLoad && len(fs) <= 512 {
			t.Fatal("wide retrieval fixture was truncated", col, len(fs))
		}
		for _, f := range fs {
			fields[col][f.Path] = f.ID
		}
		if descriptions {
			// Test-only aliases let the same independent result oracle exercise
			// an opaque-schema variant; these aliases never reach the planner.
			for _, path := range []string{`$["zzReadings"][]["sensor"]`, `$["zzReadings"][]["value"]`, `$["zzCost"]`, `$["zzEnabled"]`} {
				if id := fields[col][opaque.Replace(path)]; id != "" {
					fields[col][path] = id
				}
			}
		}
	}
	field := func(col, key string) string { return fields[col][`$["`+key+`"]`] }
	if descriptions {
		for _, d := range []struct{ id, col, field, text string }{
			{"channel", "parcels", fields["parcels"][`$["zzReadings"][]["sensor"]`], "Measurement channel identifier. A channel and its temperature belong to the same measurement entry."},
			{"temperature", "parcels", fields["parcels"][`$["zzReadings"][]["value"]`], "Temperature in degrees Celsius for this measurement entry, not a parcel-level aggregate."},
			{"insured", "parcels", field("parcels", "zzCost"), "Insured value of the parcel in cents."},
			{"operating", "teams", field("teams", "zzEnabled"), "Whether the team is operational. True means operational."},
			{"charge-a", "parcels", field("parcels", "attr178"), "Charge in cents. This is one of two distinct charges; an unqualified request for charge is ambiguous."},
			{"charge-b", "parcels", field("parcels", "attr179"), "Charge in cents. This is the other distinct charge; neither charge takes precedence."},
		} {
			h.metadata("primary", "PUT", "descriptions/"+d.id, schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{d.col}, Field: d.field}, Text: d.text}, 200)
		}
	}
	if paged {
		for _, col := range []string{"parcels", "teams"} {
			for i := 0; i < 48; i++ {
				h.metadata("primary", "PUT", fmt.Sprintf("descriptions/a-%s-%03d", col, i), schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{col}, Field: field(col, fmt.Sprintf("attr%03d", i))}, Text: "Archival bookkeeping attribute."}, 200)
			}
		}
	}
	defs := map[string]schemacatalog.RelationDefinition{
		"route": {Left: schemacatalog.RelationEndpoint{Collection: "parcels", Generation: generations["parcels"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "routes", Generation: generations["routes"].Generation}, Pairs: []schemacatalog.RelationPair{{Left: field("parcels", "zzAccount"), Right: field("routes", "zzAccount"), Type: "string"}, {Left: field("parcels", "zzRoute"), Right: field("routes", "zzRoute"), Type: "string"}}},
		"team":  {Left: schemacatalog.RelationEndpoint{Collection: "routes", Generation: generations["routes"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "teams", Generation: generations["teams"].Generation}, Pairs: []schemacatalog.RelationPair{{Left: field("routes", "zzTeam"), Right: field("teams", "zzID"), Type: "string"}}},
	}
	for id, d := range defs {
		h.metadata("primary", "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: d}, 200)
		h.metadata("primary", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	}
	cases := []struct {
		name, question, mode, sum string
		join, discover            bool
		count                     int64
		records                   map[string]string
	}{
		{"array", "Return original parcels containing an alpha sensor reading with value greater than 10 in that same zzReadings element.", "records", "", false, false, 2, map[string]string{"p1": docs["parcels"]["p1"], "p3": docs["parcels"]["p3"]}},
		{"multi-join-sum", "What is the total zzCost of parcels with an alpha sensor reading whose value is greater than 10 in that same zzReadings element, connected via the approved route and team relationships to a team with zzEnabled true?", "sum", "9007199254740993", true, false, 1, nil},
		{"zero", "How many parcels have zzCost equal to 999?", "count", "", false, false, 0, nil},
		{"unknown", "How many parcels have absentTelemetryCode equal to R-8?", "count", "", false, false, 0, nil},
		{"discovered-array", "Return original parcels containing an alpha sensor reading with value greater than 10 in that same zzReadings element.", "records", "", false, true, 2, map[string]string{"p1": docs["parcels"]["p1"], "p3": docs["parcels"]["p3"]}},
	}
	if descriptions {
		cases[0].question = "Return original parcels with a measurement on channel alpha whose temperature exceeds 10 degrees Celsius in that same measurement entry."
		cases[1].question = "What is the total insured value in cents of parcels with a measurement on channel alpha whose temperature exceeds 10 degrees Celsius in that same entry, connected via the approved route and team relationships to an operational team?"
		cases[2].question = "How many parcels have an insured value of exactly 999 cents?"
		cases[4].question = cases[0].question
		ambiguous := cases[2]
		ambiguous.name, ambiguous.question = "ambiguous", "What is the total charge in cents for parcels?"
		cases = append(cases, ambiguous)
	}
	if capacity {
		if retrievalLoad {
			seedRetrievalCatalog(t, h)
			for i := range cases {
				cases[i].question = strings.ReplaceAll(cases[i].question, "parcels", "current cold-chain consignments")
			}
		}
		var work []capacityCase
		for _, i := range []int{0, 1, 2, 4} {
			work = append(work, capacityCase{name: cases[i].name, question: cases[i].question})
		}
		concurrent.configure(work, fields)
		if diagnostic {
			for _, tc := range work[:3] {
				out := retrievalQuestion(context.Background(), h.server.URL, tc.question)
				b, _ := json.Marshal(h.api.QuestionPreparationStats())
				t.Logf("preparation_case=%s status=%d stats=%s", tc.name, out.status, b)
				if out.err != nil || out.status != 200 {
					t.Fatal("diagnostic question failed", out.err, out.status)
				}
			}
			return
		}
		if ingest {
			runWideIngest(t, h, concurrent, docs, generations, work, retrievalLoad)
			return
		}
		runWideCapacity(t, h, concurrent, docs, generations, work)
		return
	}
	mutations := 0
	if mutation {
		mutateDuringPlanning = func() {
			mutations++
			var doc map[string]json.RawMessage
			if err := json.Unmarshal([]byte(docs["parcels"]["p1"]), &doc); err != nil {
				t.Fatal(err)
			}
			doc["zzCost"] = json.RawMessage(fmt.Sprintf("%d", int64(9007199254740993)+int64(mutations)))
			b, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			raw := " " + string(b) + "\n"
			m := h.write("primary", "parcels", "p1", raw, false)
			g := h.ready("primary", "parcels", []collectionapi.After{{RecordID: "p1", OperationID: m.op}})
			docs["parcels"]["p1"], generations["parcels"] = raw, g
			t.Logf("wide_write n=%d generation=%d", mutations, g.Generation)
		}
	}
	var load *wideSustained
	if sustained {
		load = newWideSustained(h, docs, generations, descriptions)
		defer load.ticker.Stop()
		// Four loaded questions, then two quiescent recovery/replay controls.
		cases = append(cases[:3:3], cases[4], cases[0], cases[1])
	}
	for index, tc := range cases {
		loaded := sustained && index < 4
		if sustained {
			tc.discover = true
		}
		if control == "mutation" && tc.discover {
			continue
		} // Discovery scope fences are a separate gate.
		if control == "discovery-mutation" {
			if tc.discover {
				continue // same array question already covered below
			}
			tc.discover = true
		}
		if (control == "enumeration" && tc.name != "unknown") || (control == "recovery" && tc.name != "array") {
			continue
		}
		testName := tc.name
		if sustained && !loaded {
			testName = "recovery-" + testName
		}
		t.Run(testName, func(t *testing.T) {
			parent := h.t
			h.t = t
			defer func() { h.t = parent }()
			current = tc.name
			calls = 0
			step = 0
			plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "parcels", Output: "parcels", Mode: tc.mode}
			lookups = []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: "zzReadings"}}
			plan.Predicates = []queryspec.Predicate{{Side: "parcels", Field: fields["parcels"][`$["zzReadings"][]["sensor"]`], Op: "eq", Value: json.RawMessage(`"alpha"`)}, {Side: "parcels", Field: fields["parcels"][`$["zzReadings"][]["value"]`], Op: "gt", Value: json.RawMessage("10")}}
			scope := []collectionapi.QuestionScope{{Collection: "parcels"}}
			if tc.join {
				scope = append(scope, collectionapi.QuestionScope{Collection: "routes"}, collectionapi.QuestionScope{Collection: "teams"})
				lookups = append(lookups, collectionapi.QuestionFieldLookup{Collection: "parcels", Text: "zzCost"}, collectionapi.QuestionFieldLookup{Collection: "teams", Text: "zzEnabled"})
				plan.Relations = []string{"route", "team"}
				plan.SumField = field("parcels", "zzCost")
				plan.Predicates = append(plan.Predicates, queryspec.Predicate{Side: "teams", Field: field("teams", "zzEnabled"), Op: "eq", Value: json.RawMessage("true")})
			}
			if tc.name == "zero" {
				lookups = []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: "zzCost"}}
				plan.Predicates = []queryspec.Predicate{{Side: "parcels", Field: field("parcels", "zzCost"), Op: "eq", Value: json.RawMessage("999")}}
			}
			if tc.name == "unknown" {
				lookups = []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: "absentTelemetryCode"}}
			}
			if descriptions && tc.name != "unknown" {
				lookups = []collectionapi.QuestionFieldLookup{{Collection: "parcels", DescriptionID: "channel"}, {Collection: "parcels", DescriptionID: "temperature"}}
				if tc.join {
					lookups = append(lookups, collectionapi.QuestionFieldLookup{Collection: "parcels", DescriptionID: "insured"}, collectionapi.QuestionFieldLookup{Collection: "teams", DescriptionID: "operating"})
				}
				if tc.name == "zero" {
					lookups = []collectionapi.QuestionFieldLookup{{Collection: "parcels", DescriptionID: "insured"}}
				}
				if tc.name == "ambiguous" {
					lookups = []collectionapi.QuestionFieldLookup{{Collection: "parcels", DescriptionID: "charge-a"}, {Collection: "parcels", DescriptionID: "charge-b"}}
				}
			}
			if tc.discover {
				scope = nil
			}
			started := time.Now()
			if sustained {
				var reply sustainedReply
				var minimum map[string]int64
				if loaded {
					reply, minimum = load.request(tc.question)
				} else {
					reply = sustainedRequest(h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: tc.question}, Discover: true}, 0)
				}
				var out collectionapi.QuestionResult
				decodeErr := json.Unmarshal(reply.body, &out)
				var failure struct {
					Error string `json:"error"`
				}
				_ = json.Unmarshal(reply.body, &failure)
				t.Logf("sustained_answer loaded=%t status=%d answer=%s reason=%s error=%s attempts=%d elapsed_ms=%d", loaded, reply.status, out.Status, out.Reason, failure.Error, out.Attempts, reply.elapsed.Milliseconds())
				if reply.err != nil || reply.status != 200 || decodeErr != nil || out.Status != "answered" {
					if out.Result != nil || len(out.ExecutedQueries) != 0 {
						t.Fatal("failed question leaked data/plan")
					}
					load.unavailable++
					t.Errorf("supported question unavailable: status=%d transport_error=%t", reply.status, reply.err != nil)
					return
				}
				if err := load.grade(tc.name, out, minimum); err != nil {
					t.Fatal(err)
				}
				if loaded {
					load.answered++
				} else {
					assertQuestionReplay(t, h, out)
				}
				return
			}
			b := h.metadata("primary", "POST", "questions", collectionapi.QuestionRequest{Discover: tc.discover, Question: tc.question, Scope: scope, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}, 200)
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal("invalid response")
			}
			if mutation {
				wantCalls := 2
				if tc.discover && tc.name == "unknown" {
					wantCalls = 3
				}
				if out.Attempts != calls || (!live && calls != wantCalls) {
					t.Fatalf("unexpected inference budget: attempts=%d calls=%d", out.Attempts, calls)
				}
				if out.Result != nil {
					found := false
					for _, v := range out.Result.Collections {
						if v.Collection == "parcels" {
							found = v.Generation == generations["parcels"].Generation && v.Source == generations["parcels"].Source
						}
					}
					if !found {
						t.Fatal("answer did not use the last published source")
					}
				}
				if tc.sum != "" {
					tc.sum = fmt.Sprintf("%d", int64(9007199254740993)+int64(mutations))
				} // only p1 matches the compound join + same-element filters
				for id := range tc.records {
					tc.records[id] = docs["parcels"][id]
				}
			}
			t.Logf("status=%s reason=%s attempts=%d context_bytes=%d elapsed_ms=%d", out.Status, out.Reason, out.Attempts, out.ContextBytes, time.Since(started).Milliseconds())
			if tc.name == "unknown" || tc.name == "ambiguous" {
				reason := "insufficient_context"
				if tc.name == "ambiguous" {
					reason = "ambiguous_request"
				}
				if out.Status != "abstained" || out.Reason != reason || out.Result != nil {
					t.Fatal(string(b))
				}
				return
			}
			if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != tc.count || out.FieldNavigation == nil || out.FieldNavigation.Exhaustive {
				t.Fatal("answer oracle", string(b))
			}
			if tc.sum != "" && (out.Result.Sum == nil || *out.Result.Sum != tc.sum) {
				t.Fatal("sum oracle", string(b))
			}
			if tc.records != nil {
				got := map[string]string{}
				for _, r := range out.Result.Records {
					got[r.ID] = r.Raw
				}
				if !reflect.DeepEqual(got, tc.records) {
					t.Fatal("exact raw oracle mismatch")
				}
			}
			if out.Attempts > 7 || len(out.FieldNavigation.Searches) > 20 {
				t.Fatal("unbounded navigation")
			}
			if descriptions {
				described := 0
				for _, search := range out.FieldNavigation.Searches {
					if search.DescriptionID != "" {
						described++
						if search.DescriptionRevision != 1 || len(search.FieldIDs) != 1 {
							t.Fatal("description lookup provenance", string(b))
						}
					}
				}
				if described == 0 {
					t.Fatal("description-guided lookup was not exercised")
				}
				if control == "paged" && (out.DescriptionNavigation == nil || len(out.DescriptionNavigation.Searches) == 0 || out.DescriptionNavigation.Exhaustive) {
					t.Fatal("description navigation not exercised")
				}
				t.Logf("described_lookups=%d", described)
			}
			if control == "recovery" && (out.Attempts != 3 || len(out.FieldNavigation.Searches) != 2 || len(out.FieldNavigation.Searches[0].FieldIDs) != 0 || len(out.FieldNavigation.Searches[1].FieldIDs) == 0 || out.FieldNavigation.EmptySearchesRemaining != 2 || out.FieldNavigation.StopReason != "") {
				t.Fatal("failed lookup did not recover through new targeted fields")
			}
			assertQuestionReplay(t, h, out)
		})
	}
	if sustained {
		// Report counters even when the post-lag recovery control fails.
		defer func() {
			m := h.measureCatalog
			cache, _ := json.Marshal(h.api.QuestionCacheStats())
			t.Logf("sustained_summary answered=%d/4 unavailable=%d writes=%d schema_reads=%d field_page_reads=%d exact_field_reads=%d catalog_ms=%d cache=%s", load.answered, load.unavailable, load.writes, m.schemas.Load(), m.pages.Load(), m.exact.Load(), m.nanos.Load()/int64(time.Millisecond), cache)
			if load.writes < 6 {
				t.Error("insufficient independent write overlap")
			}
			if load.answered != 4 || load.unavailable != 0 {
				t.Error("sustained supported-answer availability gate failed")
			}
		}()
		load.ticker.Stop()
		load.profileLag(cases[len(cases)-1].question, func() int { return calls })
	}
}
