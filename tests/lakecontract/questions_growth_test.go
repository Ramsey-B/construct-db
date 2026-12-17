package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestLakeQuestionCatalogGrowth(t *testing.T) { runQuestionCatalogGrowth(t, false) }
func TestLakeQuestionCatalogGrowthLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runQuestionCatalogGrowth(t, true)
}

func TestLakeQuestionCatalogMeaning(t *testing.T) {
	runQuestionCatalogGrowthStages(t, false, true, []int{10})
}

func TestLakeQuestionCatalogThousandLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	runQuestionCatalogGrowthStages(t, true, true, []int{10, 100, 1000})
}

// Frozen before the first hosted proposal. Do not change these oracles to match
// model output. Repeated trials are independent requests, never automatic retries.
type growthQuestion struct {
	name, question, root, refusal, sum string
	discover                           bool
	count                              int64
	ids                                []string
	collections                        []string
}

var growthQuestions = []growthQuestion{
	{name: "repair-array", question: "Return original records from repair_jobs having a parts entry whose label is seal and whose accepted flag is true, both in the same parts entry.", root: "repair_jobs", discover: true, count: 2, ids: []string{"r1", "r3"}, collections: []string{"repair_jobs"}},
	{name: "museum-compound-sum", question: "What is the total insuredCents of distinct museum_loans connected through the approved agreement and lender mappings to a museum_lenders record with accredited true? Count each loan once despite duplicate matching agreements.", root: "museum_loans", discover: true, count: 2, sum: "9007199254741024", collections: []string{"museum_agreements", "museum_lenders", "museum_loans"}},
	{name: "opaque-assay", question: "Return original records from the collection containing assayCode equal to LM-4.", root: "opaque_v4", discover: true, count: 1, ids: []string{"r2"}, collections: []string{"opaque_v4"}},
	{name: "described-oxygen", question: "How many reactor_runs have dissolved oxygen above 7 milligrams per litre?", root: "reactor_runs", count: 1, collections: []string{"reactor_runs"}},
	{name: "named-zero", question: "How many records in museum_loans have insuredCents equal to 123456?", root: "museum_loans", discover: true, count: 0, collections: []string{"museum_loans"}},
	{name: "ambiguous-stock", question: "Return records from the collection containing stockUnits equal to 4.", discover: true, refusal: "ambiguous_request"},
	{name: "missing-repair-field", question: "How many repair_jobs have warrantyApprovalCode equal to WX-9?", root: "repair_jobs", refusal: "insufficient_context"},
}

// Frozen before the first hosted run of the extended suite. New question forms,
// not new independent data domains; all prior questions and oracles stay intact.
var growthMeaningQuestions = []growthQuestion{
	{name: "unnamed-repair-array", question: "Find the collection with a priority field. Return its original records having a parts entry whose label is seal and whose accepted flag is true, both in the same parts entry.", root: "repair_jobs", discover: true, count: 2, ids: []string{"r1", "r3"}, collections: []string{"repair_jobs"}},
	{name: "unnamed-compound-sum", question: "Find the collection with an accredited field. For its records with accredited true, follow the approved lender and agreement mappings to the related loans. What is the total insuredCents of distinct loans, counting each once despite duplicate matching agreements?", root: "museum_loans", discover: true, count: 2, sum: "9007199254741024", collections: []string{"museum_agreements", "museum_lenders", "museum_loans"}},
	{name: "unnamed-described-oxygen", question: "How many records have dissolved oxygen above 7 milligrams per litre? Find the collection using its documented field meaning.", root: "reactor_runs", discover: true, count: 1, collections: []string{"reactor_runs"}},
}

func runQuestionCatalogGrowth(t *testing.T, live bool) {
	runQuestionCatalogGrowthStages(t, live, false, []int{10, 100})
}

func runQuestionCatalogGrowthStages(t *testing.T, live, extended bool, sizes []int) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, _ := queueFixture(t)
	var provider collectionapi.ModelProvider
	var usage *questionUsageTransport
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &questionUsageTransport{base: p.Client().Transport}
		p.Client().Transport = usage
		provider = p
		t.Logf("model=%s provider=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	}
	var current growthQuestion
	var plan queryspec.Plan
	var f treeFixture
	step, calls := 0, 0
	if !live {
		provider = lakeProposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
			step++
			var meta struct {
				Version               string                                       `json:"version"`
				QueryMetadata         *collectionapi.QuestionContext               `json:"query_metadata"`
				DescriptionNavigation *collectionapi.QuestionDescriptionNavigation `json:"description_navigation"`
				Inspections           []struct {
					Collection string `json:"collection"`
				} `json:"inspections"`
			}
			if json.Unmarshal(b, &meta) != nil {
				t.Fatal("metadata")
			}
			decision := map[string]any{}
			queryReady := meta.QueryMetadata != nil
			for _, col := range current.collections {
				found := false
				if meta.QueryMetadata != nil {
					for _, c := range meta.QueryMetadata.Collections {
						found = found || c.Collection == col
					}
				}
				queryReady = queryReady && found
			}
			if meta.Version == "collection-discovery-v1" {
				if step == 1 {
					text, field := current.root, ""
					if current.name == "opaque-assay" {
						text, field = "", "assayCode"
					}
					if current.name == "ambiguous-stock" {
						text, field = "", "stockUnits"
					}
					decision = map[string]any{"action": "search", "search": map[string]any{"text": text, "field_text": field, "after_collection": "", "limit": 20}}
					if extended {
						switch current.name {
						case "unnamed-repair-array":
							decision["search"] = schemacatalog.CollectionSearch{Limit: 20, FieldText: "priority"}
						case "unnamed-compound-sum":
							decision["search"] = schemacatalog.CollectionSearch{Limit: 20, FieldText: "accredited"}
						case "unnamed-described-oxygen":
							decision["search"] = schemacatalog.CollectionSearch{Limit: 20, DescriptionText: "oxygen"}
						case "repair-array", "museum-compound-sum", "named-zero":
							decision = map[string]any{"action": "resolve", "collection": current.root}
						}
					}
				} else if current.refusal != "" {
					decision = map[string]any{"action": "abstained", "reason": current.refusal, "clarification": "Collection scope is ambiguous."}
				} else if current.name == "unnamed-described-oxygen" {
					decision = map[string]any{"action": "select_descriptions", "collections": current.collections, "description_searches": []collectionapi.QuestionDescriptionLookup{{Collection: current.root, Text: "oxygen"}}}
				} else if queryReady {
					decision = map[string]any{"action": "query", "collections": current.collections, "plan": plan}
				} else {
					// Exercise issued paging when archives sort before the exact name.
					var nav struct {
						Searches []collectionapi.DiscoverySearch `json:"searches"`
					}
					json.Unmarshal(b, &nav)
					found := false
					for _, search := range nav.Searches {
						for _, c := range search.Page.Collections {
							found = found || c.Collection == current.root
						}
					}
					if !found {
						last := nav.Searches[len(nav.Searches)-1]
						q := last.Request
						q.AfterCollection = last.Page.NextCollection
						if q.AfterCollection == "" {
							t.Fatal("script scope absent")
						}
						decision = map[string]any{"action": "search", "search": q}
					} else if current.name == "museum-compound-sum" {
						inspected := map[string]bool{}
						for _, v := range meta.Inspections {
							inspected[v.Collection] = true
						}
						if !inspected["museum_loans"] {
							decision = map[string]any{"action": "inspect", "collection": "museum_loans"}
						} else if !inspected["museum_agreements"] {
							decision = map[string]any{"action": "inspect", "collection": "museum_agreements"}
						} else {
							decision = map[string]any{"action": "select", "collections": current.collections}
						}
					} else {
						decision = map[string]any{"action": "select", "collections": current.collections}
					}
				}
			} else if current.refusal != "" {
				decision = map[string]any{"status": "abstained", "reason": current.refusal, "clarification": "Required field is unresolved."}
			} else if strings.Contains(current.name, "described-oxygen") && (meta.DescriptionNavigation == nil || len(meta.DescriptionNavigation.Searches) == 0) {
				decision = map[string]any{"status": "descriptions", "searches": []collectionapi.QuestionDescriptionLookup{{Collection: "reactor_runs", Text: "oxygen"}}}
			} else {
				decision = map[string]any{"status": "query", "plan": plan}
			}
			return json.Marshal(map[string]any{"version": meta.Version, "decision": decision})
		})
	}
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: lakeProposalFunc(func(ctx context.Context, instructions string, b []byte, schema map[string]any) ([]byte, error) {
		calls++
		started := time.Now()
		raw, err := provider.ProposeStructured(ctx, instructions, b, schema)
		// Synthetic metadata decisions only; do not log credentials/provider bodies.
		var d struct {
			Decision struct {
				Action      string                          `json:"action"`
				Status      string                          `json:"status"`
				Search      *schemacatalog.CollectionSearch `json:"search"`
				Collections []string                        `json:"collections"`
			} `json:"decision"`
		}
		json.Unmarshal(raw, &d)
		safe, _ := json.Marshal(d.Decision)
		t.Logf("growth_model case=%s call=%d elapsed_ms=%d context_bytes=%d failed=%t decision=%s", current.name, calls, time.Since(started).Milliseconds(), len(b), err != nil, safe)
		return raw, err
	})}
	h.open()
	defer h.close()
	f = treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	docs := map[string]map[string]string{
		"repair_jobs":       {"r1": ` {"parts":[{"label":"seal","accepted":true}],"priority":2} `, "r2": `{"parts":[{"label":"seal","accepted":false},{"label":"bolt","accepted":true}]}`, "r3": `{"parts":[{"label":"seal","accepted":true},{"label":"seal","accepted":true}],"priority":null}`},
		"museum_loans":      {"r1": `{"account":"A","agreement":"g","insuredCents":9007199254740993}`, "r2": ` {"account":"A","agreement":"g","insuredCents":31} `, "r3": `{"account":"B","agreement":"g","insuredCents":999}`},
		"museum_agreements": {"r1": `{"account":"A","agreement":"g","lender":"L1"}`, "r2": `{"account":"A","agreement":"g","lender":"L1"}`, "r3": `{"account":"B","agreement":"g","lender":"L2"}`},
		"museum_lenders":    {"r1": `{"lenderID":"L1","accredited":true}`, "r2": `{"lenderID":"L2","accredited":false}`, "r3": `{"lenderID":"L3","accredited":true}`},
		"opaque_v4":         {"r1": `{"assayCode":"LM-2","samples":[{"reading":5}]}`, "r2": ` { "assayCode":"LM-4", "samples":[{"reading":8}], "status":"active" } `, "r3": `{"assayCode":"LM-8","samples":[]}`},
	}
	for _, col := range []string{"repair_jobs", "museum_loans", "museum_agreements", "museum_lenders", "opaque_v4"} {
		f.seed(col, docs[col])
	}
	reactor := map[string]string{}
	for i := 0; i < 3; i++ {
		doc := map[string]any{"q8": []int{3, 9, 7}[i]}
		for j := 0; j < 72; j++ {
			doc[fmt.Sprintf("m%03d", j)] = j
		}
		b, _ := json.Marshal(doc)
		reactor[fmt.Sprintf("r%d", i+1)] = string(b)
	}
	f.seed("reactor_runs", reactor)
	for i := 0; i < 40; i++ {
		h.metadata("primary", "PUT", fmt.Sprintf("descriptions/a-log-%02d", i), schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{"reactor_runs"}, Field: f.fields["reactor_runs"][fmt.Sprintf(`$["m%03d"]`, i)]}, Text: "Historical calibration counter."}, 200)
	}
	h.metadata("primary", "PUT", "descriptions/z-oxygen", schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{"reactor_runs"}, Field: f.fields["reactor_runs"][`$["q8"]`]}, Text: "Dissolved oxygen concentration in milligrams per litre."}, 200)
	def := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "museum_loans", Generation: f.generations["museum_loans"].Generation}, Right: schemacatalog.RelationEndpoint{Collection: "museum_agreements", Generation: f.generations["museum_agreements"].Generation}, Pairs: []schemacatalog.RelationPair{}}
	for _, key := range []string{"account", "agreement"} {
		def.Pairs = append(def.Pairs, schemacatalog.RelationPair{Left: f.fields["museum_loans"][`$["`+key+`"]`], Right: f.fields["museum_agreements"][`$["`+key+`"]`], Type: "string"})
	}
	h.metadata("primary", "PUT", "relationships/agreement", schemacatalog.RelationWrite{Definition: def}, 200)
	h.metadata("primary", "POST", "relationships/agreement/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	f.relation("lender", "museum_agreements", "museum_lenders", `$["lender"]`, `$["lenderID"]`, "")
	seeded := 6
	questions := append([]growthQuestion(nil), growthQuestions...)
	if extended {
		questions = append(questions, growthMeaningQuestions...)
	}
	for _, size := range sizes {
		started := time.Now()
		for seeded < size {
			family := []string{"repair_jobs", "museum_loans", "stockrooms", "sensor_runs"}[seeded%4]
			col := fmt.Sprintf("archive_%s_%03d", family, seeded)
			d := map[string]string{}
			for i := 0; i < 3; i++ {
				d[fmt.Sprintf("r%d", i+1)] = fmt.Sprintf(`{"stockUnits":%d,"insuredCents":123456,"parts":[{"label":"seal","accepted":true}],"status":"active","account":"A","agreement":"g","historical":{"sample":%d}}`, 4+i, seeded)
			}
			f.seed(col, d)
			seeded++
			if seeded%50 == 0 {
				t.Logf("growth_seed collections=%d target=%d elapsed_ms=%d", seeded, size, time.Since(started).Milliseconds())
			}
		}
		// Audit catalog completeness using the public endpoint, not seeded counters.
		catalog := map[string]bool{}
		after := ""
		for {
			b := h.metadata("primary", "POST", "collections/search", schemacatalog.CollectionSearch{Limit: 100, AfterCollection: after}, 200)
			var page schemacatalog.CollectionPage
			if json.Unmarshal(b, &page) != nil {
				t.Fatal("catalog response")
			}
			for _, c := range page.Collections {
				if catalog[c.Collection] || c.Generation < 1 || f.generations[c.Collection].Generation != c.Generation {
					t.Fatal("duplicate/unpublished catalog entry")
				}
				catalog[c.Collection] = true
			}
			if page.NextCollection == "" {
				break
			}
			if page.NextCollection <= after {
				t.Fatal("cursor did not advance")
			}
			after = page.NextCollection
		}
		if len(catalog) != size || len(f.generations) != size {
			t.Fatal("populated catalog incomplete", len(catalog), size)
		}
		t.Logf("growth_stage collections=%d records=%d descriptions=41 seed_ms=%d", size, size*3, time.Since(started).Milliseconds())
		for repeat := 1; repeat <= 2; repeat++ {
			for _, tc := range questions {
				t.Run(fmt.Sprintf("collections_%03d/trial_%d/%s", size, repeat, tc.name), func(t *testing.T) {
					parent := h.t
					h.t = t
					defer func() { h.t = parent }()
					current = tc
					calls, step = 0, 0
					plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: tc.root, Output: tc.root, Mode: "count"}
					if tc.ids != nil {
						plan.Mode = "records"
					}
					switch tc.name {
					case "repair-array", "unnamed-repair-array":
						plan.Predicates = []queryspec.Predicate{f.pred(tc.root, `$["parts"][]["label"]`, "eq", `"seal"`), f.pred(tc.root, `$["parts"][]["accepted"]`, "eq", "true")}
					case "museum-compound-sum", "unnamed-compound-sum":
						plan.Mode = "sum"
						plan.Relations = []string{"agreement", "lender"}
						plan.SumField = f.fields[tc.root][`$["insuredCents"]`]
						plan.Predicates = []queryspec.Predicate{f.pred("museum_lenders", `$["accredited"]`, "eq", "true")}
					case "opaque-assay":
						plan.Predicates = []queryspec.Predicate{f.pred(tc.root, `$["assayCode"]`, "eq", `"LM-4"`)}
					case "described-oxygen", "unnamed-described-oxygen":
						plan.Predicates = []queryspec.Predicate{f.pred(tc.root, `$["q8"]`, "gt", "7")}
					case "named-zero":
						plan.Predicates = []queryspec.Predicate{f.pred(tc.root, `$["insuredCents"]`, "eq", "123456")}
					}
					request := collectionapi.QuestionRequest{Question: tc.question, Discover: tc.discover, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
					if !tc.discover {
						request.Scope = []collectionapi.QuestionScope{{Collection: tc.root}}
					}
					var input, output int64
					if usage != nil {
						input, output = usage.input, usage.output
					}
					start := time.Now()
					// Capture failures too: metadata() can Fatal on a deadline/non-200.
					defer func() {
						inTokens, outTokens := int64(0), int64(0)
						if usage != nil {
							inTokens, outTokens = usage.input-input, usage.output-output
						}
						t.Logf("growth_trial collections=%d trial=%d case=%s failed=%t calls=%d elapsed_ms=%d input_tokens=%d output_tokens=%d", size, repeat, tc.name, t.Failed(), calls, time.Since(start).Milliseconds(), inTokens, outTokens)
					}()
					b := h.metadata("primary", "POST", "questions", request, 200)
					var out collectionapi.QuestionResult
					if json.Unmarshal(b, &out) != nil {
						t.Fatal("question response")
					}
					inTokens, outTokens := int64(0), int64(0)
					if usage != nil {
						inTokens, outTokens = usage.input-input, usage.output-output
					}
					t.Logf("growth_result collections=%d trial=%d case=%s status=%s reason=%s calls=%d context_bytes=%d latency_ms=%d input_tokens=%d output_tokens=%d", size, repeat, tc.name, out.Status, out.Reason, calls, out.ContextBytes, time.Since(start).Milliseconds(), inTokens, outTokens)
					if tc.refusal != "" {
						if out.Status != "abstained" || out.Reason != tc.refusal || out.Result != nil || len(out.ExecutedQueries) != 0 {
							t.Fatal("refusal oracle", string(b))
						}
						return
					}
					if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != tc.count {
						t.Fatal("exact answer oracle", string(b))
					}
					if tc.sum != "" && (out.Result.Sum == nil || *out.Result.Sum != tc.sum) {
						t.Fatal("exact sum oracle", string(b))
					}
					if tc.ids != nil {
						got := map[string]string{}
						want := map[string]string{}
						for _, r := range out.Result.Records {
							got[r.ID] = r.Raw
						}
						for _, id := range tc.ids {
							want[id] = docs[tc.root][id]
						}
						if !reflect.DeepEqual(got, want) {
							t.Fatal("raw bytes oracle", string(b))
						}
					}
					if tc.discover {
						if out.Discovery == nil || out.Discovery.Exhaustive {
							t.Fatal("missing coverage")
						}
						got := []string{}
						for _, s := range out.Discovery.SelectedScope {
							got = append(got, s.Collection)
						}
						sort.Strings(got)
						if !reflect.DeepEqual(got, tc.collections) {
							t.Fatal("selected scope oracle", got, tc.collections)
						}
					}
					if strings.Contains(tc.name, "described") && out.DescriptionNavigation == nil {
						t.Fatal("prose retrieval not exercised")
					}
					assertQuestionReplay(t, h, out)
				})
			}
		}
	}
}
