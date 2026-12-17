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

func TestLakeLargerGraphs(t *testing.T)     { runLargerGraphs(t, false) }
func TestLakeLargerGraphsLive(t *testing.T) { runLargerGraphs(t, true) }

func runLargerGraphs(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("isolated explicit fixture")
	}
	t.Logf("graph_resources cpu=%s memory=%s gomaxprocs=%s live=%t", strings.TrimSpace(capacityFile("cpu.max")), strings.TrimSpace(capacityFile("memory.max")), os.Getenv("GOMAXPROCS"), live)
	for _, shape := range []string{"chain12", "branch16"} {
		t.Run(shape, func(t *testing.T) { runLargerGraph(t, shape, live) })
		if t.Failed() {
			return
		}
	}
}

func runLargerGraph(t *testing.T, shape string, live bool) {
	n := 12
	if shape == "branch16" {
		n = 16
	}
	warehouse, db, store, a, _ := queueFixture(t)
	// Chain exercises raw fallback; branched fixture enables typed scalar sides.
	if shape == "branch16" {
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
	var chosen queryspec.Plan
	var scope []string
	for i := 0; i < n; i++ {
		scope = append(scope, fmt.Sprintf("node%02d", i))
	}
	calls := 0
	var provider collectionapi.ModelProvider
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured model required", err)
		}
		defer p.Client().CloseIdleConnections()
		provider = p
	}
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		calls++
		wire, _ := json.Marshal(schema)
		t.Logf("graph_input live=%t nodes=%d call=%d context_bytes=%d schema_bytes=%d instruction_bytes=%d", live, n, calls, len(body), len(wire), len(instructions))
		if live {
			started := time.Now()
			raw, err := provider.ProposeStructured(ctx, instructions, body, schema)
			if os.Getenv("LAKE_LOG_MODEL_PROPOSALS") == "1" {
				t.Logf("graph_proposal call=%d raw=%s", calls, raw)
			}
			var decision struct {
				Decision struct {
					Action string `json:"action"`
					Status string `json:"status"`
				} `json:"decision"`
			}
			_ = json.Unmarshal(raw, &decision)
			// Stage timings retain no question, metadata values, credentials or
			// provider error bodies. A timeout must not be attributed by guesswork.
			t.Logf("graph_model call=%d action=%s status=%s failed=%t elapsed_ms=%d context_bytes=%d input_bytes=%d", calls, decision.Decision.Action, decision.Decision.Status, err != nil, time.Since(started).Milliseconds(), len(body), len(body)+len(wire)+len(instructions))
			return raw, err
		}
		var m struct {
			Version       string                          `json:"version"`
			Draft         string                          `json:"draft_contract"`
			Searches      []collectionapi.DiscoverySearch `json:"searches"`
			QueryMetadata *collectionapi.QuestionContext  `json:"query_metadata"`
			Inspections   []struct {
				Collection string `json:"collection"`
				Related    []struct {
					Collection string `json:"collection"`
				} `json:"related_collections"`
			} `json:"inspections"`
		}
		if err := json.Unmarshal(body, &m); err != nil {
			return nil, err
		}
		d := map[string]any{"status": "query", "plan": chosen}
		if m.Version == "collection-discovery-v1" && m.Draft == "" {
			known, inspected := map[string]bool{}, map[string]bool{}
			for _, s := range m.Searches {
				for _, c := range s.Page.Collections {
					known[c.Collection] = true
				}
			}
			for _, v := range m.Inspections {
				inspected[v.Collection] = true
				for _, c := range v.Related {
					known[c.Collection] = true
				}
			}
			complete := true
			for _, c := range scope {
				complete = complete && known[c]
			}
			switch {
			case len(m.Searches) == 0:
				d = map[string]any{"action": "resolve", "collection": scope[0]}
			case complete && m.QueryMetadata != nil:
				d = map[string]any{"action": "query", "collections": scope, "plan": chosen}
			case complete:
				d = map[string]any{"action": "select", "collections": scope}
			default:
				for _, c := range scope {
					if known[c] && !inspected[c] {
						d = map[string]any{"action": "inspect", "collection": c}
						break
					}
				}
			}
		}
		return json.Marshal(map[string]any{"version": m.Version, "decision": d})
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner, questionPolicy: collectionapi.QuestionPolicy{MaxCollections: 16}}
	h.open()
	defer h.close()
	f := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	originals := map[string]string{
		"p1":           ` {"cost":9007199254740993,"region":"west","members":[{"id":"good","account":"A","active":true},{"id":"good","account":"A","active":true}]} `,
		"p2":           `{"cost":7,"region":"west","members":[{"id":"good","account":"A","active":true}]}`,
		"trap-filter":  `{"cost":100,"region":"west","members":[{"id":"good","account":"A","active":false},{"id":"absent","account":"A","active":true}]}`,
		"trap-account": `{"cost":200,"region":"west","members":[{"id":"good","account":"B","active":true}]}`,
		"trap-edges":   `{"cost":300,"region":"west","members":[{"id":"halfA","account":"A","active":true},{"id":"halfB","account":"A","active":true}]}`,
	}
	for i := len(originals); i < 64; i++ {
		originals[fmt.Sprintf("noise%02d", i)] = fmt.Sprintf(`{"cost":1,"region":"east","members":[{"id":"noise%d","account":"A","active":true}]}`, i)
	}
	f.seed(scope[0], originals)
	parent := func(i int) int {
		if shape == "chain12" {
			return i - 1
		}
		return (i - 1) / 2
	}
	for i := 1; i < n; i++ {
		docs := map[string]string{"good": `{"id":"good","account":"A","enabled":true}`, "duplicate": `{"id":"good","account":"A","enabled":true}`}
		if i != n-1 {
			docs["wrong-account"] = `{"id":"good","account":"B","enabled":true}`
		}
		if shape == "branch16" {
			branch := i
			for parent(branch) > 0 {
				branch = parent(branch)
			}
			half := "halfA"
			if branch == 2 {
				half = "halfB"
			}
			docs["half"] = fmt.Sprintf(`{"id":%q,"account":"A","enabled":true}`, half)
		}
		for j := len(docs); j < 8; j++ {
			docs[fmt.Sprintf("noise%d", j)] = fmt.Sprintf(`{"id":"unused%d","account":"A","enabled":false}`, j)
		}
		f.seed(scope[i], docs)
	}
	var rels []string
	for i := 1; i < n; i++ {
		l, r := scope[parent(i)], scope[i]
		id := fmt.Sprintf("edge%02d", i)
		rels = append(rels, id)
		lp, la, mode := `$["id"]`, `$["account"]`, ""
		if parent(i) == 0 {
			lp, la, mode = `$["members"][]["id"]`, `$["members"][]["account"]`, schemacatalog.ElementTupleV1
		}
		d := schemacatalog.RelationDefinition{KeyMode: mode, Left: schemacatalog.RelationEndpoint{Collection: l, Generation: f.generations[l].Generation}, Right: schemacatalog.RelationEndpoint{Collection: r, Generation: f.generations[r].Generation}, Pairs: []schemacatalog.RelationPair{{Left: f.fields[l][lp], Right: f.fields[r][`$["id"]`], Type: "string"}, {Left: f.fields[l][la], Right: f.fields[r][`$["account"]`], Type: "string"}}}
		h.metadata("primary", "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: d}, 200)
		h.metadata("primary", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	}
	q := f.query(scope[0], scope, rels)
	q.Plan.Predicates = []queryspec.Predicate{f.pred(scope[0], `$["members"][]["active"]`, "eq", "true"), f.pred(scope[n-1], `$["enabled"]`, "eq", "true")}
	q.Plan.AnyOf = []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{f.pred(scope[0], `$["region"]`, "eq", `"west"`)}}, {Predicates: []queryspec.Predicate{f.pred(scope[0], `$["cost"]`, "gt", "0")}}}
	beforeCPU := capacityCPU()
	started := time.Now()
	for _, mode := range []string{"count", "sum", "records"} {
		q.Plan.Mode = mode
		q.Plan.SumField = ""
		sum := ""
		if mode == "sum" {
			q.Plan.SumField = f.fields[scope[0]][`$["cost"]`]
			sum = "9007199254741000"
		}
		if mode == "records" {
			out := treeAnswer(t, h, q, 2, "", "p1", "p2")
			for _, r := range out.Records {
				if r.Raw != originals[r.ID] {
					t.Fatal("raw drift")
				}
			}
		} else {
			treeAnswer(t, h, q, 2, sum)
		}
	}
	q.Plan.Mode = "sum"
	q.Plan.SumField = f.fields[scope[0]][`$["cost"]`]
	q.Plan.GroupBy = []string{f.fields[scope[0]][`$["region"]`]}
	grouped := treeAnswer(t, h, q, 2, "9007199254741000")
	var groups []lakerecords.QueryGroup
	if json.Unmarshal(grouped.Groups, &groups) != nil || len(groups) != 1 || groups[0].Count != 2 || groups[0].Sum == nil || *groups[0].Sum != "9007199254741000" {
		t.Fatal("group oracle", string(grouped.Groups))
	}
	afterCPU := capacityCPU()
	for k, v := range beforeCPU {
		afterCPU[k] -= v
	}
	t.Logf("graph_execution nodes=%d shape=%s four_queries_ms=%d cpu_delta=%v", n, shape, time.Since(started).Milliseconds(), afterCPU)
	q.Plan.Mode = "records"
	q.Plan.SumField = ""
	q.Plan.GroupBy = nil
	q.Limits.Rows = 1
	b := h.expect("primary", scope[0], "POST", "/queries/pages/start", q, "", 200)
	var first collectionapi.RecordPage
	if json.Unmarshal(b, &first) != nil || !first.HasMore || first.Records[0].ID != "p1" {
		t.Fatal(string(b))
	}
	h.close()
	h.open()
	b = h.expect("primary", scope[0], "POST", "/queries/pages/continue", map[string]string{"cursor": first.NextCursor}, "", 200)
	var last collectionapi.RecordPage
	if json.Unmarshal(b, &last) != nil || last.HasMore || last.Returned != 1 || last.Records[0].ID != "p2" || last.Records[0].Raw != originals["p2"] || !reflect.DeepEqual(first.Collections, last.Collections) {
		t.Fatal("wide cursor restart", string(b))
	}
	// Work limits are independent of output limits and refuse before capturing data.
	bad := q
	bad.Plan.AnyOf = append([]queryspec.FilterBranch{}, q.Plan.AnyOf...)
	for len(bad.Plan.AnyOf)*(len(rels)+1) <= 64 {
		bad.Plan.AnyOf = append(bad.Plan.AnyOf, q.Plan.AnyOf[0])
	}
	h.expect("primary", scope[0], "POST", "/queries/execute", bad, "", 422)
	h.expect("primary", scope[0], "POST", "/queries/pages/start", bad, "", 422)
	h.expect("other", scope[0], "POST", "/queries/execute", q, "", 404)
	q.Limits.Rows = 100
	questionBase := fmt.Sprintf("For node00, require a single members array element with active true whose (id, account) tuple connects through every approved edge to all %d collections node00 through node%02d. Require node%02d.enabled true. ", n, n-1, n-1)
	for _, mode := range []string{"count", "sum", "records"} {
		chosen = q.Plan
		chosen.Mode = mode
		chosen.AnyOf = nil
		chosen.SumField = ""
		question := questionBase + "How many distinct node00 records match?"
		if mode == "sum" {
			chosen.SumField = f.fields[scope[0]][`$["cost"]`]
			question = questionBase + "What is the exact sum of cost over distinct matching node00 records?"
		}
		if mode == "records" {
			question = questionBase + "Return the original matching node00 records."
		}
		calls = 0
		start := time.Now()
		b = h.metadata("primary", "POST", "questions", map[string]any{"question": question}, 200)
		var answer collectionapi.QuestionResult
		if json.Unmarshal(b, &answer) != nil || answer.Status != "answered" || answer.Result == nil || answer.Result.Count != 2 || len(answer.Result.Collections) != n {
			t.Fatal("wide discovery answer", string(b))
		}
		if answer.Plan == nil || answer.Plan.Mode != chosen.Mode || answer.Plan.Output != chosen.Output || answer.Plan.SumField != chosen.SumField ||
			!reflect.DeepEqual(answer.Plan.Relations, chosen.Relations) || len(answer.Plan.Predicates) != len(chosen.Predicates) {
			t.Fatal("wide reasoning plan omitted or changed requested semantics", string(b))
		}
		for _, want := range chosen.Predicates {
			found := false
			for _, got := range answer.Plan.Predicates {
				found = found || reflect.DeepEqual(got, want)
			}
			if !found {
				t.Fatal("wide reasoning plan omitted requested predicate", want, string(b))
			}
		}
		if mode == "sum" && (answer.Result.Sum == nil || *answer.Result.Sum != "9007199254741000") {
			t.Fatal("model sum", string(b))
		}
		if mode == "records" {
			if len(answer.Result.Records) != 2 {
				t.Fatal("records", string(b))
			}
			for _, r := range answer.Result.Records {
				if (r.ID != "p1" && r.ID != "p2") || r.Raw != originals[r.ID] {
					t.Fatal("model raw drift")
				}
			}
		}
		assertQuestionReplay(t, h, answer)
		t.Logf("graph_question live=%t nodes=%d mode=%s exact=true calls=%d elapsed_ms=%d context_bytes=%d", live, n, mode, calls, time.Since(start).Milliseconds(), answer.ContextBytes)
	}
	// Default/lower deployment scope remains a pre-inference boundary.
	h.questionPolicy = collectionapi.QuestionPolicy{MaxCollections: 8}
	h.close()
	h.open()
	scopes := []collectionapi.QuestionScope{}
	for _, c := range scope {
		scopes = append(scopes, collectionapi.QuestionScope{Collection: c})
	}
	beforeCalls := calls
	h.metadata("primary", "POST", "questions", map[string]any{"question": "Count matching parents", "scope": scopes}, 400)
	if calls != beforeCalls {
		t.Fatal("policy overflow used inference")
	}
	// Last-edge revocation cannot be hidden by width or an earlier cached approval.
	h.metadata("primary", "POST", "relationships/"+rels[len(rels)-1]+"/revoke", schemacatalog.RevisionRequest{ExpectedRevision: 2}, 200)
	h.expect("primary", scope[0], "POST", "/queries/execute", q, "", 409)
	h.expect("primary", scope[0], "POST", "/queries/pages/continue", map[string]string{"cursor": first.NextCursor}, "", 409)
}
