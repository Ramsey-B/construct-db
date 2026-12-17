package lakecontract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Separate from the return-barrier test: the real provider is never delayed and
// writes are driven by a ticker, not provider progress. Only the scripted provider
// has a fixed 3.2s delay to exercise generation drift without spending model calls.
func TestLakeQuestionSustained(t *testing.T)     { runQuestionSustained(t, false) }
func TestLakeQuestionSustainedLive(t *testing.T) { runQuestionSustained(t, true) }

type sustainedUsage struct {
	base                 http.RoundTripper
	mu                   sync.Mutex
	input, output, calls int64
}

func (u *sustainedUsage) RoundTrip(r *http.Request) (*http.Response, error) {
	local := questionUsageTransport{base: u.base}
	resp, err := local.RoundTrip(r)
	u.mu.Lock()
	u.input += local.input
	u.output += local.output
	u.calls++
	u.mu.Unlock()
	return resp, err
}

type sustainedReply struct {
	caseIndex int
	status    int
	body      []byte
	err       error
	elapsed   time.Duration
}

func sustainedRequest(endpoint string, c breadthCase, index int) sustainedReply {
	start := time.Now()
	in := collectionapi.QuestionRequest{Question: c.Question, Discover: c.Discover, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	for _, col := range c.Scope {
		in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: col})
	}
	b, err := json.Marshal(in)
	if err != nil {
		return sustainedReply{caseIndex: index, err: err}
	}
	r, err := http.NewRequest("POST", endpoint+"/v2/questions", bytes.NewReader(b))
	if err != nil {
		return sustainedReply{caseIndex: index, err: err}
	}
	r.Header.Set("Authorization", "Bearer primary")
	r.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 35 * time.Second}).Do(r)
	out := sustainedReply{caseIndex: index, err: err}
	if err == nil {
		defer resp.Body.Close()
		out.status = resp.StatusCode
		out.body, out.err = io.ReadAll(resp.Body)
	}
	out.elapsed = time.Since(start)
	return out
}

// Independent membership evaluation over the recorded raw-state ledger, not the
// model plan, SQL compiler or production predicate/join implementation.
func sustainedOracle(records map[string]map[string]string, c breadthCase) (holdoutCase, error) {
	want := c.holdoutCase
	want.IDs = nil
	prefix := strings.TrimSuffix(c.Collection, "loans")
	for id, raw := range records[c.Collection] {
		var loan struct {
			Campus, Member *string
			Items          []struct {
				Title, Edition string
				Returned       bool
			}
		}
		if err := json.Unmarshal([]byte(raw), &loan); err != nil {
			return want, err
		}
		match := c.Name == "loan-group-sum"
		if c.Name == "loan-array" {
			for _, item := range loan.Items {
				if item.Title == "Atlas" && item.Edition == "2" && !item.Returned {
					match = true
				}
			}
		}
		if c.Name == "loan-chain-sum" && loan.Campus != nil && loan.Member != nil {
			for _, raw := range records[prefix+"members"] {
				var member struct{ CampusCode, MemberCode, Branch string }
				if err := json.Unmarshal([]byte(raw), &member); err != nil {
					return want, err
				}
				if member.CampusCode != *loan.Campus || member.MemberCode != *loan.Member {
					continue
				}
				for _, raw := range records[prefix+"branches"] {
					var branch struct {
						BranchID string
						Staffed  bool
					}
					if err := json.Unmarshal([]byte(raw), &branch); err != nil {
						return want, err
					}
					if member.Branch == branch.BranchID && branch.Staffed {
						match = true
					}
				}
			}
		}
		if match {
			want.IDs = append(want.IDs, id)
		}
	}
	sort.Strings(want.IDs)
	return want, nil
}

func TestQuestionsSustainedOracle(t *testing.T) {
	f := loadBreadth(t)
	for _, c := range f.Cases {
		if c.Name != "loan-array" && c.Name != "loan-chain-sum" && c.Name != "loan-group-sum" {
			continue
		}
		got, err := sustainedOracle(f.Records, c)
		if err != nil || !reflect.DeepEqual(got.IDs, c.IDs) {
			t.Fatal(c.Name, got.IDs, err)
		}
	}
	f.Records["library_branches"]["b1"] = `{"branchID":"b1","staffed":false}`
	for _, c := range f.Cases {
		if c.Name != "loan-chain-sum" {
			continue
		}
		got, err := sustainedOracle(f.Records, c)
		if err != nil || len(got.IDs) != 0 {
			t.Fatal("changed joined data ignored", got, err)
		}
		old, err := holdoutOracle(holdoutFixture{Records: f.Records}, c.holdoutCase)
		if err != nil {
			t.Fatal(err)
		}
		p := queryspec.Plan{Collection: c.Collection, Output: c.Collection, Mode: c.Mode}
		if gradeHoldout(holdoutFixture{Records: f.Records}, got, collectionapi.QuestionResult{Status: "answered", Plan: &p, Result: &old}) == nil {
			t.Fatal("stale sum passed")
		}
	}
}

func runQuestionSustained(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || (live && os.Getenv("LAKE_LIVE_MODEL") != "1") {
		t.Skip("explicit qualification opt-in")
	}
	f := loadBreadth(t)
	plans := map[string]queryspec.Plan{} // immutable before concurrent requests
	var provider collectionapi.ModelProvider
	var usage *sustainedUsage
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &sustainedUsage{base: p.Client().Transport}
		p.Client().Transport = usage
		provider = p
		t.Logf("model=%s provider=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	} else {
		provider = lakeProposalFunc(func(ctx context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
			var meta collectionapi.QuestionContext
			if err := json.Unmarshal(b, &meta); err != nil {
				return nil, err
			}
			p, ok := plans[meta.Question]
			if !ok {
				return nil, fmt.Errorf("unexpected scripted question")
			}
			select {
			case <-time.After(3200 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": p}})
		})
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: provider}
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	records := map[string]map[string]string{}
	type state struct {
		generation int64
		records    map[string]string
	}
	ledger := map[string]map[string]state{}
	remember := func(col string, g collectionapi.Schema) {
		if ledger[col] == nil {
			ledger[col] = map[string]state{}
		}
		ledger[col][g.Source] = state{g.Generation, maps.Clone(records[col])}
	}
	var cases []breadthCase
	for _, lane := range []string{"hot", "cold"} {
		rename := func(s string) string { return strings.ReplaceAll(s, "library_", lane+"_") }
		for _, base := range []string{"library_loans", "library_members", "library_branches"} {
			col := rename(base)
			records[col] = maps.Clone(f.Records[base])
			tree.seed(col, records[col])
			remember(col, tree.generations[col])
		}
		for _, e := range f.Relationships {
			if !strings.HasPrefix(e.Left, "library_") {
				continue
			}
			left, right := rename(e.Left), rename(e.Right)
			d := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: left, Generation: tree.generations[left].Generation}, Right: schemacatalog.RelationEndpoint{Collection: right, Generation: tree.generations[right].Generation}}
			for _, pair := range e.Pairs {
				d.Pairs = append(d.Pairs, schemacatalog.RelationPair{Left: tree.fields[left][pair[0]], Right: tree.fields[right][pair[1]], Type: "string"})
			}
			id := lane + "-" + e.ID
			h.metadata("primary", "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: d}, 200)
			h.metadata("primary", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
		}
		for _, name := range []string{"loan-array", "loan-chain-sum", "loan-group-sum"} {
			for _, original := range f.Cases {
				if original.Name != name {
					continue
				}
				b, _ := json.Marshal(original)
				var c breadthCase
				if err := json.Unmarshal([]byte(rename(string(b))), &c); err != nil {
					t.Fatal(err)
				}
				c.Discover = false
				for i, id := range c.Plan.Relations {
					c.Plan.Relations[i] = lane + "-" + id
				}
				plans[c.Question] = breadthPlan(t, tree, c)
				cases = append(cases, c)
				// Exact executor preflight uses reference plans, never counted as NL.
				q := tree.query(c.Collection, c.Scope, c.Plan.Relations)
				q.Plan = plans[c.Question]
				b = h.expect("primary", c.Collection, "POST", "/queries/execute", q, "", 200)
				var out collectionapi.Result
				if json.Unmarshal(b, &out) != nil {
					t.Fatal("preflight JSON")
				}
				if err := gradeHoldout(holdoutFixture{Records: records}, c.holdoutCase, collectionapi.QuestionResult{Status: "answered", Plan: &q.Plan, Result: &out}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	grade := func(c breadthCase, out collectionapi.QuestionResult, minimum map[string]int64) error {
		if out.Result == nil || out.Plan == nil || len(out.ExecutedQueries) != 1 || !reflect.DeepEqual(*out.Plan, out.ExecutedQueries[0].Plan) {
			return fmt.Errorf("missing data/plan/executed query")
		}
		states := map[string]map[string]string{}
		bound := map[string]int64{}
		for _, v := range out.ExecutedQueries[0].Collections {
			if bound[v.Collection] != 0 {
				return fmt.Errorf("duplicate executed collection")
			}
			bound[v.Collection] = v.Generation
		}
		for _, v := range out.Result.Collections {
			s, ok := ledger[v.Collection][v.Source]
			if !ok || s.generation != v.Generation || states[v.Collection] != nil || bound[v.Collection] != v.Generation || v.Generation < minimum[v.Collection] {
				return fmt.Errorf("unknown/duplicate source generation")
			}
			states[v.Collection] = s.records
		}
		if len(states) != len(c.Scope) {
			return fmt.Errorf("wrong source scope")
		}
		for _, col := range c.Scope {
			if states[col] == nil {
				return fmt.Errorf("missing source scope")
			}
		}
		want, err := sustainedOracle(states, c)
		if err != nil {
			return err
		}
		return gradeHoldout(holdoutFixture{Records: states}, want, out)
	}
	start := time.Now()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	writes := 0
	answered := map[string]int{}
	conflicts := map[string]int{}
	unavailable := map[string]int{}
	for wave := 0; wave < 6; wave++ {
		minimum := map[string]int64{}
		for col, g := range tree.generations {
			minimum[col] = g.Generation
		}
		done := make(chan sustainedReply, 2)
		for _, index := range []int{wave % 3, 3 + wave%3} {
			go func(index int) { done <- sustainedRequest(h.server.URL, cases[index], index) }(index)
		}
		for remaining := 2; remaining > 0; {
			select {
			case tick := <-ticker.C:
				if time.Since(start) > 180*time.Second {
					t.Fatal("finite workload deadline")
				}
				kind, epoch := writes%3, writes/3+1
				col, id, raw := "hot_loans", "l1", fmt.Sprintf(` {"campus":"N","member":"7","loanCents":%d,"category":"history","state":"open","items":[{"title":"Atlas","edition":"2","returned":%t}]} `, int64(9007199254741000)+int64(epoch), epoch%2 == 1)
				if kind == 1 {
					col, id, raw = "hot_members", "m3", fmt.Sprintf(`{"campusCode":"N","memberCode":"8","branch":"b%d","approved":false}`, epoch%2+1)
				}
				if kind == 2 {
					col, id, raw = "hot_branches", "b1", fmt.Sprintf(`{"branchID":"b1","staffed":%t}`, epoch%2 == 0)
				}
				writeStart := time.Now()
				m := h.write("primary", col, id, raw, false)
				g := h.ready("primary", col, []collectionapi.After{{RecordID: id, OperationID: m.op}})
				if g.Source == tree.generations[col].Source {
					t.Fatal("write did not change source")
				}
				records[col][id] = raw
				tree.generations[col] = g
				remember(col, g)
				writes++
				t.Logf("sustained_write n=%d collection=%s generation=%d source=%s ready_ms=%d tick_lag_ms=%d elapsed_ms=%d", writes, col, g.Generation, g.Source, time.Since(writeStart).Milliseconds(), writeStart.Sub(tick).Milliseconds(), time.Since(start).Milliseconds())
			case r := <-done:
				remaining--
				c := cases[r.caseIndex]
				lane := "hot"
				if r.caseIndex >= 3 {
					lane = "cold"
				}
				classification := "unavailable"
				var out collectionapi.QuestionResult
				if r.err == nil && r.status == 200 && json.Unmarshal(r.body, &out) == nil && out.Status == "answered" {
					if err := grade(c, out, minimum); err != nil {
						t.Fatalf("wrong accepted %s %s: %v; synthetic response=%s", lane, c.Name, err, r.body)
					}
					classification = "exact"
					answered[lane]++
				} else if r.err == nil && r.status == 409 {
					var body map[string]json.RawMessage
					if json.Unmarshal(r.body, &body) != nil || body["result"] != nil || body["executed_queries"] != nil {
						t.Fatal("conflict leaked data", string(r.body))
					}
					classification = "conflict"
					conflicts[lane]++
				} else {
					unavailable[lane]++
				}
				t.Logf("sustained_trial wave=%d lane=%s case=%s live=%t http=%d class=%s reason=%s elapsed_ms=%d writes=%d", wave, lane, c.Name, live, r.status, classification, out.Reason, r.elapsed.Milliseconds(), writes)
				if classification == "unavailable" {
					t.Logf("synthetic unavailable response=%s transport_error=%v", r.body, r.err)
				}
			}
		}
	}
	ticker.Stop()
	t.Logf("sustained_summary live=%t duration_ms=%d writes=%d hot_exact=%d hot_conflict=%d hot_unavailable=%d cold_exact=%d cold_conflict=%d cold_unavailable=%d", live, time.Since(start).Milliseconds(), writes, answered["hot"], conflicts["hot"], unavailable["hot"], answered["cold"], conflicts["cold"], unavailable["cold"])
	// Quiescent recovery is a separate lane, never credited as loaded availability.
	for i, c := range cases[:3] {
		minimum := map[string]int64{}
		for col, g := range tree.generations {
			minimum[col] = g.Generation
		}
		r := sustainedRequest(h.server.URL, c, i)
		var out collectionapi.QuestionResult
		if r.err != nil || r.status != 200 || json.Unmarshal(r.body, &out) != nil {
			t.Fatalf("recovery failed: %d %v %s", r.status, r.err, r.body)
		}
		if err := grade(c, out, minimum); err != nil {
			t.Fatalf("recovery oracle: %v; %s", err, r.body)
		}
		assertQuestionReplay(t, h, out)
		t.Logf("sustained_recovery case=%s exact=true elapsed_ms=%d", c.Name, r.elapsed.Milliseconds())
	}
	if usage != nil {
		usage.mu.Lock()
		t.Logf("sustained_usage calls=%d input_tokens=%d output_tokens=%d", usage.calls, usage.input, usage.output)
		usage.mu.Unlock()
	}
	if writes < 6 || answered["cold"] != 6 || unavailable["hot"] != 0 {
		t.Error("control/sustained-workload gate failed")
	}
	// Scripted mode qualifies the harness and safety; live mode deliberately fails
	// when supported requests are unavailable. Never count safe 409s as successes.
	if live && answered["hot"] != 6 {
		t.Errorf("hot-write availability gate failed: %d/6 exact supported answers", answered["hot"])
	}
}
