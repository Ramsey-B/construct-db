package lakecontract

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// First-run holdout only. Once model failures have been inspected, subsequent
// runs are development regressions, never a renewed claim of unseen accuracy.
//
//go:embed testdata/questions-breadth-v1.json
var breadthJSON []byte

const breadthSHA256 = "cb57607f82d475b4b2df9a9af281aca7ea41fcec029b00dab8bb6c960e6df77d"

type breadthCase struct {
	holdoutCase
	Discover bool           `json:"discover"`
	Scope    []string       `json:"scope"`
	Plan     queryspec.Plan `json:"plan"` // compiler-only reference; never sent to model
}
type breadthFixture struct {
	Version       string                       `json:"version"`
	Records       map[string]map[string]string `json:"records"`
	Relationships []struct {
		ID, Left, Right string
		Pairs           [][2]string
		KeyMode         string `json:"key_mode"`
	} `json:"relationships"`
	Descriptions []struct{ ID, Collection, Field, Text string } `json:"descriptions"`
	Cases        []breadthCase                                  `json:"cases"`
}

func loadBreadth(t *testing.T) breadthFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(breadthJSON)) != breadthSHA256 {
		t.Fatal("frozen breadth fixture changed")
	}
	var f breadthFixture
	if err := json.Unmarshal(breadthJSON, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestQuestionsBreadthOracle(t *testing.T) {
	f := loadBreadth(t)
	seen := map[string]bool{}
	supported, refused, discovered := 0, 0, 0
	for _, c := range f.Cases {
		if c.Name == "" || c.Question == "" || seen[c.Name] {
			t.Fatal("duplicate/missing case")
		}
		seen[c.Name] = true
		if c.Discover {
			discovered++
		}
		if c.Refusal != "" {
			refused++
			continue
		}
		supported++
		oracle := holdoutFixture{Records: f.Records}
		want, err := holdoutOracle(oracle, c.holdoutCase)
		if err != nil {
			t.Fatal(c.Name, err)
		}
		plan := queryspec.Plan{Collection: c.Collection, Output: c.Collection, Mode: c.Mode}
		if c.GroupField != "" {
			plan.GroupBy = []string{c.GroupField}
		}
		out := collectionapi.QuestionResult{Status: "answered", Plan: &plan, Result: &want}
		if err := gradeHoldout(oracle, c.holdoutCase, out); err != nil {
			t.Fatal(c.Name, err)
		}
		want.Count++
		if gradeHoldout(oracle, c.holdoutCase, out) == nil {
			t.Fatal("wrong result passed", c.Name)
		}
	}
	if supported != 40 || refused != 10 || discovered != 30 || len(f.Records) != 11 {
		t.Fatal("inventory changed", supported, refused, discovered)
	}
}

func seedBreadth(t *testing.T, h *acceptanceHTTP, f breadthFixture) treeFixture {
	t.Helper()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	cols := []string{}
	for col := range f.Records {
		cols = append(cols, col)
	}
	sort.Strings(cols)
	for _, col := range cols {
		tree.seed(col, f.Records[col])
	}
	for _, e := range f.Relationships {
		d := schemacatalog.RelationDefinition{KeyMode: e.KeyMode, Left: schemacatalog.RelationEndpoint{Collection: e.Left, Generation: tree.generations[e.Left].Generation}, Right: schemacatalog.RelationEndpoint{Collection: e.Right, Generation: tree.generations[e.Right].Generation}}
		for _, pair := range e.Pairs {
			left, right := tree.fields[e.Left][pair[0]], tree.fields[e.Right][pair[1]]
			if left == "" || right == "" {
				t.Fatal("missing relation fields", e.ID, pair)
			}
			d.Pairs = append(d.Pairs, schemacatalog.RelationPair{Left: left, Right: right, Type: "string"})
		}
		h.metadata("primary", "PUT", "relationships/"+e.ID, schemacatalog.RelationWrite{Definition: d}, 200)
		h.metadata("primary", "POST", "relationships/"+e.ID+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	}
	for _, d := range f.Descriptions {
		field := tree.fields[d.Collection][d.Field]
		if field == "" {
			t.Fatal("missing described field", d.ID)
		}
		h.metadata("primary", "PUT", "descriptions/"+d.ID, schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{d.Collection}, Field: field}, Text: d.Text}, 200)
	}
	// Similar names, shared low-cardinality fields and misleading values. Every
	// distractor is actually written and inferred, not a fake catalog entry.
	for n := len(cols); n < 100; n++ {
		col := fmt.Sprintf("archive_%s_%03d", []string{"library_loans", "telecom_circuits", "crop_inspections"}[n%3], n)
		tree.seed(col, map[string]string{"old": `{"state":"open","charge":999,"category":"history","old":true}`})
	}
	after, total := "", 0
	for {
		b := h.metadata("primary", "POST", "collections/search", schemacatalog.CollectionSearch{Limit: 100, AfterCollection: after}, 200)
		var page schemacatalog.CollectionPage
		if json.Unmarshal(b, &page) != nil {
			t.Fatal("catalog page")
		}
		for _, c := range page.Collections {
			if tree.generations[c.Collection].Generation != c.Generation {
				t.Fatal("unexpected catalog generation")
			}
			total++
		}
		if page.NextCollection == "" {
			break
		}
		if page.NextCollection <= after {
			t.Fatal("catalog cursor")
		}
		after = page.NextCollection
	}
	if total != 100 {
		t.Fatal("catalog incomplete", total)
	}
	return tree
}

func breadthPlan(t *testing.T, tree treeFixture, c breadthCase) queryspec.Plan {
	t.Helper()
	p := c.Plan
	p.Version, p.Collection, p.Output, p.Mode = queryspec.JoinTreeV1, c.Collection, c.Collection, c.Mode
	lookup := func(col, path string) string {
		id := tree.fields[col][path]
		if id == "" {
			t.Fatal("missing compiler reference field", col, path)
		}
		return id
	}
	if c.SumField != "" {
		p.SumField = lookup(c.Collection, fmt.Sprintf("$[%q]", c.SumField))
	}
	if c.GroupField != "" {
		p.GroupBy = []string{lookup(c.Collection, fmt.Sprintf("$[%q]", c.GroupField))}
	}
	for n := range p.Predicates {
		p.Predicates[n].Field = lookup(p.Predicates[n].Side, p.Predicates[n].Field)
	}
	for n := range p.AnyOf {
		for j := range p.AnyOf[n].Predicates {
			pred := &p.AnyOf[n].Predicates[j]
			pred.Field = lookup(pred.Side, pred.Field)
		}
	}
	return p
}

func TestLakeQuestionBreadthCompiler(t *testing.T) { runQuestionBreadth(t, false) }
func TestLakeQuestionBreadthLive(t *testing.T)     { runQuestionBreadth(t, true) }

func runQuestionBreadth(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || (live && os.Getenv("LAKE_LIVE_MODEL") != "1") {
		t.Skip("explicit qualification opt-in")
	}
	f := loadBreadth(t)
	var provider collectionapi.ModelProvider
	var usage *questionUsageTransport
	calls := 0
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &questionUsageTransport{base: p.Client().Transport}
		p.Client().Transport = usage
		provider = lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
			calls++
			return p.ProposeStructured(ctx, instructions, body, schema)
		})
		t.Logf("model=%s provider=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: provider}
	h.open()
	defer h.close()
	tree := seedBreadth(t, h, f)
	t.Logf("breadth_fixture version=%s sha256=%s collections=100 descriptions=%d", f.Version, breadthSHA256, len(f.Descriptions))
	for _, c := range f.Cases {
		if !live && c.Refusal != "" {
			continue
		}
		t.Run(c.Name, func(t *testing.T) {
			parent := h.t
			h.t = t
			defer func() { h.t = parent }()
			calls = 0
			beforeIn, beforeOut := int64(0), int64(0)
			if usage != nil {
				beforeIn, beforeOut = usage.input, usage.output
			}
			start := time.Now()
			var out collectionapi.QuestionResult
			defer func() {
				inTokens, outTokens := int64(0), int64(0)
				if usage != nil {
					inTokens, outTokens = usage.input-beforeIn, usage.output-beforeOut
				}
				t.Logf("breadth_trial case=%s live=%t failed=%t status=%s reason=%s calls=%d context_bytes=%d elapsed_ms=%d input_tokens=%d output_tokens=%d", c.Name, live, t.Failed(), out.Status, out.Reason, calls, out.ContextBytes, time.Since(start).Milliseconds(), inTokens, outTokens)
			}()
			if live {
				in := collectionapi.QuestionRequest{Question: c.Question, Discover: c.Discover, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
				if !c.Discover {
					for _, col := range c.Scope {
						in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: col})
					}
				}
				b := h.metadata("primary", "POST", "questions", in, 200)
				if json.Unmarshal(b, &out) != nil {
					t.Fatal("invalid answer")
				}
			} else {
				p := breadthPlan(t, tree, c)
				q := tree.query(c.Collection, c.Scope, p.Relations)
				q.Plan = p
				b := h.expect("primary", c.Collection, "POST", "/queries/execute", q, "", 200)
				var result collectionapi.Result
				if json.Unmarshal(b, &result) != nil {
					t.Fatal("invalid executor response")
				}
				out = collectionapi.QuestionResult{Status: "answered", Plan: &p, Result: &result}
			}
			if err := gradeHoldout(holdoutFixture{Records: f.Records}, c.holdoutCase, out); err != nil {
				b, _ := json.Marshal(out)
				t.Fatalf("%v; synthetic response=%s", err, b)
			}
			if c.Refusal != "" && len(out.ExecutedQueries) != 0 {
				t.Fatal("refusal exposed executed data")
			}
			if live && c.Refusal == "" {
				assertQuestionReplay(t, h, out)
			}
		})
	}
}
