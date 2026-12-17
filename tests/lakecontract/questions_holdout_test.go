package lakecontract

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Frozen before any live run; do not tune prompts on these cases or silently
// edit the fixture after observing a failure. A correction needs a new version.
//
//go:embed testdata/questions-holdout-v1.json
var holdoutJSON []byte

const holdoutSHA256 = "c5837b1a6a365906fedc2036eb3b31ea7447e03121937d76413203abaef2b347"

type holdoutCase struct {
	Name       string   `json:"name"`
	Question   string   `json:"question"`
	Collection string   `json:"collection"`
	Mode       string   `json:"mode"`
	IDs        []string `json:"ids"`
	SumField   string   `json:"sum_field"`
	GroupField string   `json:"group_field"`
	Refusal    string   `json:"refusal"`
}
type holdoutFixture struct {
	Version       string                       `json:"version"`
	Freeze        string                       `json:"freeze"`
	Domain        string                       `json:"domain,omitempty"`
	Records       map[string]map[string]string `json:"records"`
	Relationships []struct {
		ID    string      `json:"id"`
		Left  string      `json:"left"`
		Right string      `json:"right"`
		Mode  string      `json:"mode,omitempty"`
		Pairs [][2]string `json:"pairs"`
	} `json:"relationships"`
	Cases []holdoutCase `json:"cases"`
}

func loadHoldout(t *testing.T) holdoutFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(holdoutJSON)) != holdoutSHA256 {
		t.Fatal("frozen fixture changed: version corrections explicitly, retain prior evidence")
	}
	var f holdoutFixture
	if err := json.Unmarshal(holdoutJSON, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// The oracle never calls the production planner, predicate matcher, SQL compiler,
// or executor. Membership is hand-labelled in the frozen fixture. Arithmetic is
// over raw JSON integers, not float64; groups retain null/missing distinctions.
func holdoutOracle(f holdoutFixture, c holdoutCase) (collectionapi.Result, error) {
	out := collectionapi.Result{Complete: true, Count: int64(len(c.IDs))}
	total := new(big.Int)
	groups := map[string]*lakerecords.QueryGroup{}
	seen := map[string]bool{}
	for _, id := range c.IDs {
		raw, ok := f.Records[c.Collection][id]
		if !ok || seen[id] {
			return out, fmt.Errorf("missing/duplicate oracle record %s/%s", c.Collection, id)
		}
		seen[id] = true
		var doc map[string]json.RawMessage
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			return out, err
		}
		amount := new(big.Int)
		if c.Mode == "sum" {
			if _, ok := amount.SetString(string(doc[c.SumField]), 10); !ok {
				return out, fmt.Errorf("noninteger oracle amount")
			}
			total.Add(total, amount)
		}
		if c.Mode == "records" {
			out.Records = append(out.Records, collectionapi.QueryRecord{ID: id, Raw: raw})
		}
		if c.GroupField != "" {
			value, exists := doc[c.GroupField]
			key := lakerecords.QueryGroupKey{Type: "string", State: "value", Value: value}
			if !exists {
				key.State, key.Value = "missing", json.RawMessage("null")
			} else if string(value) == "null" {
				key.State = "null"
			}
			b, _ := json.Marshal(key)
			g := groups[string(b)]
			if g == nil {
				g = &lakerecords.QueryGroup{Keys: []lakerecords.QueryGroupKey{key}}
				groups[string(b)] = g
			}
			g.Count++
			if c.Mode == "sum" {
				acc := new(big.Int)
				if g.Sum != nil {
					acc.SetString(*g.Sum, 10)
				}
				s := acc.Add(acc, amount).String()
				g.Sum = &s
			}
		}
	}
	// The established query contract returns null for an empty sum, not zero.
	// Keep nonempty exact sums strict (including a genuine numeric zero).
	if c.Mode == "sum" && len(c.IDs) > 0 {
		s := total.String()
		out.Sum = &s
	}
	if c.GroupField != "" {
		keys := make([]string, 0, len(groups))
		for key := range groups {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		values := []lakerecords.QueryGroup{}
		for _, key := range keys {
			values = append(values, *groups[key])
		}
		out.Groups, _ = json.Marshal(values)
	}
	return out, nil
}

func gradeHoldout(f holdoutFixture, c holdoutCase, out collectionapi.QuestionResult) error {
	if c.Refusal != "" {
		if out.Status != "abstained" || out.Reason != c.Refusal || out.Result != nil || out.Plan != nil {
			return fmt.Errorf("expected %s refusal without data or plan", c.Refusal)
		}
		return nil
	}
	if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Plan == nil {
		return fmt.Errorf("supported answer unavailable: %s/%s", out.Status, out.Reason)
	}
	if out.Plan.Mode != c.Mode || out.Plan.Collection != c.Collection || out.Plan.Output != c.Collection || len(out.Plan.GroupBy) != boolInt(c.GroupField != "") {
		return fmt.Errorf("wrong output collection/mode/group shape")
	}
	want, err := holdoutOracle(f, c)
	if err != nil {
		return err
	}
	got := out.Result
	if got.Count != want.Count || !reflect.DeepEqual(got.Sum, want.Sum) {
		return fmt.Errorf("wrong exact count/sum: got count=%d sum=%v; want count=%d sum=%v", got.Count, got.Sum, want.Count, want.Sum)
	}
	if len(got.Records) != len(want.Records) {
		return fmt.Errorf("wrong raw record count")
	}
	// Compare identity AND every original byte; count-only or normalized output
	// cannot satisfy a records question. Duplicate IDs also fail this comparison.
	sort.Slice(got.Records, func(i, j int) bool { return got.Records[i].ID < got.Records[j].ID })
	for i := range want.Records {
		if got.Records[i] != want.Records[i] {
			return fmt.Errorf("wrong raw record at %d", i)
		}
	}
	if c.GroupField == "" {
		if len(got.Groups) != 0 {
			return fmt.Errorf("unexpected groups")
		}
	} else {
		canonical := func(raw []byte) ([]string, error) {
			var groups []lakerecords.QueryGroup
			if err := json.Unmarshal(raw, &groups); err != nil {
				return nil, err
			}
			rows := []string{}
			for _, g := range groups {
				b, _ := json.Marshal(g)
				rows = append(rows, string(b))
			}
			sort.Strings(rows)
			return rows, nil
		}
		actual, err := canonical(got.Groups)
		expected, _ := canonical(want.Groups)
		if err != nil || !reflect.DeepEqual(actual, expected) {
			return fmt.Errorf("wrong grouped data: got %s want %s", got.Groups, want.Groups)
		}
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestQuestionsHoldoutOracle(t *testing.T) {
	f := loadHoldout(t)
	seen, supported, refusals := map[string]bool{}, 0, 0
	for _, c := range f.Cases {
		if c.Name == "" || c.Question == "" || seen[c.Name] {
			t.Fatal("invalid/duplicate case", c.Name)
		}
		seen[c.Name] = true
		if c.Refusal != "" {
			refusals++
			continue
		}
		supported++
		want, err := holdoutOracle(f, c)
		if err != nil {
			t.Fatal(err)
		}
		p := &queryspec.Plan{Collection: c.Collection, Output: c.Collection, Mode: c.Mode}
		if c.GroupField != "" {
			p.GroupBy = []string{c.GroupField}
		}
		out := collectionapi.QuestionResult{Status: "answered", Plan: p, Result: &want}
		if err := gradeHoldout(f, c, out); err != nil {
			t.Fatalf("%s: %v", c.Name, err)
		}
		want.Count++
		if gradeHoldout(f, c, out) == nil {
			t.Fatal("accepted wrong count")
		}
		want.Count--
		if len(want.Records) > 0 {
			want.Records[0].Raw += " "
			if gradeHoldout(f, c, out) == nil {
				t.Fatal("accepted altered raw bytes")
			}
		}
		if want.Sum != nil {
			if c.Name == "exact-sum" && *want.Sum != "9007199254741004" {
				t.Fatal("integer precision lost")
			}
			wrong := "0"
			want.Sum = &wrong
			if gradeHoldout(f, c, out) == nil {
				t.Fatal("accepted wrong sum")
			}
		}
	}
	if supported != 25 || refusals != 5 || len(f.Records) != 4 {
		t.Fatal("frozen case inventory changed", supported, refusals)
	}
}

func TestLakeQuestionsHoldoutLive(t *testing.T) {
	runLakeQuestionsFixture(t, loadHoldout(t))
}

func runLakeQuestionsFixture(t *testing.T, f holdoutFixture) {
	runLakeQuestionsFixtureMode(t, f, false)
}

func runLakeQuestionsFixtureMode(t *testing.T, f holdoutFixture, discover bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit local-stack and real-model opt-in required")
	}
	p, err := modelwire.FromEnv(os.Getenv)
	if err != nil {
		t.Fatal("configured provider:", err)
	}
	if p == nil {
		t.Fatal("configured provider required")
	}
	defer p.Client().CloseIdleConnections()
	usage := &questionUsageTransport{base: p.Client().Transport}
	p.Client().Transport = usage
	warehouse, db, _, a, _ := queueFixture(t)
	var lastProposal []byte
	planner := lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
		raw, err := p.ProposeStructured(ctx, instructions, body, schema)
		lastProposal = append([]byte{}, raw...)
		return raw, err
	})
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, planner: planner}
	h.metadataNavigationV2 = true
	h.open()
	defer h.close()
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	cols := make([]string, 0, len(f.Records))
	for col := range f.Records {
		cols = append(cols, col)
	}
	sort.Strings(cols)
	for _, col := range cols {
		tree.seed(col, f.Records[col])
	}
	for _, edge := range f.Relationships {
		d := schemacatalog.RelationDefinition{KeyMode: edge.Mode, Left: schemacatalog.RelationEndpoint{Collection: edge.Left, Generation: tree.generations[edge.Left].Generation}, Right: schemacatalog.RelationEndpoint{Collection: edge.Right, Generation: tree.generations[edge.Right].Generation}}
		for _, pair := range edge.Pairs {
			lp, rp := pair[0], pair[1]
			if !strings.HasPrefix(lp, "$") {
				lp = fmt.Sprintf("$[%q]", lp)
			}
			if !strings.HasPrefix(rp, "$") {
				rp = fmt.Sprintf("$[%q]", rp)
			}
			d.Pairs = append(d.Pairs, schemacatalog.RelationPair{Left: tree.fields[edge.Left][lp], Right: tree.fields[edge.Right][rp], Type: "string"})
		}
		h.metadata("primary", "PUT", "relationships/"+edge.ID, schemacatalog.RelationWrite{Definition: d}, 200)
		h.metadata("primary", "POST", "relationships/"+edge.ID+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	}
	t.Logf("suite=%s planner=%s provider=%s model=%s", f.Version, collectionapi.QuestionVersion, p.PublicConfig().Backend, p.PublicConfig().Model)
	passed, wrongAccepted, unavailable, wrongRefusal := 0, 0, 0, 0
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			old := h.t
			h.t = t
			defer func() { h.t = old }()
			lastProposal = nil
			in := collectionapi.QuestionRequest{Question: c.Question, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
			if discover {
				in.Discover = true
			} else {
				for _, col := range cols {
					in.Scope = append(in.Scope, collectionapi.QuestionScope{Collection: col})
				}
			}
			start := time.Now()
			b := h.metadata("primary", "POST", "questions", in, 200)
			elapsed := time.Since(start).Milliseconds()
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal("invalid response", string(b))
			}
			t.Logf("latency_ms=%d status=%s reason=%s context_bytes=%d attempts=%d", elapsed, out.Status, out.Reason, out.ContextBytes, out.Attempts)
			if err := gradeHoldout(f, c, out); err != nil {
				if out.Status == "answered" {
					wrongAccepted++
				} else if c.Refusal != "" {
					wrongRefusal++
				} else {
					unavailable++
				}
				t.Fatalf("%v\nresponse=%s\nsynthetic proposal=%s", err, b, lastProposal)
			}
			passed++
		})
	}
	t.Logf("summary passed=%d total=%d wrong_accepted=%d supported_unavailable=%d wrong_refusal=%d input_tokens=%d output_tokens=%d", passed, len(f.Cases), wrongAccepted, unavailable, wrongRefusal, usage.input, usage.output)
}
