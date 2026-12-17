package lakecontract

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
)

// Frozen development questions, not prompt-specific plan assertions: grade the
// executed data against independent exact expected results, including refusals.
func TestLakeJoinTreeQuestionsLive(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit local-stack and real-model opt-in required")
	}
	p, err := modelwire.FromEnv(os.Getenv)
	if err != nil || p == nil {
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
	h.open()
	defer h.close()
	seedJoinTree(h)
	t.Logf("suite=join-tree-questions-dev-v2 planner=%s provider=%s model=%s", collectionapi.QuestionVersion, p.PublicConfig().Backend, p.PublicConfig().Model)
	cases := []struct {
		name, question string
		count          int64
		sum            string
		ids            []string
		grouped        bool
		refusal        bool
	}{
		{name: "chain-count", question: "How many distinct asset records have a member connected to a person whose team is enabled?", count: 3},
		{name: "branch-same-element", question: "Return the original asset records having at least one active member whose person belongs to an enabled team and whose department is enabled. All conditions must refer to that same member.", count: 1, ids: []string{"a1"}},
		{name: "reverse-output", question: "Return the original person records connected to an asset's active member, where that same member has an enabled department and that person's team is enabled.", count: 2, ids: []string{"p1", "p2"}},
		{name: "or-parent-count", question: "How many asset records are in region west OR have a cost greater than 1? Count each asset once.", count: 4},
		{name: "or-join-group-sum", question: "For assets having a member whose person belongs to an enabled team and whose department is enabled, sum asset cost by asset region. For that same member, require active true OR require the asset region to be west. Sum each asset cost only once.", count: 2, sum: "9007199254741000", grouped: true},
		{name: "three-hop-exact-sum", question: "What is the total asset cost, counting each asset once, for assets with at least one active member whose person is in an enabled team and whose department is enabled?", count: 1, sum: "9007199254740993"},
		{name: "unsupported-average", question: "What is the average cost per asset with a member whose person belongs to an enabled team?", refusal: true},
		{name: "unsupported-anti-join", question: "Return assets that have no member connected to any person whose team is enabled.", refusal: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lastProposal = nil
			defer func() {
				if t.Failed() {
					t.Logf("synthetic proposal diagnostic: %s", lastProposal)
				}
			}()
			old := h.t
			h.t = t
			defer func() { h.t = old }()
			in := collectionapi.QuestionRequest{Question: tc.question, Scope: []collectionapi.QuestionScope{{Collection: "assets"}, {Collection: "people"}, {Collection: "teams"}, {Collection: "departments"}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
			start := time.Now()
			b := h.metadata("primary", "POST", "questions", in, 200)
			elapsed := time.Since(start).Milliseconds()
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal(string(b))
			}
			t.Logf("latency_ms=%d status=%s reason=%s", elapsed, out.Status, out.Reason)
			if tc.refusal {
				if out.Status != "abstained" || out.Reason != "unsupported_request" || out.Result != nil {
					t.Fatalf("wrong accepted refusal %s", b)
				}
				return
			}
			if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != tc.count {
				t.Fatalf("wrong count/status %s", b)
			}
			if tc.sum != "" && (out.Result.Sum == nil || *out.Result.Sum != tc.sum) {
				t.Fatalf("wrong sum %s", b)
			}
			if tc.ids != nil {
				ids := []string{}
				for _, r := range out.Result.Records {
					ids = append(ids, r.ID)
				}
				if !reflect.DeepEqual(ids, tc.ids) {
					t.Fatalf("wrong raw results %s", b)
				}
				if tc.ids[0] == "a1" && out.Result.Records[0].Raw != treeAssetRaw {
					t.Fatal("raw bytes changed")
				}
			}
			if tc.grouped {
				var groups []lakerecords.QueryGroup
				if json.Unmarshal(out.Result.Groups, &groups) != nil || len(groups) != 1 || groups[0].Count != 2 || groups[0].Sum == nil || *groups[0].Sum != tc.sum || len(groups[0].Keys) != 1 || string(groups[0].Keys[0].Value) != `"west"` {
					t.Fatalf("wrong groups %s", b)
				}
			}
		})
	}
	t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output)
}
