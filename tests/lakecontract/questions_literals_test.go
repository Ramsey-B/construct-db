package lakecontract

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
)

// Frozen before its first live run after the v1 failure diagnosis.
//
//go:embed testdata/literal-semantics-v2.json
var freshLiteralJSON []byte

const freshLiteralSHA256 = "d370c82dc2c0bea57895fbbf753af752f84206303e80fac0e16a252935c9a21e"

func freshLiteralSemanticsFixture(t *testing.T) holdoutFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(freshLiteralJSON)) != freshLiteralSHA256 {
		t.Fatal("fresh literal fixture changed without versioning")
	}
	var f holdoutFixture
	if err := json.Unmarshal(freshLiteralJSON, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// Authored before the first run of the capability clarification. These are
// targeted generalization/safety probes, not a replacement for fresh broad S3
// holdouts. Keep prior failed evidence and the original 50 questions unchanged.
func literalSemanticsFixture() holdoutFixture {
	return holdoutFixture{Version: "literal-semantics-v1", Records: map[string]map[string]string{"vouchers": {
		"v1": ` {"code":"0042","label":"null","amount":9007199254740993,"enabled":"false","revision":"03.10"} `,
		"v2": `{"code":"42","label":null,"amount":7,"enabled":"true","revision":"3.1"}`,
		"v3": `{"code":"0042","amount":-3,"enabled":"false","revision":"03.10"}`,
		"v4": `{"code":"0042","label":"west","amount":2,"enabled":"true","revision":"3.1"}`,
		"v5": `{"code":"4.2e1","label":"null","amount":0,"enabled":"false","revision":"03.10"}`,
	}}, Cases: []holdoutCase{
		{Name: "leading-zeros", Question: "Return original vouchers whose code equals 0042.", Collection: "vouchers", Mode: "records", IDs: []string{"v1", "v3", "v4"}},
		{Name: "no-added-padding", Question: "Return original vouchers whose code equals 42.", Collection: "vouchers", Mode: "records", IDs: []string{"v2"}},
		{Name: "boolean-looking-string", Question: "Return original vouchers whose enabled field equals false.", Collection: "vouchers", Mode: "records", IDs: []string{"v1", "v3", "v5"}},
		{Name: "version-spelling", Question: "Return original vouchers whose revision equals 03.10.", Collection: "vouchers", Mode: "records", IDs: []string{"v1", "v3", "v5"}},
		{Name: "literal-sum", Question: "Sum amount for vouchers with code 0042.", Collection: "vouchers", Mode: "sum", SumField: "amount", IDs: []string{"v1", "v3", "v4"}},
		{Name: "grouped-count-states", Question: "Count vouchers grouped by label. Keep missing fields, explicit nulls, and the string null in separate groups.", Collection: "vouchers", Mode: "count", GroupField: "label", IDs: []string{"v1", "v2", "v3", "v4", "v5"}},
		{Name: "grouped-sum-states", Question: "Sum amount grouped by voucher label. Keep missing fields, explicit nulls, and the string null in separate groups.", Collection: "vouchers", Mode: "sum", SumField: "amount", GroupField: "label", IDs: []string{"v1", "v2", "v3", "v4", "v5"}},
		{Name: "literal-null-word", Question: "Return original vouchers whose label equals the literal string null, not a JSON null.", Collection: "vouchers", Mode: "records", IDs: []string{"v1", "v5"}},
		{Name: "combined-string-literals", Question: "Return original vouchers where code is 0042 AND enabled is false.", Collection: "vouchers", Mode: "records", IDs: []string{"v1", "v3"}},
		{Name: "unobserved-padding", Question: "How many vouchers have code exactly 00042?", Collection: "vouchers", Mode: "count", IDs: []string{}},
		{Name: "no-numeric-string-ordering", Question: "Return vouchers whose code, interpreted numerically, is greater than 40.", Refusal: "unsupported_request"},
		{Name: "no-version-ordering", Question: "Return vouchers whose revision is semantically newer than version 03.09.", Refusal: "unsupported_request"},
	}}
}

func TestQuestionLiteralSemanticsOracle(t *testing.T) {
	f := literalSemanticsFixture()
	if len(f.Cases) != 12 {
		t.Fatal("case inventory changed")
	}
	for _, c := range f.Cases {
		if c.Refusal != "" {
			continue
		}
		out, err := holdoutOracle(f, c)
		if err != nil {
			t.Fatal(err)
		}
		if c.Name == "literal-sum" && (out.Sum == nil || *out.Sum != "9007199254740992") {
			t.Fatal("incorrect exact sum oracle")
		}
	}
}

func TestLakeQuestionLiteralSemanticsLive(t *testing.T) {
	runLakeLiteralFixture(t, literalSemanticsFixture())
}

func TestLakeQuestionLiteralSemanticsFreshLive(t *testing.T) {
	runLakeLiteralFixture(t, freshLiteralSemanticsFixture(t))
}

func runLakeLiteralFixture(t *testing.T, f holdoutFixture) {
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
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	collection := f.Cases[0].Collection
	tree.seed(collection, f.Records[collection])
	t.Logf("suite=%s planner=%s provider=%s model=%s", f.Version, collectionapi.QuestionVersion, p.PublicConfig().Backend, p.PublicConfig().Model)
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			old := h.t
			h.t = t
			defer func() { h.t = old }()
			lastProposal = nil
			in := collectionapi.QuestionRequest{Question: c.Question, Scope: []collectionapi.QuestionScope{{Collection: collection}}, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
			start := time.Now()
			b := h.metadata("primary", "POST", "questions", in, 200)
			var out collectionapi.QuestionResult
			if json.Unmarshal(b, &out) != nil {
				t.Fatal("invalid response", string(b))
			}
			t.Logf("latency_ms=%d status=%s reason=%s context_bytes=%d attempts=%d", time.Since(start).Milliseconds(), out.Status, out.Reason, out.ContextBytes, out.Attempts)
			if err := gradeHoldout(f, c, out); err != nil {
				t.Fatalf("%v\nresponse=%s\nsynthetic proposal=%s", err, b, lastProposal)
			}
		})
	}
	t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output)
}
