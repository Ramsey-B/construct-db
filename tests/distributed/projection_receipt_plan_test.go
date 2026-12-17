package distributed

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

func projectionTestPlan() ProjectionReceiptPlan {
	return ProjectionReceiptPlan{Raw: ReceiptPlan{Domain: "dq_1_receipt", Base: 10, Token: strings.Repeat("a", 64), Changes: []ReceiptChange{{Tenant: "a'quoted", ID: "same-id", Revision: 2, Body: `{"items":[]}`}, {Tenant: "b", ID: "same-id", Revision: 3, Delete: true}}}, Source: 11, Base: 20, Definition: receiptProjectionVersion}
}

func compiledStep(domain, name, statement string, snapshot int64) journalStep {
	s := taggedStatement(domain, name, statement)
	return journalStep{State: "confirmed", SQL: s, Hash: fmt.Sprintf("%x", sha256.Sum256([]byte(s))), Snapshot: snapshot}
}

func TestProjectionReceiptCompiler(t *testing.T) {
	p := projectionTestPlan()
	s, err := p.compile()
	if err != nil {
		t.Fatal(err)
	}
	for _, needle := range []string{"MERGE INTO lake.dq_1_receipt.items", "FOR VERSION AS OF 11", "FOR VERSION AS OF 20", "a''quoted", "WITH ORDINALITY", "FULL OUTER JOIN", "o.tenant=n.tenant", "o.id=n.id", "o.ordinal=n.ordinal", "WHEN MATCHED AND s.deleted THEN DELETE", "'receipt'"} {
		if !strings.Contains(s, needle) {
			t.Fatalf("missing %s in %s", needle, s)
		}
	}
	if strings.Count(s, "MERGE INTO") != 1 || strings.Contains(s, "TRY_CAST") {
		t.Fatal("non-atomic or lossy compiler")
	}
	h, _ := p.digest()
	for name, mutate := range map[string]func(*ProjectionReceiptPlan){
		"source":   func(q *ProjectionReceiptPlan) { q.Source++ },
		"base":     func(q *ProjectionReceiptPlan) { q.Base++ },
		"raw_base": func(q *ProjectionReceiptPlan) { q.Raw.Base += 2 },
		"token":    func(q *ProjectionReceiptPlan) { q.Raw.Token = strings.Repeat("b", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			q := p
			mutate(&q)
			if next, err := q.digest(); err != nil || next == h {
				t.Fatal("binding unchanged", err)
			}
		})
	}
	for _, mutate := range []func(*ProjectionReceiptPlan){func(q *ProjectionReceiptPlan) { q.Source = 0 }, func(q *ProjectionReceiptPlan) { q.Source = q.Raw.Base }, func(q *ProjectionReceiptPlan) { q.Base = 0 }, func(q *ProjectionReceiptPlan) { q.Definition = "different" }, func(q *ProjectionReceiptPlan) { q.Raw.Domain = "injected" }} {
		q := p
		mutate(&q)
		if _, err := q.compile(); err == nil {
			t.Fatal("invalid plan accepted")
		}
	}
}

func TestProjectionReceiptVectorRejectsMismatch(t *testing.T) {
	p := projectionTestPlan()
	rawSQL, _ := p.Raw.compile()
	itemSQL, _ := p.compile()
	raw := compiledStep(p.Raw.Domain, "raw", rawSQL, p.Source)
	items := compiledStep(p.Raw.Domain, "items", itemSQL, 21)
	valid := map[string]int64{"raw": 11, "items": 21}
	if err := validateProjectionVector(p, raw, items, valid); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*ProjectionReceiptPlan, *journalStep, *journalStep, map[string]int64){
		"missing":       func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { delete(v, "items") },
		"extra":         func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { v["other"] = 1 },
		"old_raw":       func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { v["raw"] = 10 },
		"old_items":     func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { v["items"] = 20 },
		"unknown_raw":   func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { r.State = "submitting" },
		"unknown_items": func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { i.State = "submitting" },
		"source": func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) {
			p.Source = 12
			v["raw"] = 12
			r.Snapshot = 12
		},
		"definition":     func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { p.Definition = "v2" },
		"base":           func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { p.Base++ },
		"target_pruning": func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { p.Raw.TargetPruning = true },
		"raw_plan": func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) {
			p.Raw.Token = strings.Repeat("b", 64)
		},
		"arbitrary_sql": func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) {
			*i = compiledStep(p.Raw.Domain, "items", "DELETE FROM arbitrary", 21)
		},
		"hash": func(p *ProjectionReceiptPlan, r, i *journalStep, v map[string]int64) { i.Hash = "bad" },
	} {
		t.Run(name, func(t *testing.T) {
			q, r, i := p, raw, items
			v := map[string]int64{"raw": 11, "items": 21}
			mutate(&q, &r, &i, v)
			if err := validateProjectionVector(q, r, i, v); err == nil {
				t.Fatal("unsafe vector accepted")
			}
		})
	}
	if err := validateProjectionBinding(p, "dq_2_receipt", "lake.dq_2_receipt", items); err == nil {
		t.Fatal("cross-domain accepted")
	}
}

func TestProjectionDeltaPredicatesOnBothInputs(t *testing.T) {
	p := projectionTestPlan()
	delta := projectionDifference(p, 21, true)
	if strings.Count(delta, "a''quoted") != 2 || strings.Count(delta, "EXCEPT ALL") != 2 {
		t.Fatal("both inputs must restrict keys and preserve multiplicity", delta)
	}
	if strings.Contains(projectionDifference(p, 21, false), "same-id") {
		t.Fatal("full oracle accidentally restricted")
	}
}
