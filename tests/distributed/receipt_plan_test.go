package distributed

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestReceiptCompilerBoundsAndScope(t *testing.T) {
	p := ReceiptPlan{Domain: "dq_1_receipt", Base: 1, Token: strings.Repeat("a", 64), Changes: []ReceiptChange{{Tenant: "a", ID: "id'quoted", Revision: 2, Body: `{"large":9007199254740993}`}}}
	s, err := p.compile()
	if err != nil || !strings.Contains(s, "id''quoted") || strings.Count(s, "MERGE INTO") != 1 || !strings.Contains(s, "t.row_kind=s.row_kind") || !strings.Contains(s, "9007199254740993") {
		t.Fatal(s, err)
	}
	base, _ := p.digest()
	changed := p
	changed.Base = 2
	if h, _ := changed.digest(); h == base {
		t.Fatal("base not bound")
	}
	for _, mutate := range []func(*ReceiptPlan){
		func(p *ReceiptPlan) { p.Domain = "other" }, func(p *ReceiptPlan) { p.Base = 0 }, func(p *ReceiptPlan) { p.Token = "bad" }, func(p *ReceiptPlan) { p.Changes = nil },
		func(p *ReceiptPlan) { p.Changes = append(p.Changes, p.Changes[0]) },
		func(p *ReceiptPlan) {
			p.Changes = []ReceiptChange{{Tenant: "a", ID: "x", Revision: 1, Body: "not-json"}}
		},
	} {
		q := p
		mutate(&q)
		if _, err := q.compile(); err == nil {
			t.Fatal("invalid plan accepted", q)
		}
	}
}

func TestReceiptRejectsUnboundPlansAndArbitrarySQL(t *testing.T) {
	p := ReceiptPlan{Domain: "dq_1_receipt", Base: 1, Token: strings.Repeat("a", 64), Changes: []ReceiptChange{{Tenant: "a", ID: "id", Revision: 2, Body: `{"n":9007199254740993}`}}}
	statement, _ := p.compile()
	statement = taggedStatement(p.Domain, "raw", statement)
	s := journalStep{SQL: statement, Hash: fmt.Sprintf("%x", sha256.Sum256([]byte(statement)))}
	if err := validateReceiptBinding(p, p.Domain, "lake."+p.Domain, s); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*ReceiptPlan, *journalStep){
		func(p *ReceiptPlan, s *journalStep) { p.Base++ },
		func(p *ReceiptPlan, s *journalStep) { p.TargetPruning = true },
		func(p *ReceiptPlan, s *journalStep) { p.Token = strings.Repeat("b", 64) },
		func(p *ReceiptPlan, s *journalStep) { s.Hash = "bad" },
		func(p *ReceiptPlan, s *journalStep) {
			s.SQL = "DELETE FROM arbitrary"
			s.Hash = fmt.Sprintf("%x", sha256.Sum256([]byte(s.SQL)))
		},
	} {
		plan, step := p, s
		mutate(&plan, &step)
		if err := validateReceiptBinding(plan, p.Domain, "lake."+p.Domain, step); err == nil {
			t.Fatal("unbound receipt accepted")
		}
	}
	if err := validateReceiptBinding(p, "dq_2_receipt", "lake."+p.Domain, s); err == nil {
		t.Fatal("cross-domain receipt accepted")
	}
}

func TestReceiptTargetPruningIsExplicitAndBound(t *testing.T) {
	p := projectionTestPlan().Raw
	original, err := p.compile()
	if err != nil {
		t.Fatal(err)
	}
	originalHash, _ := p.digest()
	legacy := struct {
		Domain  string          `json:"domain"`
		Base    int64           `json:"base"`
		Token   string          `json:"token"`
		Changes []ReceiptChange `json:"changes"`
	}{p.Domain, p.Base, p.Token, p.Changes}
	legacyJSON, _ := json.Marshal(legacy)
	if originalHash != fmt.Sprintf("%x", sha256.Sum256(legacyJSON)) {
		t.Fatal("old prepared plan hash changed")
	}
	if p.targetScope() != "" {
		t.Fatal("legacy plan changed")
	}
	p.TargetPruning = true
	scoped, err := p.compile()
	if err != nil {
		t.Fatal(err)
	}
	hash, _ := p.digest()
	if original == scoped || hash == originalHash {
		t.Fatal("pruning choice not bound")
	}
	for _, part := range []string{"t.tenant='a''quoted' AND t.id='same-id'", "t.tenant='b' AND t.id='same-id'", "t.row_kind='receipt' AND t.tenant='' AND t.id=" + quote(p.Token)} {
		if !strings.Contains(p.targetScope(), part) {
			t.Fatal("missing target key/receipt scope", part)
		}
	}
	if !strings.Contains(scoped, "AND t.id=s.id"+p.targetScope()) {
		t.Fatal("scope is not attached to target join")
	}
	projection := projectionTestPlan()
	projection.Raw = p
	q, err := projection.compile()
	if err != nil || !strings.Contains(q, "t.ordinal=s.ordinal"+p.targetScope()) {
		t.Fatal("projection target unbounded", err)
	}
}
