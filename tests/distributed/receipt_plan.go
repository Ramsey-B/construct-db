package distributed

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ReceiptPlan is a narrow fixture compiler, not arbitrary SQL authorization.
// All user rows and the internal receipt are changed by ONE Iceberg MERGE.
type ReceiptChange struct {
	Tenant   string `json:"tenant"`
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
	Body     string `json:"body"`
	Delete   bool   `json:"delete"`
}
type ReceiptPlan struct {
	Domain        string          `json:"domain"`
	Base          int64           `json:"base"`
	Token         string          `json:"token"`
	Changes       []ReceiptChange `json:"changes"`
	TargetPruning bool            `json:"target_pruning,omitempty"`
}

var receiptDomain = regexp.MustCompile(`^dq_[0-9]+_receipt$`)

func (p ReceiptPlan) digest() (string, error) {
	if !receiptDomain.MatchString(p.Domain) || p.Base <= 0 || len(p.Token) != 64 || len(p.Changes) == 0 || len(p.Changes) > 64 {
		return "", errors.New("invalid receipt plan bounds")
	}
	if _, err := hex.DecodeString(p.Token); err != nil {
		return "", errors.New("invalid receipt token")
	}
	seen := map[[2]string]bool{}
	for _, c := range p.Changes {
		key := [2]string{c.Tenant, c.ID}
		if c.Tenant == "" || c.ID == "" || len(c.Tenant) > 256 || len(c.ID) > 1024 || c.Revision <= 0 || len(c.Body) > 65536 || (!c.Delete && !json.Valid([]byte(c.Body))) || seen[key] {
			return "", errors.New("invalid or duplicate receipt change")
		}
		seen[key] = true
	}
	b, err := json.Marshal(p)
	if err != nil || len(b) > 512<<10 {
		return "", errors.New("receipt batch byte budget")
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

func (p ReceiptPlan) compile() (string, error) {
	hash, err := p.digest()
	if err != nil {
		return "", err
	}
	var rows []string
	for _, c := range p.Changes {
		rows = append(rows, fmt.Sprintf("('data',%s,%s,BIGINT '%d',%s,%t)", quote(c.Tenant), quote(c.ID), c.Revision, quote(c.Body), c.Delete))
	}
	receipt := `{"input_hash":"` + hash + `"}`
	rows = append(rows, "('receipt','',"+quote(p.Token)+",BIGINT '1',"+quote(receipt)+",false)")
	return `MERGE INTO lake.` + p.Domain + `.raw t USING (VALUES ` + strings.Join(rows, ",") + `) s(row_kind,tenant,id,revision,body,deleted)
 ON t.row_kind=s.row_kind AND t.tenant=s.tenant AND t.id=s.id` + p.targetScope() + `
 WHEN MATCHED AND s.deleted AND s.revision>t.revision THEN DELETE
 WHEN MATCHED AND s.revision>t.revision THEN UPDATE SET revision=s.revision,body=s.body
 WHEN NOT MATCHED AND NOT s.deleted THEN INSERT (row_kind,tenant,id,revision,body) VALUES (s.row_kind,s.tenant,s.id,s.revision,s.body)`, nil
}

func (p ReceiptPlan) keys() string {
	return p.keysWithAlias("")
}

// alias is compiler-owned, never a user-provided identifier.
func (p ReceiptPlan) keysWithAlias(alias string) string {
	var keys []string
	for _, c := range p.Changes {
		keys = append(keys, "("+alias+"tenant="+quote(c.Tenant)+" AND "+alias+"id="+quote(c.ID)+")")
	}
	return alias + "row_kind='data' AND (" + strings.Join(keys, " OR ") + ")"
}

// The source already has these keys. Repeating the finite domain on the target
// lets the optimizer prune the MERGE scan without relying on join inference.
// The receipt branch is necessary: excluding it could insert duplicate markers.
func (p ReceiptPlan) targetScope() string {
	if !p.TargetPruning {
		return ""
	}
	return " AND ((" + p.keysWithAlias("t.") + ") OR (t.row_kind='receipt' AND t.tenant='' AND t.id=" + quote(p.Token) + "))"
}

func validateReceiptBinding(plan ReceiptPlan, domain, prefix string, step journalStep) error {
	statement, err := plan.compile()
	if err != nil || plan.Domain != domain || prefix != "lake."+plan.Domain {
		return errors.New("receipt domain/compiler mismatch")
	}
	expected := taggedStatement(domain, "raw", statement)
	if step.SQL != expected || step.Hash != fmt.Sprintf("%x", sha256.Sum256([]byte(expected))) {
		return errors.New("receipt SQL differs from restricted compiler")
	}
	return nil
}
