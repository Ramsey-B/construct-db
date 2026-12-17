package distributed

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
)

// This version names a deliberately narrow fixture projection. Non-array items
// values fail CAST rather than being dropped by TRY_CAST. Element-type inference
// and preserving distinctions between missing/null fields remain out of scope.
const receiptProjectionVersion = "items-name-version-ordinal-v1"

type ProjectionReceiptPlan struct {
	Raw        ReceiptPlan `json:"raw"`
	Source     int64       `json:"source_snapshot"`
	Base       int64       `json:"projection_base"`
	Definition string      `json:"definition"`
}

func (p ProjectionReceiptPlan) digest() (string, error) {
	if _, err := p.Raw.digest(); err != nil {
		return "", err
	}
	if p.Source <= 0 || p.Source == p.Raw.Base || p.Base <= 0 || p.Definition != receiptProjectionVersion {
		return "", errors.New("invalid projection receipt binding")
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

func receiptArrayProjection(table string, snapshot int64, keys string) string {
	return fmt.Sprintf(`SELECT tenant,id,revision,ordinal,json_extract_scalar(item,'$.name') AS label,json_extract_scalar(item,'$.version') AS version
 FROM (SELECT tenant,id,revision,body FROM %s FOR VERSION AS OF %d WHERE %s) r
 CROSS JOIN UNNEST(CAST(json_extract(body,'$.items') AS ARRAY(JSON))) WITH ORDINALITY AS u(item,ordinal)`, table, snapshot, keys)
}

func (p ProjectionReceiptPlan) compile() (string, error) {
	hash, err := p.digest()
	if err != nil {
		return "", err
	}
	table := "lake." + p.Raw.Domain
	// Full parent replacement: old ordinals absent from the new raw revision
	// become explicit deletes. Ordinality preserves duplicate array members.
	return `MERGE INTO ` + table + `.items t USING (
 WITH old_rows AS (SELECT tenant,id,ordinal FROM ` + fmt.Sprintf("%s.items FOR VERSION AS OF %d WHERE %s", table, p.Base, p.Raw.keys()) + `),
 new_rows AS (` + receiptArrayProjection(table+".raw", p.Source, p.Raw.keys()) + `)
 SELECT 'data' AS row_kind,coalesce(n.tenant,o.tenant) AS tenant,coalesce(n.id,o.id) AS id,
 coalesce(n.ordinal,o.ordinal) AS ordinal,n.revision,n.label,n.version,CAST(NULL AS VARCHAR) AS body,n.id IS NULL AS deleted
 FROM old_rows o FULL OUTER JOIN new_rows n ON o.tenant=n.tenant AND o.id=n.id AND o.ordinal=n.ordinal
 UNION ALL SELECT 'receipt','',` + quote(p.Raw.Token) + `,BIGINT '0',BIGINT '1',NULL,NULL,` + quote(`{"input_hash":"`+hash+`"}`) + `,false
 ) s ON t.row_kind=s.row_kind AND t.tenant=s.tenant AND t.id=s.id AND t.ordinal=s.ordinal` + p.Raw.targetScope() + `
 WHEN MATCHED AND s.deleted THEN DELETE
 WHEN MATCHED THEN UPDATE SET revision=s.revision,label=s.label,version=s.version,body=s.body
 WHEN NOT MATCHED AND NOT s.deleted THEN INSERT (row_kind,tenant,id,ordinal,revision,label,version,body)
 VALUES (s.row_kind,s.tenant,s.id,s.ordinal,s.revision,s.label,s.version,s.body)`, nil
}

func validateProjectionBinding(plan ProjectionReceiptPlan, domain, prefix string, step journalStep) error {
	statement, err := plan.compile()
	if err != nil || domain != plan.Raw.Domain || prefix != "lake."+domain {
		return errors.New("projection domain/compiler mismatch")
	}
	expected := taggedStatement(domain, "items", statement)
	if step.SQL != expected || step.Hash != fmt.Sprintf("%x", sha256.Sum256([]byte(expected))) {
		return errors.New("projection SQL differs from restricted compiler")
	}
	return nil
}

func validateProjectionVector(plan ProjectionReceiptPlan, raw, items journalStep, vector map[string]int64) error {
	if _, err := plan.digest(); err != nil {
		return err
	}
	if len(vector) != 2 || raw.State != "confirmed" || items.State != "confirmed" || vector["raw"] != plan.Source || raw.Snapshot != plan.Source || items.Snapshot <= 0 || vector["items"] != items.Snapshot {
		return errors.New("incomplete or mismatched receipt vector")
	}
	if err := validateReceiptBinding(plan.Raw, plan.Raw.Domain, "lake."+plan.Raw.Domain, raw); err != nil {
		return err
	}
	return validateProjectionBinding(plan, plan.Raw.Domain, "lake."+plan.Raw.Domain, items)
}
