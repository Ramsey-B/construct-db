package architecture

import (
	"context"
	"encoding/json"
	"fmt"
)

// Full changed-record/tuple checks, outside offered-load timing. Expected
// images come from the submitted Go workload, never from a query answer.
func (s segmentStore) checkChanges(ctx context.Context, batches [][]selectiveDelta) error {
	defer s.enter()()
	type expected struct {
		ID      string `json:"id"`
		Data    string `json:"data"`
		Deleted bool   `json:"deleted"`
	}
	values := []expected{}
	seen := map[string]bool{}
	for _, batch := range batches {
		for _, r := range batch {
			if seen[r.ID] {
				return fmt.Errorf("integrity fixture requires fresh IDs")
			}
			seen[r.ID] = true
			values = append(values, expected{r.ID, string(r.Data), r.Deleted})
		}
	}
	body, err := json.Marshal(values)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = s.currentBundle(ctx, tx); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE segment_expected AS SELECT e.*,json_transform(e.data,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}') AS doc FROM UNNEST(json_transform(?,'[{"id":"VARCHAR","data":"VARCHAR","deleted":"BOOLEAN"}]')) t(e)`, string(body)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE segment_actual AS SELECT * EXCLUDE(rank) FROM (
 SELECT r.*,row_number() OVER(PARTITION BY r.id ORDER BY r.revision DESC) AS rank,count(*) OVER(PARTITION BY r.id,r.revision) AS copies
 FROM `+segmentRawRelation+` r JOIN lake.segment_manifest m USING(tenant,segment,generation)
 JOIN segment_expected e ON e.id=r.id WHERE r.tenant=? AND r.revision<=m.head) WHERE rank=1`, s.tenant); err != nil {
		return err
	}
	var bad int64
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM segment_expected e LEFT JOIN segment_actual a USING(id)
 WHERE (a.id IS NOT NULL AND a.copies<>1) OR (e.deleted AND a.id IS NOT NULL AND NOT a.deleted)
 OR (NOT e.deleted AND (a.id IS NULL OR a.deleted OR a.data IS DISTINCT FROM e.data OR a.doc IS DISTINCT FROM e.doc))`).Scan(&bad); err != nil {
		return err
	}
	if bad != 0 {
		return fmt.Errorf("changed raw/typed image mismatch: %d", bad)
	}
	if err = tx.QueryRowContext(ctx, `WITH expected AS (
 SELECT DISTINCT e.id,u.item.label AS label,u.item.state AS state,e.doc.account AS account,e.doc.owner AS owner,a.generation::VARCHAR||'/'||a.segment::VARCHAR AS generation_key
 FROM segment_expected e JOIN segment_actual a USING(id),UNNEST(e.doc.items) u(item) WHERE NOT e.deleted
),actual AS (
 SELECT m.id,m.label,m.state,m.account,m.owner,m.generation_key FROM `+segmentMemberRelation+` m JOIN segment_actual a USING(tenant,segment,generation,id,revision) WHERE NOT a.deleted
) SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`).Scan(&bad); err != nil {
		return err
	}
	if bad != 0 {
		return fmt.Errorf("changed membership mismatch: %d", bad)
	}
	return nil
}
