package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

// One bounded metadata result, rather than one round trip per segment. Both
// duplicates and missing readiness rows fail before executing an indexed query.
func (s segmentStore) currentBundle(ctx context.Context, tx *sql.Tx) ([]segmentState, error) {
	out := make([]segmentState, s.partCount())
	seen := make([]bool, s.partCount())
	rows, err := tx.QueryContext(ctx, `SELECT m.segment,m.generation,m.head,m.base_rows,m.hot_rows,m.layout,
 coalesce(g.floor,0),coalesce(g.head,0),coalesce(g.fingerprint,'')
 FROM lake.segment_manifest m LEFT JOIN lake.segment_generations g USING(tenant,segment,generation) WHERE m.tenant=?`, s.tenant)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	rowLimit, hotLimit := s.limits()
	expectedFingerprint := s.fingerprint()
	for rows.Next() {
		var part int
		var m segmentState
		var floor, head int64
		var layout, fp string
		if err = rows.Scan(&part, &m.Generation, &m.Head, &m.BaseRows, &m.HotRows, &layout, &floor, &head, &fp); err != nil {
			return out, err
		}
		if part < 0 || part >= s.partCount() || seen[part] || layout != "segment-v2" || m.Generation < 1 || floor < 1 || m.Head < floor || m.Head != head || m.BaseRows < 0 || m.BaseRows > rowLimit || m.HotRows < 0 || m.HotRows > hotLimit || fp != expectedFingerprint {
			return out, authority.ErrInvariant
		}
		seen[part], out[part] = true, m
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	for _, ok := range seen {
		if !ok {
			return out, authority.ErrInvariant
		}
	}
	return out, nil
}

func (s segmentStore) currentQuery(ctx context.Context, tx *sql.Tx, v int, wants [][5]int64) error {
	at := time.Now()
	view, err := s.readView(ctx, tx, "")
	s.noteReadTiming("coverage", at)
	if err != nil {
		return err
	}
	var rev int64
	var n int
	at = time.Now()
	err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(revision),0) FROM lake.segment_epoch WHERE tenant=?", s.tenant).Scan(&n, &rev)
	s.noteReadTiming("oracle_epoch", at)
	if err != nil {
		return err
	}
	if n != 1 || rev < 1 || rev >= int64(len(wants)) {
		return authority.ErrInvariant
	}
	got, err := s.queryReadView(ctx, tx, view, skewPlan(v))
	if err != nil {
		return err
	}
	if got != wants[rev][v] {
		return fmt.Errorf("WRONG ANSWER revision=%d variant=%d got=%d want=%d", rev, v, got, wants[rev][v])
	}
	return nil
}

// Qualification-only serialized batch owner. Admission, automatic bounded
// rebase, raw/tuple publication, coverage, epoch and retry receipt are atomic.
func (s segmentStore) publishBatch(ctx context.Context, request string, batch []selectiveDelta, stop string) (int64, error) {
	defer s.enter()()
	if request == "" || len(request) > 256 || len(batch) == 0 || len(batch) > 64 || (stop != "" && stop != "before_commit" && stop != "after_commit") {
		return 0, authority.ErrInvalid
	}
	type input struct {
		ID      string `json:"id"`
		Part    int    `json:"part"`
		Data    string `json:"data"`
		Deleted bool   `json:"deleted"`
	}
	inputs := make([]input, 0, len(batch))
	seen := map[string]bool{}
	adds := make([]int64, s.partCount())
	for _, r := range batch {
		if r.ID == "" || len(r.ID) > 256 || seen[r.ID] || len(r.Data) > segmentImageBytes || !json.Valid(r.Data) {
			return 0, authority.ErrInvalid
		}
		seen[r.ID] = true
		part := s.partFor(r.ID)
		adds[part]++
		inputs = append(inputs, input{r.ID, part, string(r.Data), r.Deleted})
	}
	body, _ := json.Marshal(inputs)
	digest := records.Hash(body)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var n int
	var oldDigest string
	var rev int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(digest),''),coalesce(max(revision),0) FROM lake.segment_receipts WHERE tenant=? AND request=?", s.tenant, request).Scan(&n, &oldDigest, &rev); err != nil {
		return 0, err
	}
	if n != 0 {
		if n != 1 || oldDigest != digest {
			return 0, authority.ErrInvariant
		}
		return rev, nil
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.segment_receipts WHERE tenant=?", s.tenant).Scan(&n); err != nil {
		return 0, err
	}
	if n >= segmentReceipts {
		return 0, authority.ErrInvalid
	}
	states, err := s.currentBundle(ctx, tx)
	if err != nil {
		return 0, err
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(revision),0) FROM lake.segment_epoch WHERE tenant=?", s.tenant).Scan(&n, &rev); err != nil {
		return 0, err
	}
	if n != 1 || rev < 1 || rev == int64(^uint64(0)>>1) {
		return 0, authority.ErrInvariant
	}
	// Proactive one-segment budget smooths maintenance; the hard hot limit
	// remains enforced. Work is inside publication latency, not a free thread.
	part := -1
	for p, m := range states {
		if m.HotRows >= 64 && (part < 0 || m.HotRows > states[part].HotRows) {
			part = p
		}
	}
	if part >= 0 {
		if states[part].Generation == int64(^uint64(0)>>1) {
			return 0, authority.ErrInvalid
		}
		states[part], err = s.rebase(ctx, tx, part, states[part], "")
		if err != nil {
			return 0, err
		}
	}
	_, hotLimit := s.limits()
	for p, m := range states {
		if m.HotRows+adds[p] > hotLimit {
			return 0, authority.ErrInvalid
		}
	}
	if _, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE segment_batch AS SELECT r.id,r.part,r.data,r.deleted,
 json_transform(r.data,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}') AS doc
 FROM UNNEST(json_transform(?,'[{"id":"VARCHAR","part":"INTEGER","data":"VARCHAR","deleted":"BOOLEAN"}]')) t(r)`, string(body)); err != nil {
		return 0, err
	}
	for _, stmt := range []string{
		`INSERT INTO lake.segment_hot_raw SELECT m.tenant,m.segment,m.generation,false,$2,b.id,b.deleted,b.data,b.doc FROM segment_batch b JOIN lake.segment_manifest m ON m.segment=b.part AND m.tenant=$1`,
		`INSERT INTO lake.segment_hot_members SELECT DISTINCT m.tenant,m.segment,m.generation,$2,b.id,u.item.label,u.item.state,b.doc.account,b.doc.owner,false,m.generation::VARCHAR||'/'||m.segment::VARCHAR FROM segment_batch b JOIN lake.segment_manifest m ON m.segment=b.part AND m.tenant=$1,UNNEST(b.doc.items) u(item) WHERE NOT b.deleted`,
		`UPDATE lake.segment_manifest SET head=$2,hot_rows=hot_rows+b.n FROM (SELECT part,count(*) AS n FROM segment_batch GROUP BY part) b WHERE tenant=$1 AND segment=b.part`,
		`UPDATE lake.segment_generations g SET head=$2 FROM lake.segment_manifest m WHERE g.tenant=$1 AND m.tenant=g.tenant AND m.segment=g.segment AND m.generation=g.generation AND m.head=$2`,
		`UPDATE lake.segment_epoch SET revision=$2 WHERE tenant=$1`,
	} {
		if _, err = tx.ExecContext(ctx, stmt, s.tenant, rev+1); err != nil {
			return 0, err
		}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.segment_receipts VALUES (?,?,?,?)", s.tenant, request, digest, rev+1); err != nil {
		return 0, err
	}
	if stop == "before_commit" {
		return 0, errLocatedCrash
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	if stop == "after_commit" {
		return 0, errLocatedCrash
	}
	return rev + 1, nil
}
