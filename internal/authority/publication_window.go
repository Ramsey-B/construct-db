package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"

	"jsonstorage/internal/records"
)

// Publication windows are bounded scheduling units, not new API batches. Each
// original receipt/hash remains independently verifiable. Never wait to fill one.
const PublicationWindowBatches = 8
const publicationWindowBytes = 16 << 20

func (s *Store) nextWindow(ctx context.Context, tenant string) ([]Batch, error) {
	// A single MVCC statement captures the prefix and its immutable envelopes.
	// LIMIT bounds decoded envelopes even when the tenant has a large backlog.
	rows, err := s.db.QueryContext(ctx, `SELECT t.published,t.accepted,o.sequence,o.body,o.hash
FROM `+s.ns+`.tenants t LEFT JOIN LATERAL
(SELECT sequence,body,hash FROM `+s.ns+`.outbox WHERE tenant=t.tenant AND sequence>t.published ORDER BY sequence LIMIT $2) o ON true
WHERE t.tenant=$1 ORDER BY o.sequence`, tenant, PublicationWindowBatches)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Batch
	bytes := 0
	var want int64
	for rows.Next() {
		var published, accepted int64
		var sequence sql.NullInt64
		var body []byte
		var hash sql.NullString
		if err = rows.Scan(&published, &accepted, &sequence, &body, &hash); err != nil {
			return nil, err
		}
		if accepted == published {
			return nil, nil
		}
		want = accepted - published
		if want > PublicationWindowBatches {
			want = PublicationWindowBatches
		}
		if !sequence.Valid || sequence.Int64 != published+int64(len(out))+1 || !hash.Valid || records.Hash(body) != hash.String {
			return nil, ErrInvariant
		}
		// An individual valid API batch is never split or starved by this cap.
		if len(out) > 0 && bytes+len(body) > publicationWindowBytes {
			return out, nil
		}
		var b Batch
		if json.Unmarshal(body, &b) != nil || b.Tenant != tenant || b.Sequence != sequence.Int64 || len(b.Changes) == 0 || len(b.Changes) > records.MaxBatch {
			return nil, ErrInvariant
		}
		b.Hash = hash.String
		out = append(out, b)
		bytes += len(body)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if int64(len(out)) != want {
		return nil, ErrInvariant
	}
	return out, nil
}

// PublishWindow coalesces a currently available consecutive prefix. Recovery may
// find an already committed prefix plus newly accepted suffix; verify old markers
// and apply only the suffix. PostgreSQL acknowledges the whole window atomically.
func (p *Publisher) PublishWindow(ctx context.Context, tenant string) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.epoch == 0 {
		return 0, ErrFenced
	}
	bs, err := p.Store.nextWindow(ctx, tenant)
	if err != nil || len(bs) == 0 {
		return 0, err
	}
	if err = p.applyWindow(ctx, bs); err != nil {
		return 0, err
	}
	p.stage("after_lake_commit")
	var snapshot int64
	if err = p.Lake.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM lake.snapshots()").Scan(&snapshot); err != nil {
		return 0, err
	}
	if err = p.Store.acknowledgeWindow(ctx, bs, snapshot, p.epoch); err != nil {
		return 0, err
	}
	return len(bs), nil
}

// Last replacement wins only inside the same atomic publication transaction.
// Include tombstones, and preserve opaque IDs and canonical JSON text verbatim.
func windowChanges(bs []Batch) []Change {
	latest := map[string]Change{}
	for _, b := range bs {
		for _, c := range b.Changes {
			latest[c.ID] = c
		}
	}
	ids := make([]string, 0, len(latest))
	for id := range latest {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]Change, 0, len(ids))
	for _, id := range ids {
		out = append(out, latest[id])
	}
	return out
}

func (p *Publisher) applyWindow(ctx context.Context, bs []Batch) error {
	for i, b := range bs {
		body, err := json.Marshal(b)
		if err != nil || records.Hash(body) != b.Hash || b.Tenant != bs[0].Tenant || b.Sequence != bs[0].Sequence+int64(i) {
			return ErrInvariant
		}
	}
	tx, err := p.Lake.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	epoch, err := fence(ctx, tx, p.Store.Binding)
	if err != nil {
		return err
	}
	if epoch != p.epoch {
		return ErrFenced
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.write_fence SET serial=serial+1"); err != nil {
		return err
	}
	p.stage("after_lake_fence")
	tenant := bs[0].Tenant
	var progress int64
	var count int
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(sequence),0) FROM lake.write_progress WHERE tenant=?", tenant).Scan(&count, &progress); err != nil {
		return err
	}
	if count > 1 || progress < bs[0].Sequence-1 {
		return ErrInvariant
	}
	rows, err := tx.QueryContext(ctx, "SELECT sequence,hash FROM lake.applied_batches WHERE tenant=? AND sequence BETWEEN ? AND ? ORDER BY sequence", tenant, bs[0].Sequence, bs[len(bs)-1].Sequence)
	if err != nil {
		return err
	}
	already := 0
	for rows.Next() {
		var seq int64
		var hash string
		if err = rows.Scan(&seq, &hash); err != nil {
			rows.Close()
			return err
		}
		if already >= len(bs) || seq != bs[already].Sequence || hash != bs[already].Hash || seq > progress {
			rows.Close()
			return ErrInvariant
		}
		already++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	want := progress - bs[0].Sequence + 1
	if want > int64(len(bs)) {
		want = int64(len(bs))
	}
	if int64(already) != want {
		return ErrInvariant
	}
	if already < len(bs) {
		changes, err := json.Marshal(windowChanges(bs[already:]))
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake.current_records AS r USING json_each($1::JSON) c WHERE r.tenant=$2 AND r.id=json_extract_string(c.value,'$.id')`, string(changes), tenant); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake.current_records SELECT $1,json_extract_string(c.value,'$.id'),CAST(json_extract_string(c.value,'$.revision') AS BIGINT),json_extract_string(c.value,'$.hash'),json_extract_string(c.value,'$.data'),json_extract_string(c.value,'$.metadata'),CAST(json_extract_string(c.value,'$.deleted') AS BOOLEAN),json_extract_string(c.value,'$.source_observed_at') FROM json_each($2::JSON) c`, tenant, string(changes)); err != nil {
			return err
		}
		markers := make([]struct {
			Sequence int64
			Hash     string
		}, 0, len(bs)-already)
		for _, b := range bs[already:] {
			markers = append(markers, struct {
				Sequence int64
				Hash     string
			}{b.Sequence, b.Hash})
		}
		body, _ := json.Marshal(markers)
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake.applied_batches SELECT $1,CAST(json_extract_string(value,'$.Sequence') AS BIGINT),json_extract_string(value,'$.Hash') FROM json_each($2::JSON)`, tenant, string(body)); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM lake.write_progress WHERE tenant=?", tenant); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.write_progress VALUES (?,?)", tenant, bs[len(bs)-1].Sequence); err != nil {
			return err
		}
	}
	p.stage("before_lake_commit")
	return tx.Commit()
}

func (s *Store) acknowledgeWindow(ctx context.Context, bs []Batch, snapshot, epoch int64) error {
	if len(bs) == 0 || snapshot <= 0 || epoch <= 0 {
		return ErrInvariant
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit=on"); err != nil {
		return err
	}
	var current, published int64
	if err = tx.QueryRowContext(ctx, "SELECT epoch FROM "+s.ns+".control WHERE id=1 FOR SHARE").Scan(&current); err != nil {
		return err
	}
	if current != epoch {
		return ErrFenced
	}
	tenant := bs[0].Tenant
	last := bs[len(bs)-1].Sequence
	if err = tx.QueryRowContext(ctx, "SELECT published FROM "+s.ns+".tenants WHERE tenant=$1 FOR UPDATE", tenant).Scan(&published); err != nil {
		return err
	}
	if last <= published {
		return nil
	}
	if bs[0].Sequence != published+1 {
		return ErrInvariant
	}
	rows, err := tx.QueryContext(ctx, "SELECT sequence,hash,bytes,body FROM "+s.ns+".outbox WHERE tenant=$1 AND sequence BETWEEN $2 AND $3 ORDER BY sequence", tenant, bs[0].Sequence, last)
	if err != nil {
		return err
	}
	i := 0
	var total int64
	for rows.Next() {
		var seq, n int64
		var hash string
		var body []byte
		if err = rows.Scan(&seq, &hash, &n, &body); err != nil {
			rows.Close()
			return err
		}
		if i >= len(bs) {
			rows.Close()
			return ErrInvariant
		}
		encoded, e := json.Marshal(bs[i])
		if e != nil || bs[i].Tenant != tenant || seq != bs[i].Sequence || seq != published+1+int64(i) || hash != bs[i].Hash || records.Hash(body) != hash || records.Hash(encoded) != hash {
			rows.Close()
			return ErrInvariant
		}
		total += n
		i++
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if i != len(bs) {
		return ErrInvariant
	}
	changes, _ := json.Marshal(windowChanges(bs))
	// Only evict heads represented by the final published revisions. Newer
	// concurrent replacements keep their resident payloads and pending outbox.
	if _, err = tx.ExecContext(ctx, `UPDATE `+s.ns+`.heads h SET data=NULL,snapshot=$3 FROM jsonb_to_recordset($2::jsonb) AS c(id text,revision bigint) WHERE h.tenant=$1 AND h.id=c.id AND h.revision=c.revision`, tenant, string(changes), snapshot); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.ns+".outbox WHERE tenant=$1 AND sequence BETWEEN $2 AND $3", tenant, bs[0].Sequence, last); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".tenants SET published=$2,snapshot=$3,pending_bytes=pending_bytes-$4,pending_batches=pending_batches-$5 WHERE tenant=$1", tenant, last, snapshot, total, len(bs)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE "+s.ns+".publication_queue SET due_at=clock_timestamp(),failures=0,last_error='' WHERE tenant=$1", tenant); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM "+s.ns+".publication_queue q USING "+s.ns+".tenants t WHERE q.tenant=t.tenant AND t.tenant=$1 AND t.accepted=t.published", tenant); err != nil {
		return err
	}
	s.stage("before_ack_commit")
	if err = tx.Commit(); err != nil {
		return err
	}
	s.stage("after_ack_commit")
	return nil
}
