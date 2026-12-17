package authority

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"time"

	"jsonstorage/internal/records"
)

// Publisher owns one private DuckDB connection attached as "lake". The mutex
// serializes this publisher only; ingestion and independent readers never use it.
// Every publication updates the SAME fence row inside its data transaction.
type Publisher struct {
	Store    *Store
	Lake     *sql.DB
	Recovery *MaintenanceRecovery // optional; configure before using this publisher
	epoch    int64
	mu       sync.Mutex
	Observe  func(string)
}

// InitializeLake is a one-time migration in an already attached, empty catalog.
// Never recreate these tables on restart: the fence/binding and applied evidence
// are authoritative. This prototype retains snapshots and applied markers.
func InitializeLake(ctx context.Context, db *sql.DB, binding string) error {
	if !validID(binding) {
		return ErrInvalid
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TABLE lake.write_fence (binding VARCHAR, epoch BIGINT, serial BIGINT);
CREATE TABLE lake.current_records (tenant VARCHAR,id VARCHAR,revision BIGINT,hash VARCHAR,data VARCHAR,metadata VARCHAR,deleted BOOLEAN,source_observed_at VARCHAR);
CREATE TABLE lake.applied_batches (tenant VARCHAR,sequence BIGINT,hash VARCHAR);
CREATE TABLE lake.write_progress (tenant VARCHAR,sequence BIGINT);`)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.write_fence VALUES (?,0,0)", binding); err != nil {
		return err
	}
	return tx.Commit()
}

func fence(ctx context.Context, tx *sql.Tx, binding string) (int64, error) {
	var count int
	var got string
	var epoch int64
	err := tx.QueryRowContext(ctx, "SELECT count(*),coalesce(min(binding),''),coalesce(min(epoch),-1) FROM lake.write_fence").Scan(&count, &got, &epoch)
	if err != nil {
		return 0, err
	}
	if count != 1 || got != binding || epoch < 0 {
		return 0, ErrInvariant
	}
	return epoch, nil
}

// Acquire activates a newly minted epoch in storage. An old transaction that
// already read the previous fence must conflict when it tries to commit its
// fence-row update. A later old transaction sees the epoch mismatch directly.
// Ambiguous activation is safe to retry via a NEW claim, never reusing an epoch.
func (p *Publisher) Acquire(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.epoch = 0
	epoch, err := p.Store.Claim(ctx)
	if err != nil {
		return err
	}
	tx, err := p.Lake.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := fence(ctx, tx, p.Store.Binding)
	if err != nil {
		return err
	}
	if epoch <= current {
		return ErrFenced
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.write_fence SET epoch=?,serial=serial+1", epoch); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	p.epoch = epoch
	return nil
}

func (p *Publisher) stage(name string) {
	if p.Observe != nil {
		p.Observe(name)
	}
}

// Publish processes at most one whole committed API batch. Unknown commit results
// leave the outbox intact. Retrying checks the marker before changing data.
func (p *Publisher) Publish(ctx context.Context, tenant string) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.epoch == 0 {
		return false, ErrFenced
	}
	b, err := p.Store.Next(ctx, tenant)
	if err != nil || b == nil {
		return false, err
	}
	if err = p.apply(ctx, *b); err != nil {
		return false, err
	}
	p.stage("after_lake_commit")
	// Until acknowledgment, a successor can only replay this same batch for this
	// tenant. A later batch cannot remove its revisions. A changed epoch makes
	// our PostgreSQL acknowledgment fail. Thus this retained snapshot contains
	// the exact revisions whose pending head payloads we are about to release.
	var snapshot int64
	if err = p.Lake.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM lake.snapshots()").Scan(&snapshot); err != nil {
		return false, err
	}
	if err = p.Store.Acknowledge(ctx, *b, snapshot, p.epoch); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Publisher) apply(ctx context.Context, b Batch) error {
	body, err := json.Marshal(b)
	if err != nil || records.Hash(body) != b.Hash {
		return ErrInvariant
	}
	tx, err := p.Lake.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, err := fence(ctx, tx, p.Store.Binding)
	if err != nil {
		return err
	}
	if current != p.epoch {
		return ErrFenced
	}
	// Updating (not merely reading) this row provides backend conflict detection.
	if _, err = tx.ExecContext(ctx, "UPDATE lake.write_fence SET serial=serial+1"); err != nil {
		return err
	}
	p.stage("after_lake_fence")
	var count int
	var hash string
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(min(hash),'') FROM lake.applied_batches WHERE tenant=? AND sequence=?", b.Tenant, b.Sequence).Scan(&count, &hash); err != nil {
		return err
	}
	if count > 1 || (count == 1 && hash != b.Hash) {
		return ErrInvariant
	}
	if count == 0 {
		var rows int
		var sequence int64
		if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(sequence),0) FROM lake.write_progress WHERE tenant=?", b.Tenant).Scan(&rows, &sequence); err != nil {
			return err
		}
		if rows > 1 || sequence+1 != b.Sequence {
			return ErrInvariant
		}
		// One set-based replacement per atomic API batch, not one INSERT per
		// record. In the qualified engine each small INSERT otherwise creates
		// its own Parquet file, even inside the same lake transaction.
		// Decode only the event envelope: data/metadata remain canonical JSON
		// TEXT inside it, so their numbers and array structure are not cast.
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake.current_records AS r
USING json_each($1::JSON,'$.changes') AS c
WHERE r.tenant=$2 AND r.id=json_extract_string(c.value,'$.id')`, string(body), b.Tenant); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake.current_records
SELECT $1,json_extract_string(c.value,'$.id'),
 CAST(json_extract_string(c.value,'$.revision') AS BIGINT),
 json_extract_string(c.value,'$.hash'),json_extract_string(c.value,'$.data'),
 json_extract_string(c.value,'$.metadata'),
 CAST(json_extract_string(c.value,'$.deleted') AS BOOLEAN),
 json_extract_string(c.value,'$.source_observed_at')
FROM json_each($2::JSON,'$.changes') AS c`, b.Tenant, string(body)); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.applied_batches VALUES (?,?,?)", b.Tenant, b.Sequence, b.Hash); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM lake.write_progress WHERE tenant=?", b.Tenant); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.write_progress VALUES (?,?)", b.Tenant, b.Sequence); err != nil {
			return err
		}
	}
	p.stage("before_lake_commit")
	return tx.Commit()
}

// Run automatically drains this tenant's prefix with bounded work contexts. It
// returns errors to its supervisor instead of spinning or stealing ownership.
// Prefer Supervisor.Run for domain-wide fair dispatch and durable backoff.
func (p *Publisher) Run(ctx context.Context, tenant string, interval time.Duration) error {
	if interval <= 0 {
		return ErrInvalid
	}
	for {
		work, cancel := context.WithTimeout(ctx, 30*time.Second)
		progress, err := p.Publish(work, tenant)
		cancel()
		if err != nil {
			return err
		}
		if progress {
			continue
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// ReadReference is an unguarded reference-test oracle, disabled in normal builds.
func ReadReference(ctx context.Context, s *Store, lake *sql.DB, tenant, id string) (Head, error) {
	if !referenceReadersEnabled {
		return Head{}, ErrUnguardedReader
	}
	return readHead(ctx, s, tenant, id, func(h Head) (ReaderPointResult, error) {
		var count int
		var data, hash, metadata string
		var deleted bool
		err := lake.QueryRowContext(ctx, `SELECT count(*),coalesce(min(data),''),coalesce(min(hash),''),coalesce(min(metadata),''),coalesce(bool_or(deleted),false)
FROM lake.current_records WHERE tenant=? AND id=? AND revision=?`, tenant, id, h.Revision).Scan(&count, &data, &hash, &metadata, &deleted)
		if err == nil && (count > 1 || deleted) {
			err = ErrInvariant
		}
		return ReaderPointResult{Found: count == 1, Data: data, Hash: hash, Metadata: metadata}, err
	})
}

func readHead(ctx context.Context, s *Store, tenant, id string, lookup func(Head) (ReaderPointResult, error)) (Head, error) {
	for attempt := 0; attempt < 3; attempt++ {
		h, err := s.Head(ctx, tenant, id)
		if err != nil {
			return h, err
		}
		if h.DataResident {
			return h, nil
		}
		point, err := lookup(h)
		if err != nil {
			return h, err
		}
		if !point.Found {
			newer, err := s.Head(ctx, tenant, id)
			if err != nil {
				return newer, err
			}
			if newer.Revision == h.Revision {
				return h, ErrInvariant
			}
			continue
		}
		if point.Hash != h.Hash || records.Hash([]byte(point.Data)) != h.Hash || point.Metadata != h.Metadata {
			return h, ErrInvariant
		}
		h.Data = point.Data
		return h, nil
	}
	return Head{}, ErrReadConflict
}
