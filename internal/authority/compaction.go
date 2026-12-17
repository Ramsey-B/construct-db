package authority

import (
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
	"time"
)

// CompactionConfig enables non-destructive merging on the publication owner.
// It never expires snapshots, rewrites deletes, or removes objects. Bounds are
// on compressed candidate data, not decoded memory or catalog scan work.
type CompactionConfig struct {
	Interval           time.Duration
	MinFiles, MaxFiles int
	MaxBytes           int64
}

func DefaultCompactionConfig() CompactionConfig {
	return CompactionConfig{Interval: 5 * time.Second, MinFiles: 16, MaxFiles: 2048, MaxBytes: 64 << 20}
}

func (c CompactionConfig) valid() bool {
	return c.Interval >= time.Second && c.Interval <= time.Hour && c.MinFiles >= 2 && c.MaxFiles >= c.MinFiles && c.MaxFiles <= 4096 && c.MaxBytes >= 1024 && c.MaxBytes <= 64<<20
}

const compactMaxFileBytes = 1 << 20

var compactionTables = [...]string{"applied_batches", "current_records"}

type CompactionResult struct {
	Table                        string
	Candidates, CandidateBytes   int64
	FilesProcessed, FilesCreated int64
	Disposition                  string // merged, insufficient_candidates, budget_exceeded, no_eligible_merge
}

// Compact merges at most one output group for an allowlisted table. A durable
// maintenance token prevents ownership handoff until its outcome is confirmed.
// DuckLake forbids mixing a fence-row update and compaction in one transaction.
// Only this owner may mutate this lake: externally imported files bypass both
// publication correctness and the candidate-budget preflight.
func (p *Publisher) Compact(ctx context.Context, table string, cfg CompactionConfig) (out CompactionResult, err error) {
	if !cfg.valid() || (table != compactionTables[0] && table != compactionTables[1]) {
		return out, ErrInvalid
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	defer func() {
		if err != nil {
			p.epoch = 0
		}
	}()
	if p.epoch == 0 {
		return out, ErrFenced
	}
	out.Table = table
	schema := pgx.Identifier{p.Store.Binding}.Sanitize()
	// The LIMIT bounds materialized metadata. All small active files count,
	// including files with deletes that the native merge may exclude. Refuse
	// oversized work rather than trusting max_compacted_files as an input cap:
	// that option limits output groups, NOT the number of input files.
	err = p.Store.db.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(file_size_bytes),0) FROM (
SELECT f.file_size_bytes FROM `+schema+`.ducklake_data_file f
JOIN `+schema+`.ducklake_table t ON t.table_id=f.table_id
WHERE t.table_name=$1 AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL
AND f.file_size_bytes<$2 LIMIT $3) candidates`, table, compactMaxFileBytes, cfg.MaxFiles+1).Scan(&out.Candidates, &out.CandidateBytes)
	if err != nil {
		return out, err
	}
	tx, err := p.Lake.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	current, err := fence(ctx, tx, p.Store.Binding)
	if err != nil {
		return out, err
	}
	if current != p.epoch {
		return out, ErrFenced
	}
	if out.Candidates > int64(cfg.MaxFiles) || out.CandidateBytes > cfg.MaxBytes {
		out.Disposition = "budget_exceeded"
		return out, nil
	}
	if out.Candidates < int64(cfg.MinFiles) {
		out.Disposition = "insufficient_candidates"
		return out, nil
	}
	token, err := p.beginMaintenance(ctx)
	if err != nil {
		return out, err
	}
	p.stage("compaction_after_gate")
	rows, err := tx.QueryContext(ctx, fmt.Sprintf("CALL ducklake_merge_adjacent_files('lake', '%s', max_compacted_files => 1, max_file_size => %d)", table, compactMaxFileBytes))
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var schema, got string
		var processed, created int64
		if err = rows.Scan(&schema, &got, &processed, &created); err != nil {
			break
		}
		if schema != "main" || got != table || processed < 2 || created < 0 || created > 1 || out.FilesProcessed != 0 || processed > out.Candidates {
			err = ErrInvariant
			break
		}
		out.FilesProcessed += processed
		out.FilesCreated += created
	}
	if err == nil {
		err = rows.Err()
	}
	closeErr := rows.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return out, err
	}
	if out.FilesProcessed == 0 {
		// Confirm native transaction termination before reopening ownership.
		if err = tx.Rollback(); err != nil {
			return out, err
		}
		out.Disposition = "no_eligible_merge"
		return out, p.endMaintenance(ctx, token)
	}
	p.stage("compaction_before_commit")
	if err = tx.Commit(); err != nil {
		return out, err
	}
	p.stage("compaction_after_commit")
	if err = p.endMaintenance(ctx, token); err != nil {
		return out, err
	}
	out.Disposition = "merged"
	return out, nil
}

// One table per due turn, after a publication page; never a tight drain loop.
// On restart metadata is rediscovered. Compaction preserves logical data, so an
// unknown commit needs no replay marker; any error stops this owner for review.
func (w *Supervisor) compactDue(ctx context.Context, next *time.Time, table *int) error {
	if w.cfg.Compaction == nil || time.Now().Before(*next) {
		return nil
	}
	w.update(func(s *SupervisorStatus) { s.State = "compacting" })
	r, err := w.p.Compact(ctx, compactionTables[*table], *w.cfg.Compaction)
	if err != nil {
		w.update(func(s *SupervisorStatus) { s.LastErrorCode = "compaction_failed" })
		return err
	}
	*table = (*table + 1) % len(compactionTables)
	*next = time.Now().Add(w.cfg.Compaction.Interval)
	w.update(func(s *SupervisorStatus) {
		s.CompactionChecks++
		s.LastCompaction = r
		if r.Disposition == "merged" {
			s.Compactions++
		}
		if r.Disposition == "budget_exceeded" {
			s.CompactionBudgetSkips++
		}
	})
	return nil
}
