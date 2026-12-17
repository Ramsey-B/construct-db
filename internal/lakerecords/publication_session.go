package lakerecords

import (
	"context"
	"database/sql"
)

// Owned by exactly one sequential Run loop. Never shared with query execution
// or another publisher. Reuse engine initialization, not transactions/read cuts.
// Any failed turn discards both engines before recovery; no poisoned session can
// carry an unresolved transaction into the next attempt.
type publicationSessions struct {
	writer *sql.DB
	reader *sql.DB
}

func (p *publicationSessions) close() {
	if p.writer != nil {
		p.writer.Close()
		p.writer = nil
	}
	if p.reader != nil {
		p.reader.Close()
		p.reader = nil
	}
}

func (s *Store) publicationDB(ctx context.Context, writer bool) (*sql.DB, func(), error) {
	// A reader is reusable only when every verification is bound to an explicit
	// immutable snapshot. Without a trusted loader, open a fresh attached catalog
	// rather than carry DuckDB Iceberg transaction reachability across commits.
	if s.sessions == nil || (!writer && s.load == nil) {
		db, err := s.open(ctx)
		if err != nil {
			return nil, func() {}, err
		}
		return db, func() { db.Close() }, nil
	}
	slot := &s.sessions.reader
	if writer {
		slot = &s.sessions.writer
	}
	if *slot == nil {
		db, err := s.open(ctx)
		if err != nil {
			return nil, func() {}, err
		}
		*slot = db
	}
	return *slot, func() {}, nil
}
