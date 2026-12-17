package lakerecords

import (
	"context"
	"database/sql"
)

// A worker retains one bounded engine, not a transaction or an authorized cut.
// Fresh transactions still resolve the REST catalog; immutable object caches
// survive successful pages. Standalone calls retain their one-shot ownership.
func (l *FieldValueLake) mutationDB(ctx context.Context) (*sql.DB, func(), error) {
	if l.sessions == nil {
		db, err := l.open(ctx)
		if err != nil {
			return nil, func() {}, err
		}
		return db, func() { db.Close() }, nil
	}
	if l.sessions.writer == nil {
		db, err := l.open(ctx)
		if err != nil {
			return nil, func() {}, err
		}
		l.sessions.writer = db
	}
	return l.sessions.writer, func() {}, nil
}

func (w *FieldValueWorker) publicationSessionWorker() (*FieldValueWorker, *publicationSessions) {
	sessions := &publicationSessions{}
	worker := *w
	if lake, ok := w.writer.(*FieldValueLake); ok {
		owned := *lake
		owned.sessions = sessions
		worker.writer = &owned
	}
	return &worker, sessions
}
