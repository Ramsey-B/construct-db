package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// NewReusableFieldValueLakeReader retains one exclusive native session for
// discovery scans. No catalog cut or result crosses requests. Configure once
// before starting workers, and close after worker shutdown.
func NewReusableFieldValueLakeReader(a *Admission, open OpenDB, load LoadTableSnapshot, postingBuckets ...int) (*FieldValueLakeReader, error) {
	r, err := NewFieldValueLakeReader(a, open, load, postingBuckets...)
	if err != nil {
		return nil, err
	}
	r.discoveryEngine = &QueryReader{open: open, session: &querySession{gate: make(chan struct{}, 1)}}
	return r, nil
}

func (r *FieldValueLakeReader) Close() error {
	if r.discoveryEngine == nil {
		return nil
	}
	return r.discoveryEngine.closeQueryEngine()
}

// The caller must hold its normal durable cut use for this entire operation.
// Temporary relations are removed before releasing the exclusive checkout.
// Any query, cancellation or cleanup failure discards the session.
func (r *FieldValueLakeReader) withDiscoveryDB(ctx context.Context, tenant string, scratch bool, read func(*sql.DB) error) (resultErr error) {
	if r.discoveryEngine == nil {
		db, err := r.open(ctx)
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, db.Close()) }()
		return read(db)
	}
	db, release, err := r.discoveryEngine.queryDBFor(ctx, tenant, "discovery")
	if err != nil {
		return err
	}
	defer func() {
		if scratch {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, e := db.ExecContext(cleanup, `DROP TABLE IF EXISTS temp.main.nomination_matches;
DROP TABLE IF EXISTS temp.main.nomination_coverage;
DROP TABLE IF EXISTS temp.main.nomination_values`)
			cancel()
			resultErr = errors.Join(resultErr, e)
		}
		release(resultErr == nil && ctx.Err() == nil)
	}()
	return read(db)
}
