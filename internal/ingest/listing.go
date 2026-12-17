package ingest

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	listingIncomplete = "incomplete"
	listingMatched    = "matched"
	listingMismatch   = "mismatch"
	listingUnlabeled  = "unlabeled"
)

// Listing is the count recorded for one partition. A matched listing saw
// every item the source reported. A mismatch keeps the difference. An
// incomplete listing is not a verification.
type Listing struct {
	Seen        int64
	Written     int64
	Deleted     int64
	Quarantined int64
	SourceTotal *int64
	Full        bool
	Restart     bool
	Status      string
	Unexplained int64
	StartedAt   time.Time
}

type listingDelta struct {
	Seen        int64
	Written     int64
	Deleted     int64
	Quarantined int64
	SourceTotal *int64
	SeenIDs     []string
	TouchedIDs  []string
	RemovedIDs  []string
}

type listingFinish struct {
	Full        bool
	SourceTotal *int64
}

// listingBook stores a page's count in the same transaction as its cursor.
type listingBook interface {
	CommitListing(ctx context.Context, partition, state string, discard, restart bool, delta listingDelta) error
	FinishListing(ctx context.Context, partition string, finish listingFinish) error
}

func (s cursorStore) CommitListing(ctx context.Context, partition, state string, discard, restart bool, delta listingDelta) error {
	return s.p.commitListing(ctx, partition, state, discard, restart, delta)
}

func (s cursorStore) FinishListing(ctx context.Context, partition string, finish listingFinish) error {
	return s.p.finishListing(ctx, partition, finish)
}

func nextListing(current Listing, exists, discard, restart bool, delta listingDelta) Listing {
	if discard {
		return Listing{Status: listingIncomplete, Restart: true}
	}
	base := Listing{}
	if exists && current.Status == listingIncomplete && !current.Restart {
		base = current
	}
	next := Listing{
		Seen: base.Seen + delta.Seen, Written: base.Written + delta.Written,
		Deleted: base.Deleted + delta.Deleted, Quarantined: base.Quarantined + delta.Quarantined,
		SourceTotal: cloneInt(base.SourceTotal), Status: listingIncomplete, Restart: restart,
		StartedAt: base.StartedAt,
	}
	if delta.SourceTotal != nil {
		next.SourceTotal = cloneInt(delta.SourceTotal)
	}
	return next
}

func finishListing(current Listing, finish listingFinish) Listing {
	next := current
	next.SourceTotal = cloneInt(current.SourceTotal)
	if finish.SourceTotal != nil {
		next.SourceTotal = cloneInt(finish.SourceTotal)
	}
	if !finish.Full {
		next.Full = false
		next.Status = listingIncomplete
		next.Unexplained = 0
		return next
	}
	next.Full = true
	next.Restart = true
	next.Unexplained = 0
	if next.SourceTotal == nil {
		next.Status = listingUnlabeled
		return next
	}
	next.Unexplained = *next.SourceTotal - next.Seen
	if next.Unexplained == 0 {
		next.Status = listingMatched
		return next
	}
	next.Status = listingMismatch
	return next
}

func cloneInt(v *int64) *int64 {
	if v == nil {
		return nil
	}
	n := *v
	return &n
}

func (p *Progress) commitListing(ctx context.Context, partition, state string, discard, restart bool, delta listingDelta) error {
	if p == nil || !progressID(partition) || (state != "" && validCheckpoint(state) != nil) {
		return errors.New("invalid checkpoint")
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fence(ctx, tx, p.namespace); err != nil {
		return err
	}
	current, exists, err := loadListing(ctx, tx, p, partition)
	if err != nil {
		return err
	}
	next := nextListing(current, exists, discard, restart, delta)
	var now time.Time
	if err = tx.QueryRowContext(ctx, `SELECT transaction_timestamp()`).Scan(&now); err != nil {
		return err
	}
	fresh := !exists || current.Status != listingIncomplete || current.Restart || discard
	if fresh {
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_ingest.seen
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5`,
			p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition); err != nil {
			return err
		}
	}
	if discard {
		next.StartedAt = time.Time{}
	} else if next.StartedAt.IsZero() {
		next.StartedAt = now
	}
	if !discard {
		if err = writeMembership(ctx, tx, p, partition, now, delta); err != nil {
			return err
		}
	}
	if state != "" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_ingest.checkpoints
(namespace, integration, tenant, collection, partition, state) VALUES ($1,$2,$3,$4,$5,$6)
ON CONFLICT (namespace, integration, tenant, collection, partition)
DO UPDATE SET state=EXCLUDED.state, updated_at=clock_timestamp()`,
			p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, state); err != nil {
			return err
		}
	}
	if err = saveListing(ctx, tx, p, partition, next); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Progress) finishListing(ctx context.Context, partition string, finish listingFinish) error {
	if p == nil || !progressID(partition) {
		return errors.New("invalid checkpoint partition")
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fence(ctx, tx, p.namespace); err != nil {
		return err
	}
	current, exists, err := loadListing(ctx, tx, p, partition)
	if err != nil {
		return err
	}
	if !exists {
		current = Listing{Status: listingIncomplete}
	}
	if err = saveListing(ctx, tx, p, partition, finishListing(current, finish)); err != nil {
		return err
	}
	return tx.Commit()
}

func loadListing(ctx context.Context, tx *sql.Tx, p *Progress, partition string) (Listing, bool, error) {
	var row Listing
	var source sql.NullInt64
	var started sql.NullTime
	err := tx.QueryRowContext(ctx, `SELECT seen, written, deleted, quarantined, source_total, full_listing, restart, status, unexplained, started_at
FROM lake_ingest.listings WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5
FOR UPDATE`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition).Scan(
		&row.Seen, &row.Written, &row.Deleted, &row.Quarantined, &source, &row.Full, &row.Restart, &row.Status, &row.Unexplained, &started)
	if errors.Is(err, sql.ErrNoRows) {
		return Listing{}, false, nil
	}
	if err != nil {
		return Listing{}, false, err
	}
	if source.Valid {
		row.SourceTotal = &source.Int64
	}
	if started.Valid {
		row.StartedAt = started.Time
	}
	return row, true, nil
}

func saveListing(ctx context.Context, tx *sql.Tx, p *Progress, partition string, row Listing) error {
	switch row.Status {
	case listingIncomplete, listingMatched, listingMismatch, listingUnlabeled:
	default:
		return errors.New("invalid listing")
	}
	var source any
	if row.SourceTotal != nil {
		source = *row.SourceTotal
	}
	var started any
	if !row.StartedAt.IsZero() {
		started = row.StartedAt.UTC()
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_ingest.listings
(namespace, integration, tenant, collection, partition, seen, written, deleted, quarantined, source_total, full_listing, restart, status, unexplained, started_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
ON CONFLICT (namespace, integration, tenant, collection, partition) DO UPDATE SET
seen=EXCLUDED.seen, written=EXCLUDED.written, deleted=EXCLUDED.deleted, quarantined=EXCLUDED.quarantined,
source_total=EXCLUDED.source_total, full_listing=EXCLUDED.full_listing, restart=EXCLUDED.restart,
status=EXCLUDED.status, unexplained=EXCLUDED.unexplained, started_at=EXCLUDED.started_at, updated_at=clock_timestamp()`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition,
		row.Seen, row.Written, row.Deleted, row.Quarantined, source, row.Full, row.Restart, row.Status, row.Unexplained, started)
	return err
}
