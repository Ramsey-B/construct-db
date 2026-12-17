package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"
)

const (
	incidentMismatch = "count_mismatch"
	incidentMass     = "mass_deletion"
)

// ReconcilePlan is what a finished full listing may delete. Held deletions
// stay in place and an incident records why.
type ReconcilePlan struct {
	Delete   []string
	Held     int
	Incident string
}

type reconciler interface {
	Reconcile(ctx context.Context, partition string) (ReconcilePlan, error)
	Release(ctx context.Context, partition string, ids []string) error
}

func reconcilePartition(ctx context.Context, spec Spec, records Records, tokens Tokens, checkpoints Checkpoints, partition string, result *Result) error {
	book, ok := checkpoints.(reconciler)
	if !ok {
		return nil
	}
	plan, err := book.Reconcile(ctx, partition)
	if err != nil {
		return err
	}
	result.Held = plan.Held
	result.Incident = plan.Incident
	if len(plan.Delete) == 0 {
		return nil
	}
	items := make([]accepted, len(plan.Delete))
	for i, id := range plan.Delete {
		items[i] = accepted{partition: partition, id: id, deleted: true}
	}
	var ignored listingDelta
	if err = flush(ctx, spec, records, tokens, items, result, &ignored); err != nil {
		return err
	}
	if err = book.Release(ctx, partition, plan.Delete); err != nil {
		return err
	}
	result.Reconciled = len(plan.Delete)
	return nil
}

// holdMassDeletion is the default guard: more than 20% of the owned records.
func holdMassDeletion(owned, candidates int) bool {
	return owned > 0 && candidates > 0 && candidates*5 > owned
}

func (s cursorStore) Reconcile(ctx context.Context, partition string) (ReconcilePlan, error) {
	return s.p.reconcile(ctx, partition)
}

func (s cursorStore) Release(ctx context.Context, partition string, ids []string) error {
	return s.p.release(ctx, partition, ids)
}

func (p *Progress) reconcile(ctx context.Context, partition string) (ReconcilePlan, error) {
	if p == nil || !progressID(partition) {
		return ReconcilePlan{}, fmt.Errorf("invalid checkpoint partition")
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return ReconcilePlan{}, err
	}
	defer tx.Rollback()
	if err = fence(ctx, tx, p.namespace); err != nil {
		return ReconcilePlan{}, err
	}
	row, exists, err := loadListing(ctx, tx, p, partition)
	if err != nil {
		return ReconcilePlan{}, err
	}
	if !exists || !row.Full || (row.Status != listingMatched && row.Status != listingUnlabeled && row.Status != listingMismatch) {
		return ReconcilePlan{}, tx.Commit()
	}
	if row.Status == listingMismatch {
		detail := fmt.Sprintf("saw %d source %d", row.Seen, valueOrZero(row.SourceTotal))
		if err = putIncident(ctx, tx, p, partition, incidentMismatch, detail); err != nil {
			return ReconcilePlan{}, err
		}
		return ReconcilePlan{Incident: incidentMismatch}, tx.Commit()
	}
	candidates, owned, err := missingOwned(ctx, tx, p, partition, row.StartedAt)
	if err != nil {
		return ReconcilePlan{}, err
	}
	if holdMassDeletion(owned, len(candidates)) {
		detail := fmt.Sprintf("held %d of %d", len(candidates), owned)
		if err = putIncident(ctx, tx, p, partition, incidentMass, detail); err != nil {
			return ReconcilePlan{}, err
		}
		return ReconcilePlan{Held: len(candidates), Incident: incidentMass}, tx.Commit()
	}
	if err = clearIncidents(ctx, tx, p, partition); err != nil {
		return ReconcilePlan{}, err
	}
	sort.Strings(candidates)
	return ReconcilePlan{Delete: candidates}, tx.Commit()
}

func (p *Progress) release(ctx context.Context, partition string, ids []string) error {
	if p == nil || !progressID(partition) {
		return fmt.Errorf("invalid checkpoint partition")
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fence(ctx, tx, p.namespace); err != nil {
		return err
	}
	for _, id := range ids {
		if !progressID(id) {
			return fmt.Errorf("invalid record id")
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_ingest.owned
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5 AND record_id=$6`,
			p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, id); err != nil {
			return err
		}
	}
	if err = clearIncidents(ctx, tx, p, partition); err != nil {
		return err
	}
	return tx.Commit()
}

func writeMembership(ctx context.Context, tx *sql.Tx, p *Progress, partition string, now time.Time, delta listingDelta) error {
	for _, id := range delta.SeenIDs {
		if !progressID(id) {
			return fmt.Errorf("invalid record id")
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake_ingest.seen
(namespace, integration, tenant, collection, partition, record_id) VALUES ($1,$2,$3,$4,$5,$6)
ON CONFLICT DO NOTHING`,
			p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, id); err != nil {
			return err
		}
	}
	for _, id := range delta.TouchedIDs {
		if !progressID(id) {
			return fmt.Errorf("invalid record id")
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake_ingest.owned
(namespace, integration, tenant, collection, record_id, partition, touched_at) VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (namespace, integration, tenant, collection, record_id)
DO UPDATE SET partition=EXCLUDED.partition, touched_at=EXCLUDED.touched_at`,
			p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, id, partition, now.UTC()); err != nil {
			return err
		}
	}
	for _, id := range delta.RemovedIDs {
		if !progressID(id) {
			return fmt.Errorf("invalid record id")
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM lake_ingest.owned
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5 AND record_id=$6`,
			p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, id); err != nil {
			return err
		}
	}
	return nil
}

func missingOwned(ctx context.Context, tx *sql.Tx, p *Progress, partition string, started time.Time) ([]string, int, error) {
	var owned int
	err := tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_ingest.owned
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition).Scan(&owned)
	if err != nil || started.IsZero() || owned == 0 {
		return nil, owned, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT o.record_id FROM lake_ingest.owned o
WHERE o.namespace=$1 AND o.integration=$2 AND o.tenant=$3 AND o.collection=$4 AND o.partition=$5
AND o.touched_at < $6
AND NOT EXISTS (SELECT 1 FROM lake_ingest.seen s
WHERE s.namespace=o.namespace AND s.integration=o.integration AND s.tenant=o.tenant
AND s.collection=o.collection AND s.partition=o.partition AND s.record_id=o.record_id)`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, started.UTC())
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, 0, err
		}
		ids = append(ids, id)
	}
	return ids, owned, rows.Err()
}

func putIncident(ctx context.Context, tx *sql.Tx, p *Progress, partition, kind, detail string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_ingest.incidents
(namespace, integration, tenant, collection, partition, kind, detail) VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (namespace, integration, tenant, collection, partition, kind)
DO UPDATE SET detail=EXCLUDED.detail, updated_at=clock_timestamp()`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition, kind, detail)
	return err
}

func clearIncidents(ctx context.Context, tx *sql.Tx, p *Progress, partition string) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM lake_ingest.incidents
WHERE namespace=$1 AND integration=$2 AND tenant=$3 AND collection=$4 AND partition=$5`,
		p.namespace, p.spec.IntegrationID, p.spec.TenantID, p.spec.CollectionID, partition)
	return err
}

func valueOrZero(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}
