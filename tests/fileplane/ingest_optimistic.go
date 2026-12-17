package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
)

type ingestReservationReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// A bounded point lookup, not a scan of routes or records. Callers in admission
// hold the domain lock; callers in preflight get only a scheduling hint.
func checkIngestReservation(ctx context.Context, q ingestReservationReader, ns string, ms []CollectionMutation) error {
	var optimistic, fenced bool
	var tenant, prefix sql.NullString
	err := q.QueryRowContext(ctx, `SELECT coalesce((j.plan->>'optimistic')::boolean,false),
 (j.draining OR coalesce(d.active_op=j.plan->'plan'->>'Operation',false) OR EXISTS(
 SELECT 1 FROM qualification.file_maintenance_publications p WHERE p.namespace=j.namespace AND p.operation=j.plan->'plan'->>'Operation')),r.tenant,r.prefix
 FROM qualification.file_ingest_rebuilds j JOIN qualification.file_domains d USING(namespace)
 LEFT JOIN qualification.file_routes r ON r.namespace=j.namespace AND r.slice=j.plan->'plan'->>'Slice' AND r.retired IS NULL
 WHERE j.namespace=$1`, ns).Scan(&optimistic, &fenced, &tenant, &prefix)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !optimistic || fenced || !tenant.Valid || !prefix.Valid {
		return ErrIngestBackpressure
	}
	for _, m := range ms {
		if m.Tenant == tenant.String && strings.HasPrefix(collectionRouteHash(m.Collection, m.ID), prefix.String) {
			return ErrIngestBackpressure
		}
	}
	return nil
}

// Transition a terminal private attempt to publication, or replace it ONCE
// with an exclusive attempt on the current pair. Never transplant old table
// metadata onto a newer base. Never abandon an uncertain engine statement.
// No object IO or engine execution happens while this transaction is open.
func (p *Plane) fenceOptimisticIngest(ctx context.Context, r migrationRebuild, token int64) (ready, replaced bool, err error) {
	if !r.Optimistic {
		return false, false, ErrIngestBackpressure
	}
	m := r.Plan.maintenance()
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, false, err
	}
	defer tx.Rollback()
	var epoch int64
	var active sql.NullString
	var raw, items string
	err = tx.QueryRowContext(ctx, `SELECT epoch,active_op,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, m.Namespace).Scan(&epoch, &active, &raw, &items)
	if err != nil {
		return false, false, err
	}
	if epoch != r.Epoch {
		return false, false, ErrIngestBackpressure
	}
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT token=$2 AND plan->'plan'->>'Operation'=$3 AND coalesce((plan->>'optimistic')::boolean,false) FROM qualification.file_ingest_rebuilds WHERE namespace=$1 FOR UPDATE`, m.Namespace, token, m.Operation).Scan(&valid)
	if err != nil || !valid {
		if err == nil {
			err = ErrIngestBackpressure
		}
		return false, false, err
	}
	if r.Split != nil {
		if err = r.Split.checkRoute(ctx, tx); err != nil {
			return false, false, err
		}
	}
	// Both stage receipts and every submitted statement must prove completion.
	// An absent query ID, timeout, or an elapsed lease is never this proof.
	var terminal bool
	err = tx.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND epoch=$3 AND terminal AND candidate IS NOT NULL)=2
 AND NOT EXISTS(SELECT 1 FROM qualification.file_migration_rebuild_queries WHERE namespace=$1 AND operation=$2 AND (NOT done OR query_id=''))
 AND NOT EXISTS(SELECT 1 FROM qualification.file_receipts WHERE namespace=$1 AND operation=$2)`, m.Namespace, m.Operation, r.Epoch).Scan(&terminal)
	if err != nil || !terminal {
		if err == nil {
			err = ErrMigrationUncertain
		}
		return false, false, err
	}
	// Close NEW admission before waiting for existing writers. Otherwise a
	// continuous stream of unrelated admissions can starve repair indefinitely.
	// Unlike active_op this does not stop an admitted writer's catalog commits.
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_ingest_rebuilds SET draining=true WHERE namespace=$1`, m.Namespace)
	if err != nil {
		return false, false, err
	}
	// Separate statement AFTER locking, including admissions with no file intent
	// yet. Only this attempt's own private intents may be ignored.
	var pending bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1 AND receipt IS NULL)
 OR EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1 AND operation<>$2 AND NOT closed)`, m.Namespace, m.Operation).Scan(&pending)
	if err != nil {
		return false, false, err
	}
	if pending || (active.Valid && active.String != m.Operation) {
		return false, false, tx.Commit()
	}
	if raw == m.Base["raw"] && items == m.Base["items"] {
		_, err = tx.ExecContext(ctx, `UPDATE qualification.file_domains SET active_op=$2 WHERE namespace=$1`, m.Namespace, m.Operation)
		if err != nil {
			return false, false, err
		}
		return true, false, tx.Commit()
	}
	if active.Valid {
		return false, false, ErrIngestBackpressure // an impossible changed fenced base
	}

	// Retire only these two private aliases. Keep immutable files, candidate
	// hashes and statement receipts for audit/retention; do not physically GC.
	for _, stage := range []string{"raw", "items"} {
		var alias, candidate string
		err = tx.QueryRowContext(ctx, `SELECT alias,candidate FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3 AND epoch=$4 AND base=$5 AND terminal`, m.Namespace, m.Operation, stage, r.Epoch, m.Base[stage]).Scan(&alias, &candidate)
		if err != nil {
			return false, false, err
		}
		if !lifecycleAlias.MatchString(alias) {
			return false, false, ErrMigrationUncertain
		}
		res, e := tx.ExecContext(ctx, `DELETE FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1 AND table_name=$2 AND metadata_location=$3`, alias, stage, candidate)
		if e = maintenanceOneRow(res, e); e != nil {
			return false, false, e
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM public.iceberg_namespace_properties WHERE catalog_name='distributed' AND namespace=$1 AND NOT EXISTS(SELECT 1 FROM public.iceberg_tables WHERE catalog_name='distributed' AND table_namespace=$1)`, alias)
		if err != nil {
			return false, false, err
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_intents SET closed=true WHERE namespace=$1 AND operation=$2 AND epoch=$3 AND NOT closed`, m.Namespace, m.Operation, r.Epoch)
	if err != nil {
		return false, false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 2 {
		if err == nil {
			err = ErrMigrationUncertain
		}
		return false, false, err
	}
	old, err := json.Marshal(r)
	if err != nil {
		return false, false, err
	}
	r.Optimistic = false
	r.Plan.Operation = "ingest-pack-" + uuid.NewString()
	r.Plan.Base = map[string]string{"raw": raw, "items": items}
	if r.Split != nil {
		copy := *r.Split
		copy.Operation, copy.Base = r.Plan.Operation, r.Plan.Base
		r.Split = &copy
	}
	data, err := json.Marshal(r)
	if err != nil || len(data) > 32768 {
		return false, false, ErrIngestBackpressure
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_ingest_abandoned(namespace,operation,replacement,source_plan) VALUES($1,$2,$3,$4)`, m.Namespace, m.Operation, r.Plan.Operation, old)
	if err != nil {
		return false, false, err
	}
	res, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, m.Namespace, m.Operation)
	if err = maintenanceOneRow(res, err); err != nil {
		return false, false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_reader_pins(namespace,reader,raw_snapshot,items_snapshot,route_version) SELECT d.namespace,$2,d.raw_snapshot,d.items_snapshot,v.version FROM qualification.file_domains d JOIN qualification.file_routing_domains v USING(namespace) WHERE d.namespace=$1`, m.Namespace, r.Plan.Operation)
	if err != nil {
		return false, false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_ingest_rebuilds SET plan=$2,token=token+1 WHERE namespace=$1`, m.Namespace, data)
	if err != nil {
		return false, false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_domains SET active_op=$2 WHERE namespace=$1`, m.Namespace, r.Plan.Operation)
	if err != nil {
		return false, false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_ingest_maintenance_domains SET optimistic_conflicts=optimistic_conflicts+1 WHERE namespace=$1`, m.Namespace)
	if err != nil {
		return false, false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, m.Namespace)
	if err != nil {
		return false, false, err
	}
	return false, true, tx.Commit()
}
