package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const maintenanceSelectionDDL = `CREATE TABLE IF NOT EXISTS lake_admission.maintenance_selection (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, attempt BIGINT NOT NULL DEFAULT 0,
 last_batch BIGINT NOT NULL DEFAULT 0, ready_at TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 claimed_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 phase TEXT NOT NULL DEFAULT '' CHECK(phase IN ('','manifests','data')),
 generation BIGINT NOT NULL DEFAULT 0,
 observed_uuid TEXT NOT NULL DEFAULT '', observed_snapshot BIGINT NOT NULL DEFAULT 0,
 before_files BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);
CREATE INDEX IF NOT EXISTS lake_maintenance_continuations
 ON lake_admission.maintenance_selection(namespace,ready_at,scope) WHERE phase<>'';`

const maintenanceSelectionPage = 32
const maintenanceSelectionFiles = 8
const maintenanceSelectionBatches = 8

type MaintenanceLayout struct {
	Base      MaintenanceBase
	DataFiles int64
}

type MaintenanceInspector interface {
	InspectMaintenance(context.Context, jsonprofile.Collection) (MaintenanceLayout, error)
}

type maintenanceSelection struct {
	attempt, batch, lastBatch, generation, beforeFiles int64
	phase                                              string
	observed                                           MaintenanceBase
	due, available                                     bool
}

func (s maintenanceSelection) eligible(j MaintenanceJob) bool {
	if !s.available || j.Generation > 0 && !j.Complete {
		return false
	}
	return s.due || s.phase == "" && s.batch-s.lastBatch >= maintenanceSelectionBatches
}

// Hints do not authorize a commit. Never replace an unresolved job, or interpret
// somebody else's completed job as our prerequisite. Stop on no progress even
// when a new maintenance snapshot was published (which otherwise causes churn).
func selectionDecision(s maintenanceSelection, j MaintenanceJob, layout MaintenanceLayout) (maintenanceSelection, *MaintenanceSpec, error) {
	if j.Generation > 0 && !j.Complete {
		return s, nil, ErrBackpressure
	}
	own := s.generation == j.Generation && s.generation > 0 && j.Spec.Kind == s.phase &&
		((s.phase == "manifests" && j.Spec.Version == 2) || (s.phase == "data" && (j.Spec.Version == 2 || j.Spec.Version == 3)))
	if own && s.phase == "manifests" {
		s.phase = "data"
		return s, &MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"}, nil
	}
	if len(layout.Base.TableUUID) != 36 || layout.Base.Snapshot <= 0 || layout.DataFiles < 0 {
		return s, nil, ErrEvidence
	}
	selectWork := layout.Base != s.observed && layout.DataFiles >= maintenanceSelectionFiles
	if own && s.phase == "data" {
		selectWork = selectWork && !j.Result.Noop && layout.DataFiles < s.beforeFiles
	}
	s.observed, s.beforeFiles, s.phase, s.generation = layout.Base, layout.DataFiles, "", 0
	if selectWork {
		s.phase = "manifests"
		return s, &MaintenanceSpec{Version: 2, Kind: "manifests"}, nil
	}
	return s, nil, nil
}

// Keyset paging caps metadata enumeration even when all collections are idle.
// A caller retains only this cursor; per-collection decisions survive restart.
// At most one read-only catalog inspection or workflow transition per call.
func (a *Admission) MaintenanceSelectionStep(ctx context.Context, inspector MaintenanceInspector, after string) (next string, worked bool, resultErr error) {
	if inspector == nil || len(after) > 64 {
		return after, false, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := a.control.QueryContext(ctx, `WITH page AS MATERIALIZED (
 SELECT scope,tenant,collection,next_batch FROM lake_admission.collections WHERE namespace=$1 AND scope>$2 ORDER BY scope LIMIT 32
)
SELECT p.scope,p.tenant,p.collection,
 (m.generation IS NULL OR m.complete) AND (s.scope IS NULL OR
 (s.claimed_until<=statement_timestamp() AND (s.ready_at<=statement_timestamp() OR (s.phase='' AND p.next_batch-s.last_batch>=8))))
 FROM page p LEFT JOIN lake_admission.maintenance_selection s ON s.namespace=$1 AND s.scope=p.scope
 LEFT JOIN lake_admission.maintenance m ON m.namespace=$1 AND m.scope=p.scope ORDER BY p.scope`, a.namespace, after)
	if err != nil {
		return after, false, err
	}
	type candidate struct {
		scope    string
		c        jsonprofile.Collection
		eligible bool
	}
	var page []candidate
	for rows.Next() {
		var c candidate
		if err = rows.Scan(&c.scope, &c.c.TenantID, &c.c.CollectionID, &c.eligible); err != nil {
			break
		}
		page = append(page, c)
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return after, false, err
	}
	for _, c := range page {
		next = c.scope
		if !c.eligible {
			continue
		}
		worked, err := a.advanceMaintenanceSelection(ctx, inspector, c.c)
		if worked || err != nil {
			return next, worked, err
		}
	}
	if len(page) < maintenanceSelectionPage {
		next = ""
	}
	return next, false, nil
}

func (a *Admission) advanceMaintenanceSelection(ctx context.Context, inspector MaintenanceInspector, c jsonprofile.Collection) (bool, error) {
	s, j, found, err := a.claimMaintenanceSelection(ctx, c)
	if err != nil || !found {
		return false, err
	}
	var layout MaintenanceLayout
	if !(s.phase == "manifests" && s.generation == j.Generation && j.Spec == (MaintenanceSpec{Version: 2, Kind: "manifests"})) {
		layout, err = inspector.InspectMaintenance(ctx, c)
	}
	return true, a.finishMaintenanceSelection(ctx, c, s, j, layout, err)
}

// Continue a bounded workflow independently of the discovery cursor. Otherwise
// each manifest/data transition waits for a full catalog sweep. The partial
// ready index holds only ongoing workflows, not every collection's audit timer.
func (a *Admission) maintenanceContinuationStep(ctx context.Context, inspector MaintenanceInspector) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := a.control.QueryContext(ctx, `SELECT c.tenant,c.collection FROM lake_admission.maintenance_selection s
 JOIN lake_admission.collections c USING(namespace,scope)
 JOIN lake_admission.maintenance m USING(namespace,scope)
 WHERE s.namespace=$1 AND s.phase<>'' AND s.ready_at<=statement_timestamp()
 AND s.claimed_until<=statement_timestamp() AND m.complete
 ORDER BY s.ready_at,s.scope LIMIT 32`, a.namespace)
	if err != nil {
		return false, err
	}
	var page []jsonprofile.Collection
	for rows.Next() {
		var c jsonprofile.Collection
		if err = rows.Scan(&c.TenantID, &c.CollectionID); err != nil {
			break
		}
		page = append(page, c)
	}
	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return false, err
	}
	for _, c := range page {
		if worked, err := a.advanceMaintenanceSelection(ctx, inspector, c); worked || err != nil {
			return worked, err
		}
	}
	return false, nil
}

func (a *Admission) readMaintenanceSelection(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection) (maintenanceSelection, MaintenanceJob, error) {
	var s maintenanceSelection
	scope := scopeKey(c)
	err := tx.QueryRowContext(ctx, `SELECT c.next_batch,s.attempt,s.last_batch,s.phase,s.generation,s.observed_uuid,s.observed_snapshot,s.before_files,
 s.ready_at<=statement_timestamp(),s.claimed_until<=statement_timestamp()
 FROM lake_admission.collections c JOIN lake_admission.maintenance_selection s USING(namespace,scope)
 WHERE c.namespace=$1 AND c.scope=$2`, a.namespace, scope).Scan(&s.batch, &s.attempt, &s.lastBatch, &s.phase, &s.generation, &s.observed.TableUUID, &s.observed.Snapshot, &s.beforeFiles, &s.due, &s.available)
	if err != nil {
		return s, MaintenanceJob{}, err
	}
	j, err := readMaintenance(ctx, tx, a.namespace, scope, c)
	if errors.Is(err, sql.ErrNoRows) {
		return s, MaintenanceJob{Collection: c}, nil
	}
	return s, j, err
}

func (a *Admission) claimMaintenanceSelection(ctx context.Context, c jsonprofile.Collection) (maintenanceSelection, MaintenanceJob, bool, error) {
	var s maintenanceSelection
	var j MaintenanceJob
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return s, j, false, err
	}
	defer tx.Rollback()
	scope := scopeKey(c)
	var locked string
	err = tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE SKIP LOCKED`, a.namespace, scope).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return s, j, false, nil
	}
	if err != nil {
		return s, j, false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.maintenance_selection(namespace,scope) VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, scope)
	if err != nil {
		return s, j, false, err
	}
	s, j, err = a.readMaintenanceSelection(ctx, tx, c)
	if err != nil {
		return s, j, false, err
	}
	if !s.eligible(j) {
		return s, j, false, tx.Commit()
	}
	err = tx.QueryRowContext(ctx, `UPDATE lake_admission.maintenance_selection SET attempt=attempt+1,claimed_until=clock_timestamp()+interval '20 seconds' WHERE namespace=$1 AND scope=$2 RETURNING attempt`, a.namespace, scope).Scan(&s.attempt)
	if err != nil {
		return s, j, false, err
	}
	return s, j, true, tx.Commit()
}

func (a *Admission) finishMaintenanceSelection(ctx context.Context, c jsonprofile.Collection, claimed maintenanceSelection, prior MaintenanceJob, layout MaintenanceLayout, inspectErr error) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	scope := scopeKey(c)
	var locked string
	if err = tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&locked); err != nil {
		return err
	}
	s, j, err := a.readMaintenanceSelection(ctx, tx, c)
	if err != nil {
		return err
	}
	if s.attempt != claimed.attempt || j.Generation != prior.Generation || j.Complete != prior.Complete {
		return ErrConflict
	}
	var spec *MaintenanceSpec
	if inspectErr == nil {
		s, spec, err = selectionDecision(s, j, layout)
		if err != nil {
			inspectErr = err
		}
	}
	if inspectErr == nil && spec != nil {
		j, err = a.requestMaintenance(ctx, tx, c, j.Generation, *spec)
		if err != nil {
			return err
		}
		s.generation = j.Generation
	}
	// Failures back off; scheduling leases never release a mutation/job fence.
	delay := int64(60)
	if inspectErr == nil && spec != nil {
		delay = 1
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.maintenance_selection SET last_batch=$3,phase=$4,generation=$5,observed_uuid=$6,observed_snapshot=$7,before_files=$8,
 ready_at=clock_timestamp()+($9 * interval '1 second'),claimed_until='-infinity' WHERE namespace=$1 AND scope=$2`, a.namespace, scope, claimed.batch, s.phase, s.generation, s.observed.TableUUID, s.observed.Snapshot, s.beforeFiles, delay)
	if err != nil {
		return err
	}
	return errors.Join(inspectErr, tx.Commit())
}

func (a *Admission) RunMaintenanceSelection(ctx context.Context, inspector MaintenanceInspector, observe func(error)) error {
	if inspector == nil {
		return ErrEvidence
	}
	after := ""
	for continuation := true; ; continuation = !continuation {
		if err := ctx.Err(); err != nil {
			return err
		}
		var worked bool
		var err error
		if continuation {
			worked, err = a.maintenanceContinuationStep(ctx, inspector)
		}
		// Reserve alternate turns for discovery, even with continuous active
		// work. Empty continuation turns retain the normal discovery rate.
		if !worked && err == nil {
			after, _, err = a.MaintenanceSelectionStep(ctx, inspector, after)
		}
		if err != nil && observe != nil {
			observe(err)
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
