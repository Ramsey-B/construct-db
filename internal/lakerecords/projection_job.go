package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/queryspec"
)

const maxProjectionJobBytes = 1 << 20

// One captured source per collection, independent of newer requested work.
// Inventory and sealed-file progress live in their existing bounded tables.
// Layout must be explicit: TableSnapshot's private execution fields are not JSON.
type projectionJob struct {
	Version          int64              `json:"version"`
	Pin              string             `json:"pin"`
	Snapshot         TableSnapshot      `json:"snapshot"`
	Layout           []scalarProjection `json:"layout"`
	ArtifactLocation string             `json:"artifact_location,omitempty"`
}

func (j projectionJob) snapshot() TableSnapshot {
	s := j.Snapshot
	s.projections = queryspec.CloneProjectionLayout(j.Layout)
	return s
}

func validProjectionJob(j projectionJob) bool {
	return j.Version > 0 && len(j.Pin) == 48 && validSnapshot(j.Snapshot) &&
		(len(j.Layout) == 0 || queryspec.ValidProjectionLayout(j.Layout)) &&
		(j.ArtifactLocation == "" || validProjectionArtifactLocation(j.ArtifactLocation))
}

// Collection -> work -> query scope is shared with completion and admission.
func (a *Admission) lockProjectionJob(ctx context.Context, tx *sql.Tx, w projectionArtifactWork) (*projectionJob, error) {
	if err := a.lockProjectionCollection(ctx, tx, w.Scope); err != nil {
		return nil, err
	}
	var version sql.NullInt64
	var pin, checksum sql.NullString
	var wire []byte
	err := tx.QueryRowContext(ctx, `SELECT job_version,job_pin,job,job_checksum
FROM lake_admission.projection_artifact_work WHERE namespace=$1 AND scope=$2 AND attempt=$3
AND (job_version=$4 OR job_version IS NULL) AND requested>=$4 AND completed<$4 AND lease_until>clock_timestamp()
FOR UPDATE`, a.namespace, w.Scope, w.Attempt, w.Version).Scan(&version, &pin, &wire, &checksum)
	if err != nil {
		return nil, errors.Join(ErrConflict, err)
	}
	if !version.Valid && !pin.Valid && wire == nil && !checksum.Valid {
		return nil, nil
	}
	var j projectionJob
	if !version.Valid || !pin.Valid || !checksum.Valid || len(wire) > maxProjectionJobBytes ||
		checksum.String != hashString(string(wire)) || json.Unmarshal(wire, &j) != nil ||
		!validProjectionJob(j) || j.Version != version.Int64 || j.Pin != pin.String {
		return nil, ErrEvidence
	}
	return &j, nil
}

func (a *Admission) checkProjectionJobPin(ctx context.Context, tx *sql.Tx, w projectionArtifactWork, j projectionJob) error {
	if _, _, err := a.lockQueryScope(ctx, tx, w.Collection); err != nil {
		return err
	}
	wire, _ := json.Marshal(j.Snapshot)
	var location any
	if j.ArtifactLocation != "" {
		location = j.ArtifactLocation
	}
	var token string
	err := tx.QueryRowContext(ctx, `SELECT token FROM lake_admission.query_pins
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb
AND artifact_location IS NOT DISTINCT FROM $5 AND until_at='infinity' FOR UPDATE`,
		a.namespace, w.Scope, j.Pin, string(wire), location).Scan(&token)
	if err != nil {
		return errors.Join(ErrEvidence, err)
	}
	return nil
}

func projectionJobCut(r *QueryReader, w projectionArtifactWork, j projectionJob, deadline time.Time) QueryCut {
	return QueryCut{reader: r, tenant: w.Collection.TenantID, pin: j.Pin, until: deadline, projectionWork: &w,
		tables:            map[string]TableSnapshot{w.Collection.CollectionID: j.snapshot()},
		artifactLocations: map[string]string{w.Collection.CollectionID: j.ArtifactLocation}}
}

func (a *Admission) openProjectionJob(ctx context.Context, r *QueryReader, w projectionArtifactWork) (QueryCut, error) {
	deadline, bounded := ctx.Deadline()
	if !bounded || r == nil || r.admission != a || !r.protectCuts {
		return QueryCut{}, ErrQueryBudget
	}
	load := func() (*projectionJob, error) {
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		j, err := a.lockProjectionJob(ctx, tx, w)
		if err == nil && j != nil {
			err = a.checkProjectionJobPin(ctx, tx, w, *j)
		}
		if err != nil {
			return nil, err
		}
		return j, tx.Commit()
	}
	j, err := load()
	if err != nil {
		return QueryCut{}, err
	}
	if j != nil {
		return projectionJobCut(r, w, *j, deadline), nil
	}
	cut, err := r.Capture(ctx, w.Collection.TenantID, []string{w.Collection.CollectionID}, nil)
	if err != nil {
		return QueryCut{}, err
	}
	transferred := false
	defer func() {
		if !transferred {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = r.ReleaseCut(cleanup, cut)
		}
	}()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return QueryCut{}, err
	}
	defer tx.Rollback()
	j, err = a.lockProjectionJob(ctx, tx, w)
	if err != nil {
		return QueryCut{}, err
	}
	if j != nil {
		if err = a.checkProjectionJobPin(ctx, tx, w, *j); err != nil {
			return QueryCut{}, err
		}
		return projectionJobCut(r, w, *j, deadline), tx.Commit()
	}
	snapshot := cut.tables[w.Collection.CollectionID]
	created := projectionJob{Version: w.Version, Pin: cut.pin, Snapshot: snapshot,
		Layout: queryspec.CloneProjectionLayout(snapshot.projections), ArtifactLocation: cutArtifactLocation(cut, w.Collection.CollectionID)}
	wire, err := json.Marshal(created)
	if err != nil || len(wire) > maxProjectionJobBytes || !validProjectionJob(created) {
		return QueryCut{}, ErrEvidence
	}
	if _, _, err = a.lockQueryScope(ctx, tx, w.Collection); err != nil {
		return QueryCut{}, err
	}
	snapshotWire, _ := json.Marshal(snapshot)
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND until_at>clock_timestamp()`,
		a.namespace, w.Scope, cut.pin, string(snapshotWire))
	if err != nil {
		return QueryCut{}, err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return QueryCut{}, errors.Join(ErrQueryCut, err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work
SET job_version=$3,job_pin=$4,job=$5,job_checksum=$6 WHERE namespace=$1 AND scope=$2`,
		a.namespace, w.Scope, w.Version, cut.pin, wire, hashString(string(wire))); err != nil {
		return QueryCut{}, err
	}
	transferred = true // An unknown commit may own the pin. Retry resolves ownership.
	return projectionJobCut(r, w, created, deadline), tx.Commit()
}

// The caller holds the work fence. Completion and fatal abandonment release the
// durable pin in the same transaction as clearing the job. In-flight executions
// still retain their source through query_uses until they confirm completion.
func (a *Admission) clearProjectionJob(ctx context.Context, tx *sql.Tx, w projectionArtifactWork, j *projectionJob) error {
	if j == nil {
		return nil
	}
	if err := a.checkProjectionJobPin(ctx, tx, w, *j); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, w.Scope, j.Pin); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_work
SET job_version=NULL,job_pin=NULL,job=NULL,job_checksum=NULL WHERE namespace=$1 AND scope=$2`, a.namespace, w.Scope); err != nil {
		return err
	}
	return a.pruneQueryPins(ctx, tx, w.Scope)
}
