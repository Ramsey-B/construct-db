package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// One bounded descriptor per collection, not a copy of its inventory or data.
// Only a job's pin is indefinite: ordinary query/cursor deadlines are unchanged.
// Failed attempts retain it. Completion or explicit abandonment retires it in
// the same transaction as queue bookkeeping, preserving active execution uses.
type refreshJob struct {
	Version          int64               `json:"version"`
	Pin              string              `json:"pin"`
	Source           jsonprofile.Source  `json:"source"`
	Snapshot         TableSnapshot       `json:"snapshot"`
	Projections      []scalarProjection  `json:"projections,omitempty"`
	ArtifactLocation string              `json:"artifact_location,omitempty"`
	Artifact         *projectionArtifact `json:"artifact,omitempty"`
	LivePopulation   *int64              `json:"live_population,omitempty"`
}

func (s *SchemaSource) lockRefresh(ctx context.Context, tx *sql.Tx, w schemacatalog.RefreshWork) (*refreshJob, time.Time, error) {
	var version sql.NullInt64
	var pin, checksum sql.NullString
	var wire []byte
	var until time.Time
	a := s.reader.admission
	// Publication and inventory checkpoints lock the collection before its work
	// row. Match that order even for an unopened/incomplete job: an UPDATE of
	// schema_work may acquire a parent key-share lock through its foreign key.
	// No catalog/bucket I/O or profiling runs while this transaction is held.
	var scope string
	if err := tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections
WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(w.Collection)).Scan(&scope); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, until, schemacatalog.ErrConflict
		}
		return nil, until, err
	}
	err := tx.QueryRowContext(ctx, `SELECT job_version,job_pin,job,job_checksum,lease_until
FROM lake_admission.schema_work WHERE namespace=$1 AND scope=$2 AND attempt=$3
AND requested>=$4 AND completed<$4 AND lease_until>clock_timestamp() FOR UPDATE`,
		a.namespace, scopeKey(w.Collection), w.Attempt, w.Version).Scan(&version, &pin, &wire, &checksum, &until)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, until, schemacatalog.ErrConflict
	}
	if err != nil {
		return nil, until, err
	}
	if !version.Valid && !pin.Valid && wire == nil && !checksum.Valid {
		return nil, until, nil
	}
	var job refreshJob
	if !version.Valid || !pin.Valid || !checksum.Valid || len(wire) > 16384 ||
		checksum.String != hashString(string(wire)) || json.Unmarshal(wire, &job) != nil {
		return nil, until, ErrEvidence
	}
	jobSnapshot := job.Snapshot
	jobSnapshot.projections = queryspec.CloneProjectionLayout(job.Projections)
	if job.Version != version.Int64 || job.Pin != pin.String || len(job.Pin) != 48 || !queryspec.ValidProjectionLayout(job.Projections) ||
		!validSnapshot(job.Snapshot) || job.Source != schemaSnapshotIdentity(w.Collection, job.Snapshot) ||
		(job.LivePopulation != nil && (*job.LivePopulation < 0 || job.Snapshot.SnapshotID == 0)) ||
		(job.ArtifactLocation != "" && !validProjectionArtifactLocation(job.ArtifactLocation)) ||
		(job.Artifact != nil && (!validProjectionArtifact(*job.Artifact, jobSnapshot) || job.Artifact.Location != job.ArtifactLocation)) {
		return nil, until, ErrEvidence
	}
	if job.Version != w.Version {
		return nil, until, schemacatalog.ErrConflict
	}
	return &job, until, nil
}

func (s *SchemaSource) checkRefreshPin(ctx context.Context, tx *sql.Tx, w schemacatalog.RefreshWork, job *refreshJob) error {
	a := s.reader.admission
	if _, _, err := a.lockQueryScope(ctx, tx, w.Collection); err != nil {
		return err
	}
	wire, _ := json.Marshal(job.Snapshot)
	var token string
	var location sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT token,artifact_location FROM lake_admission.query_pins
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND until_at='infinity' FOR UPDATE`,
		a.namespace, scopeKey(w.Collection), job.Pin, string(wire)).Scan(&token, &location)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrEvidence // Never capture latest in place of a damaged retained cut.
	}
	if err != nil {
		return err
	}
	if location.Valid && !validProjectionArtifactLocation(location.String) {
		return ErrEvidence
	}
	if job.ArtifactLocation != "" {
		if !location.Valid || location.String != job.ArtifactLocation {
			return ErrEvidence
		}
		return nil
	}
	if !location.Valid {
		return nil
	}
	// Compatibility for jobs created before artifact_location was part of the
	// durable refresh descriptor. The already-locked immutable pin is authority;
	// never recapture latest data to repair a retained job.
	job.ArtifactLocation = location.String
	jobWire, marshalErr := json.Marshal(job)
	if marshalErr != nil || len(jobWire) > 16384 {
		return ErrEvidence
	}
	result, updateErr := tx.ExecContext(ctx, `UPDATE lake_admission.schema_work SET job=$5,job_checksum=$6
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_version=$4 AND job_pin=$7`,
		a.namespace, scopeKey(w.Collection), w.Attempt, w.Version, jobWire, hashString(string(jobWire)), job.Pin)
	if updateErr != nil {
		return updateErr
	}
	if n, rowsErr := result.RowsAffected(); rowsErr != nil || n != 1 {
		return errors.Join(ErrEvidence, rowsErr)
	}
	return nil
}

func (s *SchemaSource) refreshSnapshot(w schemacatalog.RefreshWork, job refreshJob, until time.Time, deadline time.Time) schemacatalog.Snapshot {
	if deadline.Before(until) {
		until = deadline
	}
	cut := QueryCut{reader: s.reader, tenant: w.Collection.TenantID, pin: job.Pin,
		tables: map[string]TableSnapshot{w.Collection.CollectionID: job.Snapshot}, until: until, refresh: &w}
	snapshot := cut.tables[w.Collection.CollectionID]
	snapshot.projections = queryspec.CloneProjectionLayout(job.Projections)
	snapshot.projectionArtifact = copyProjectionArtifact(job.Artifact)
	cut.tables[w.Collection.CollectionID] = snapshot
	if job.ArtifactLocation != "" {
		cut.artifactLocations = map[string]string{w.Collection.CollectionID: job.ArtifactLocation}
	}
	return &schemaSnapshot{reader: s.reader, collection: w.Collection, cut: cut, livePopulation: job.LivePopulation}
}

func (s *SchemaSource) OpenRefresh(ctx context.Context, w schemacatalog.RefreshWork) (schemacatalog.Snapshot, error) {
	deadline, bounded := ctx.Deadline()
	if !bounded || w.Collection.Validate() != nil || w.Version < 1 || w.Attempt < 1 {
		return nil, ErrQueryBudget
	}
	a := s.reader.admission
	// Probe before opening latest. Resumption needs no catalog fetch and must
	// work even when current data has moved far beyond this job's captured cut.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	job, until, err := s.lockRefresh(ctx, tx, w)
	if err == nil && job != nil {
		err = s.checkRefreshPin(ctx, tx, w, job)
	}
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	if job != nil {
		return s.refreshSnapshot(w, *job, until, deadline), nil
	}
	// Network I/O never holds a queue/scope lock. A lost/expired attempt cannot
	// bind its capture after takeover. Ordinary capture protects this gap.
	cut, err := s.reader.Capture(ctx, w.Collection.TenantID, []string{w.Collection.CollectionID}, nil)
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = s.reader.ReleaseCut(cleanup, cut)
		}
	}()
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	job, until, err = s.lockRefresh(ctx, tx, w)
	if err != nil {
		return nil, err
	}
	if job != nil { // Another caller of this same attempt already bound it.
		if err = s.checkRefreshPin(ctx, tx, w, job); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return s.refreshSnapshot(w, *job, until, deadline), nil
	}
	snapshot := cut.tables[w.Collection.CollectionID]
	job = &refreshJob{Version: w.Version, Pin: cut.pin, Source: schemaSnapshotIdentity(w.Collection, snapshot), Snapshot: snapshot,
		Projections:      queryspec.CloneProjectionLayout(snapshot.projections),
		ArtifactLocation: cutArtifactLocation(cut, w.Collection.CollectionID), Artifact: copyProjectionArtifact(snapshot.projectionArtifact)}
	// Copy only a receipt for this exact physical cut inside the collection
	// fence. A later writer can advance the current receipt while this job is
	// still profiling. Keep the proven population on the pinned job, without
	// retaining one control-plane row per historical snapshot.
	population, err := readSnapshotLivePopulation(ctx, tx, a.namespace, w.Collection, snapshot)
	if err != nil {
		return nil, err
	}
	if population.Valid {
		job.LivePopulation = &population.Int64
	}
	if _, _, err = a.lockQueryScope(ctx, tx, w.Collection); err != nil {
		return nil, err
	}
	wire, _ := json.Marshal(snapshot)
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND until_at>clock_timestamp()`,
		a.namespace, scopeKey(w.Collection), cut.pin, string(wire))
	if err != nil {
		return nil, err
	}
	if n, e := result.RowsAffected(); e != nil || n != 1 {
		return nil, errors.Join(ErrQueryCut, e)
	}
	wire, _ = json.Marshal(job)
	if len(wire) > 16384 {
		return nil, ErrQueryBudget
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.schema_work SET job_version=$3,job_pin=$4,job=$5,job_checksum=$6
WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(w.Collection), w.Version, cut.pin, wire, hashString(string(wire)))
	if err != nil {
		return nil, err
	}
	// An unknown commit may own the pin now. Never release it based on a lost
	// reply. Rollback leaves an ordinary finite pin; commit leaves a resumable job.
	transferred = true
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return s.refreshSnapshot(w, *job, until, deadline), nil
}

func (s *SchemaSource) releaseRefresh(ctx context.Context, tx *sql.Tx, w schemacatalog.RefreshWork, job refreshJob) error {
	if err := s.checkRefreshPin(ctx, tx, w, &job); err != nil {
		return err
	}
	a := s.reader.admission
	if _, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scopeKey(w.Collection), job.Pin); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE lake_admission.schema_work SET job_version=NULL,job_pin=NULL,job=NULL,job_checksum=NULL
WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(w.Collection)); err != nil {
		return err
	}
	return a.pruneQueryPins(ctx, tx, scopeKey(w.Collection))
}

// Prefer the newest cut once the queued publications drain. One durable yield
// between completions prevents a stream of small writes from repeatedly
// restarting inference. Published schema, completed unit proofs and active
// execution uses keep their existing lifetimes.
func (s *schemaSnapshot) SupersedeRefresh(ctx context.Context) (bool, error) {
	if s.cut.refresh == nil || s.cut.refresh.Audit {
		return false, nil
	}
	w := *s.cut.refresh
	a := s.reader.admission
	scope := scopeKey(w.Collection)
	const eligible = `SELECT EXISTS(SELECT 1 FROM lake_admission.schema_work w
JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND w.scope=$2 AND w.job_version=$3 AND w.attempt=$4
AND w.requested>$3 AND w.completed>0 AND NOT w.superseded
AND w.lease_until>clock_timestamp() AND c.pending=0 AND c.active_batch IS NULL)`
	var supersede bool
	args := []any{a.namespace, scope, w.Version, w.Attempt}
	if err := a.control.QueryRowContext(ctx, eligible, args...).Scan(&supersede); err != nil || !supersede {
		return false, err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	source := SchemaSource{reader: s.reader}
	job, _, err := source.lockRefresh(ctx, tx, w)
	if err != nil {
		return false, err
	}
	if job == nil || job.Pin != s.cut.pin {
		return false, schemacatalog.ErrConflict
	}
	if err = tx.QueryRowContext(ctx, eligible, args...).Scan(&supersede); err != nil || !supersede {
		return false, err
	}
	if err = source.releaseRefresh(ctx, tx, w, *job); err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.schema_work
SET superseded=true,lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	if err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// AbandonRefresh is an explicit operator decision, not a deadline/age policy.
// It leaves requested work pending for a new capture. Corrupt descriptors fail
// closed and require evidence repair, rather than releasing an unverified pin.
func (s *SchemaSource) AbandonRefresh(ctx context.Context, w schemacatalog.RefreshWork) error {
	if w.Collection.Validate() != nil || w.Version < 1 || w.Attempt < 1 {
		return ErrQueryBudget
	}
	a := s.reader.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	job, _, err := s.lockRefresh(ctx, tx, w)
	if err != nil {
		return err
	}
	if job != nil {
		if err = s.releaseRefresh(ctx, tx, w, *job); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.schema_work SET lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(w.Collection)); err != nil {
		return err
	}
	return tx.Commit()
}

var _ schemacatalog.RefreshSource = (*SchemaSource)(nil)
var _ schemacatalog.RefreshCheckpointSnapshot = (*schemaSnapshot)(nil)
