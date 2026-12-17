package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jsonstorage/internal/fieldvalue"
)

const maxFieldValueJobBytes = 1 << 20

// fieldValueJob is one compact, restartable descriptor. The raw snapshot stays
// in Iceberg/S3; PostgreSQL owns only its immutable pointer, protection token and
// bounded page progress.
type fieldValueJob struct {
	Generation       int64              `json:"generation"`
	Pin              string             `json:"pin"`
	Snapshot         TableSnapshot      `json:"snapshot"`
	ArtifactLocation string             `json:"artifact_location,omitempty"`
	TableGeneration  string             `json:"table_generation,omitempty"`
	Derivation       string             `json:"derivation,omitempty"`
	Traversal        string             `json:"traversal,omitempty"`
	Unit             int                `json:"unit,omitempty"`
	Cursor           string             `json:"cursor,omitempty"`
	Cleared          bool               `json:"cleared"`
	IndexedRecords   int64              `json:"indexed_records"`
	LivePopulation   *int64             `json:"live_population,omitempty"`
	Changes          []fieldValueChange `json:"changes,omitempty"`
	PagedChanges     bool               `json:"paged_changes,omitempty"`
	ChangeCursor     string             `json:"change_cursor,omitempty"`
	ChangesDone      bool               `json:"changes_done,omitempty"`
	AddedFields      []string           `json:"added_fields,omitempty"`
	// Freeze physical selection across checkpoints, including a partially
	// registered first backfill created before integer evidence was retained.
	OrderParents         bool `json:"order_parents,omitempty"`
	IncludeSmallIntegers bool `json:"include_small_integers,omitempty"`
	ExpansionDone        bool `json:"expansion_done,omitempty"`
}

func (j fieldValueJob) source() fieldvalue.SourceCut {
	return fieldvalue.SourceCut{TableUUID: j.Snapshot.TableUUID, Snapshot: fmt.Sprint(j.Snapshot.SnapshotID), SchemaSnapshotID: j.Snapshot.SchemaSnapshotID}
}

func validFieldValueJob(j fieldValueJob) bool {
	if j.Generation < 1 || len(j.Pin) != 48 || !validSnapshot(j.Snapshot) ||
		(j.ArtifactLocation != "" && !validProjectionArtifactLocation(j.ArtifactLocation)) ||
		(j.TableGeneration != "" && !identifier.MatchString(j.TableGeneration)) || len(j.Cursor) > 4096 || j.Unit < 0 ||
		j.IndexedRecords < 0 || !j.source().Valid() || len(j.Changes) > maxFieldValueChangesPerTurn {
		return false
	}
	if j.LivePopulation != nil && (*j.LivePopulation < 0 || j.Snapshot.SnapshotID == 0) {
		return false
	}
	switch j.Traversal {
	case "", "global_record_id_v1":
		if j.Unit != 0 {
			return false
		}
	case "native_units_v1":
	default:
		return false
	}
	if j.Derivation != "" && j.Derivation != fieldValueBulkSourceUnit && j.Derivation != fieldValueBulkSourceGroup {
		return false
	}
	if len(j.AddedFields) > 0 && (!j.PagedChanges || j.Cleared && (!j.ChangesDone || j.Derivation != fieldValueBulkSourceGroup || j.Traversal != "native_units_v1")) ||
		j.ExpansionDone && (len(j.AddedFields) == 0 || !j.Cleared) {
		return false
	}
	for i, id := range j.AddedFields {
		if id == "" || i > 0 && id <= j.AddedFields[i-1] {
			return false
		}
	}
	seen := map[string]bool{}
	if j.ChangeCursor != "" && len(j.ChangeCursor) != 64 || j.ChangesDone && len(j.Changes) != 0 || !j.PagedChanges && (j.ChangeCursor != "" || j.ChangesDone) {
		return false
	}
	last := j.ChangeCursor
	for _, change := range j.Changes {
		if change.RecordHash == "" || change.RecordID == "" || change.Revision < 1 || seen[change.RecordHash] {
			return false
		}
		seen[change.RecordHash] = true
		if j.PagedChanges && change.RecordHash <= last {
			return false
		}
		last = change.RecordHash
	}
	return true
}

func (a *Admission) lockFieldValueJob(ctx context.Context, tx *sql.Tx, work fieldValueWork) (*fieldValueJob, time.Time, error) {
	var generation sql.NullInt64
	var pin, checksum sql.NullString
	var wire []byte
	var until time.Time
	var scope string
	if err := tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections
WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, work.Scope).Scan(&scope); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, until, ErrConflict
		}
		return nil, until, err
	}
	err := tx.QueryRowContext(ctx, `SELECT job_generation,job_pin,job,job_checksum,lease_until
FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2 AND attempt=$3
AND COALESCE(job_generation,requested)=$4 AND requested>completed
AND lease_until>clock_timestamp() FOR UPDATE`, a.namespace, work.Scope, work.Attempt, work.Generation).Scan(
		&generation, &pin, &wire, &checksum, &until)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, until, ErrConflict
	}
	if err != nil {
		return nil, until, err
	}
	if !generation.Valid && !pin.Valid && wire == nil && !checksum.Valid {
		return nil, until, nil
	}
	var job fieldValueJob
	if !generation.Valid || !pin.Valid || !checksum.Valid || len(wire) > maxFieldValueJobBytes || checksum.String != hashString(string(wire)) ||
		json.Unmarshal(wire, &job) != nil || job.Generation != generation.Int64 || job.Pin != pin.String || !validFieldValueJob(job) {
		return nil, until, ErrEvidence
	}
	if job.Generation != work.Generation {
		return nil, until, ErrConflict
	}
	return &job, until, nil
}

func (a *Admission) checkFieldValuePin(ctx context.Context, tx *sql.Tx, work fieldValueWork, job *fieldValueJob) error {
	if _, _, err := a.lockQueryScope(ctx, tx, work.Collection); err != nil {
		return err
	}
	wire, _ := json.Marshal(job.Snapshot)
	var token string
	var location sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT token,artifact_location FROM lake_admission.query_pins
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb
AND until_at='infinity' FOR UPDATE`, a.namespace, work.Scope, job.Pin, string(wire)).Scan(&token, &location)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrEvidence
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
	// Older descriptors omitted the sidecar protected by their immutable pin.
	// Recover ONLY from that already-locked pin, never from the latest catalog.
	// Persist under the current claim fence, just like schema refresh recovery.
	job.ArtifactLocation = location.String
	jobWire, err := json.Marshal(job)
	if err != nil || len(jobWire) > maxFieldValueJobBytes {
		return ErrEvidence
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET job=$5,job_checksum=$6
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_generation=$4 AND job_pin=$7`,
		a.namespace, work.Scope, work.Attempt, job.Generation, jobWire, hashString(string(jobWire)), job.Pin)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrEvidence, err)
	}
	return nil
}

func (a *Admission) fieldValueCut(reader *QueryReader, work fieldValueWork, job fieldValueJob, until, deadline time.Time) QueryCut {
	if deadline.Before(until) {
		until = deadline
	}
	cut := QueryCut{reader: reader, tenant: work.Collection.TenantID, pin: job.Pin,
		tables: map[string]TableSnapshot{work.Collection.CollectionID: job.Snapshot}, until: until}
	if job.ArtifactLocation != "" {
		cut.artifactLocations = map[string]string{work.Collection.CollectionID: job.ArtifactLocation}
	}
	return cut
}

// openFieldValueJob captures latest once, promotes that ordinary query pin to an
// indefinite job pin, and persists the descriptor under the current claim fence.
// A retry/restart reuses it without consulting latest catalog state.
func (a *Admission) openFieldValueJob(ctx context.Context, reader *QueryReader, work fieldValueWork, tableGeneration string) (fieldValueJob, QueryCut, error) {
	deadline, bounded := ctx.Deadline()
	if !bounded || reader == nil || reader.admission != a || !reader.protectCuts || work.Collection.Validate() != nil ||
		work.Generation < 1 || work.Attempt < 1 || !identifier.MatchString(tableGeneration) {
		return fieldValueJob{}, QueryCut{}, ErrQueryBudget
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	job, until, err := a.lockFieldValueJob(ctx, tx, work)
	if err == nil && job != nil {
		err = a.checkFieldValuePin(ctx, tx, work, job)
	}
	if err != nil {
		_ = tx.Rollback()
		return fieldValueJob{}, QueryCut{}, err
	}
	if err = tx.Commit(); err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	if job != nil {
		return *job, a.fieldValueCut(reader, work, *job, until, deadline), nil
	}

	cut, err := reader.Capture(ctx, work.Collection.TenantID, []string{work.Collection.CollectionID}, nil)
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	transferred := false
	defer func() {
		if !transferred {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = reader.ReleaseCut(cleanup, cut)
		}
	}()
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	defer tx.Rollback()
	job, until, err = a.lockFieldValueJob(ctx, tx, work)
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	if job != nil {
		if err = a.checkFieldValuePin(ctx, tx, work, job); err != nil {
			return fieldValueJob{}, QueryCut{}, err
		}
		if err = tx.Commit(); err != nil {
			return fieldValueJob{}, QueryCut{}, err
		}
		return *job, a.fieldValueCut(reader, work, *job, until, deadline), nil
	}
	snapshot := cut.tables[work.Collection.CollectionID]
	created := fieldValueJob{OrderParents: true, IncludeSmallIntegers: true, Generation: work.Generation, Pin: cut.pin, Snapshot: snapshot, ArtifactLocation: cutArtifactLocation(cut, work.Collection.CollectionID), TableGeneration: tableGeneration,
		Changes: append([]fieldValueChange(nil), work.Changes...), PagedChanges: !work.Backfill}
	population, err := readSnapshotLivePopulation(ctx, tx, a.namespace, work.Collection, snapshot)
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	if population.Valid {
		created.LivePopulation = &population.Int64
	}
	if !validFieldValueJob(created) {
		return fieldValueJob{}, QueryCut{}, ErrEvidence
	}
	if _, _, err = a.lockQueryScope(ctx, tx, work.Collection); err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	snapshotWire, _ := json.Marshal(snapshot)
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND until_at>clock_timestamp()`,
		a.namespace, work.Scope, cut.pin, string(snapshotWire))
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return fieldValueJob{}, QueryCut{}, errors.Join(ErrQueryCut, rowsErr)
	}
	jobWire, _ := json.Marshal(created)
	if len(jobWire) > maxFieldValueJobBytes {
		return fieldValueJob{}, QueryCut{}, ErrQueryBudget
	}
	result, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET job_generation=$5,job_pin=$6,job=$7,job_checksum=$8
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND requested>=$4 AND job_generation IS NULL`,
		a.namespace, work.Scope, work.Attempt, work.Generation, created.Generation, created.Pin, jobWire, hashString(string(jobWire)))
	if err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return fieldValueJob{}, QueryCut{}, errors.Join(ErrConflict, rowsErr)
	}
	transferred = true // Unknown commit may own the pin; never retire it here.
	if err = tx.Commit(); err != nil {
		return fieldValueJob{}, QueryCut{}, err
	}
	return created, a.fieldValueCut(reader, work, created, until, deadline), nil
}

// abandonFieldValueJob is an explicit recovery/test operation. Ordinary retries
// keep the immutable pin and page cursor. Corrupt descriptors fail closed.
func (a *Admission) abandonFieldValueJob(ctx context.Context, work fieldValueWork, enrollment ...fieldValueEnrollmentReader) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	job, _, err := a.lockFieldValueJob(ctx, tx, work)
	if err != nil {
		return err
	}
	if job != nil {
		if err = a.checkFieldValuePin(ctx, tx, work, job); err != nil {
			return err
		}
		if err = releaseFieldValueEnrollment(ctx, tx, job.Pin, enrollment...); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, work.Scope, job.Pin); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET job_generation=NULL,job_pin=NULL,job=NULL,job_checksum=NULL,
lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2 AND attempt=$3`, a.namespace, work.Scope, work.Attempt); err != nil {
		return err
	}
	if err = a.pruneQueryPins(ctx, tx, work.Scope); err != nil {
		return err
	}
	return tx.Commit()
}

// prepareFieldValueGeneration atomically withdraws coverage that points at a
// different physical table generation. Without this fence, the first
// incremental turn after a deployment change could write only changed records
// into an empty generation and falsely advertise complete historical coverage.
// Old Iceberg snapshots remain available for explicit reclamation; readers stop
// authorizing relationships through this scope until its exact rebuild finishes.
func (a *Admission) prepareFieldValueGeneration(ctx context.Context, work fieldValueWork, derivedTable, postingTable string, enrollment ...fieldValueEnrollmentReader) error {
	if work.Scope == "" || work.Generation < 1 || work.Attempt < 1 ||
		!identifier.MatchString(derivedTable) || !identifier.MatchString(postingTable) {
		return ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	job, _, err := a.lockFieldValueJob(ctx, tx, work)
	if err != nil {
		return err
	}
	if job != nil {
		if err = a.checkFieldValuePin(ctx, tx, work, job); err != nil {
			return err
		}
		if err = releaseFieldValueEnrollment(ctx, tx, job.Pin, enrollment...); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, work.Scope, job.Pin); err != nil {
			return err
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
 backfill_required=true,coverage_status='missing',
 source_table_uuid=NULL,source_snapshot=NULL,
 derived_table_name=NULL,derived_table_uuid=NULL,derived_snapshot=NULL,
 posting_table_name=NULL,posting_table_uuid=NULL,posting_snapshot=NULL,
 expected_records=0,indexed_records=0,
 extraction_version=NULL,normalization_version=NULL,digest_key_id=NULL,
 job_generation=NULL,job_pin=NULL,job=NULL,job_checksum=NULL,
 lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2 AND attempt=$3
AND coverage_status!='missing'
AND (derived_table_name IS DISTINCT FROM $4 OR posting_table_name IS DISTINCT FROM $5)`,
		a.namespace, work.Scope, work.Attempt, derivedTable, postingTable)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	if err = a.pruneQueryPins(ctx, tx, work.Scope); err != nil {
		return err
	}
	return tx.Commit()
}
