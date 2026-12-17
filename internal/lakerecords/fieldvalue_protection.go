package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

// FieldValueCut is an immutable published occurrence-index cut. The source
// coverage and the physical Iceberg snapshot travel together; callers never
// resolve "latest" after planning against an older coverage descriptor.
type FieldValueCut struct {
	Coverage           fieldvalue.Coverage
	Table              string
	Snapshot           TableSnapshot
	token              string
	owner              *Admission
	contentRevision    string
	equivalentSnapshot int64 // Trusted alias captured atomically with this coverage.
}

func (c FieldValueCut) coversRaw(s TableSnapshot) bool {
	return c.Coverage.Complete() && c.Coverage.Source.TableUUID == s.TableUUID &&
		(c.Coverage.Source.Snapshot == fmtSnapshot(s.SnapshotID) || s.SnapshotID > 0 && c.equivalentSnapshot == s.SnapshotID)
}

func (c FieldValueCut) Valid() bool {
	return c.owner != nil && c.Coverage.Complete() && identifier.MatchString(c.Table) &&
		validSnapshot(c.Snapshot) && c.token != ""
}

func fieldValueScope(s fieldvalue.Scope) jsonprofile.Collection {
	return jsonprofile.Collection{TenantID: s.Tenant, CollectionID: s.Collection}
}

func pruneFieldValuePins(ctx context.Context, tx *sql.Tx, namespace, table string) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_pins p
WHERE p.namespace=$1 AND p.table_name=$2 AND p.until_at<=clock_timestamp()
AND NOT EXISTS(SELECT 1 FROM lake_admission.field_value_uses u
 WHERE u.namespace=p.namespace AND u.token=p.token)`, namespace, table)
	return err
}

// CaptureFieldValueCut atomically copies published coverage into a short-lived
// pin before loading catalog metadata. Snapshot reclamation locks the same shard
// row, so it can neither miss this pin nor admit a cut after expiration begins.
func (a *Admission) CaptureFieldValueCut(ctx context.Context, scope fieldvalue.Scope, load LoadTableSnapshot) (FieldValueCut, error) {
	return a.captureFieldValueCut(ctx, scope, load, false, "")
}

// CaptureFieldValuePostingCut protects the exact value-hash sidecar snapshot
// published with a collection's complete occurrence coverage. It shares the
// generic derived-cut lease machinery but never substitutes latest catalog state.
func (a *Admission) CaptureFieldValuePostingCut(ctx context.Context, scope fieldvalue.Scope, load LoadTableSnapshot) (FieldValueCut, error) {
	return a.captureFieldValueCut(ctx, scope, load, true, "")
}

func (a *Admission) captureFieldValueCut(ctx context.Context, scope fieldvalue.Scope, load LoadTableSnapshot, posting bool, requiredField string, requiredRaw ...TableSnapshot) (FieldValueCut, error) {
	var out FieldValueCut
	if !scope.Valid() || scope.Namespace != a.namespace || load == nil || len(requiredRaw) > 1 {
		return out, errors.Join(ErrEvidence, fieldvalue.ErrInvalid)
	}
	token, err := protectionToken()
	if err != nil {
		return out, err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	controlScope, err := a.lockFieldValueParent(ctx, tx, scope)
	if err != nil {
		return out, err
	}
	var status string
	var sourceUUID, sourceSnapshot, table, tableUUID, snapshot, extraction, normalization, digestKey sql.NullString
	var expected, indexed, schemaSnapshot int64
	var fieldCovered bool
	var equivalent sql.NullInt64
	var contentRevision string
	revisionColumn := "derived_content_revision"
	if posting {
		revisionColumn = "posting_content_revision"
	}
	physicalColumns := "w.derived_table_name,w.derived_table_uuid,w.derived_snapshot"
	if posting {
		physicalColumns = "w.posting_table_name,w.posting_table_uuid,w.posting_snapshot"
	}
	err = tx.QueryRowContext(ctx, `SELECT w.coverage_status,w.source_table_uuid,w.source_snapshot,COALESCE(w.schema_snapshot_id,0),`+
		physicalColumns+`,w.expected_records,w.indexed_records,
w.extraction_version,w.normalization_version,w.digest_key_id,COALESCE(w.`+revisionColumn+`,''),
COALESCE(w.query_field_coverage->>'version'=$4 AND
w.query_field_coverage->'source'->>'table_uuid'=w.source_table_uuid AND
w.query_field_coverage->'source'->>'snapshot'=w.source_snapshot AND
(w.query_field_coverage->'all'='true'::jsonb OR w.query_field_coverage->'fields'->$3='true'::jsonb),false),
(SELECT e.equivalent_snapshot FROM lake_admission.field_value_equivalence e
 WHERE e.namespace=w.namespace AND e.scope=w.scope AND e.table_uuid=w.source_table_uuid AND e.source_snapshot=w.source_snapshot)
FROM lake_admission.field_value_work w
WHERE w.namespace=$1 AND w.scope=$2 FOR SHARE OF w`,
		a.namespace, controlScope, requiredField, queryFieldCoverageVersion).Scan(&status, &sourceUUID, &sourceSnapshot, &schemaSnapshot,
		&table, &tableUUID, &snapshot, &expected, &indexed, &extraction, &normalization, &digestKey, &contentRevision, &fieldCovered, &equivalent)
	if errors.Is(err, sql.ErrNoRows) {
		return out, fieldvalue.ErrIncompleteCoverage
	}
	if err != nil {
		return out, err
	}
	if requiredField != "" && !fieldCovered {
		return out, fieldvalue.ErrIncompleteCoverage
	}
	// Missing coverage deliberately stores NULL source and derived identities.
	// Scan those nullable columns before checking status so an unbuilt sidecar
	// fails closed as incomplete coverage rather than surfacing a database scan
	// error to every relationship-discovery job.
	if status != "complete" || !sourceUUID.Valid || !sourceSnapshot.Valid || !table.Valid ||
		!tableUUID.Valid || !snapshot.Valid || !extraction.Valid || !normalization.Valid || !digestKey.Valid {
		return out, fieldvalue.ErrIncompleteCoverage
	}
	coverage := fieldvalue.Coverage{Scope: scope, Source: fieldvalue.SourceCut{TableUUID: sourceUUID.String, Snapshot: sourceSnapshot.String, SchemaSnapshotID: schemaSnapshot},
		Status: status, ExpectedRecords: expected, IndexedRecords: indexed, Extraction: extraction.String,
		Normalization: normalization.String, DigestKeyID: digestKey.String}
	if !coverage.Complete() || !identifier.MatchString(table.String) {
		return out, fmt.Errorf("incomplete coverage or invalid derived table %q: %w", table.String, fieldvalue.ErrIncompleteCoverage)
	}
	// Reject an optional index for a different raw cut while its source and
	// equivalence authority are locked together. Loading/pinning an ineligible
	// index adds catalog and control work to every retained query during writes.
	// Positive eligibility still follows the ordinary pin/use path and callers
	// recheck the returned cut; no negative result or source authority is cached.
	if len(requiredRaw) == 1 {
		candidate := FieldValueCut{Coverage: coverage}
		if equivalent.Valid {
			candidate.equivalentSnapshot = equivalent.Int64
		}
		if !candidate.coversRaw(requiredRaw[0]) {
			return out, fieldvalue.ErrIncompleteCoverage
		}
	}
	var state, shardUUID string
	err = tx.QueryRowContext(ctx, `SELECT reclaim_state,table_uuid FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2 FOR UPDATE`, a.namespace, table.String).Scan(&state, &shardUUID)
	if err != nil || shardUUID != tableUUID.String {
		return out, withQueryStage("index_capture_identity", fmt.Errorf("field-value shard %q identity unavailable: %w", table.String, errors.Join(ErrEvidence, err)))
	}
	if state == "expiring" {
		if err = a.checkReclaimRead(ctx, tx, table.String, tableUUID.String, snapshot.String); err != nil {
			return out, err
		}
	}
	if state != "idle" && state != "compacting" && state != "expiring" {
		return out, withQueryStage("index_capture_state", ErrEvidence)
	}
	// Capture only needs to reclaim this collection's expired, unused pins.
	// Sweeping the shared shard here repeats work for every admitted collection
	// and lets unrelated pin locks delay a point capture. The shard-wide sweep
	// remains in maintenance; durable uses still prevent either sweep deleting a pin.
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_pins p
WHERE p.namespace=$1 AND p.table_name=$2 AND p.scope=$3 AND p.until_at<=clock_timestamp()
AND NOT EXISTS(SELECT 1 FROM lake_admission.field_value_uses u
 WHERE u.namespace=p.namespace AND u.token=p.token)`, a.namespace, table.String, controlScope); err != nil {
		return out, err
	}
	// The protection budget is per collection, not per shared physical shard.
	// Otherwise a complete tenant capture stops at 256 collections even when
	// every collection has only one reader/build, stranding generation enrollment.
	var pins int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_pins
WHERE namespace=$1 AND table_name=$2 AND scope=$3`, a.namespace, table.String, controlScope).Scan(&pins); err != nil {
		return out, err
	}
	if pins >= MaxProtectedCuts {
		return out, fmt.Errorf("field-value collection on shard %q has %d protected cuts: %w", table.String, pins, ErrBackpressure)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_pins
(namespace,token,scope,table_name,table_uuid,snapshot) VALUES($1,$2,$3,$4,$5,$6)`,
		a.namespace, token, controlScope, table.String, tableUUID.String, snapshot.String); err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}

	derived, err := load(ctx, table.String)
	if err != nil {
		// A catalog transport/deadline failure says nothing about visibility.
		// Preserve its typed cause so optional index lookups can take the exact
		// raw fallback. Independent cleanup failures must still surface.
		return FieldValueCut{}, errors.Join(err, a.releaseFieldValuePin(context.Background(), token))
	}
	if derived.TableUUID != tableUUID.String {
		return FieldValueCut{}, errors.Join(ErrQueryVisibility, a.releaseFieldValuePin(context.Background(), token))
	}
	want, parseErr := strconv.ParseInt(snapshot.String, 10, 64)
	if parseErr != nil || want <= 0 {
		_ = a.releaseFieldValuePin(context.Background(), token)
		return FieldValueCut{}, fmt.Errorf("invalid protected snapshot %q for %q: %w", snapshot.String, table.String, ErrEvidence)
	}
	derived.SnapshotID = want
	if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_pins SET metadata_location=$3
WHERE namespace=$1 AND token=$2 AND metadata_location IS NULL AND until_at>clock_timestamp()`,
		a.namespace, token, derived.MetadataLocation); err != nil {
		_ = a.releaseFieldValuePin(context.Background(), token)
		return FieldValueCut{}, err
	}
	return FieldValueCut{Coverage: coverage, Table: table.String, Snapshot: derived, token: token, owner: a, equivalentSnapshot: equivalent.Int64, contentRevision: contentRevision}, nil
}

// Caller holds the shard row lock. The indexed membership check is independent
// of catalog history/plan size. Absence (including an upgraded preexisting fence)
// fails closed; a lease, current snapshot or content alias is not a substitute.
func (a *Admission) checkReclaimRead(ctx context.Context, tx *sql.Tx, table, uuid, snapshot string) error {
	var retained bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1
FROM lake_admission.field_value_reclaim_protections p
JOIN lake_admission.field_value_shards s USING(namespace,table_name)
WHERE p.namespace=$1 AND p.table_name=$2 AND p.table_uuid=$3 AND p.snapshot=$4
AND s.reclaim_state='expiring' AND s.table_uuid=p.table_uuid AND s.reclaim_generation=p.generation)`,
		a.namespace, table, uuid, snapshot).Scan(&retained)
	if err != nil {
		return err
	}
	if !retained {
		return ErrBackpressure
	}
	return nil
}

func (a *Admission) beginFieldValueUse(ctx context.Context, cut FieldValueCut) (string, error) {
	if !cut.Valid() || cut.owner != a {
		return "", ErrEvidence
	}
	execution, err := protectionToken()
	if err != nil {
		return "", err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var location string
	if err = tx.QueryRowContext(ctx, `SELECT metadata_location FROM lake_admission.field_value_pins
WHERE namespace=$1 AND token=$2 AND table_name=$3 AND table_uuid=$4 AND snapshot=$5
AND metadata_location=$6 AND until_at>clock_timestamp() FOR UPDATE`, a.namespace, cut.token,
		cut.Table, cut.Snapshot.TableUUID, fmtSnapshot(cut.Snapshot.SnapshotID), cut.Snapshot.MetadataLocation).Scan(&location); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrQueryCut
		}
		return "", err
	}
	var uses int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_uses
WHERE namespace=$1 AND token=$2`, a.namespace, cut.token).Scan(&uses); err != nil {
		return "", err
	}
	if uses >= maxCutExecutions {
		return "", ErrBackpressure
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_uses(namespace,token,execution)
VALUES($1,$2,$3)`, a.namespace, cut.token, execution); err != nil {
		return "", err
	}
	return execution, tx.Commit()
}

func (a *Admission) finishFieldValueUse(cut FieldValueCut, execution string) error {
	if execution == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := a.control.ExecContext(ctx, `DELETE FROM lake_admission.field_value_uses
WHERE namespace=$1 AND token=$2 AND execution=$3`, a.namespace, cut.token, execution)
	return err
}

func (a *Admission) releaseFieldValuePin(ctx context.Context, token string) error {
	if token == "" {
		return ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_pins SET until_at='-infinity'
WHERE namespace=$1 AND token=$2`, a.namespace, token)
	return err
}

// ReleaseFieldValueCut prevents new uses. Existing uses remain durable until
// their engine read returns, so an expired/released capture cannot race object
// reclamation.
func (a *Admission) ReleaseFieldValueCut(ctx context.Context, cut FieldValueCut) error {
	if !cut.Valid() || cut.owner != a {
		return ErrEvidence
	}
	return a.releaseFieldValuePin(ctx, cut.token)
}

// UseFieldValueCut brackets one physical read with durable execution ownership.
// The callback receives the exact snapshot and must consume/close all engine rows
// before returning.
func (a *Admission) UseFieldValueCut(ctx context.Context, cut FieldValueCut, read func(context.Context, TableSnapshot) error) (result error) {
	if read == nil {
		return ErrEvidence
	}
	execution, err := a.beginFieldValueUse(ctx, cut)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, a.finishFieldValueUse(cut, execution)) }()
	return read(ctx, cut.Snapshot)
}

// fieldValueWriteUse fences a physical shard commit against metadata expiration.
// It is deliberately independent of authoritative record admission.
// Admit a bounded writer's occurrence/posting pair atomically. A writer rejected
// by maintenance requests the next idle turn on both shards. This prevents the
// two maintenance loops from repeatedly overtaking or splitting the same writer.
// The request expires with the existing two-minute writer lease duration if the
// process disappears. It never interrupts active or unknown maintenance.
func (a *Admission) beginFieldValueWrites(ctx context.Context, tables []string) ([]string, error) {
	if len(tables) < 1 || len(tables) > 2 {
		return nil, ErrEvidence
	}
	tokens := make([]string, len(tables))
	for i, table := range tables {
		if !identifier.MatchString(table) || i > 0 && table <= tables[i-1] {
			return nil, ErrEvidence
		}
		token, err := protectionToken()
		if err != nil {
			return nil, err
		}
		tokens[i] = token
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	maintenance := false
	for _, table := range tables {
		var state string
		err = tx.QueryRowContext(ctx, `SELECT reclaim_state FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2 FOR UPDATE`, a.namespace, table).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrEvidence
		}
		if err != nil {
			return nil, err
		}
		maintenance = maintenance || state != "idle"
	}
	if maintenance {
		for _, table := range tables {
			if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET writer_wait_until=clock_timestamp()+interval '2 minutes'
WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
				return nil, err
			}
		}
		return nil, errors.Join(ErrBackpressure, tx.Commit())
	}
	for _, table := range tables {
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2 AND until_at<=clock_timestamp()`, a.namespace, table); err != nil {
			return nil, err
		}
		var active int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(&active); err != nil {
			return nil, err
		}
		if active != 0 {
			return nil, ErrBackpressure
		}
	}
	for i, table := range tables {
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_writes(namespace,table_name,token)
VALUES($1,$2,$3)`, a.namespace, table, tokens[i]); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET writer_wait_until='-infinity'
WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return tokens, nil
}

func (a *Admission) finishFieldValueWrite(table, token string) error {
	if token == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := a.control.ExecContext(ctx, `DELETE FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2 AND token=$3`, a.namespace, table, token)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	return nil
}

// ensureFieldValueShard registers a physical writer lane before its first data
// commit. That closes the only interval where two collections routed to a new
// shared shard could both bypass the durable write lease because no published
// coverage existed yet.
func (a *Admission) ensureFieldValueShard(ctx context.Context, table string, load LoadTableSnapshot) error {
	if !identifier.MatchString(table) || load == nil {
		return ErrEvidence
	}
	var existingUUID string
	err := a.control.QueryRowContext(ctx, `SELECT table_uuid FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(&existingUUID)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	snapshot, err := load(ctx, table)
	if err != nil || !validSnapshot(snapshot) {
		return errors.Join(ErrEvidence, err)
	}
	if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,$4)
ON CONFLICT(namespace,table_name) DO NOTHING`, a.namespace, table, snapshot.TableUUID,
		fmtSnapshot(snapshot.SnapshotID)); err != nil {
		return err
	}
	if err = a.control.QueryRowContext(ctx, `SELECT table_uuid FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(&existingUUID); err != nil {
		return err
	}
	if existingUUID != snapshot.TableUUID {
		return ErrEvidence
	}
	return nil
}

// fieldValueProtectionWire is used by reclamation to hash the exact protection
// set without exposing values from the occurrence index.
func fieldValueProtectionWire(cuts []TableSnapshot) string {
	b, _ := json.Marshal(cuts)
	return string(b)
}

// Pin inserts check the collection foreign key even when the collection
// is already known. Acquire that parent before either work or shard rows.
func (a *Admission) lockFieldValueParent(ctx context.Context, tx *sql.Tx, scope fieldvalue.Scope) (string, error) {
	collection := fieldValueScope(scope)
	if collection.Validate() != nil {
		return "", ErrEvidence
	}
	controlScope := scopeKey(collection)
	// Every writer and background worker that needs both rows takes the parent
	// collection lock before its field-value child. A joined FOR SHARE let the
	// PostgreSQL plan choose the opposite order and could deadlock ingestion
	// against derived-cut capture under sustained background publication.
	var lockedScope string
	err := tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections
WHERE namespace=$1 AND scope=$4 AND tenant=$2 AND collection=$3 FOR SHARE`,
		a.namespace, scope.Tenant, scope.Collection, controlScope).Scan(&lockedScope)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fieldvalue.ErrIncompleteCoverage
	}
	if err != nil {
		return "", err
	}
	return lockedScope, nil
}
