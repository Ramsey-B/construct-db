package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// One bounded slot per collection, not an unbounded maintenance receipt log.
// All slot transitions lock the collection row, like normal publication claims.
const maintenanceDDL = `ALTER TABLE lake_admission.collections ADD COLUMN IF NOT EXISTS maintenance_yield BOOLEAN NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS lake_admission.maintenance (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, generation BIGINT NOT NULL CHECK(generation>0),
 specification TEXT NOT NULL, active BOOLEAN NOT NULL DEFAULT false, complete BOOLEAN NOT NULL DEFAULT false,
 table_uuid TEXT, snapshot BIGINT, result_snapshot BIGINT, noop BOOLEAN,
 separate_commit BOOLEAN NOT NULL DEFAULT false,
 attempt BIGINT NOT NULL DEFAULT 0, ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope),
 CHECK((table_uuid IS NULL AND snapshot IS NULL) OR (table_uuid IS NOT NULL AND snapshot>0)),
 CHECK(NOT complete OR (active=false AND result_snapshot>0 AND noop IS NOT NULL))
);
DO $migration$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.maintenance'::regclass AND attname='separate_commit' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.maintenance ADD COLUMN separate_commit BOOLEAN NOT NULL DEFAULT false;
 END IF;
 IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='lake_admission.maintenance'::regclass AND attname='prepared_commit' AND NOT attisdropped) THEN
  ALTER TABLE lake_admission.maintenance ADD COLUMN prepared_commit TEXT,
   ADD COLUMN prepared_commit_sha256 TEXT;
 END IF;
END $migration$;
CREATE INDEX IF NOT EXISTS lake_maintenance_ready ON lake_admission.maintenance(namespace,ready_at,scope) WHERE NOT complete;
CREATE TABLE IF NOT EXISTS lake_admission.schema_content_sources (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, table_uuid TEXT NOT NULL,
 snapshot_id BIGINT NOT NULL CHECK(snapshot_id>0), content_snapshot_id BIGINT NOT NULL CHECK(content_snapshot_id>0),
 PRIMARY KEY(namespace,scope),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope)
);`

// MaintenanceSpec is trusted scheduling input, never a model-generated command.
// V1 fixes existing default IO budgets and a two-file data job. Changing this
// execution contract requires a new version; recovery must not change algorithms.
// V2 adds unscoped larger-v1 data and ordinary manifest jobs. V3 adds the
// separately replay-bound larger-v2 data tier. V4 is the bounded multi-bucket
// posting rewrite with mandatory value_digest Bloom output. V5 replaces legacy
// posting payloads with verified value_digest-sorted Parquet runs. V6 retains
// that ordering with bounded 8,192-row Parquet groups for selective probes. Their
// selection budgets are fixed by the isolated executor, never supplied by
// callers/models.
type MaintenanceSpec struct {
	Version    int
	Kind       string
	SpecID     int
	Bucket     int32
	DataLayout string `json:",omitempty"`
}

// This is a maintenance execution bound, not a user-query deadline. The
// replay-bound larger-v2 profile rewrites a larger fixed byte window and needs
// time for bounded remote reads, upload, and catalog CAS. Older identities keep
// their original envelope.
func maintenanceAttemptTimeout(s MaintenanceSpec) time.Duration {
	if s == (MaintenanceSpec{Version: 7, Kind: "data", DataLayout: "occurrences-v1"}) {
		return 2 * time.Minute
	}
	if s == (MaintenanceSpec{Version: 3, Kind: "data", DataLayout: "larger-v2"}) {
		return 30 * time.Second
	}
	if s == (MaintenanceSpec{Version: 4, Kind: "data", DataLayout: "postings-v1"}) {
		return 2 * time.Minute
	}
	if s == (MaintenanceSpec{Version: 5, Kind: "data", DataLayout: "postings-sorted-v1"}) {
		return 5 * time.Minute
	}
	if s == (MaintenanceSpec{Version: 6, Kind: "data", DataLayout: "postings-sorted-v2"}) {
		return 10 * time.Minute
	}
	return 10 * time.Second
}

func (s MaintenanceSpec) valid() bool {
	if s.Version == 7 {
		return s.SpecID == 0 && s.Bucket == 0 && s.Kind == "data" && s.DataLayout == "occurrences-v1"
	}
	if s.Version == 2 {
		return s.SpecID == 0 && s.Bucket == 0 && ((s.Kind == "data" && s.DataLayout == "larger-v1") || (s.Kind == "manifests" && s.DataLayout == ""))
	}
	if s.Version == 3 {
		return s.SpecID == 0 && s.Bucket == 0 && s.Kind == "data" && s.DataLayout == "larger-v2"
	}
	if s.Version == 4 {
		return s.SpecID == 0 && s.Bucket == 0 && s.Kind == "data" && s.DataLayout == "postings-v1"
	}
	if s.Version == 5 {
		return s.SpecID == 0 && s.Bucket == 0 && s.Kind == "data" && s.DataLayout == "postings-sorted-v1"
	}
	if s.Version == 6 {
		return s.SpecID == 0 && s.Bucket == 0 && s.Kind == "data" && s.DataLayout == "postings-sorted-v2"
	}
	return s.Version == 1 && s.DataLayout == "" && ((s.Kind == "data" && s.SpecID >= 0 && s.Bucket >= 0) || (s.Kind == "bucket-manifests" && s.SpecID == 0 && s.Bucket == 0))
}

type MaintenanceBase struct {
	TableUUID string
	Snapshot  int64
}

type MaintenanceJob struct {
	Collection jsonprofile.Collection
	Generation int64
	Operation  string
	Spec       MaintenanceSpec
	Base       MaintenanceBase
	Complete   bool
	Result     MaintenanceOutcome
	use        string // Private attempt lifetime, distinct from the durable job slot.
	active     bool
	prepared   string
}

type MaintenanceOutcome struct {
	Snapshot                         int64
	Noop                             bool
	RemovedDataFiles, AddedDataFiles int
	InputBytes, OutputBytes          int64
}

// MaintenanceExecutor is a trusted, version-pinned adapter, analogous to OpenDB.
// Execute MUST enforce table UUID and exact base CAS, bind recovery markers to
// job identity/kind/scope/base, and verify the committed marker before success.
// A no-op must be deterministic on the frozen snapshot and immutable spec. Errors
// (including timeouts/conflicts) are unresolved, never permission to release.
// Both methods must return only after their synchronous IO has ended (including
// child/row cleanup on errors). Remote or detached work is not supported here.
type MaintenanceExecutor interface {
	Snapshot(context.Context, jsonprofile.Collection) (MaintenanceBase, error)
	Execute(context.Context, MaintenanceJob) (MaintenanceOutcome, error)
}

// An isolated executor can prepare files with writes enabled. Only the
// catalog commit and its recovery require exclusive publication ownership.
type commitPermitMaintenanceExecutor interface {
	executeWithCommitPermit(context.Context, MaintenanceJob, func(context.Context, string) error) (MaintenanceOutcome, error)
}

const maintenanceCommitBytes = 256 << 10

func validMaintenanceCommit(wire string) bool {
	return len(wire) > 2 && len(wire) <= maintenanceCommitBytes && wire[0] == '{' && json.Valid([]byte(wire))
}

// Historical permits predate the checkpoint. They fence the old catalog CAS
// with an equivalent snapshot instead of repeating the data rewrite.
func (j MaintenanceJob) recoveringLegacyCommit() bool {
	return j.active && j.prepared == "" && j.Spec.Version == 3
}

func maintenanceOperation(namespace, scope string, generation int64) string {
	return fmt.Sprintf("maint_%s_%d", hashString(namespace+":"+scope), generation)
}

func readMaintenance(ctx context.Context, q policyReader, namespace, scope string, c jsonprofile.Collection) (MaintenanceJob, error) {
	j := MaintenanceJob{Collection: c}
	var spec string
	var uuid sql.NullString
	var snapshot, result sql.NullInt64
	var noop sql.NullBool
	var prepared, checksum sql.NullString
	err := q.QueryRowContext(ctx, `SELECT generation,specification,table_uuid,snapshot,complete,result_snapshot,noop,active,prepared_commit,prepared_commit_sha256
FROM lake_admission.maintenance WHERE namespace=$1 AND scope=$2`, namespace, scope).Scan(&j.Generation, &spec, &uuid, &snapshot, &j.Complete, &result, &noop, &j.active, &prepared, &checksum)
	if err != nil {
		return j, err
	}
	if json.Unmarshal([]byte(spec), &j.Spec) != nil || !j.Spec.valid() || j.Generation <= 0 || uuid.Valid != snapshot.Valid || (snapshot.Valid && (len(uuid.String) != 36 || snapshot.Int64 <= 0)) {
		return j, ErrEvidence
	}
	j.Base = MaintenanceBase{uuid.String, snapshot.Int64}
	j.Operation = maintenanceOperation(namespace, scope, j.Generation)
	if prepared.Valid != checksum.Valid || prepared.Valid && (!j.active || !snapshot.Valid ||
		!validMaintenanceCommit(prepared.String) || checksum.String != j.commitChecksum(prepared.String)) {
		return MaintenanceJob{Collection: c}, ErrEvidence
	}
	j.prepared = prepared.String
	j.Result = MaintenanceOutcome{Snapshot: result.Int64, Noop: noop.Bool}
	if j.Complete && (!snapshot.Valid || !result.Valid || !noop.Valid || result.Int64 <= 0 || noop.Bool != (result.Int64 == snapshot.Int64)) || !j.Complete && (result.Valid || noop.Valid) {
		return j, ErrEvidence
	}
	return j, nil
}

// Maintenance returns only the current slot. Generation zero means never queued.
// A caller retaining an older generation must not treat slot reuse as its result.
func (a *Admission) Maintenance(ctx context.Context, c jsonprofile.Collection) (MaintenanceJob, error) {
	if c.Validate() != nil {
		return MaintenanceJob{}, ErrEvidence
	}
	j, err := readMaintenance(ctx, a.control, a.namespace, scopeKey(c), c)
	if errors.Is(err, sql.ErrNoRows) {
		return MaintenanceJob{Collection: c}, nil
	}
	return j, err
}

// RequestMaintenance is generation-CAS: expected is the last observed generation.
// An exact repeat can recover the current request, but a retired request cannot
// re-enqueue. At most one pending job; normal record admission stays independent.
func (a *Admission) RequestMaintenance(ctx context.Context, c jsonprofile.Collection, expected int64, s MaintenanceSpec) (MaintenanceJob, error) {
	if c.Validate() != nil || expected < 0 || expected == int64(^uint64(0)>>1) || !s.valid() {
		return MaintenanceJob{}, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return MaintenanceJob{}, err
	}
	defer tx.Rollback()
	j, err := a.requestMaintenance(ctx, tx, c, expected, s)
	if err != nil {
		return j, err
	}
	return j, tx.Commit()
}

// The selector commits its checkpoint and the next job in this same transaction.
func (a *Admission) requestMaintenance(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection, expected int64, s MaintenanceSpec) (MaintenanceJob, error) {
	if c.Validate() != nil || expected < 0 || expected == int64(^uint64(0)>>1) || !s.valid() {
		return MaintenanceJob{}, ErrEvidence
	}
	scope := scopeKey(c)
	var tenant, collection string
	err := tx.QueryRowContext(ctx, `SELECT tenant,collection FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&tenant, &collection)
	if err != nil {
		return MaintenanceJob{}, err
	}
	if tenant != c.TenantID || collection != c.CollectionID {
		return MaintenanceJob{}, ErrEvidence
	}
	j, err := readMaintenance(ctx, tx, a.namespace, scope, c)
	if errors.Is(err, sql.ErrNoRows) {
		j = MaintenanceJob{Collection: c}
	} else if err != nil {
		return j, err
	}
	if j.Generation == expected+1 && j.Spec == s {
		return j, nil
	}
	if j.Generation != expected {
		return j, ErrConflict
	}
	if j.Generation != 0 && !j.Complete {
		return j, ErrBackpressure
	}
	// A never-published table has no positive snapshot to freeze. Refuse before
	// reserving the slot, otherwise maintenance could block its very first write.
	// Tombstones count as published physical rows; receipt expiry is irrelevant.
	var published bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.heads WHERE namespace=$1 AND scope=$2 AND published_revision>0)`, a.namespace, scope).Scan(&published)
	if err != nil {
		return j, err
	}
	if !published {
		return j, ErrNotFound
	}
	wire, _ := json.Marshal(s)
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.maintenance(namespace,scope,generation,specification) VALUES($1,$2,$3,$4)
 ON CONFLICT(namespace,scope) DO UPDATE SET generation=EXCLUDED.generation,specification=EXCLUDED.specification,active=false,complete=false,table_uuid=NULL,snapshot=NULL,result_snapshot=NULL,noop=NULL,separate_commit=false,prepared_commit=NULL,prepared_commit_sha256=NULL,attempt=0,ready_at=clock_timestamp(),requested_at=clock_timestamp()`, a.namespace, scope, expected+1, string(wire))
	if err != nil {
		return j, err
	}
	j, err = readMaintenance(ctx, tx, a.namespace, scope, c)
	if err != nil {
		return j, err
	}
	return j, nil
}

func (a *Admission) claimMaintenance(ctx context.Context, separateCommit bool) (MaintenanceJob, int64, bool, error) {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return MaintenanceJob{}, 0, false, err
	}
	defer tx.Rollback()
	var scope string
	var c jsonprofile.Collection
	err = tx.QueryRowContext(ctx, `SELECT c.scope,c.tenant,c.collection FROM lake_admission.collections c JOIN lake_admission.maintenance m USING(namespace,scope)
 WHERE c.namespace=$1 AND NOT m.complete AND c.active_batch IS NULL AND m.ready_at<=clock_timestamp() AND c.retention_generation IS NULL
 AND (SELECT count(*) FROM lake_admission.mutation_uses u WHERE u.namespace=c.namespace AND u.scope=c.scope)<$2
 AND (m.active OR NOT c.maintenance_yield OR c.pending=0)
 ORDER BY m.ready_at,c.scope LIMIT 1 FOR UPDATE OF c SKIP LOCKED`, a.namespace, MaxMutationUses).Scan(&scope, &c.TenantID, &c.CollectionID)
	if errors.Is(err, sql.ErrNoRows) {
		return MaintenanceJob{}, 0, false, nil
	}
	if err != nil {
		return MaintenanceJob{}, 0, false, err
	}
	if scope != scopeKey(c) {
		return MaintenanceJob{}, 0, false, ErrEvidence
	}
	var attempt int64
	// Re-evaluate the joined slot after acquiring the collection lock; the
	// candidate SELECT's statement snapshot may precede another completed turn.
	err = tx.QueryRowContext(ctx, `UPDATE lake_admission.maintenance m
 SET active=m.active OR NOT $4::boolean,separate_commit=$4,attempt=m.attempt+1,
 ready_at=clock_timestamp()+CASE WHEN $4 THEN interval '35 seconds' ELSE interval '10 seconds' END
 FROM lake_admission.collections c WHERE m.namespace=$1 AND m.scope=$2 AND c.namespace=m.namespace AND c.scope=m.scope
 AND NOT m.complete AND c.active_batch IS NULL AND m.ready_at<=clock_timestamp() AND c.retention_generation IS NULL
 AND (SELECT count(*) FROM lake_admission.mutation_uses u WHERE u.namespace=c.namespace AND u.scope=c.scope)<$3
 AND (m.active OR NOT c.maintenance_yield OR c.pending=0) RETURNING m.attempt`, a.namespace, scope, MaxMutationUses, separateCommit).Scan(&attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return MaintenanceJob{}, 0, false, nil
	}
	if err != nil {
		return MaintenanceJob{}, 0, false, err
	}
	j, err := readMaintenance(ctx, tx, a.namespace, scope, c)
	if err != nil {
		return j, 0, false, err
	}
	j.use, err = a.registerMutationUse(ctx, tx, scope, "maintenance", j.Generation)
	if err != nil {
		return j, 0, false, err
	}
	err = tx.Commit()
	return j, attempt, err == nil, err
}

func (a *Admission) bindMaintenance(ctx context.Context, j MaintenanceJob, base MaintenanceBase, attempt int64) (MaintenanceJob, error) {
	if len(base.TableUUID) != 36 || base.Snapshot <= 0 {
		return j, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return j, err
	}
	defer tx.Rollback()
	scope := scopeKey(j.Collection)
	var ignored string
	err = tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&ignored)
	if err != nil {
		return j, err
	}
	// A concurrent claimant may already have bound or completed this job. Never
	// overwrite its base, including after a lost control-transaction response.
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.maintenance SET table_uuid=$4,snapshot=$5
WHERE namespace=$1 AND scope=$2 AND generation=$3 AND NOT complete AND snapshot IS NULL
AND (active AND NOT separate_commit OR separate_commit AND attempt=$6)`, a.namespace, scope, j.Generation, base.TableUUID, base.Snapshot, attempt)
	if err != nil {
		return j, err
	}
	current, err := readMaintenance(ctx, tx, a.namespace, scope, j.Collection)
	if err != nil {
		return j, err
	}
	if current.Generation != j.Generation || current.Spec != j.Spec {
		return j, ErrConflict
	}
	if current.Base.Snapshot == 0 {
		return j, ErrConflict
	}
	return current, tx.Commit()
}

func (j MaintenanceJob) commitChecksum(wire string) string {
	return hashString(fmt.Sprintf("%s\x00%s\x00%d\x00%s", j.Operation, j.Base.TableUUID, j.Base.Snapshot, wire))
}

// Only a definite refusal before COMMIT permits discarding newly staged
// objects. A driver error, including a lost COMMIT reply, never qualifies.
var errMaintenanceNotPrepared = fmt.Errorf("maintenance permit refused before checkpoint: %w", ErrBackpressure)

func (a *Admission) permitMaintenanceCommit(ctx context.Context, j MaintenanceJob, attempt int64, prepared string) error {
	if !validMaintenanceCommit(prepared) || j.prepared != "" && j.prepared != prepared {
		return ErrEvidence
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 5*time.Second {
		return errMaintenanceNotPrepared
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	scope := scopeKey(j.Collection)
	var pending int
	var publication, retained sql.NullInt64
	if err = tx.QueryRowContext(ctx, `SELECT pending,active_batch,retention_generation
FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&pending, &publication, &retained); err != nil {
		return err
	}
	if publication.Valid || retained.Valid {
		return errMaintenanceNotPrepared
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.maintenance SET active=true,
prepared_commit=$8,prepared_commit_sha256=$9,
ready_at=clock_timestamp()+interval '10 seconds'
WHERE namespace=$1 AND scope=$2 AND generation=$3 AND attempt=$4 AND separate_commit AND NOT complete
AND table_uuid=$5 AND snapshot=$6 AND (active OR $7=0)
AND (prepared_commit IS NULL OR (prepared_commit=$8 AND prepared_commit_sha256=$9))`,
		a.namespace, scope, j.Generation, attempt, j.Base.TableUUID, j.Base.Snapshot, pending, prepared, j.commitChecksum(prepared))
	if err != nil {
		return err
	}
	if n, e := result.RowsAffected(); e == nil && n == 0 {
		return errMaintenanceNotPrepared
	} else if e != nil || n != 1 {
		return errors.Join(ErrBackpressure, e)
	}
	return tx.Commit()
}

func (a *Admission) retrySeparateMaintenance(ctx context.Context, j MaintenanceJob, attempt int64, superseded, deadline bool) error {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	scope := scopeKey(j.Collection)
	var locked string
	if err = tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections
WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&locked); err != nil {
		return err
	}
	// Before approval no catalog write could have occurred. After approval a
	// timeout is ambiguous and retains the base until native replay resolves it.
	// A timed-out preparation can have rewritten substantial data. Back off
	// repeated pre-permit attempts so they do not occupy the entire IO budget.
	delay := time.Second
	if deadline && !superseded && attempt > 0 {
		delay = min(time.Minute, 5*time.Second*(1<<min(attempt-1, 4)))
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.maintenance
SET active=active AND NOT $5::boolean,
 table_uuid=CASE WHEN active AND NOT $5 THEN table_uuid END,
 snapshot=CASE WHEN active AND NOT $5 THEN snapshot END,
 prepared_commit=CASE WHEN active AND NOT $5 THEN prepared_commit END,
 prepared_commit_sha256=CASE WHEN active AND NOT $5 THEN prepared_commit_sha256 END,
 ready_at=clock_timestamp()+CASE WHEN active THEN interval '1 second' ELSE $6*interval '1 millisecond' END
WHERE namespace=$1 AND scope=$2 AND generation=$3 AND attempt=$4 AND separate_commit AND NOT complete`,
		a.namespace, scope, j.Generation, attempt, superseded, delay.Milliseconds())
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (a *Admission) finishMaintenance(ctx context.Context, j MaintenanceJob, result MaintenanceOutcome) error {
	if j.Base.Snapshot <= 0 || result.Snapshot <= 0 || result.Noop != (result.Snapshot == j.Base.Snapshot) {
		return ErrEvidence
	}
	identity, err := a.maintenanceIdentityCut(ctx, j, result)
	if err != nil {
		return err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	scope := scopeKey(j.Collection)
	var active sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT active_batch FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&active)
	if err != nil {
		return err
	}
	current, err := readMaintenance(ctx, tx, a.namespace, scope, j.Collection)
	if err != nil {
		return err
	}
	if current.Generation != j.Generation {
		return ErrConflict
	}
	if current.Spec != j.Spec || current.Base != j.Base {
		return ErrEvidence
	}
	if current.Complete {
		if current.Result != result {
			return ErrEvidence
		}
		return tx.Commit()
	}
	if active.Valid {
		return ErrEvidence
	}
	if !result.Noop {
		var permitted bool
		if err = tx.QueryRowContext(ctx, `SELECT active FROM lake_admission.maintenance
WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&permitted); err != nil || !permitted {
			return errors.Join(ErrEvidence, err)
		}
	}
	if err = a.carryMaintenanceIdentity(ctx, tx, j, identity); err != nil {
		return err
	}
	if err = a.carryMaintenanceCoverage(ctx, tx, j, identity); err != nil {
		return err
	}
	if err = a.carrySchemaContent(ctx, tx, j, identity); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.maintenance SET active=false,complete=true,result_snapshot=$4,noop=$5,
prepared_commit=NULL,prepared_commit_sha256=NULL WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scope, j.Generation, result.Snapshot, result.Noop)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET maintenance_yield=true,ready_at=clock_timestamp() WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	if err != nil {
		return err
	}
	if !result.Noop {
		// A certified rewrite leaves schema content unchanged. Existing pending
		// jobs still complete their captured cut; mutations retain notifications.
		if identity == nil || identity.maintenanceContent != maintenanceContentVersion {
			if err = a.requestSchemaRefresh(ctx, tx, scope); err != nil {
				return err
			}
		}
		if err = a.requestProjectionArtifact(ctx, tx, scope); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// MaintenanceStep is one bounded turn. A preparation error can release its
// uncommitted base. Once a permit is granted, retries retain the immutable job
// until the native catalog proves the outcome. Its exact CAS fences late work.
func (a *Admission) MaintenanceStep(ctx context.Context, executor MaintenanceExecutor) (worked bool, result error) {
	if executor == nil {
		return false, ErrEvidence
	}
	claimCtx, cancelClaim := context.WithTimeout(ctx, 10*time.Second)
	split, separateCommit := executor.(commitPermitMaintenanceExecutor)
	j, attempt, found, err := a.claimMaintenance(claimCtx, separateCommit)
	cancelClaim()
	// bindMaintenance replaces j; preserve this invocation's private token now.
	use, scope := j.use, scopeKey(j.Collection)
	defer func() { result = errors.Join(result, a.finishMutationUse(scope, use)) }()
	if err != nil || !found {
		return false, err
	}
	ctx, cancel := context.WithTimeout(ctx, maintenanceAttemptTimeout(j.Spec))
	defer cancel()
	run := func() error {
		if j.Base.Snapshot == 0 {
			base, e := executor.Snapshot(ctx, j.Collection)
			if e != nil {
				return e
			}
			j, e = a.bindMaintenance(ctx, j, base, attempt)
			if e != nil {
				return e
			}
		}
		if j.Complete {
			return nil
		}
		var result MaintenanceOutcome
		var e error
		if separateCommit {
			result, e = split.executeWithCommitPermit(ctx, j, func(permitCtx context.Context, prepared string) error {
				return a.permitMaintenanceCommit(permitCtx, j, attempt, prepared)
			})
		} else {
			result, e = executor.Execute(ctx, j)
		}
		if e != nil {
			return e
		}
		if separateCommit && j.active && result.Noop {
			return ErrUnknown
		}
		return a.finishMaintenance(ctx, j, result)
	}
	err = run()
	if err != nil && separateCommit {
		retryCtx, cancelRetry := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancelRetry()
		deadline := errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)
		return true, errors.Join(err, a.retrySeparateMaintenance(retryCtx, j, attempt, errors.Is(err, errMaintenanceBaseSuperseded), deadline))
	}
	if err != nil {
		// Best effort scheduling only. Cancellation never clears ownership.
		_, e := a.control.ExecContext(ctx, `UPDATE lake_admission.maintenance SET ready_at=clock_timestamp()+interval '1 second' WHERE namespace=$1 AND scope=$2 AND generation=$3 AND attempt=$4 AND NOT complete`, a.namespace, scopeKey(j.Collection), j.Generation, attempt)
		err = errors.Join(err, e)
	}
	return true, err
}

// RunMaintenance automatically resumes requested jobs, including after process
// restart. It is not an automatic discovery/enqueue policy. Use a separate worker
// from Run so a slow maintenance attempt cannot occupy other collections' writer.
func (a *Admission) RunMaintenance(ctx context.Context, executor MaintenanceExecutor, poll time.Duration, observe func(error)) error {
	if executor == nil || poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		worked, err := a.MaintenanceStep(ctx, executor)
		if err != nil && observe != nil {
			observe(err)
		}
		if err == nil && worked {
			continue
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
