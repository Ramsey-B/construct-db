package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const (
	fieldValueReclaimThreshold = 32
	// Bound exact manifest/file observations while proving expired files absent
	// from every retained snapshot. Immutable manifests are visited once per
	// candidate/retained phase; this is not a limit on snapshot history.
	fieldValueReclaimEntries = 256 * 2048
)

func decodeDerivedCleanup(generation int64, state string, wire []byte, completed int) (CleanupJob, error) {
	var job CleanupJob
	if generation < 1 || len(wire) > 4<<20 || json.Unmarshal(wire, &job) != nil ||
		!identifier.MatchString(job.PhysicalTable) || job.Collection.Validate() != nil ||
		job.Selection.Generation != generation || job.Selection.Digest != retentionDigest(job.Selection, job.Protected) ||
		!validReachability(job.Selection) || !validSnapshot(job.Selection.Base) ||
		(state != "prepared" && state != "expiring" && state != "retained" && state != "deleting" && state != "settled") ||
		state != "prepared" && job.Objects == nil ||
		(state == "prepared" || state == "expiring" || state == "retained") && completed != 0 ||
		state == "settled" && completed != len(job.Objects.Objects) ||
		job.Objects != nil && !validCleanupBinding(job, *job.Objects) ||
		completed < 0 || job.Objects != nil && completed > len(job.Objects.Objects) {
		return CleanupJob{}, ErrEvidence
	}
	job.State, job.CompletedObjects = state, completed
	return job, nil
}

func (a *Admission) fieldValueReclaimJob(ctx context.Context, table string) (CleanupJob, error) {
	var generation int64
	var state string
	var wire []byte
	var completed int
	err := a.control.QueryRowContext(ctx, `SELECT generation,state,frozen,deleted_objects
FROM lake_admission.field_value_reclaims WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(
		&generation, &state, &wire, &completed)
	if errors.Is(err, sql.ErrNoRows) {
		return CleanupJob{}, ErrNotFound
	}
	if err != nil {
		return CleanupJob{}, err
	}
	return decodeDerivedCleanup(generation, state, wire, completed)
}

func (a *Admission) freezeFieldValueReclaim(ctx context.Context, table string, force bool) (int64, []TableSnapshot, error) {
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback()
	var state string
	var generation, commits int64
	var tableUUID string
	var waiting bool
	err = tx.QueryRowContext(ctx, `SELECT table_uuid,reclaim_state,reclaim_generation,commits_since_reclaim,writer_wait_until>clock_timestamp()
FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2 FOR UPDATE`,
		a.namespace, table).Scan(&tableUUID, &state, &generation, &commits, &waiting)
	if err != nil {
		return 0, nil, err
	}
	// A process can exit after fencing the shard but before persisting its plan.
	// Resume that same generation. Persist/unfreeze both CAS the fence, so a
	// concurrent planner cannot publish after another turn releases it.
	resume := state == "expiring"
	if state != "idle" && !resume || !resume && !force && (commits < fieldValueReclaimThreshold || waiting) {
		return 0, nil, ErrBackpressure
	}
	if resume {
		var active bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.field_value_reclaims WHERE namespace=$1 AND table_name=$2 AND generation=$3 AND state!='settled')`, a.namespace, table, generation).Scan(&active); err != nil {
			return 0, nil, err
		}
		if active {
			return 0, nil, ErrBackpressure
		}
	}
	if err = pruneFieldValuePins(ctx, tx, a.namespace, table); err != nil {
		return 0, nil, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2 AND until_at<=clock_timestamp()`, a.namespace, table); err != nil {
		return 0, nil, err
	}
	var writes int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_writes
WHERE namespace=$1 AND table_name=$2`, a.namespace, table).Scan(&writes); err != nil || writes != 0 {
		return 0, nil, errors.Join(ErrBackpressure, err)
	}
	protected := map[int64]bool{}
	rows, err := tx.QueryContext(ctx, `SELECT derived_table_uuid,derived_snapshot FROM lake_admission.field_value_work
WHERE namespace=$1 AND derived_table_name=$2 AND coverage_status='complete'
UNION SELECT posting_table_uuid,posting_snapshot FROM lake_admission.field_value_work
WHERE namespace=$1 AND posting_table_name=$2 AND coverage_status='complete'
UNION SELECT table_uuid,snapshot FROM lake_admission.field_value_pins
WHERE namespace=$1 AND table_name=$2`, a.namespace, table)
	if err != nil {
		return 0, nil, err
	}
	for rows.Next() {
		var uuid, raw string
		if err = rows.Scan(&uuid, &raw); err != nil || uuid != tableUUID {
			rows.Close()
			return 0, nil, errors.Join(ErrEvidence, err)
		}
		id, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil || id <= 0 {
			rows.Close()
			return 0, nil, ErrEvidence
		}
		protected[id] = true
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, nil, err
	}
	if !resume {
		generation++
	}
	// The same shard lock excludes captures and writers until both the fence and
	// its retained read set commit. Later captures may reuse these exact cuts;
	// they cannot introduce another snapshot into an already frozen plan.
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_reclaim_protections
WHERE namespace=$1 AND table_name=$2`, a.namespace, table); err != nil {
		return 0, nil, err
	}
	var retained []string
	for id := range protected {
		retained = append(retained, fmtSnapshot(id))
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_reclaim_protections
(namespace,table_name,generation,table_uuid,snapshot)
SELECT $1,$2,$3,$4,unnest($5::text[])`, a.namespace, table, generation, tableUUID, retained); err != nil {
		return 0, nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET
reclaim_state='expiring',reclaim_generation=$3 WHERE namespace=$1 AND table_name=$2`,
		a.namespace, table, generation); err != nil {
		return 0, nil, err
	}
	if err = tx.Commit(); err != nil {
		return 0, nil, err
	}
	cuts := make([]TableSnapshot, 0, len(protected))
	for id := range protected {
		cuts = append(cuts, TableSnapshot{TableUUID: tableUUID, SnapshotID: id})
	}
	sort.Slice(cuts, func(i, j int) bool { return cuts[i].SnapshotID < cuts[j].SnapshotID })
	return generation, cuts, nil
}

var errFieldReclaimDrained = fmt.Errorf("no unprotected field snapshots: %w", ErrNotFound)

func (a *Admission) unfreezeFieldValueReclaim(table string, generation int64, drained bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='idle',
commits_since_reclaim=CASE WHEN $4 THEN 0 ELSE commits_since_reclaim END
WHERE namespace=$1 AND table_name=$2 AND reclaim_generation=$3
AND NOT EXISTS(SELECT 1 FROM lake_admission.field_value_reclaims r
 WHERE r.namespace=$1 AND r.table_name=$2 AND r.generation=$3)`, a.namespace, table, generation, drained)
}

// Persist named references in the immutable proof too. The scheduler must
// not treat a branch or tag as outstanding work after a restart. This does
// not grant additional reader admissions under the PostgreSQL fence.
func fieldValueNamedCuts(base TableSnapshot, metadata retentionMetadata, cuts []TableSnapshot, protected, known map[int64]bool) ([]TableSnapshot, error) {
	for _, ref := range metadata.Refs {
		if !known[ref.ID] {
			return nil, ErrEvidence
		}
		if !protected[ref.ID] {
			protected[ref.ID] = true
			cuts = append(cuts, TableSnapshot{SnapshotID: ref.ID, TableUUID: base.TableUUID, MetadataLocation: base.MetadataLocation})
		}
	}
	sort.Slice(cuts, func(i, j int) bool { return cuts[i].SnapshotID < cuts[j].SnapshotID })
	return cuts, nil
}

func (a *Admission) planFieldValueReclaim(ctx context.Context, table string, generation int64, protected []TableSnapshot, load LoadTableSnapshot) (CleanupJob, error) {
	base, err := load(ctx, table)
	if err != nil || !validSnapshot(base) || base.SnapshotID <= 0 {
		return CleanupJob{}, errors.Join(ErrEvidence, err)
	}
	db, err := a.store.open(ctx)
	if err != nil {
		return CleanupJob{}, err
	}
	defer db.Close()
	var raw []byte
	if err = db.QueryRowContext(ctx, `SELECT CASE WHEN octet_length(content)<=? THEN content ELSE NULL END
FROM read_blob(?)`, maxRetentionMetadataBytes, base.MetadataLocation).Scan(&raw); err != nil || raw == nil {
		return CleanupJob{}, fmt.Errorf("field-value reclaim metadata budget: %w", errors.Join(ErrQueryBudget, err))
	}
	decoded, err := retentionMetadataJSON(raw, maxRetentionMetadataBytes)
	if err != nil {
		return CleanupJob{}, fmt.Errorf("field-value reclaim metadata decode: %w", err)
	}
	var metadata retentionMetadata
	if json.Unmarshal(decoded, &metadata) != nil {
		return CleanupJob{}, fmt.Errorf("field-value reclaim metadata JSON: %w", ErrEvidence)
	}
	if metadata.Version != 2 || metadata.UUID != base.TableUUID {
		return CleanupJob{}, fmt.Errorf("field-value reclaim table identity: %w", ErrEvidence)
	}
	if metadata.Current != base.SnapshotID {
		return CleanupJob{}, fmt.Errorf("field-value reclaim current snapshot: %w", ErrEvidence)
	}
	protectedIDs := map[int64]bool{base.SnapshotID: true}
	for i := range protected {
		if protected[i].TableUUID != base.TableUUID || protected[i].SnapshotID <= 0 {
			return CleanupJob{}, fmt.Errorf("field-value reclaim protected cut binding: %w", ErrEvidence)
		}
		protected[i].MetadataLocation = base.MetadataLocation
		protectedIDs[protected[i].SnapshotID] = true
	}
	known := map[int64]bool{}
	for _, snapshot := range metadata.Snapshots {
		if known[snapshot.ID] || snapshot.ID <= 0 {
			return CleanupJob{}, fmt.Errorf("field-value reclaim snapshot identity: %w", ErrEvidence)
		}
		known[snapshot.ID] = true
	}
	for id := range protectedIDs {
		if !known[id] {
			return CleanupJob{}, ErrConflict
		}
	}
	// Protect named Iceberg refs as well as application cuts. Metadata/frame and
	// file-observation budgets bound this proof, not the number of old snapshots.
	protected, err = fieldValueNamedCuts(base, metadata, protected, protectedIDs, known)
	if err != nil {
		return CleanupJob{}, err
	}
	sort.SliceStable(metadata.Snapshots, func(i, j int) bool {
		return metadata.Snapshots[i].Sequence < metadata.Snapshots[j].Sequence
	})
	var expire, retain []int64
	for _, snapshot := range metadata.Snapshots {
		if !protectedIDs[snapshot.ID] && len(expire) < fieldValueReclaimSnapshots {
			expire = append(expire, snapshot.ID)
		} else {
			retain = append(retain, snapshot.ID)
		}
	}
	if len(expire) == 0 {
		return CleanupJob{}, errFieldReclaimDrained
	}
	// Inspect the current snapshot first: most historical paths are still live.
	slices.SortFunc(retain, func(a, b int64) int {
		if a == b {
			return 0
		}
		if a == base.SnapshotID {
			return -1
		}
		if b == base.SnapshotID {
			return 1
		}
		if a < b {
			return -1
		}
		return 1
	})
	candidates, selected, err := fieldValueReclaimManifestSelection(ctx, db, base, metadata, expire, retain, maxRetentionMetadataBytes, true)
	if err != nil {
		return CleanupJob{}, err
	}
	retain = append(retain, expire[selected:]...)
	expire = expire[:selected]
	slices.Sort(expire)
	slices.Sort(retain)
	selection := RetentionSelection{Base: base, Generation: generation, ExpireSnapshots: expire,
		RetainedSnapshots: retain, CandidateFiles: candidates, Reachability: manifestGraphProof, RetainedFiles: -1}
	if generation > 0 && len(metadata.History) >= minRotationHistory {
		locations, err := a.fieldMetadataPins(ctx, table)
		if err != nil {
			return CleanupJob{}, err
		}
		selection.planRotation(metadata, locations, maxCleanupObjectBinding)
	}
	selection.Digest = retentionDigest(selection, protected)
	return CleanupJob{Collection: jsonprofile.Collection{TenantID: a.namespace, CollectionID: table},
		PhysicalTable: table, Selection: selection, Protected: protected, RequireObjects: true}, nil
}

func (a *Admission) persistFieldValueReclaim(ctx context.Context, job CleanupJob) error {
	wire, err := json.Marshal(job)
	if err != nil || len(wire) > 4<<20 {
		return fmt.Errorf("field-value reclaim plan budget: %w", errors.Join(ErrQueryBudget, err))
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	var generation int64
	if err = tx.QueryRowContext(ctx, `SELECT reclaim_state,reclaim_generation FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2 FOR UPDATE`, a.namespace, job.PhysicalTable).Scan(&state, &generation); err != nil {
		return err
	}
	if state != "expiring" || generation != job.Selection.Generation {
		return ErrConflict
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_reclaims
(namespace,table_name,generation,state,frozen) VALUES($1,$2,$3,'prepared',$4)
ON CONFLICT(namespace,table_name) DO UPDATE SET generation=excluded.generation,state='prepared',
frozen=excluded.frozen,deleted_objects=0
WHERE lake_admission.field_value_reclaims.state='settled'
AND lake_admission.field_value_reclaims.generation<excluded.generation`, a.namespace,
		job.PhysicalTable, generation, wire)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	return tx.Commit()
}

// Warm immutable manifest pages without a write/pin fence. The result is never
// persisted or used as authority. After acquiring the ordinary fence, recompute
// the entire proof from a freshly loaded base and freshly collected protections.
func (a *Admission) prepareFieldValueReclaim(ctx context.Context, table string, force bool,
	plan func(context.Context, int64, []TableSnapshot) (CleanupJob, error)) (CleanupJob, error) {
	var warm bool
	err := a.control.QueryRowContext(ctx, `SELECT reclaim_state='idle' AND
($3 OR (commits_since_reclaim>=$4 AND writer_wait_until<=clock_timestamp()))
FROM lake_admission.field_value_shards WHERE namespace=$1 AND table_name=$2`,
		a.namespace, table, force, fieldValueReclaimThreshold).Scan(&warm)
	if err != nil {
		return CleanupJob{}, err
	}
	ctx = context.WithValue(ctx, retentionListCacheContextKey{}, &retentionListCache{})
	if warm {
		err = timeFieldValuePhase(ctx, "field_reclaim_warm", func() error {
			_, err := plan(ctx, 0, nil)
			return err
		})
		if err != nil && !errors.Is(err, ErrNotFound) {
			return CleanupJob{}, err
		}
	}
	generation, protected, err := a.freezeFieldValueReclaim(ctx, table, force)
	if err != nil {
		return CleanupJob{}, err
	}
	var job CleanupJob
	err = timeFieldValuePhase(ctx, "field_reclaim_plan", func() error {
		var err error
		job, err = plan(ctx, generation, protected)
		return err
	})
	if err == nil {
		err = a.persistFieldValueReclaim(ctx, job)
	}
	if err != nil {
		// A new pin can cover the last candidate between turns. Clear the
		// counter only on that fenced proof, never on a failed catalog read.
		a.unfreezeFieldValueReclaim(table, generation, err == errFieldReclaimDrained)
	}
	return job, err
}

// ReclaimFieldValueTable advances one durable table lifecycle. The shard gate
// blocks derived writes and captures outside its frozen retained set; JSON admission and raw reads
// remain available. force is reserved for finite qualification and operators.
func (a *Admission) ReclaimFieldValueTable(ctx context.Context, table string, load LoadTableSnapshot, executor interface {
	CleanupMetadataExecutor
	CleanupObjectExecutor
}, force bool) (bool, error) {
	if !identifier.MatchString(table) || load == nil || executor == nil {
		return false, ErrEvidence
	}
	job, err := a.fieldValueReclaimJob(ctx, table)
	if errors.Is(err, ErrNotFound) || err == nil && job.State == "settled" {
		job, err = a.prepareFieldValueReclaim(ctx, table, force, func(ctx context.Context, generation int64, protected []TableSnapshot) (CleanupJob, error) {
			return a.planFieldValueReclaim(ctx, table, generation, protected, load)
		})
		if err != nil {
			if errors.Is(err, ErrBackpressure) || errors.Is(err, ErrNotFound) {
				return false, nil
			}
			return true, err
		}
		job.State = "prepared"
	} else if err != nil {
		return false, err
	}

	if job.State == "prepared" && job.Objects == nil {
		var binding CleanupObjectBinding
		bindErr := timeFieldValuePhase(ctx, "field_reclaim_bind", func() error {
			var e error
			binding, e = executor.BindObjects(ctx, job)
			return e
		})
		if bindErr != nil {
			return true, bindErr
		}
		job.State = ""
		job.Objects = &binding
		wire, _ := json.Marshal(job)
		result, updateErr := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_reclaims SET frozen=$4
WHERE namespace=$1 AND table_name=$2 AND generation=$3 AND state='prepared'`,
			a.namespace, table, job.Selection.Generation, wire)
		if updateErr != nil {
			return true, updateErr
		}
		if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
			return true, errors.Join(ErrConflict, rowsErr)
		}
		job.State = "prepared"
	}
	if job.State == "prepared" || job.State == "expiring" {
		if job.Objects == nil {
			return true, ErrEvidence
		}
		result, updateErr := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_reclaims SET state='expiring'
WHERE namespace=$1 AND table_name=$2 AND generation=$3 AND state IN ('prepared','expiring')`,
			a.namespace, table, job.Selection.Generation)
		if updateErr != nil {
			return true, updateErr
		}
		if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
			return true, errors.Join(ErrConflict, rowsErr)
		}
		job.State = "expiring"
		if err = timeFieldValuePhase(ctx, "field_reclaim_expire", func() error {
			_, e := executor.ExpireMetadata(ctx, job)
			return e
		}); err != nil {
			return true, err
		}
		tx, txErr := a.control.BeginTx(ctx, nil)
		if txErr != nil {
			return true, txErr
		}
		defer tx.Rollback()
		result, txErr = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_reclaims SET state='retained'
WHERE namespace=$1 AND table_name=$2 AND generation=$3 AND state='expiring'`,
			a.namespace, table, job.Selection.Generation)
		if txErr != nil {
			return true, txErr
		}
		if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
			return true, errors.Join(ErrConflict, rowsErr)
		}
		result, txErr = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET
reclaim_state='idle',commits_since_reclaim=$4 WHERE namespace=$1 AND table_name=$2
AND reclaim_generation=$3 AND reclaim_state='expiring'`, a.namespace, table, job.Selection.Generation, fieldValueReclaimDebt(job))
		if txErr != nil {
			return true, txErr
		}
		if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
			return true, errors.Join(ErrConflict, rowsErr)
		}
		if txErr = tx.Commit(); txErr != nil {
			return true, txErr
		}
		job.State = "retained"
	}
	if job.State == "retained" || job.State == "deleting" {
		job.State = "deleting"
		start := job.CompletedObjects
		if count := min(maxDeleteBatch, len(job.Objects.Objects)-start); count > 0 {
			if err = executor.DeleteObjects(ctx, job, count); err != nil {
				return true, err
			}
			job.CompletedObjects += count
		}
		state := "deleting"
		if job.CompletedObjects == len(job.Objects.Objects) {
			state = "settled"
		}
		result, updateErr := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_reclaims SET
state=$5,deleted_objects=$4 WHERE namespace=$1 AND table_name=$2 AND generation=$3
AND state IN ('retained','deleting') AND deleted_objects=$6`, a.namespace, table,
			job.Selection.Generation, job.CompletedObjects, state, start)
		if updateErr != nil {
			return true, updateErr
		}
		if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
			return true, errors.Join(ErrConflict, rowsErr)
		}
	}
	return true, nil
}

func (a *Admission) RunFieldValueReclamation(ctx context.Context, load LoadTableSnapshot, executor interface {
	CleanupMetadataExecutor
	CleanupObjectExecutor
}, poll time.Duration, observe func(error)) error {
	if load == nil || executor == nil || poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var table string
		err := a.control.QueryRowContext(ctx, `SELECT s.table_name FROM lake_admission.field_value_shards s
LEFT JOIN lake_admission.field_value_reclaims r USING(namespace,table_name)
WHERE s.namespace=$1 AND s.table_name>$2 AND
(s.reclaim_state!='compacting' AND s.commits_since_reclaim>=$3 OR r.state IN ('prepared','expiring','retained','deleting'))
ORDER BY s.table_name LIMIT 1`, a.namespace, cursor, fieldValueReclaimThreshold).Scan(&table)
		if errors.Is(err, sql.ErrNoRows) {
			cursor, err = "", nil
		} else if err == nil {
			cursor = table
			_, err = a.ReclaimFieldValueTable(ctx, table, load, executor, false)
		}
		if err != nil && observe != nil {
			observe(err)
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
