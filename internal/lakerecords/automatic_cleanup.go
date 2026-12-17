package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type versionedCleanupExecutor interface {
	CleanupMetadataExecutor
	CleanupObjectExecutor
}

// Sequence numbers order Iceberg commits. Snapshot IDs do not. Keep a short
// tail in addition to, never instead of, current, named and protected cuts.
func rawExpiry(m retentionMetadata, pins map[int64]bool) (expire, retain []int64) {
	const keep = 4
	sort.Slice(m.Snapshots, func(i, j int) bool { return m.Snapshots[i].Sequence < m.Snapshots[j].Sequence })
	named := map[int64]bool{m.Current: true}
	for _, ref := range m.Refs {
		named[ref.ID] = true
	}
	for i, s := range m.Snapshots {
		if i < len(m.Snapshots)-keep && !named[s.ID] && !pins[s.ID] && len(expire) < 16 {
			expire = append(expire, s.ID)
		} else {
			retain = append(retain, s.ID)
		}
	}
	return
}

// Build the exact manifest anti-join optimistically. No SQL lock, reader
// reservation or publication pause spans this scan. The result cannot be
// dispatched until the pins and immutable base have both been checked again.
func (a *Admission) rawCleanupPlan(ctx context.Context, c jsonprofile.Collection, load LoadTableSnapshot) (RetentionSelection, error) {
	var s RetentionSelection
	name, err := tableName(c)
	if err != nil {
		return s, err
	}
	base, err := load(ctx, name)
	if err != nil || !validSnapshot(base) || base.SnapshotID <= 0 {
		return s, errors.Join(ErrEvidence, err)
	}
	db, err := a.store.open(ctx)
	if err != nil {
		return s, err
	}
	defer db.Close()
	budget := maxRetentionMetadataBytes
	m, err := readRetentionMetadata(ctx, db, base, &budget)
	if err != nil {
		return s, err
	}
	if m.Current != base.SnapshotID {
		return s, ErrConflict
	}
	rows, err := a.control.QueryContext(ctx, `SELECT snapshot FROM lake_admission.query_pins p
 WHERE namespace=$1 AND scope=$2 AND snapshot IS NOT NULL AND (until_at>clock_timestamp()
 OR EXISTS(SELECT 1 FROM lake_admission.query_uses u WHERE u.namespace=p.namespace AND u.scope=p.scope AND u.token=p.token))`, a.namespace, scopeKey(c))
	if err != nil {
		return s, err
	}
	pins := map[int64]bool{}
	locations := map[string]bool{}
	for rows.Next() {
		var wire []byte
		var pin TableSnapshot
		if err = rows.Scan(&wire); err != nil {
			break
		}
		if json.Unmarshal(wire, &pin) != nil || !validSnapshot(pin) || pin.TableUUID != base.TableUUID {
			err = ErrEvidence
			break
		}
		pins[pin.SnapshotID] = true
		locations[pin.MetadataLocation] = true
	}
	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return s, err
	}
	expire, retain := rawExpiry(m, pins)
	if len(expire) == 0 {
		return s, ErrNotFound
	}
	// Same exact paged Avro proof as derived tables, with the smaller raw
	// binding ceiling. If necessary leave a suffix for a later generation.
	for {
		paths, n, e := fieldValueReclaimManifestSelection(ctx, db, base, m, expire, retain, maxRetentionMetadataBytes, true)
		if e != nil {
			return s, e
		}
		if len(paths) <= 256 {
			retain = append(retain, expire[n:]...)
			expire = expire[:n]
			slices.Sort(expire)
			slices.Sort(retain)
			s = RetentionSelection{Base: base, ExpireSnapshots: expire, RetainedSnapshots: retain, CandidateFiles: paths, Reachability: manifestGraphProof, RetainedFiles: -1}
			s.planRotation(m, locations, 256)
			return s, nil
		}
		if n <= 1 {
			return s, ErrQueryBudget
		}
		retain = append(retain, expire[n/2:]...)
		expire = expire[:n/2]
	}
}

func (a *Admission) stageRawCleanup(ctx context.Context, c jsonprofile.Collection, generation, batch int64, s RetentionSelection) error {
	_, err := a.reserveRetention(ctx, c, generation, func(tx *sql.Tx, r RetentionReservation) error {
		for _, p := range r.Protected {
			if p.TableUUID != s.Base.TableUUID || s.Rotation != nil && slices.Contains(s.CandidateFiles, p.MetadataLocation) || p.SnapshotID != 0 && !slices.Contains(s.RetainedSnapshots, p.SnapshotID) {
				return ErrConflict
			}
		}
		s.Generation = r.Generation
		s.Digest = retentionDigest(s, r.Protected)
		if _, err := expirationFrame(s); err != nil {
			return err
		}
		wire, err := json.Marshal(CleanupJob{Collection: c, Selection: s, Protected: r.Protected, RequireObjects: true})
		if err != nil || len(wire) > 4<<20 {
			return ErrQueryBudget
		}
		scope := scopeKey(c)
		result, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.cleanup_jobs(namespace,scope,generation,state,frozen,objects_required,automatic)
VALUES($1,$2,$3,'prepared',$4,true,true)
ON CONFLICT(namespace,scope) DO UPDATE SET generation=excluded.generation,state='prepared',frozen=excluded.frozen,
objects_required=true,automatic=true,objects_ready=false,deleted_objects=0
WHERE cleanup_jobs.state IN ('cancelled','settled') AND cleanup_jobs.generation<excluded.generation`, a.namespace, scope, r.Generation, wire)
		if err != nil {
			return err
		}
		if n, e := result.RowsAffected(); e != nil || n != 1 {
			return errors.Join(ErrConflict, e)
		}
		// Don't clear debt after a partial pass over a large pre-existing history.
		stride := int64(8)
		if len(s.RetainedSnapshots) >= 12 {
			stride = 0
		}
		result, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET cleanup_batch=next_batch+$4,cleanup_after=clock_timestamp()
 WHERE namespace=$1 AND scope=$2 AND next_batch=$3`, a.namespace, scope, batch, stride)
		if err != nil {
			return err
		}
		if n, e := result.RowsAffected(); e != nil || n != 1 {
			return errors.Join(ErrConflict, e)
		}
		return nil
	}, RetentionOptions{ProtectMutations: true})
	return err
}

// The scheduling timestamp is only a retry hint. Losing a probe cannot
// strand a collection. Reservations and their recovery jobs commit together.
func (a *Admission) selectRawCleanup(ctx context.Context, load LoadTableSnapshot) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var c jsonprofile.Collection
	var generation, batch int64
	err := a.control.QueryRowContext(ctx, `WITH due AS (
 SELECT c.scope,COALESCE(q.generation,0) AS generation FROM lake_admission.collections c
 LEFT JOIN lake_admission.query_scopes q USING(namespace,scope)
 LEFT JOIN lake_admission.cleanup_jobs j USING(namespace,scope)
 WHERE c.namespace=$1 AND c.next_batch>=c.cleanup_batch AND c.active_batch IS NULL AND c.retention_generation IS NULL
 AND c.cleanup_after<=statement_timestamp() AND NOT COALESCE(q.reserved,false)
 AND (j.state IS NULL OR j.state IN ('settled','cancelled'))
 ORDER BY c.cleanup_after,c.scope LIMIT 1 FOR UPDATE OF c SKIP LOCKED
) UPDATE lake_admission.collections c SET cleanup_after=clock_timestamp()+interval '5 seconds'
FROM due WHERE c.namespace=$1 AND c.scope=due.scope RETURNING c.tenant,c.collection,c.next_batch,due.generation`, a.namespace).Scan(&c.TenantID, &c.CollectionID, &batch, &generation)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	s, err := a.rawCleanupPlan(ctx, c, load)
	if errors.Is(err, ErrNotFound) {
		_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET cleanup_batch=next_batch+1 WHERE namespace=$1 AND scope=$2 AND next_batch=$3 AND retention_generation IS NULL`, a.namespace, scopeKey(c), batch)
		return err
	}
	if err != nil {
		return err
	}
	return a.stageRawCleanup(ctx, c, generation, batch, s)
}

// Only prepared work can be abandoned. After dispatch an ambiguous reply
// must reconcile the original marker, even across process restarts.
func (a *Admission) advanceRawCleanup(ctx context.Context, j CleanupJob, load LoadTableSnapshot, exec versionedCleanupExecutor) error {
	r := RetentionReservation{Collection: j.Collection, Generation: j.Selection.Generation, Protected: j.Protected, ProtectMutations: true, namespace: a.namespace}
	switch j.State {
	case "retained", "deleting":
		_, err := a.ReclaimCleanup(ctx, j.Collection, r.Generation, exec)
		return err
	case "expired":
		return a.ReleaseRetention(ctx, r)
	case "cancelled":
		return a.releaseCancelledRawCleanup(ctx, r)
	case "prepared":
		name, err := tableName(j.Collection)
		if err != nil {
			return err
		}
		head, err := load(ctx, name)
		if err == nil && !sameRetentionBase(head, j.Selection.Base) {
			err = ErrConflict
		}
		if err == nil && j.Objects == nil {
			_, err = a.BindCleanupObjects(ctx, r, exec)
		}
		if err != nil {
			if e := a.CancelCleanup(ctx, r); e != nil {
				return errors.Join(err, e)
			}
			return errors.Join(err, a.releaseCancelledRawCleanup(ctx, r))
		}
	case "expiring":
	default:
		return ErrEvidence
	}
	if _, err := a.ExpireCleanup(ctx, r, exec); err != nil {
		return err
	}
	return a.ReleaseRetention(ctx, r)
}

// Re-arm failed pre-dispatch work even on a now-idle table. No clock
// deadline authorizes releasing an unknown expiration.
func (a *Admission) releaseCancelledRawCleanup(ctx context.Context, r RetentionReservation) error {
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET cleanup_batch=next_batch,
cleanup_after=clock_timestamp()+interval '30 seconds' WHERE namespace=$1 AND scope=$2 AND retention_generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation); err != nil {
		return err
	}
	return a.ReleaseRetention(ctx, r)
}

func (a *Admission) rawCleanupTurn(ctx context.Context, after string, load LoadTableSnapshot, exec versionedCleanupExecutor) (string, error) {
	var scope string
	var v cleanupValues
	err := a.control.QueryRowContext(ctx, `SELECT j.scope,j.generation,j.state,j.frozen,j.deleted_objects FROM lake_admission.cleanup_jobs j
 JOIN lake_admission.collections c USING(namespace,scope)
 WHERE j.namespace=$1 AND j.scope>$2 AND j.automatic AND j.state!='settled'
 AND (j.state!='cancelled' OR c.retention_generation=j.generation)
 ORDER BY j.scope LIMIT 1`, a.namespace, after).Scan(&scope, &v.generation, &v.state, &v.raw, &v.completed)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return after, err
	}
	j, err := decodeCleanup(v)
	if err != nil || !j.RequireObjects || scope != scopeKey(j.Collection) {
		return scope, errors.Join(ErrEvidence, err)
	}
	return scope, a.advanceRawCleanup(ctx, j, load, exec)
}

// RunAutomaticCleanup keeps discovery independent from durable recovery so a
// slow speculative manifest scan cannot hold up an already reserved writer.
func (a *Admission) RunAutomaticCleanup(ctx context.Context, load LoadTableSnapshot, exec versionedCleanupExecutor, poll time.Duration, observe func(error)) error {
	if load == nil || exec == nil || poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	done := make(chan struct{})
	run := func(discover bool) {
		cursor := ""
		for ctx.Err() == nil {
			var err error
			if discover {
				err = a.selectRawCleanup(ctx, load)
			} else {
				turn, cancel := context.WithTimeout(ctx, 30*time.Second)
				cursor, err = a.rawCleanupTurn(turn, cursor, load, exec)
				cancel()
			}
			if err != nil && observe != nil && !errors.Is(err, ErrConflict) && !errors.Is(err, ErrBackpressure) {
				observe(err)
			}
			if !discover && cursor != "" && err == nil {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(poll):
			}
		}
	}
	go func() { defer close(done); run(true) }()
	run(false)
	<-done
	return ctx.Err()
}
