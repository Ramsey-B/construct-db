package lakerecords

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/jsonprofile"
)

type CleanupObjectVersion struct{ Path, VersionID string }
type CleanupObjectBinding struct {
	Store, Selection string
	Objects          []CleanupObjectVersion
}

// Field-value tables can publish hundreds of immutable files in one snapshot.
// The generic collection planner remains capped at 256 candidates, while the
// shared binding verifier admits the larger, still-bounded field-value plan.
// Commands and durable JSON retain their independent byte ceilings.
const maxCleanupObjectBinding = 2048
const maxDeleteBatch = 16

// Implementations must bind to the configured bucket service and delete ONLY
// immutable non-null versions, verifying absence before success. They never
// re-resolve paths at delete time. This is a trusted internal executor contract.
type CleanupObjectExecutor interface {
	BindObjects(context.Context, CleanupJob) (CleanupObjectBinding, error)
	// DeleteObjects verifies count consecutive versions from CompletedObjects.
	// On failure the same range must be safe to retry.
	DeleteObjects(ctx context.Context, job CleanupJob, count int) error
}

func cleanupCandidatePath(s RetentionSelection, file string) bool {
	if retentionPayloadPath(s.Base.MetadataLocation, file) {
		return true
	}
	return s.Reachability == manifestGraphProof && len(s.ExpireSnapshots) > 0 && len(s.RetainedSnapshots) > 0 &&
		(retentionAvroPath(s.Base.MetadataLocation, file) || s.Rotation != nil && retentionSibling(s.Base.MetadataLocation, file, ".metadata.json") && file != s.Base.MetadataLocation)
}

func validCleanupBinding(j CleanupJob, b CleanupObjectBinding) bool {
	if !validReachability(j.Selection) {
		return false
	}
	_, err := hex.DecodeString(b.Store)
	if err != nil || len(b.Store) != 64 || b.Selection != j.Selection.Digest || len(b.Objects) != len(j.Selection.CandidateFiles) || len(b.Objects) > maxCleanupObjectBinding {
		return false
	}
	retained := make(map[string]bool, len(j.Selection.RetainedPaths))
	for _, p := range j.Selection.RetainedPaths {
		retained[p] = true
	}
	for i, o := range b.Objects {
		if o.Path != j.Selection.CandidateFiles[i] || i > 0 && b.Objects[i-1].Path >= o.Path || !cleanupCandidatePath(j.Selection, o.Path) || retained[o.Path] || o.VersionID == "" || o.VersionID == "null" || len(o.VersionID) > 1024 {
			return false
		}
	}
	return true
}

// BindCleanupObjects can only add deletion capability to a still-prepared job.
// No late upgrade of metadata-only expired/retained jobs is permitted. A durable
// inspection use spans remote HEADs and persistence. Expiration may race, but
// then the final prepared-state CAS refuses to publish the binding.
func (a *Admission) BindCleanupObjects(ctx context.Context, r RetentionReservation, executor CleanupObjectExecutor) (out CleanupJob, result error) {
	if executor == nil {
		return out, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	token, err := a.beginRetentionInspection(ctx, r)
	defer func() {
		result = errors.Join(result, a.finishMutationUse(scopeKey(r.Collection), token))
		if result != nil {
			out = CleanupJob{}
		}
	}()
	if err != nil {
		return out, err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	j, err := a.cleanupLocked(ctx, tx, r)
	_ = tx.Rollback()
	if err != nil {
		return out, err
	}
	if j.State != "prepared" {
		return out, ErrConflict
	}
	if j.Objects != nil {
		return j, nil
	}
	b, err := executor.BindObjects(ctx, j)
	if err != nil {
		return out, err
	}
	if !validCleanupBinding(j, b) {
		return out, ErrEvidence
	}
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	current, err := a.cleanupLocked(ctx, tx, r)
	if err != nil {
		return out, err
	}
	if current.State != "prepared" || current.Selection.Digest != j.Selection.Digest {
		return out, ErrConflict
	}
	if current.Objects != nil {
		return current, nil
	}
	j.State = ""
	j.Objects = &b
	wire, err := json.Marshal(j)
	if err != nil {
		return out, err
	}
	if len(wire) > 4<<20 {
		return out, ErrQueryBudget
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET frozen=$3,objects_ready=true WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(r.Collection), wire)
	if err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	j.State = "prepared"
	return j, nil
}

// ReclaimCleanup dispatches only the durable binding of the expected generation.
// Metadata expiration and release precede this phase. It deliberately needs no
// publication pause: an already-sent delete remains limited to an unreachable
// object version after process death, settlement, or a newer cleanup generation.
// Checkpoint one bounded range after every version has verified absent.
// A lost reply retries the same range. Stale replies cannot skip a range.
// Immutable managed file keys / no rollback to expired snapshots remain required.
func (a *Admission) ReclaimCleanup(ctx context.Context, c jsonprofile.Collection, generation int64, executor CleanupObjectExecutor) (out CleanupJob, result error) {
	if c.Validate() != nil || generation <= 0 || executor == nil {
		return out, ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if _, err = a.lockMutationRetention(ctx, tx, c); err != nil {
		return out, err
	}
	j, err := decodeCleanup(tx.QueryRowContext(ctx, `SELECT generation,state,frozen,deleted_objects FROM lake_admission.cleanup_jobs WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(c)))
	if err != nil {
		return out, err
	}
	if j.Collection != c || j.Selection.Generation != generation || j.Objects == nil {
		return out, ErrConflict
	}
	if j.State == "settled" {
		return j, nil
	}
	if j.State != "retained" && j.State != "deleting" {
		return out, ErrConflict
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET state='deleting' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	j.State = "deleting"
	completed := j.CompletedObjects
	if completed < len(j.Objects.Objects) {
		count := 1
		if j.Selection.Reachability == manifestGraphProof {
			count = min(maxDeleteBatch, len(j.Objects.Objects)-completed)
		}
		if err = executor.DeleteObjects(ctx, j, count); err != nil {
			return out, err
		}
		completed += count
	}
	// No new generation can replace deleting. CAS also handles a delayed attempt
	// returning after another controller settled and prepared a later generation.
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	state := "deleting"
	if completed == len(j.Objects.Objects) {
		state = "settled"
	}
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET deleted_objects=$4,state=$5 WHERE namespace=$1 AND scope=$2 AND generation=$3 AND state='deleting' AND deleted_objects=$6`, a.namespace, scopeKey(c), generation, completed, state, j.CompletedObjects)
	if err != nil {
		return out, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return out, err
	}
	if n != 1 {
		_ = tx.Rollback()
		current, e := a.CleanupJob(ctx, c)
		if e != nil {
			return out, e
		}
		if current.Selection.Generation != generation || current.Selection.Digest != j.Selection.Digest || current.CompletedObjects < completed {
			return out, ErrConflict
		}
		return current, nil
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	j.State = state
	j.CompletedObjects = completed
	return j, nil
}

// RunCleanupObjects binds explicitly requested prepared jobs and recovers bound
// retained jobs. Run alongside RunCleanupMetadata; the durable prerequisite stops
// that worker expiring a physical job before binding. No snapshot discovery or
// late upgrade of old metadata-only jobs occurs. This is opt-in at wiring.
// One bounded indexed collection per turn, with a wrapping cursor for fairness.
func (a *Admission) RunCleanupObjects(ctx context.Context, executor CleanupObjectExecutor, interval time.Duration, observe func(error)) error {
	if executor == nil || interval < time.Millisecond || interval > time.Minute {
		return ErrEvidence
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var scope, state string
		var gen int64
		var raw []byte
		var completed int
		poll, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.control.QueryRowContext(poll, `SELECT scope,generation,state,frozen,deleted_objects FROM lake_admission.cleanup_jobs WHERE namespace=$1 AND scope>$2 AND ((objects_required AND NOT objects_ready AND state='prepared') OR (objects_ready AND state IN ('retained','deleting'))) ORDER BY scope LIMIT 1`, a.namespace, cursor).Scan(&scope, &gen, &state, &raw, &completed)
		cancel()
		if errors.Is(err, sql.ErrNoRows) {
			cursor = ""
			err = nil
		} else if err == nil {
			cursor = scope
			j, e := decodeCleanup(cleanupValues{gen, state, raw, completed})
			err = e
			if err == nil && scopeKey(j.Collection) != scope {
				err = ErrEvidence
			}
			if err == nil {
				if j.State == "prepared" {
					r := RetentionReservation{Collection: j.Collection, Generation: gen, Protected: j.Protected, ProtectMutations: true, namespace: a.namespace}
					_, err = a.BindCleanupObjects(ctx, r, executor)
				} else {
					_, err = a.ReclaimCleanup(ctx, j.Collection, gen, executor)
				}
			}
		}
		if err != nil && observe != nil {
			observe(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
