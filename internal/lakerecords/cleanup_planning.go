package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"
)

const cleanupPlanPagesPerTurn = 8

// CleanupPlanStep initializes a durable walk, or scans up to eight manifest pages and saves its
// progress. ready is true only after the complete proof becomes a prepared job.
// No caller-supplied proof is accepted. Retry an unknown reply with the same
// reservation/options/IDs. A fresh controller or RunCleanupPlanning resumes it.
func (a *Admission) CleanupPlanStep(ctx context.Context, r RetentionReservation, load LoadTableSnapshot, expire []int64, options ...CleanupOptions) (out CleanupJob, ready bool, result error) {
	if load == nil || len(options) > 1 {
		return out, false, ErrEvidence
	}
	ids, err := sortedExpiry(expire)
	if err != nil {
		return out, false, err
	}
	objects := len(options) == 1 && options[0].VersionedObjects
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	token, err := a.beginRetentionInspection(ctx, r)
	defer func() {
		result = errors.Join(result, a.finishMutationUse(scopeKey(r.Collection), token))
		if result != nil {
			out = CleanupJob{}
			ready = false
		}
	}()
	if err != nil {
		return out, false, err
	}
	read := func(tx *sql.Tx) (CleanupJob, retentionWalk, int, bool, error) {
		j, e := a.cleanupLocked(ctx, tx, r)
		if e == nil {
			if j.State == "cancelled" || j.RequireObjects != objects || !slices.Equal(j.Selection.ExpireSnapshots, ids) {
				return j, retentionWalk{}, 0, false, ErrConflict
			}
			return j, retentionWalk{}, 0, true, nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return j, retentionWalk{}, 0, false, e
		}
		var generation int64
		var cursor int
		var active bool
		var raw []byte
		e = tx.QueryRowContext(ctx, `SELECT generation,cursor,active,frozen FROM lake_admission.cleanup_plans WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scopeKey(r.Collection)).Scan(&generation, &cursor, &active, &raw)
		if errors.Is(e, sql.ErrNoRows) || e == nil && generation < r.Generation && !active {
			return j, retentionWalk{}, -1, false, nil
		}
		if e != nil {
			return j, retentionWalk{}, 0, false, e
		}
		if generation != r.Generation || !active {
			return j, retentionWalk{}, 0, false, ErrConflict
		}
		var w retentionWalk
		if len(raw) > 4<<20 || json.Unmarshal(raw, &w) != nil || cursor != w.Cursor || !w.validProgress() {
			return j, w, 0, false, ErrEvidence
		}
		if generation != r.Generation || !active || w.Job.Collection != r.Collection || w.Job.Selection.Generation != r.Generation || w.Job.RequireObjects != objects || !slices.Equal(w.Job.Selection.ExpireSnapshots, ids) || !reflect.DeepEqual(w.Job.Protected, r.Protected) {
			return j, w, 0, false, ErrConflict
		}
		return j, w, cursor, false, nil
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, false, err
	}
	j, w, previous, done, err := read(tx)
	_ = tx.Rollback()
	if err != nil || done {
		return j, done, err
	}
	name, err := tableName(r.Collection)
	if err != nil {
		return out, false, err
	}
	base, err := load(ctx, name)
	if err != nil || !validSnapshot(base) || base.SnapshotID <= 0 {
		return out, false, errors.Join(ErrEvidence, err)
	}
	if previous >= 0 && !sameRetentionBase(base, w.Job.Selection.Base) {
		return out, false, ErrConflict
	}
	db, err := a.store.open(ctx)
	if err != nil {
		return out, false, err
	}
	var added, removed []string
	// Phase-specific memoization: a candidate manifest must be scanned again in
	// the retained phase. Completed markers and their path deltas commit together.
	type manifestMark struct {
		retentionManifest
		Candidate bool
	}
	marks := map[manifestMark]bool{}
	seen := func(m retentionManifest, candidate bool) (bool, error) {
		if marks[manifestMark{m, candidate}] {
			return true, nil
		}
		var p string
		var size int64
		e := a.control.QueryRowContext(ctx, `SELECT path,bytes FROM lake_admission.cleanup_manifests WHERE namespace=$1 AND scope=$2 AND generation=$3 AND candidate=$4 AND path_hash=$5`, a.namespace, scopeKey(r.Collection), r.Generation, candidate, hashString(m.Path)).Scan(&p, &size)
		if errors.Is(e, sql.ErrNoRows) {
			return false, nil
		}
		if e != nil {
			return false, e
		}
		if p != m.Path || size != m.Bytes {
			return false, ErrEvidence
		}
		return true, nil
	}
	mark := func(m retentionManifest, candidate bool) { marks[manifestMark{m, candidate}] = true }
	if previous < 0 {
		w, err = newRetentionWalk(ctx, db, r, base, ids, objects)
	} else {
		entries, metadata := 0, maxRetentionMetadataBytes
		for scanned := 0; scanned < cleanupPlanPagesPerTurn && !w.complete(); scanned++ {
			if w.Version == 2 {
				var paths []string
				var candidate bool
				paths, candidate, err = w.manifestPage(ctx, db, &entries, &metadata, seen, mark)
				if err == nil {
					if candidate {
						added = append(added, paths...)
					} else {
						removed = append(removed, paths...)
					}
					// Checkpoint the complete candidate phase before subtracting
					// retained references. No deletion authority exists yet.
					if candidate && w.ScanCursor == w.CandidateScans {
						break
					}
				}
			} else {
				err = w.advance(ctx, db, &entries, &metadata)
			}
			if errors.Is(err, ErrQueryBudget) && w.Cursor > previous {
				err = nil
				break
			}
			if err != nil {
				break
			}
		}
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return out, false, err
	}
	after, err := load(ctx, name)
	if err != nil || !sameRetentionBase(after, base) {
		return out, false, errors.Join(ErrConflict, err)
	}
	wire, _ := json.Marshal(w)
	if len(wire) > 4<<20 {
		return out, false, ErrQueryBudget
	}
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, false, err
	}
	defer tx.Rollback()
	existing, _, cursor, done, err := read(tx)
	if err != nil || done {
		return existing, done, err
	}
	if cursor != previous {
		return out, false, ErrConflict
	} // Another controller won this turn.
	if previous < 0 {
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_candidates WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(r.Collection)); err != nil {
			return out, false, err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_manifests WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(r.Collection)); err != nil {
			return out, false, err
		}
	}
	if w.Version == 2 {
		for m := range marks {
			res, e := tx.ExecContext(ctx, `INSERT INTO lake_admission.cleanup_manifests(namespace,scope,generation,candidate,path_hash,path,bytes) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(namespace,scope,generation,candidate,path_hash) DO UPDATE SET path=EXCLUDED.path WHERE cleanup_manifests.path=EXCLUDED.path AND cleanup_manifests.bytes=EXCLUDED.bytes`, a.namespace, scopeKey(r.Collection), r.Generation, m.Candidate, hashString(m.Path), m.Path, m.Bytes)
			if e != nil {
				return out, false, e
			}
			if n, e := res.RowsAffected(); e != nil || n != 1 {
				return out, false, errors.Join(ErrEvidence, e)
			}
		}
		if len(added) > 0 {
			data, n := cleanupPathRows(added)
			var res sql.Result
			if res, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.cleanup_candidates(namespace,scope,generation,path_hash,path) SELECT $1,$2,$3,path_hash,path FROM jsonb_to_recordset($4::jsonb) AS p(path_hash text,path text) ON CONFLICT(namespace,scope,generation,path_hash) DO UPDATE SET path=EXCLUDED.path WHERE cleanup_candidates.path=EXCLUDED.path`, a.namespace, scopeKey(r.Collection), r.Generation, string(data)); err != nil {
				return out, false, err
			}
			if got, e := res.RowsAffected(); e != nil || got != int64(n) {
				return out, false, errors.Join(ErrEvidence, e)
			}
		}
		if len(removed) > 0 {
			data, _ := cleanupPathRows(removed)
			if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_candidates c USING jsonb_to_recordset($4::jsonb) AS p(path_hash text,path text) WHERE c.namespace=$1 AND c.scope=$2 AND c.generation=$3 AND c.path_hash=p.path_hash AND c.path=p.path`, a.namespace, scopeKey(r.Collection), r.Generation, string(data)); err != nil {
				return out, false, err
			}
		}
	}
	if w.complete() {
		var sel RetentionSelection
		var e error
		if w.Version == 2 {
			sel = w.Job.Selection
			sel.Reachability = "manifest-pages-v1"
			sel.RetainedFiles = -1
			sel.CandidateFiles = []string{}
			limit := maxRetentionEntries
			if objects {
				limit = 256
			}
			rows, e := tx.QueryContext(ctx, `SELECT path FROM lake_admission.cleanup_candidates WHERE namespace=$1 AND scope=$2 AND generation=$3 ORDER BY path COLLATE "C" LIMIT $4`, a.namespace, scopeKey(r.Collection), r.Generation, limit+1)
			if e != nil {
				return out, false, e
			}
			for rows.Next() {
				var p string
				if e = rows.Scan(&p); e != nil {
					rows.Close()
					return out, false, e
				}
				sel.CandidateFiles = append(sel.CandidateFiles, p)
			}
			if e = errors.Join(rows.Err(), rows.Close()); e != nil {
				return out, false, e
			}
			if len(sel.CandidateFiles) > limit {
				return out, false, ErrQueryBudget
			}
			sel.Digest = retentionDigest(sel, w.Job.Protected)
		} else {
			sel, e = w.selection()
		}
		if e != nil {
			return out, false, e
		}
		if objects && len(sel.CandidateFiles) > 256 {
			return out, false, ErrQueryBudget
		}
		j = w.Job
		j.Selection = sel
		jobWire, _ := json.Marshal(j)
		if len(jobWire) > 4<<20 {
			return out, false, ErrQueryBudget
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.cleanup_jobs(namespace,scope,generation,state,frozen,objects_required) VALUES($1,$2,$3,'prepared',$4,$5) ON CONFLICT(namespace,scope) DO UPDATE SET generation=EXCLUDED.generation,state=EXCLUDED.state,frozen=EXCLUDED.frozen,objects_ready=false,objects_required=EXCLUDED.objects_required,automatic=false,deleted_objects=0 WHERE cleanup_jobs.state IN ('cancelled','settled') AND cleanup_jobs.generation<EXCLUDED.generation`, a.namespace, scopeKey(r.Collection), r.Generation, jobWire, objects)
		if err != nil {
			return out, false, err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_candidates WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation); err != nil {
			return out, false, err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.cleanup_manifests WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation); err != nil {
			return out, false, err
		}
		// Drop the intermediate closure atomically; keep only a generation fence.
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_plans SET active=false,frozen=$4,cursor=0 WHERE namespace=$1 AND scope=$2 AND generation=$3`, a.namespace, scopeKey(r.Collection), r.Generation, []byte(`{}`))
		if err != nil {
			return out, false, err
		}
		if err = tx.Commit(); err != nil {
			return out, false, err
		}
		j.State = "prepared"
		return j, true, nil
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.cleanup_plans(namespace,scope,generation,cursor,active,frozen) VALUES($1,$2,$3,$4,true,$5) ON CONFLICT(namespace,scope) DO UPDATE SET generation=EXCLUDED.generation,cursor=EXCLUDED.cursor,active=true,frozen=EXCLUDED.frozen`, a.namespace, scopeKey(r.Collection), r.Generation, w.Cursor, wire)
	if err != nil {
		return out, false, err
	}
	return out, false, tx.Commit()
}

// Hash keys keep long canonical paths out of B-tree keys. Exact path comparison
// on insertion/removal makes a collision an explicit refusal, not lost evidence.
func cleanupPathRows(paths []string) ([]byte, int) {
	seen := map[string]bool{}
	var rows []struct {
		Hash string `json:"path_hash"`
		Path string `json:"path"`
	}
	for _, p := range paths {
		if !seen[p] {
			seen[p] = true
			rows = append(rows, struct {
				Hash string `json:"path_hash"`
				Path string `json:"path"`
			}{hashString(p), p})
		}
	}
	data, _ := json.Marshal(rows)
	return data, len(rows)
}

// RunCleanupPlanning automatically resumes requested proofs, one bounded batch in one
// collection per turn. It does not choose an age policy or create reservations.
func (a *Admission) RunCleanupPlanning(ctx context.Context, load LoadTableSnapshot, interval time.Duration, observe func(error)) error {
	if load == nil || interval < time.Millisecond || interval > time.Minute {
		return ErrEvidence
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var scope string
		var raw []byte
		poll, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := a.control.QueryRowContext(poll, `SELECT scope,frozen FROM lake_admission.cleanup_plans WHERE namespace=$1 AND scope>$2 AND active ORDER BY scope LIMIT 1`, a.namespace, cursor).Scan(&scope, &raw)
		cancel()
		if errors.Is(err, sql.ErrNoRows) {
			cursor = ""
			err = nil
		} else if err == nil {
			cursor = scope
			var w retentionWalk
			if len(raw) > 4<<20 || json.Unmarshal(raw, &w) != nil || scopeKey(w.Job.Collection) != scope {
				err = ErrEvidence
			} else {
				r := RetentionReservation{Collection: w.Job.Collection, Generation: w.Job.Selection.Generation, Protected: w.Job.Protected, ProtectMutations: true, namespace: a.namespace}
				_, _, err = a.CleanupPlanStep(ctx, r, load, w.Job.Selection.ExpireSnapshots, CleanupOptions{VersionedObjects: w.Job.RequireObjects})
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
