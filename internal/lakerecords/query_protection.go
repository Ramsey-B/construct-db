package lakerecords

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Read coordination, optionally combined with mutation_protection.go. Physical
// deletion remains disabled: object reachability and late destructive-worker
// fencing are separate requirements before releasing a cleanup reservation.
const queryProtectionDDL = `CREATE TABLE IF NOT EXISTS lake_admission.query_scopes (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, tenant TEXT NOT NULL, collection TEXT NOT NULL,
 generation BIGINT NOT NULL DEFAULT 0 CHECK(generation>=0), reserved BOOLEAN NOT NULL DEFAULT false,
 protected JSONB NOT NULL DEFAULT '[]', PRIMARY KEY(namespace,scope)
);
CREATE TABLE IF NOT EXISTS lake_admission.query_pins (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, token TEXT NOT NULL,
 until_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '60 seconds',
 snapshot JSONB, PRIMARY KEY(namespace,scope,token),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.query_scopes(namespace,scope)
);
ALTER TABLE lake_admission.query_pins ADD COLUMN IF NOT EXISTS artifact_location TEXT;
ALTER TABLE lake_admission.query_pins ADD COLUMN IF NOT EXISTS cursor_snapshot_id BIGINT;
CREATE TABLE IF NOT EXISTS lake_admission.query_uses (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, token TEXT NOT NULL, execution TEXT NOT NULL,
 PRIMARY KEY(namespace,scope,token,execution),
 FOREIGN KEY(namespace,scope,token) REFERENCES lake_admission.query_pins(namespace,scope,token)
);
CREATE INDEX IF NOT EXISTS lake_query_pin_token ON lake_admission.query_pins(namespace,token);
CREATE INDEX IF NOT EXISTS lake_query_use_token ON lake_admission.query_uses(namespace,token,execution);
CREATE TABLE IF NOT EXISTS lake_admission.query_owners (
 namespace TEXT NOT NULL, owner TEXT NOT NULL, PRIMARY KEY(namespace,owner)
);
ALTER TABLE lake_admission.query_uses ADD COLUMN IF NOT EXISTS owner TEXT;
CREATE INDEX IF NOT EXISTS lake_query_use_owner ON lake_admission.query_uses(namespace,owner);
ALTER TABLE lake_admission.query_owners ADD COLUMN IF NOT EXISTS guard JSONB;
CREATE INDEX IF NOT EXISTS lake_query_guard_owner ON lake_admission.query_owners(namespace,(guard->>'domain'),owner) WHERE guard IS NOT NULL;`

const MaxProtectedCuts = 256 // Per collection, not corpus size.
const maxCutExecutions = 16

func protectionToken() (string, error) {
	var b [24]byte
	_, err := rand.Read(b[:])
	return hex.EncodeToString(b[:]), err
}

func cutCollections(c QueryCut) []jsonprofile.Collection {
	var out []jsonprofile.Collection
	for name := range c.tables {
		out = append(out, jsonprofile.Collection{TenantID: c.tenant, CollectionID: name})
	}
	sort.Slice(out, func(i, j int) bool { return scopeKey(out[i]) < scopeKey(out[j]) })
	return out
}

func (a *Admission) lockQueryScope(ctx context.Context, tx *sql.Tx, c jsonprofile.Collection) (int64, bool, error) {
	scope := scopeKey(c)
	_, err := tx.ExecContext(ctx, `INSERT INTO lake_admission.query_scopes(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, a.namespace, scope, c.TenantID, c.CollectionID)
	if err != nil {
		return 0, false, err
	}
	var tenant, collection string
	var generation int64
	var reserved bool
	err = tx.QueryRowContext(ctx, `SELECT tenant,collection,generation,reserved FROM lake_admission.query_scopes WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&tenant, &collection, &generation, &reserved)
	if err == nil && (tenant != c.TenantID || collection != c.CollectionID) {
		err = ErrEvidence
	}
	return generation, reserved, err
}

// Row locks serialize start-of-execution with retirement. Expired captures can
// be removed: they have not opened a payload read, and finalization must fail.
// Execution registrations never expire on a timer; only confirmed read completion
// removes them. A crashed/unreachable reader therefore fails closed.
func (a *Admission) pruneQueryPins(ctx context.Context, tx *sql.Tx, scope string) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM lake_admission.query_pins p WHERE p.namespace=$1 AND p.scope=$2 AND p.until_at<=clock_timestamp()
 AND NOT EXISTS(SELECT 1 FROM lake_admission.query_uses u WHERE u.namespace=p.namespace AND u.scope=p.scope AND u.token=p.token)`, a.namespace, scope)
	return err
}

func (r *QueryReader) registerCut(ctx context.Context, c *QueryCut, parents map[string]*QueryCut) error {
	defer queryPhase(ctx, "capture_register", -1)()
	id, err := protectionToken()
	if err != nil {
		return err
	}
	a := r.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, col := range cutCollections(*c) {
		_, reserved, e := a.lockQueryScope(ctx, tx, col)
		if e != nil {
			return e
		}
		if reserved {
			return ErrBackpressure
		}
		scope := scopeKey(col)
		if parents != nil {
			// Check the exact live pin under the reclamation lock, then insert
			// its successor in this transaction. Never resurrect an expired cut.
			parent := parents[col.CollectionID]
			if parent == nil || parent.reader != r || parent.tenant != c.tenant || parent.pin == "" {
				return ErrQueryCut
			}
			snapshot, ok := parent.tables[col.CollectionID]
			if !ok {
				return ErrQueryCut
			}
			if e = a.lockLiveQueryPin(ctx, tx, *parent, col, scope); e != nil {
				return e
			}
			c.tables[col.CollectionID] = snapshot
		}
		if e = a.pruneQueryPins(ctx, tx, scope); e != nil {
			return e
		}
		var n int
		if e = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&n); e != nil {
			return e
		}
		if n >= MaxProtectedCuts {
			return ErrBackpressure
		}
		if _, e = tx.ExecContext(ctx, `INSERT INTO lake_admission.query_pins(namespace,scope,token) VALUES($1,$2,$3)`, a.namespace, scope, id); e != nil {
			return e
		}
	}
	// Preserve the token even on an unknown commit; failed capture can safely
	// retire its registration because no payload read has started.
	c.pin = id
	return tx.Commit()
}

func (r *QueryReader) finalizeCut(ctx context.Context, c QueryCut) error {
	defer queryPhase(ctx, "capture_finalize", -1)()
	tx, err := r.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, col := range cutCollections(c) {
		if _, _, e := r.admission.lockQueryScope(ctx, tx, col); e != nil {
			return e
		}
		if e := r.admission.checkProjectionPublication(ctx, tx, scopeKey(col), c.tables[col.CollectionID]); e != nil {
			return e
		}
		wire, _ := json.Marshal(c.tables[col.CollectionID])
		location := nullableCutArtifactLocation(c, col.CollectionID)
		res, e := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET snapshot=$4::jsonb,artifact_location=$5 WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot IS NULL AND until_at>clock_timestamp()`, r.admission.namespace, scopeKey(col), c.pin, string(wire), location)
		if e != nil {
			return e
		}
		if n, e := res.RowsAffected(); e != nil || n != 1 {
			return errors.Join(ErrQueryCut, e)
		}
	}
	return tx.Commit()
}

func (r *QueryReader) beginCutExecution(ctx context.Context, c QueryCut) (string, error) {
	if !r.protectCuts {
		return "", nil
	}
	if c.pin == "" {
		return "", ErrQueryCut
	}
	id, err := protectionToken()
	if err != nil {
		return "", err
	}
	a := r.admission
	if err = r.prepareQueryOwner(ctx); err != nil {
		return "", err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	// Retirement takes the exclusive owner row lock before removing uses. A
	// delayed registration must observe a live owner before it can reach a pin.
	var owner string
	var guard []byte
	if err = tx.QueryRowContext(ctx, `SELECT owner,guard FROM lake_admission.query_owners WHERE namespace=$1 AND owner=$2 FOR SHARE`, a.namespace, r.owner.id).Scan(&owner, &guard); err != nil {
		return "", errors.Join(ErrQueryCut, err)
	}
	if !r.owner.matchesGuard(guard) {
		return "", ErrQueryCut
	}
	if c.refresh != nil {
		// Completion/abandonment take the exclusive work lock before the scope
		// lock. No registration may start under an expired or superseded claim.
		w := *c.refresh
		var token string
		err = tx.QueryRowContext(ctx, `SELECT job_pin FROM lake_admission.schema_work
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_version=$4 AND lease_until>clock_timestamp()
FOR SHARE`, a.namespace, scopeKey(w.Collection), w.Attempt, w.Version).Scan(&token)
		if err != nil || token != c.pin {
			return "", errors.Join(ErrQueryCut, err)
		}
	}
	if c.projectionWork != nil {
		w := *c.projectionWork
		var token string
		err = tx.QueryRowContext(ctx, `SELECT job_pin FROM lake_admission.projection_artifact_work
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_version=$4 AND lease_until>clock_timestamp()
FOR SHARE`, a.namespace, w.Scope, w.Attempt, w.Version).Scan(&token)
		if err != nil || token != c.pin {
			return "", errors.Join(ErrQueryCut, err)
		}
	}
	for _, col := range cutCollections(c) {
		// Share the short scope lock with pruning/reservation. A DELETE using a
		// statement snapshot must not miss a newly inserted execution after it
		// waits on a pin row. This never holds a lock during engine/bucket work.
		if _, _, err = a.lockQueryScope(ctx, tx, col); err != nil {
			return "", err
		}
		scope := scopeKey(col)
		if err = a.lockLiveQueryPin(ctx, tx, c, col, scope); err != nil {
			return "", err
		}
		if err = a.checkProjectionPublication(ctx, tx, scope, c.tables[col.CollectionID]); err != nil {
			return "", err
		}
		var n int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_uses WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scope, c.pin).Scan(&n); err != nil {
			return "", err
		}
		if n >= maxCutExecutions {
			return "", ErrBackpressure
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.query_uses(namespace,scope,token,execution,owner) VALUES($1,$2,$3,$4,$5)`, a.namespace, scope, c.pin, id, r.owner.id); err != nil {
			return "", err
		}
	}
	if err = tx.Commit(); err != nil {
		return "", err
	} // Unknown registrations remain protective.
	return id, nil
}

func cutArtifactLocation(c QueryCut, collection string) string {
	// Preserve the original NULL location even after late adoption. Saved
	// cursors protect all publications of that snapshot. Execution still
	// checks the exact publication under the scope lock before reading.
	if location := c.artifactLocations[collection]; c.restoredCursor || location != "" {
		return location
	}
	if artifact := c.tables[collection].projectionArtifact; artifact != nil {
		return artifact.Location
	}
	return ""
}

func nullableCutArtifactLocation(c QueryCut, collection string) any {
	if location := cutArtifactLocation(c, collection); location != "" {
		return location
	}
	return nil
}

func (r *QueryReader) finishCutExecution(c QueryCut, id string) error {
	if id == "" {
		return nil
	}
	// Called only after engine queries/rows have returned, even on cancellation.
	// A lost cleanup response may retain protection; deletion by exact ID is
	// idempotent and never decrements another execution's protection.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := r.admission.control.ExecContext(ctx, `DELETE FROM lake_admission.query_uses WHERE namespace=$1 AND token=$2 AND execution=$3 AND owner=$4`, r.admission.namespace, c.pin, id, r.owner.id)
	return err
}

// ReleaseCut prevents subsequent executions but preserves any in-flight read.
// Copies of the same cut share the durable token. Reader.Close drains execution
// ownership; cut pins remain until ReleaseCut or their fixed deadline (normally
// one minute; retained record cursors transactionally extend it to five minutes).
// Job-owned schema pins are released only by the fenced refresh lifecycle.
func (r *QueryReader) ReleaseCut(ctx context.Context, c QueryCut) error {
	if c.refresh != nil {
		return ErrQueryCut // Only the fenced job lifecycle may release this pin.
	}
	if c.reader != r {
		return ErrQueryCut
	}
	if !r.protectCuts {
		return ErrQueryCut
	}
	if c.pin == "" {
		return ErrQueryCut
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	a := r.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Same scope/pin lock order as execution acquisition. A single multi-row
	// UPDATE has no guaranteed lock order and can deadlock with a vector reader.
	for _, col := range cutCollections(c) {
		if _, _, err = a.lockQueryScope(ctx, tx, col); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scopeKey(col), c.pin); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RetentionReservation freezes read exclusions and optionally pauses mutators.
// It does NOT authorize any object deletion. Generation-CAS protects this control
// slot, not late bucket workers; do not release it until their completion is proven.
type RetentionReservation struct {
	Collection       jsonprofile.Collection
	Generation       int64
	Protected        []TableSnapshot
	ProtectMutations bool
	namespace        string
}

// RetentionOptions enables a collection-local publication/maintenance pause.
// Pending admission/retries continue; no cleanup permission or deadline eviction.
type RetentionOptions struct{ ProtectMutations bool }

// ReserveRetention refuses live unfinished captures. New captures are then
// blocked, while already-protected cuts remain executable. No SQL lock spans
// catalog or bucket I/O. Unknown outcomes retain the same generation/exclusions.
func (a *Admission) ReserveRetention(ctx context.Context, c jsonprofile.Collection, expected int64, options ...RetentionOptions) (RetentionReservation, error) {
	return a.reserveRetention(ctx, c, expected, nil, options...)
}

// attach runs under the collection and query locks. Automatic work must
// commit its recoverable job with the reservation, never in a later turn.
func (a *Admission) reserveRetention(ctx context.Context, c jsonprofile.Collection, expected int64, attach func(*sql.Tx, RetentionReservation) error, options ...RetentionOptions) (RetentionReservation, error) {
	var out RetentionReservation
	if c.Validate() != nil || expected < 0 || expected == int64(^uint64(0)>>1) || len(options) > 1 {
		return out, ErrEvidence
	}
	if len(options) == 1 {
		out.ProtectMutations = options[0].ProtectMutations
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var mutationGeneration sql.NullInt64
	if out.ProtectMutations {
		mutationGeneration, err = a.lockMutationRetention(ctx, tx, c)
		if err != nil {
			return out, err
		}
	}
	generation, reserved, err := a.lockQueryScope(ctx, tx, c)
	if err != nil {
		return out, err
	}
	scope := scopeKey(c)
	out.Collection = c
	out.namespace = a.namespace
	if attach == nil && reserved && generation == expected+1 {
		var wire []byte
		var mutations bool
		if err = tx.QueryRowContext(ctx, `SELECT protected,protect_mutations FROM lake_admission.query_scopes WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&wire, &mutations); err != nil {
			return out, err
		}
		if mutations != out.ProtectMutations {
			return out, ErrConflict
		}
		if mutations && (!mutationGeneration.Valid || mutationGeneration.Int64 != generation) {
			return out, ErrEvidence
		}
		out.Generation = generation
		if err = json.Unmarshal(wire, &out.Protected); err != nil {
			return out, err
		}
		if out.Protected == nil || len(out.Protected) > MaxProtectedCuts {
			return out, ErrEvidence
		}
		for _, s := range out.Protected {
			if !validSnapshot(s) {
				return out, ErrEvidence
			}
		}
		return out, tx.Commit()
	}
	if reserved || generation != expected {
		return out, ErrConflict
	}
	if out.ProtectMutations {
		if mutationGeneration.Valid {
			return out, ErrEvidence
		}
		if err = a.reserveMutationRetention(ctx, tx, c, generation+1); err != nil {
			return out, err
		}
	}
	if err = a.pruneQueryPins(ctx, tx, scope); err != nil {
		return out, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT snapshot FROM lake_admission.query_pins WHERE namespace=$1 AND scope=$2 ORDER BY token FOR UPDATE`, a.namespace, scope)
	if err != nil {
		return out, err
	}
	seen := map[string]bool{}
	for rows.Next() {
		var wire []byte
		if err = rows.Scan(&wire); err != nil {
			break
		}
		if len(wire) == 0 {
			err = ErrBackpressure
			break
		}
		var s TableSnapshot
		if e := json.Unmarshal(wire, &s); e != nil || !validSnapshot(s) {
			err = ErrEvidence
			break
		}
		if !seen[string(wire)] {
			seen[string(wire)] = true
			out.Protected = append(out.Protected, s)
		}
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return out, err
	}
	if len(out.Protected) == 0 {
		out.Protected = []TableSnapshot{}
	}
	out.Generation = generation + 1
	wire, _ := json.Marshal(out.Protected)
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.query_scopes SET generation=$3,reserved=true,protected=$4::jsonb,protect_mutations=$5 WHERE namespace=$1 AND scope=$2`, a.namespace, scope, out.Generation, string(wire), out.ProtectMutations)
	if err != nil {
		return out, err
	}
	if attach != nil {
		if err = attach(tx, out); err != nil {
			return out, err
		}
	}
	return out, tx.Commit()
}

// ReleaseRetention reopens capture and any reserved publication gate atomically.
// Metadata expiration and all reservation-bound inspection/mutation attempts
// must finish first; a timeout is not proof. Frozen-version reclamation starts
// after release and does not depend on keeping this publication pause.
func (a *Admission) ReleaseRetention(ctx context.Context, reservation RetentionReservation) error {
	if reservation.namespace != a.namespace || reservation.Collection.Validate() != nil || reservation.Generation <= 0 {
		return ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	mutationHeld := !reservation.ProtectMutations
	if reservation.ProtectMutations {
		generation, e := a.lockMutationRetention(ctx, tx, reservation.Collection)
		if e != nil {
			return e
		}
		if generation.Valid && generation.Int64 != reservation.Generation {
			return ErrConflict
		}
		mutationHeld = generation.Valid
		if mutationHeld {
			var unresolved bool
			if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.cleanup_jobs WHERE namespace=$1 AND scope=$2 AND state NOT IN ('expired','retained','deleting','settled','cancelled'))`, a.namespace, scopeKey(reservation.Collection)).Scan(&unresolved); e != nil {
				return e
			}
			if unresolved {
				return ErrBackpressure
			}
			if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.cleanup_plans WHERE namespace=$1 AND scope=$2 AND active)`, a.namespace, scopeKey(reservation.Collection)).Scan(&unresolved); e != nil {
				return e
			}
			if unresolved {
				return ErrBackpressure
			}
			var active bool
			if e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.mutation_uses WHERE namespace=$1 AND scope=$2)`, a.namespace, scopeKey(reservation.Collection)).Scan(&active); e != nil {
				return e
			}
			if active {
				return ErrBackpressure
			}
		}
	}
	wire, _ := json.Marshal(reservation.Protected)
	// A missing mutation gate is only valid for an already-released reservation
	// (lost successful reply), never for a still-reserved read scope.
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_scopes SET reserved=false WHERE namespace=$1 AND scope=$2 AND generation=$3 AND protected=$4::jsonb AND protect_mutations=$5 AND (NOT reserved OR $6)`, a.namespace, scopeKey(reservation.Collection), reservation.Generation, string(wire), reservation.ProtectMutations, mutationHeld)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return errors.Join(ErrConflict, e)
	}
	if reservation.ProtectMutations {
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.cleanup_jobs SET state='retained' WHERE namespace=$1 AND scope=$2 AND generation=$3 AND state='expired'`, a.namespace, scopeKey(reservation.Collection), reservation.Generation)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE lake_admission.collections SET retention_generation=NULL,ready_at=clock_timestamp() WHERE namespace=$1 AND scope=$2 AND retention_generation=$3`, a.namespace, scopeKey(reservation.Collection), reservation.Generation)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Caller holds the collection scope lock, shared with reclamation.
func (a *Admission) lockLiveQueryPin(ctx context.Context, tx *sql.Tx, c QueryCut, col jsonprofile.Collection, scope string) error {
	wire, _ := json.Marshal(c.tables[col.CollectionID])
	location := nullableCutArtifactLocation(c, col.CollectionID)
	var token string
	err := tx.QueryRowContext(ctx, `SELECT token FROM lake_admission.query_pins WHERE namespace=$1 AND scope=$2 AND token=$3 AND snapshot=$4::jsonb AND artifact_location IS NOT DISTINCT FROM $5 AND until_at>clock_timestamp() FOR UPDATE`, a.namespace, scope, c.pin, string(wire), location).Scan(&token)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrQueryCut
	}
	return err
}
