package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const trinoSummaryQueueDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_queue_profiles (
 namespace TEXT PRIMARY KEY, binding TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_queue_attempts (
 namespace TEXT NOT NULL, tenant TEXT NOT NULL, requested BIGINT NOT NULL CHECK(requested>0),
 request TEXT NOT NULL, PRIMARY KEY(namespace,tenant)
);`

// Activation is durable and namespace-wide. Old automatic publishers cannot
// claim after activation; a live old lease prevents activation. There is no
// automatic rollback to the old engine after an outage or configuration typo.
func (h *TrinoSummaryHost) activateQueue(ctx context.Context) error {
	a := h.c.Admission
	wire, _ := json.Marshal([]any{h.c.Catalog, h.c.Schema, h.c.ControlCatalog, h.c.TablesURL, h.c.PageSize})
	binding := hashString(string(wire))
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "count-publisher/"+a.namespace); err != nil {
		return err
	}
	var existing string
	err = tx.QueryRowContext(ctx, `SELECT binding FROM lake_admission.trino_summary_queue_profiles WHERE namespace=$1`, a.namespace).Scan(&existing)
	if err == nil {
		if existing != binding {
			return ErrConflict
		}
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var busy bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.count_summary_projection_work WHERE namespace=$1 AND lease_until>clock_timestamp())`, a.namespace).Scan(&busy); err != nil {
		return err
	}
	if busy {
		return ErrConflict
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_queue_profiles(namespace,binding) VALUES($1,$2)`, a.namespace, binding); err != nil {
		return err
	}
	return tx.Commit()
}

// CheckLegacyCountSummaryPublisher makes conflicting startup visible instead of
// silently running an idle legacy worker. Claim-time checking closes the race.
func (a *Admission) CheckLegacyCountSummaryPublisher(ctx context.Context) error {
	var enabled bool
	if err := a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.trino_summary_queue_profiles WHERE namespace=$1)`, a.namespace).Scan(&enabled); err != nil {
		return err
	}
	if enabled {
		return ErrConflict
	}
	return nil
}

// RunEnrollmentNext advances one dirty tenant. A durable request is saved BEFORE
// Begin: a crash on either side of Begin reuses exactly the same admission. Queue
// leases cover only short control turns, never the lifetime of engine execution.
func (h *TrinoSummaryHost) RunEnrollmentNext(ctx context.Context) (worked bool, err error) {
	if h == nil || !h.c.AutomaticEnrollment {
		return false, ErrEvidence
	}
	// Control IO has no long-running engine work. Bound its deadline below its
	// lease and avoid the legacy builder's five-minute crash-recovery delay.
	lease := max(5*time.Second, h.c.Lease)
	ctx, cancel := context.WithTimeout(ctx, min(30*time.Second, lease/2))
	defer cancel()
	a := h.c.Admission
	w, ok, err := a.claimCountSummaryProjectionWorkLease(ctx, true, lease, 0)
	if err != nil || !ok {
		return false, err
	}
	finished := false
	defer func() {
		if finished {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		delay := h.c.IdleDelay
		if err != nil {
			delay = h.c.ErrorDelay
		}
		err = errors.Join(err, a.releaseCountSummaryProjectionWork(cleanup, w, delay))
	}()
	request := fmt.Sprintf("queue/%d/%d", w.Requested, w.Attempt)
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_queue_attempts(namespace,tenant,requested,request)
 SELECT namespace,tenant,$4,$5 FROM lake_admission.count_summary_projection_work
 WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()
 ON CONFLICT DO NOTHING`, a.namespace, w.Tenant, w.Attempt, w.Requested, request)
	if err != nil {
		return true, err
	}
	var requested int64
	if err = a.control.QueryRowContext(ctx, `SELECT requested,request FROM lake_admission.trino_summary_queue_attempts WHERE namespace=$1 AND tenant=$2`, a.namespace, w.Tenant).Scan(&requested, &request); err != nil {
		return true, err
	}
	s, err := a.BeginTrinoSummaryAdmission(ctx, w.Tenant, h.c.Catalog, h.c.Schema, request)
	if err != nil {
		return true, err
	}
	var done bool
	if err = a.control.QueryRowContext(ctx, `SELECT host_done FROM lake_admission.trino_summary_admissions WHERE namespace=$1 AND id=$2`, a.namespace, s.ID).Scan(&done); err != nil {
		return true, err
	}
	if s.State != "published" && !(done && (s.State == "abandoned" || s.State == "retired")) {
		return true, nil
	}
	// Publication is authoritative even if its post-publication hold cleanup is
	// unfinished. Abandoned/retired work is retried, never acknowledged as success.
	ack := s.State == "published"
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return true, err
	}
	defer tx.Rollback()
	if s.Expected == 0 && s.State == "abandoned" {
		// Nothing to summarize. This is NOT an empty published result. Recheck
		// the frozen epoch before acknowledging the no-op request.
		epoch, e := a.countSourceEpoch(ctx, tx, s.Tenant, "FOR SHARE")
		if e != nil {
			return true, e
		}
		ack = epoch == s.SourceEpoch
	}
	completed := int64(0)
	if ack {
		completed = requested
	}
	r, e := tx.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work
 SET completed=GREATEST(completed,$4),lease_until='-infinity',ready_at=clock_timestamp()+$5*interval '1 millisecond'
 WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp() AND requested>completed`, a.namespace, w.Tenant, w.Attempt, completed, h.c.IdleDelay.Milliseconds())
	if err = trinoCleanupAffected(r, e); err != nil {
		return true, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.trino_summary_queue_attempts WHERE namespace=$1 AND tenant=$2 AND request=$3`, a.namespace, w.Tenant, request); err != nil {
		return true, err
	}
	err = tx.Commit()
	finished = err == nil
	return true, err
}
