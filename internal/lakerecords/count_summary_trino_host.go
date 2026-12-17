package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"jsonstorage/internal/execution/trino"
)

const trinoSummaryHostDDL = `
ALTER TABLE lake_admission.trino_summary_admissions
 ADD COLUMN IF NOT EXISTS host_fence BIGINT NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS host_lease_until TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
 ADD COLUMN IF NOT EXISTS host_ready_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 ADD COLUMN IF NOT EXISTS host_done BOOLEAN NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS scratch_done BOOLEAN NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS trino_summary_host_pending
 ON lake_admission.trino_summary_admissions(namespace,catalog_name,schema_name,host_ready_at,id)
 WHERE NOT host_done;
CREATE INDEX IF NOT EXISTS trino_summary_host_scratch_backfill
 ON lake_admission.trino_summary_admissions(namespace,catalog_name,schema_name,id)
 WHERE state='published' AND host_done AND NOT scratch_done;`

// TrinoSummaryHostConfig selects a single trusted catalog/schema profile. The
// host discovers admissions from control, never a caller-supplied source/job
// list. AutomaticEnrollment opts into the application's coalesced dirty queue.
// Ports/configuration and diagnostics must be concurrency-safe and immutable.
type TrinoSummaryHostConfig struct {
	Admission                                            *Admission
	Endpoint, Catalog, Schema, ControlCatalog, TablesURL string
	HTTP                                                 *http.Client
	PageSize, Workers                                    int
	Lease, TurnTimeout, IdleDelay, ErrorDelay            time.Duration
	OnError                                              func(error)
	AutomaticEnrollment                                  bool
}

type TrinoSummaryHost struct {
	c       TrinoSummaryHostConfig
	client  *trino.Client
	load    LoadTableSnapshot
	outputs trino.SummaryOutputCatalog
	running atomic.Bool
}

// Qualification is mandatory for this opt-in host, not a user-selectable bool.
// It does not change the application's execution default or start a goroutine.
func NewTrinoSummaryHost(ctx context.Context, c TrinoSummaryHostConfig) (*TrinoSummaryHost, error) {
	if c.Admission == nil || c.Admission.control == nil || !identifier.MatchString(c.Catalog) || !identifier.MatchString(c.Schema) || !identifier.MatchString(c.ControlCatalog) || c.HTTP == nil || c.PageSize < 1 || c.PageSize > 128 || c.Workers < 1 || c.Workers > 128 || c.Lease < time.Second || c.Lease > 10*time.Minute || c.TurnTimeout <= 0 || c.IdleDelay < time.Millisecond || c.ErrorDelay < c.IdleDelay || c.ErrorDelay > time.Minute || c.OnError == nil {
		return nil, ErrEvidence
	}
	// Validate namespace routing before any coordinator IO.
	if _, err := trino.RESTSummaryScopeRecovery(c.HTTP, c.TablesURL, trino.TableName{Catalog: c.Catalog, Schema: c.Schema, Table: "validation"}); err != nil {
		return nil, err
	}
	load, err := RESTSnapshotLoader(c.HTTP, c.TablesURL)
	if err != nil {
		return nil, err
	}
	outputs, err := trino.RESTSummaryOutputCatalog(c.HTTP, c.TablesURL)
	if err != nil {
		return nil, err
	}
	qualification, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	client, err := trino.NewQueuedClient(qualification, c.Endpoint)
	if err != nil {
		return nil, err
	}
	h := &TrinoSummaryHost{c: c, client: client, load: load, outputs: outputs}
	if c.AutomaticEnrollment {
		if err := h.activateQueue(ctx); err != nil {
			return nil, err
		}
	}
	return h, nil
}

type trinoHostClaim struct {
	ID    string
	Fence int64
}

func (h *TrinoSummaryHost) claim(ctx context.Context) (out trinoHostClaim, err error) {
	err = h.c.Admission.control.QueryRowContext(ctx, `WITH candidate AS MATERIALIZED (
 SELECT id FROM lake_admission.trino_summary_admissions
 WHERE namespace=$1 AND catalog_name=$2 AND schema_name=$3 AND NOT host_done
 AND host_ready_at<=statement_timestamp() AND host_lease_until<=statement_timestamp()
 ORDER BY host_ready_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
) UPDATE lake_admission.trino_summary_admissions a SET host_fence=host_fence+1,
 host_lease_until=clock_timestamp()+$4*interval '1 millisecond'
 FROM candidate c WHERE a.namespace=$1 AND a.id=c.id RETURNING a.id,a.host_fence`, h.c.Admission.namespace, h.c.Catalog, h.c.Schema, h.c.Lease.Milliseconds()).Scan(&out.ID, &out.Fence)
	return out, err
}

func (h *TrinoSummaryHost) renew(ctx context.Context, c trinoHostClaim) error {
	r, err := h.c.Admission.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions
 SET host_lease_until=clock_timestamp()+$4*interval '1 millisecond'
 WHERE namespace=$1 AND id=$2 AND host_fence=$3 AND NOT host_done AND host_lease_until>clock_timestamp()`, h.c.Admission.namespace, c.ID, c.Fence, h.c.Lease.Milliseconds())
	return trinoCleanupAffected(r, err)
}

func (h *TrinoSummaryHost) finish(ctx context.Context, c trinoHostClaim, done bool, delay time.Duration) error {
	r, err := h.c.Admission.control.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions
 SET host_done=$4,scratch_done=CASE WHEN state='published' AND $4 THEN true ELSE scratch_done END,
 host_lease_until='-infinity',host_ready_at=clock_timestamp()+$5*interval '1 millisecond'
 WHERE namespace=$1 AND id=$2 AND host_fence=$3 AND NOT host_done AND host_lease_until>clock_timestamp()`, h.c.Admission.namespace, c.ID, c.Fence, done, delay.Milliseconds())
	return trinoCleanupAffected(r, err)
}

// Heartbeat failure cancels the operation and joins its goroutine. Expiry is
// scheduling authority only: journals and terminal proof still own query safety.
func trinoHostHeartbeat(ctx context.Context, lease time.Duration, renew func(context.Context) error, run func(context.Context) error) error {
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	joined := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-work.Done():
				joined <- nil
				return
			case <-ticker.C:
				rctx, stop := context.WithTimeout(work, lease/3)
				err := renew(rctx)
				stop()
				if err != nil {
					// Successful work cancels the heartbeat too. A renewal
					// interrupted by that shutdown is not a failed lease.
					if work.Err() != nil {
						joined <- nil
						return
					}
					cancel()
					joined <- err
					return
				}
			}
		}
	}()
	err := run(work)
	cancel()
	return errors.Join(err, ctx.Err(), <-joined)
}

// RunNext discovers and advances one bounded lifecycle turn. A failure is
// durably delayed so a broken admission cannot starve healthy ones. Completion
// and source/output release still use their existing transactional gates.
func (h *TrinoSummaryHost) RunNext(ctx context.Context) (bool, error) {
	if h == nil {
		return false, ErrEvidence
	}
	claim, err := h.claim(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		// An upgraded host automatically revisits one previously completed
		// published generation. The partial index avoids whole-catalog polling;
		// no full backfill runs in startup/migration or under a long transaction.
		r, e := h.c.Admission.control.ExecContext(ctx, `WITH candidate AS MATERIALIZED (
 SELECT id FROM lake_admission.trino_summary_admissions
 WHERE namespace=$1 AND catalog_name=$2 AND schema_name=$3
 AND state='published' AND host_done AND NOT scratch_done
 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED
) UPDATE lake_admission.trino_summary_admissions a
 SET host_done=false,host_ready_at=clock_timestamp()
 FROM candidate c WHERE a.namespace=$1 AND a.id=c.id`, h.c.Admission.namespace, h.c.Catalog, h.c.Schema)
		if e != nil {
			return false, e
		}
		n, e := r.RowsAffected()
		return n != 0, e
	}
	if err != nil {
		return false, err
	}
	turn, cancel := context.WithTimeout(ctx, h.c.TurnTimeout)
	defer cancel()
	done := false
	err = trinoHostHeartbeat(turn, h.c.Lease, func(ctx context.Context) error { return h.renew(ctx, claim) }, func(ctx context.Context) error {
		var e error
		done, e = h.advance(ctx, claim)
		if errors.Is(e, trino.ErrSummaryUnknown) && ctx.Err() == nil {
			// Reconciliation already failed. Do not retry the old intent or
			// equate absence with safety. Fence the generation and let native
			// quiescence/qualified undispatched proof gate release and requeue.
			s, readErr := h.c.Admission.TrinoSummaryAdmission(ctx, claim.ID)
			if readErr == nil && s.State == "executing" {
				_, readErr = h.c.Admission.beginTrinoSummaryRetirement(ctx, claim.ID, &claim)
			}
			e = errors.Join(e, readErr)
		}
		return e
	})
	delay := time.Duration(0)
	if err != nil {
		done = false
		delay = h.c.ErrorDelay
	}
	cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	err = errors.Join(err, h.finish(cleanup, claim, done, delay))
	if err != nil {
		err = fmt.Errorf("Trino summary admission %s: %w", claim.ID, err)
	}
	return true, err
}

// Each lane has at most one operation in flight. Separate hosts use the same
// indexed claim queue. Cancellation joins every lane and heartbeat; no queue
// product, bulk file walker or custom distributed query scheduler is added.
func (h *TrinoSummaryHost) Run(ctx context.Context) error {
	if h == nil || !h.running.CompareAndSwap(false, true) {
		return ErrConflict
	}
	defer h.running.Store(false)
	var lanes sync.WaitGroup
	workers := h.c.Workers
	if h.c.AutomaticEnrollment {
		workers++
	}
	for n := 0; n < workers; n++ {
		step := h.RunNext
		if n == h.c.Workers {
			step = h.RunEnrollmentNext
		}
		lanes.Add(1)
		go func() {
			defer lanes.Done()
			for ctx.Err() == nil {
				turn, cancel := context.WithTimeout(ctx, h.c.TurnTimeout)
				worked, err := step(turn)
				cancel()
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					h.c.OnError(err)
				}
				if worked && err == nil {
					continue
				}
				delay := h.c.IdleDelay
				if err != nil && !worked {
					delay = h.c.ErrorDelay
				}
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		}()
	}
	lanes.Wait()
	return ctx.Err()
}

func (h *TrinoSummaryHost) job(ctx context.Context, id, binding string, run func(context.Context, *trino.SummaryJournal) error) error {
	j, err := trino.ClaimSummaryJob(ctx, h.c.Admission.control, h.c.Admission.namespace, id, binding, h.c.Lease)
	if err != nil {
		return err
	}
	err = trinoHostHeartbeat(ctx, h.c.Lease, func(ctx context.Context) error { return j.Renew(ctx, h.c.Lease) }, func(ctx context.Context) error { return run(ctx, j) })
	cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, j.Release(cleanup))
}
