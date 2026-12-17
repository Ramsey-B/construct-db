package backgroundwork

import (
	"context"
	"errors"
	"time"
)

const MaxClaimBatch = 8

// RelatedClaimer optionally leases a bounded continuation of the first claim's
// tenant/kind/group. Claims retain independent tokens, transitions and budgets.
// The first lease must still be live; unrelated tenant work must not be bypassed.
type RelatedClaimer interface {
	ClaimRelated(context.Context, Claim, time.Duration, int) ([]Claim, error)
}

// ClaimBatchHandler can share request-scoped setup across individually executed
// jobs. Scope creation must perform no I/O. The first step doing shared work pays
// its cost; no scope may survive this batch, its deadline, or its cleanup.
type ClaimBatchHandler interface {
	Handler
	WithClaimBatch(context.Context, []Claim) (context.Context, func())
}

func (r Runner) runClaimBatch(ctx context.Context, first Claim, store RelatedClaimer, h ClaimBatchHandler) (result error) {
	batchCtx, cancel := context.WithTimeout(ctx, min(r.StepTimeout, r.Lease/2))
	defer cancel()
	// Do not reserve extras for invalid or clearly unaffordable work. Policies
	// are consulted exactly once per member, by runClaim, before any step I/O.
	if first.Validate() != nil || !r.Budget.Covers(first.Spec.Required) {
		return r.runClaim(ctx, first)
	}
	more, err := store.ClaimRelated(batchCtx, first, r.Lease, MaxClaimBatch-1)
	if err != nil {
		return errors.Join(err, r.release(first, Release{Reason: "batch claim failed"}))
	}
	claims := append([]Claim{first}, more...)
	if len(more) == 0 {
		return r.runClaim(batchCtx, first)
	}
	defer func() {
		// Completed attempts are fenced no-ops; unfinished attempts are released
		// even if a step's transition failed. Cleanup cannot alter a newer attempt.
		for _, c := range claims {
			if c.JobID != "" {
				if err := r.release(c, Release{Reason: "batch ended"}); !errors.Is(err, ErrStaleClaim) {
					result = errors.Join(result, err)
				}
			}
		}
	}()
	if len(claims) > MaxClaimBatch {
		return ErrInvalidClaim
	}
	seen := map[string]bool{}
	for _, c := range claims {
		if c.Validate() != nil || c.Spec.Tenant != first.Spec.Tenant || c.Spec.Kind != first.Spec.Kind || c.Spec.HandlerVersion != first.Spec.HandlerVersion || c.Spec.SchedulingGroup != first.Spec.SchedulingGroup || c.Spec.PolicyRevision != first.Spec.PolicyRevision || c.Spec.ServiceWeight != first.Spec.ServiceWeight || seen[c.JobID] {
			return ErrInvalidClaim
		}
		seen[c.JobID] = true
	}
	// Sequential fallback scans cannot turn eight leases into eight unbounded step
	// windows. Leave cleanup headroom within the original first lease.
	batchCtx, closeScope := h.WithClaimBatch(batchCtx, claims)
	defer closeScope()
	for i, c := range claims {
		if batchCtx.Err() != nil {
			break
		}
		err := r.runClaim(batchCtx, c)
		if err == nil {
			claims[i] = Claim{}
		}
		result = errors.Join(result, err)
	}
	return errors.Join(result, batchCtx.Err())
}
