package backgroundwork

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Runner is pure orchestration over a durable Store and versioned Handlers.
// It does not provide database, queue, model, or distributed-fencing behavior.
type Runner struct {
	Store    Store
	Handlers []Handler
	Policy   AdmissionPolicy
	Budget   Budget

	Lease          time.Duration
	StepTimeout    time.Duration
	PollInterval   time.Duration
	CleanupTimeout time.Duration
	MaxRetries     uint32
	BaseBackoff    time.Duration
	MaxBackoff     time.Duration
}

func (r Runner) validate() error {
	if r.Store == nil || len(r.Handlers) == 0 ||
		r.Lease <= 0 || r.StepTimeout <= 0 || r.PollInterval <= 0 ||
		r.CleanupTimeout <= 0 || r.BaseBackoff <= 0 ||
		r.MaxBackoff < r.BaseBackoff || r.Budget.WallTime <= 0 {
		return errors.New("backgroundwork: invalid runner")
	}
	if err := r.Budget.Validate(); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(r.Handlers))
	for _, h := range r.Handlers {
		if h == nil || !validAtom(h.Kind(), 128) || h.Version() == 0 {
			return errors.New("backgroundwork: invalid handler")
		}
		key := fmt.Sprintf("%s/%d", h.Kind(), h.Version())
		if _, ok := seen[key]; ok {
			return errors.New("backgroundwork: duplicate handler")
		}
		seen[key] = struct{}{}
	}
	return nil
}

func (r Runner) handlerFor(c Claim) Handler {
	for _, h := range r.Handlers {
		if h.Kind() == c.Spec.Kind && h.Version() == c.Spec.HandlerVersion {
			return h
		}
	}
	return nil
}

func boundedReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if len(reason) > 512 {
		reason = reason[:512]
	}
	return reason
}

func (r Runner) release(c Claim, release Release) error {
	ctx, cancel := context.WithTimeout(context.Background(), r.CleanupTimeout)
	defer cancel()
	release.Reason = boundedReason(release.Reason)
	return r.Store.Release(ctx, c, release)
}

func (r Runner) backoff(retries uint32) time.Duration {
	delay := r.BaseBackoff
	for i := uint32(0); i < retries && delay < r.MaxBackoff; i++ {
		if delay > r.MaxBackoff/2 {
			return r.MaxBackoff
		}
		delay *= 2
	}
	if delay > r.MaxBackoff {
		return r.MaxBackoff
	}
	return delay
}

func (r Runner) retry(ctx context.Context, c Claim, requested time.Duration, usage Usage, reason string) error {
	if c.Retries >= r.MaxRetries {
		return r.Store.Fail(ctx, c, Failure{Reason: boundedReason(reason)}, usage)
	}
	delay := r.backoff(c.Retries)
	if requested > delay {
		delay = requested
	}
	if delay > r.MaxBackoff {
		delay = r.MaxBackoff
	}
	return r.Store.Retry(ctx, c, delay, usage, boundedReason(reason))
}

func (r Runner) admission(ctx context.Context, c Claim) (Admission, error) {
	if !r.Budget.Covers(c.Spec.Required) {
		return Admission{Status: AdmissionPause, ResumeAfter: r.PollInterval, Reason: "required budget unavailable"}, ErrBudgetExceeded
	}
	if r.Policy == nil {
		return Admission{Status: AdmissionAllow, Budget: r.Budget}, nil
	}
	a, err := r.Policy.Admit(ctx, c, r.Budget)
	if err != nil {
		return Admission{}, err
	}
	if err := a.Budget.Validate(); err != nil {
		return Admission{}, err
	}
	if a.ResumeAfter < 0 || (a.Status != AdmissionAllow &&
		a.Status != AdmissionPause && a.Status != AdmissionReject) {
		return Admission{}, errors.New("backgroundwork: invalid admission decision")
	}
	if a.Status == AdmissionAllow &&
		(!r.Budget.Covers(a.Budget) || !a.Budget.Covers(c.Spec.Required) || a.Budget.WallTime <= 0) {
		return Admission{Status: AdmissionPause, ResumeAfter: r.PollInterval, Reason: "admission budget unavailable"}, ErrBudgetExceeded
	}
	return a, nil
}

// RunOnce performs one step, or a bounded batch when both ports opt in. A nil
// return can mean either no due work or a successfully persisted transition.
func (r Runner) RunOnce(ctx context.Context) error {
	_, err := r.runOnce(ctx)
	return err
}

func (r Runner) runOnce(ctx context.Context) (bool, error) {
	if err := r.validate(); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	claim, found, err := r.Store.Claim(ctx, r.Lease)
	if err != nil || !found {
		return false, err
	}
	if store, ok := r.Store.(RelatedClaimer); ok {
		if h, ok := r.handlerFor(claim).(ClaimBatchHandler); ok {
			return true, r.runClaimBatch(ctx, claim, store, h)
		}
	}
	return true, r.runClaim(ctx, claim)
}

func (r Runner) runClaim(ctx context.Context, claim Claim) error {
	if err := claim.Validate(); err != nil {
		releaseErr := r.release(claim, Release{RetryAfter: r.MaxBackoff, Reason: "invalid durable claim"})
		return errors.Join(err, releaseErr)
	}
	h := r.handlerFor(claim)
	if h == nil {
		releaseErr := r.release(claim, Release{RetryAfter: r.MaxBackoff, Reason: "handler kind or version unavailable"})
		return errors.Join(ErrHandlerMismatch, releaseErr)
	}
	admission, admissionErr := r.admission(ctx, claim)
	if admissionErr != nil {
		releaseErr := r.release(claim, Release{RetryAfter: r.PollInterval, Reason: admission.Reason})
		return errors.Join(admissionErr, releaseErr)
	}
	switch admission.Status {
	case AdmissionPause:
		delay := admission.ResumeAfter
		if delay <= 0 {
			delay = r.PollInterval
		}
		if delay > r.MaxBackoff {
			delay = r.MaxBackoff
		}
		return r.release(claim, Release{RetryAfter: delay, Reason: admission.Reason})
	case AdmissionReject:
		return r.Store.Fail(ctx, claim, Failure{Reason: boundedReason(admission.Reason)}, Usage{})
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, r.release(claim, Release{Reason: "runner canceled before step"}))
	}

	timeout := r.StepTimeout
	if admission.Budget.WallTime < timeout {
		timeout = admission.Budget.WallTime
	}
	stepCtx, cancel := context.WithTimeout(ctx, timeout)
	started := time.Now()
	result, usage, stepErr := h.Step(stepCtx, claim, admission.Budget)
	elapsed := time.Since(started)
	cancel()
	if elapsed > usage.WallTime {
		usage.WallTime = elapsed
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, r.release(claim, Release{Reason: "runner canceled during step"}))
	}
	if errors.Is(stepCtx.Err(), context.DeadlineExceeded) {
		stepErr = errors.Join(stepErr, context.DeadlineExceeded)
	}
	if err := usage.Validate(); err != nil || !usage.Fits(admission.Budget) {
		failErr := r.Store.Fail(ctx, claim, Failure{Reason: ErrBudgetExceeded.Error()}, usage)
		return errors.Join(ErrBudgetExceeded, err, failErr)
	}
	if stepErr != nil {
		return r.retry(ctx, claim, 0, usage, stepErr.Error())
	}
	if err := result.Validate(); err != nil {
		failErr := r.Store.Fail(ctx, claim, Failure{Reason: err.Error()}, usage)
		return errors.Join(err, failErr)
	}
	switch result.Outcome {
	case OutcomeComplete:
		return r.Store.Complete(ctx, claim, result, usage)
	case OutcomeRetry:
		return r.retry(ctx, claim, result.RetryAfter, usage, "handler requested retry")
	case OutcomeCheckpoint:
		if result.RetryAfter > r.MaxBackoff {
			result.RetryAfter = r.MaxBackoff
		}
		return r.Store.Checkpoint(ctx, claim, result, usage)
	default:
		panic("validated step result has unknown outcome")
	}
}

// Run polls until ctx is canceled. Per-job/store errors are retried on the next
// bounded poll; cancellation is returned to the owner.
func (r Runner) Run(ctx context.Context) error {
	if err := r.validate(); err != nil {
		return err
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			worked, err := r.runOnce(ctx)
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
				return ctx.Err()
			}
			delay := r.PollInterval
			if worked && err == nil {
				delay = 0
			}
			timer.Reset(delay)
		}
	}
}
