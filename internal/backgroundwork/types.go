// Package backgroundwork defines backend-neutral contracts for durable,
// at-least-once background jobs. Stores, rather than Runner, fence mutations by
// claim attempt and lease token.
package backgroundwork

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

var (
	ErrInvalidSpec     = errors.New("backgroundwork: invalid job specification")
	ErrInvalidClaim    = errors.New("backgroundwork: invalid claim")
	ErrInvalidResult   = errors.New("backgroundwork: invalid step result")
	ErrHandlerMismatch = errors.New("backgroundwork: handler mismatch")
	ErrBudgetExceeded  = errors.New("backgroundwork: resource budget exceeded")
	ErrStaleClaim      = errors.New("backgroundwork: stale claim")
)

// Revision is one immutable input to a job. Name identifies the source or policy
// and Value is its opaque durable revision.
type Revision struct {
	Name  string
	Value string
}

// Budget is a hard per-step resource ceiling. Zero permits no use of that
// resource; callers must set every resource a handler may consume.
type Budget struct {
	WallTime      time.Duration
	ScanBytes     int64
	MetadataReads int64
	OutputBytes   int64
	ModelCalls    int64
	InputTokens   int64
	OutputTokens  int64
}

func (b Budget) Validate() error {
	if b.WallTime < 0 || b.ScanBytes < 0 || b.MetadataReads < 0 ||
		b.OutputBytes < 0 || b.ModelCalls < 0 || b.InputTokens < 0 ||
		b.OutputTokens < 0 {
		return fmt.Errorf("%w: negative budget", ErrInvalidSpec)
	}
	return nil
}

// Covers reports whether b can admit every resource reserved by required.
func (b Budget) Covers(required Budget) bool {
	return b.WallTime >= required.WallTime &&
		b.ScanBytes >= required.ScanBytes &&
		b.MetadataReads >= required.MetadataReads &&
		b.OutputBytes >= required.OutputBytes &&
		b.ModelCalls >= required.ModelCalls &&
		b.InputTokens >= required.InputTokens &&
		b.OutputTokens >= required.OutputTokens
}

// Usage is the resource use measured by a handler for one bounded step.
type Usage struct {
	WallTime      time.Duration
	ScanBytes     int64
	MetadataReads int64
	OutputBytes   int64
	ModelCalls    int64
	InputTokens   int64
	OutputTokens  int64
}

func (u Usage) Validate() error {
	if u.WallTime < 0 || u.ScanBytes < 0 || u.MetadataReads < 0 ||
		u.OutputBytes < 0 || u.ModelCalls < 0 || u.InputTokens < 0 ||
		u.OutputTokens < 0 {
		return fmt.Errorf("%w: negative usage", ErrBudgetExceeded)
	}
	return nil
}

func (u Usage) Fits(b Budget) bool {
	return u.WallTime <= b.WallTime &&
		u.ScanBytes <= b.ScanBytes &&
		u.MetadataReads <= b.MetadataReads &&
		u.OutputBytes <= b.OutputBytes &&
		u.ModelCalls <= b.ModelCalls &&
		u.InputTokens <= b.InputTokens &&
		u.OutputTokens <= b.OutputTokens
}

// JobSpec contains all durable identity inputs. Changing a target, input
// revision, policy revision, handler version, or required resources changes ID.
type JobSpec struct {
	Tenant string
	Kind   string
	// SchedulingGroup is a host-owned fairness hint, not work identity or authority.
	SchedulingGroup string `json:",omitempty"`
	// ServiceWeight is a host-owned scheduling share, 1..16; zero means one.
	// It affects neither job identity nor the hard per-step resource budget.
	ServiceWeight  uint8 `json:",omitempty"`
	HandlerVersion uint32
	Target         string
	Inputs         []Revision
	PolicyRevision string
	Required       Budget
}

func validAtom(s string, max int) bool {
	if s == "" || len(s) > max {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func (s JobSpec) Validate() error {
	if s.ServiceWeight > 16 {
		return ErrInvalidSpec
	}
	if s.SchedulingGroup != "" && !validAtom(s.SchedulingGroup, 2048) {
		return ErrInvalidSpec
	}
	if !validAtom(s.Tenant, 256) || !validAtom(s.Kind, 128) ||
		s.HandlerVersion == 0 || !validAtom(s.Target, 2048) ||
		!validAtom(s.PolicyRevision, 256) || len(s.Inputs) == 0 ||
		len(s.Inputs) > 128 {
		return ErrInvalidSpec
	}
	if err := s.Required.Validate(); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(s.Inputs))
	for _, input := range s.Inputs {
		if !validAtom(input.Name, 256) || !validAtom(input.Value, 2048) {
			return ErrInvalidSpec
		}
		if _, ok := seen[input.Name]; ok {
			return fmt.Errorf("%w: duplicate input %q", ErrInvalidSpec, input.Name)
		}
		seen[input.Name] = struct{}{}
	}
	return nil
}

// ID deterministically hashes the validated specification. Input order is not
// significant. The length-prefix encoding avoids delimiter ambiguity.
func (s JobSpec) ID() (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	inputs := append([]Revision(nil), s.Inputs...)
	sort.Slice(inputs, func(i, j int) bool { return inputs[i].Name < inputs[j].Name })
	h := sha256.New()
	write := func(v string) { fmt.Fprintf(h, "%d:%s", len(v), v) }
	write("backgroundwork/job/v1")
	write(s.Tenant)
	write(s.Kind)
	write(fmt.Sprint(s.HandlerVersion))
	write(s.Target)
	write(s.PolicyRevision)
	for _, input := range inputs {
		write(input.Name)
		write(input.Value)
	}
	write(fmt.Sprintf("%d,%d,%d,%d,%d,%d,%d",
		s.Required.WallTime, s.Required.ScanBytes, s.Required.MetadataReads,
		s.Required.OutputBytes, s.Required.ModelCalls, s.Required.InputTokens,
		s.Required.OutputTokens))
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Claim is one fenced execution attempt. Retries counts prior retry transitions;
// Attempt is a monotonic fencing value, not a retry counter.
type Claim struct {
	JobID         string
	Spec          JobSpec
	Attempt       uint64
	LeaseToken    string
	Retries       uint32
	CheckpointRef string
}

func (c Claim) Validate() error {
	id, err := c.Spec.ID()
	if err != nil || c.JobID != id || c.Attempt == 0 ||
		!validAtom(c.LeaseToken, 512) || c.Retries > 1_000_000 ||
		(c.CheckpointRef != "" && !validRef(c.CheckpointRef)) {
		return ErrInvalidClaim
	}
	return nil
}

type Outcome uint8

const (
	OutcomeComplete Outcome = iota + 1
	OutcomeRetry
	OutcomeCheckpoint
)

// StepResult is a single typed transition. ResultRefs are durable opaque
// references, never bulk result payloads.
type StepResult struct {
	Outcome       Outcome
	RetryAfter    time.Duration
	CheckpointRef string
	ResultRefs    []string
}

func Complete(refs ...string) StepResult {
	return StepResult{Outcome: OutcomeComplete, ResultRefs: append([]string(nil), refs...)}
}

func Retry(after time.Duration) StepResult {
	return StepResult{Outcome: OutcomeRetry, RetryAfter: after}
}

func Checkpoint(ref string, after time.Duration) StepResult {
	return StepResult{Outcome: OutcomeCheckpoint, CheckpointRef: ref, RetryAfter: after}
}

func validRef(s string) bool {
	return validAtom(s, 2048) && strings.TrimSpace(s) == s
}

func (r StepResult) Validate() error {
	if r.RetryAfter < 0 || len(r.ResultRefs) > 64 {
		return ErrInvalidResult
	}
	switch r.Outcome {
	case OutcomeComplete:
		if r.RetryAfter != 0 || r.CheckpointRef != "" {
			return ErrInvalidResult
		}
		for _, ref := range r.ResultRefs {
			if !validRef(ref) {
				return ErrInvalidResult
			}
		}
	case OutcomeRetry:
		if r.CheckpointRef != "" || len(r.ResultRefs) != 0 {
			return ErrInvalidResult
		}
	case OutcomeCheckpoint:
		if !validRef(r.CheckpointRef) || len(r.ResultRefs) != 0 {
			return ErrInvalidResult
		}
	default:
		return ErrInvalidResult
	}
	return nil
}

// Handler performs one bounded, idempotent step. Result publication must use
// durable references and remain safe when Step is invoked more than once.
type Handler interface {
	Kind() string
	Version() uint32
	Step(context.Context, Claim, Budget) (StepResult, Usage, error)
}

type AdmissionStatus uint8

const (
	AdmissionAllow AdmissionStatus = iota + 1
	AdmissionPause
	AdmissionReject
)

// Admission is a host policy decision made before the handler starts.
type Admission struct {
	Status      AdmissionStatus
	Budget      Budget
	ResumeAfter time.Duration
	Reason      string
}

type AdmissionPolicy interface {
	Admit(context.Context, Claim, Budget) (Admission, error)
}

// Release records why a claim was relinquished without acknowledging work.
type Release struct {
	RetryAfter time.Duration
	Reason     string
}

type Failure struct {
	Reason string
}

// Store owns durable claiming and fences every mutation using Claim.Attempt and
// Claim.LeaseToken. Implementations must return ErrStaleClaim for a superseded
// claim and must make completion/retry/checkpoint operations idempotent.
type Store interface {
	Claim(context.Context, time.Duration) (Claim, bool, error)
	Complete(context.Context, Claim, StepResult, Usage) error
	Retry(context.Context, Claim, time.Duration, Usage, string) error
	Checkpoint(context.Context, Claim, StepResult, Usage) error
	Fail(context.Context, Claim, Failure, Usage) error
	Release(context.Context, Claim, Release) error
}
