package schemacatalog

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

var ErrValidationCapacity = errors.New("validation work capacity reached")

const ValidationWorkCapacity = 32
const ValidationInterestTTL = 15 * time.Minute

type validationFlight struct {
	done     chan struct{}
	evidence ExactRelationshipEvidence
	err      error
}

// ValidationWork coordinates one host instance, not a distributed lock. Full
// encoded identities (including both sources) are compared, never hashes alone.
// Waiters retain their own snapshot protection; only the leader executes work.
// Its cancellation fails the shared attempt; a later request may retry. No
// detached goroutine may outlive the leader's protected-cut lifetime.
type ValidationWork struct {
	mu        sync.Mutex
	flights   map[string]*validationFlight
	interests []ValidationInterest
	cursor    int
}

func NewValidationWork() *ValidationWork {
	return &ValidationWork{flights: make(map[string]*validationFlight)}
}

func (w *ValidationWork) Do(ctx context.Context, id ValidationIdentity, run func() (ExactRelationshipEvidence, error)) (ExactRelationshipEvidence, bool, error) {
	b, err := id.Encode()
	if err != nil {
		return ExactRelationshipEvidence{}, false, err
	}
	// Oversized identities bypass this optimization just as they bypass storage.
	if len(b) > 60000 {
		e, err := run()
		return e, false, err
	}
	key := string(b)
	w.mu.Lock()
	if f := w.flights[key]; f != nil {
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return ExactRelationshipEvidence{}, true, ctx.Err()
		case <-f.done:
			return f.evidence, true, f.err
		}
	}
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return ExactRelationshipEvidence{}, false, err
	}
	if len(w.flights) >= ValidationWorkCapacity {
		w.mu.Unlock()
		return ExactRelationshipEvidence{}, false, ErrValidationCapacity
	}
	f := &validationFlight{done: make(chan struct{})}
	w.flights[key] = f
	w.mu.Unlock()
	// Also unblock waiters if a host recovers a panic outside this boundary.
	defer func() {
		w.mu.Lock()
		delete(w.flights, key)
		close(f.done)
		w.mu.Unlock()
	}()
	f.err = errors.New("validation work interrupted")
	f.evidence, f.err = run()
	if f.err != nil {
		f.evidence = ExactRelationshipEvidence{}
	}
	return f.evidence, false, f.err
}

// Interests contain only logical IDs, never raw keys or records. They are
// process-local performance hints: losing them never loses evidence or authority.
type ValidationInterest struct {
	Tenant     string
	Definition RelationDefinition
	used       time.Time
	key        string
}

// Observe accepts only the ordinary single-field shape supported by host identity
// grants. Callers must check scope/authority first. Background visits do not
// renew interest; idle entries expire even if a worker continues polling.
func (w *ValidationWork) Observe(tenant string, d RelationDefinition, now time.Time) {
	if d.Validate(tenant) != nil || len(d.Pairs) != 1 || d.Pairs[0].LeftTransform != nil || d.Pairs[0].RightTransform != nil {
		return
	}
	d.Description = ""
	d.Left.Generation, d.Right.Generation = 1, 1
	b, _ := json.Marshal(struct {
		Tenant     string
		Definition RelationDefinition
	}{tenant, d})
	key := string(b)
	// Deep copy the slice owned by the request.
	d.Pairs = append([]RelationPair(nil), d.Pairs...)
	w.mu.Lock()
	defer w.mu.Unlock()
	next := ValidationInterest{Tenant: tenant, Definition: d, used: now, key: key}
	oldest := 0
	for i, interest := range w.interests {
		if interest.key == key {
			w.interests[i] = next
			return
		}
		if interest.used.Before(w.interests[oldest].used) {
			oldest = i
		}
	}
	if len(w.interests) < ValidationWorkCapacity {
		w.interests = append(w.interests, next)
	} else {
		w.interests[oldest] = next
	}
}

// Next visits at most the fixed-size working set. No all-collection/pair crawl.
func (w *ValidationWork) Next(now time.Time) (ValidationInterest, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for n := 0; n < len(w.interests); n++ {
		i := w.cursor % len(w.interests)
		w.cursor = (i + 1) % len(w.interests)
		v := w.interests[i]
		if now.Sub(v.used) >= ValidationInterestTTL {
			continue
		}
		v.Definition.Pairs = append([]RelationPair(nil), v.Definition.Pairs...)
		return v, true
	}
	return ValidationInterest{}, false
}
