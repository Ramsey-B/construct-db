package schemacatalog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func workIdentity() ValidationIdentity {
	return ValidationIdentity{Tenant: "t", LeftCollection: "a", RightCollection: "b", LeftSource: "a1", RightSource: "b1", Bindings: []RelationBinding{{Left: Reference{Path: []string{"fk"}, Type: "string"}, Right: Reference{Path: []string{"id"}, Type: "string"}}}}
}

type waitingContext struct {
	context.Context
	entered chan struct{}
	once    sync.Once
}

func (c *waitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func TestValidationWorkCoalescingAndCancellation(t *testing.T) {
	w := NewValidationWork()
	id := workIdentity()
	start, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	oracle := ExactRelationshipEvidence{Algorithm: "fixture", JoinPairs: "123"}
	go func() {
		defer close(done)
		e, shared, err := w.Do(context.Background(), id, func() (ExactRelationshipEvidence, error) { calls.Add(1); close(start); <-release; return oracle, nil })
		if err != nil || shared || e != oracle {
			t.Errorf("leader: %+v %v %v", e, shared, err)
		}
	}()
	<-start
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		ctx := &waitingContext{Context: context.Background(), entered: make(chan struct{})}
		wg.Add(1)
		go func() {
			defer wg.Done()
			e, shared, err := w.Do(ctx, id, func() (ExactRelationshipEvidence, error) { calls.Add(1); return ExactRelationshipEvidence{}, nil })
			if err != nil || !shared || e != oracle {
				t.Errorf("waiter: %+v %v %v", e, shared, err)
			}
		}()
		<-ctx.entered
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := w.Do(cancelled, id, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A waiter's cancellation does not stop the leader or other waiters.
	close(release)
	<-done
	wg.Wait()
	if calls.Load() != 1 || len(w.flights) != 0 {
		t.Fatal(calls.Load(), len(w.flights))
	}
	// Completed values are not kept in process memory; durable cache owns reuse.
	_, shared, err := w.Do(context.Background(), id, func() (ExactRelationshipEvidence, error) { return oracle, nil })
	if shared || err != nil {
		t.Fatal(shared, err)
	}
}

func TestValidationWorkIdentityCapacityAndFailure(t *testing.T) {
	w := NewValidationWork()
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < ValidationWorkCapacity; i++ {
		id := workIdentity()
		// Equal sources in different tenants must not coalesce.
		id.Tenant = fmt.Sprint(i)
		start := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = w.Do(context.Background(), id, func() (ExactRelationshipEvidence, error) {
				close(start)
				<-release
				return ExactRelationshipEvidence{}, context.Canceled
			})
		}()
		<-start
	}
	if _, _, err := w.Do(context.Background(), workIdentity(), nil); !errors.Is(err, ErrValidationCapacity) {
		t.Fatal(err)
	}
	close(release)
	wg.Wait()
	id := workIdentity()
	start, stop := make(chan struct{}), make(chan struct{})
	go func() {
		_, _, _ = w.Do(context.Background(), id, func() (ExactRelationshipEvidence, error) {
			close(start)
			<-stop
			return ExactRelationshipEvidence{JoinPairs: "invalid"}, context.DeadlineExceeded
		})
	}()
	<-start
	ctx := &waitingContext{Context: context.Background(), entered: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		e, shared, err := w.Do(ctx, id, nil)
		if e != (ExactRelationshipEvidence{}) || !shared || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("failure became evidence: %+v %v %v", e, shared, err)
		}
	}()
	<-ctx.entered
	// A changed snapshot and changed key binding each require separate work.
	changed := id
	changed.RightSource = "new"
	if _, shared, err := w.Do(context.Background(), changed, func() (ExactRelationshipEvidence, error) { return ExactRelationshipEvidence{}, nil }); err != nil || shared {
		t.Fatal(shared, err)
	}
	changed = workIdentity()
	changed.Bindings[0].Right.Path = []string{"other"}
	if _, shared, err := w.Do(context.Background(), changed, func() (ExactRelationshipEvidence, error) { return ExactRelationshipEvidence{}, nil }); err != nil || shared {
		t.Fatal(shared, err)
	}
	close(stop)
	<-done
}

func TestValidationInterestsBoundedFairAndExpiring(t *testing.T) {
	w := NewValidationWork()
	now := time.Now()
	d := RelationDefinition{Left: RelationEndpoint{Collection: "a", Generation: 1}, Right: RelationEndpoint{Collection: "b", Generation: 1}, Pairs: []RelationPair{{Left: "x", Right: "y", Type: "string"}}}
	for i := 0; i < 100; i++ {
		w.Observe(fmt.Sprint(i), d, now.Add(time.Duration(i)*time.Second))
	}
	if len(w.interests) != ValidationWorkCapacity {
		t.Fatal(len(w.interests))
	}
	seen := map[string]bool{}
	for i := 0; i < ValidationWorkCapacity; i++ {
		v, ok := w.Next(now.Add(100 * time.Second))
		if !ok || seen[v.Tenant] {
			t.Fatal(v, ok)
		}
		seen[v.Tenant] = true
		v.Definition.Pairs[0].Left = "mutated"
	}
	if seen["0"] || !seen["99"] {
		t.Fatal(seen)
	}
	d.Left.Generation = 99
	w.Observe("99", d, now.Add(200*time.Second))
	d.Pairs[0].Left = "mutated"
	if len(w.interests) != ValidationWorkCapacity {
		t.Fatal("generation duplicated interest")
	}
	v, ok := w.Next(now.Add(ValidationInterestTTL + 199*time.Second))
	if !ok || v.Tenant != "99" || v.Definition.Pairs[0].Left != "x" {
		t.Fatal(v, ok)
	}
	if _, ok := w.Next(now.Add(ValidationInterestTTL + 200*time.Second)); ok {
		t.Fatal("background visits extended TTL")
	}
}
