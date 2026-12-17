package schemacatalog

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestInferencePageDeadlineGuard(t *testing.T) {
	if !inferencePageReady(context.Background()) {
		t.Fatal("unbounded component refresh should remain eligible")
	}
	short, cancel := context.WithDeadline(context.Background(), time.Now().Add(minimumInferencePageBudget/2))
	defer cancel()
	if inferencePageReady(short) {
		t.Fatal("short claim should yield before starting another bucket page")
	}
	long, cancelLong := context.WithDeadline(context.Background(), time.Now().Add(2*minimumInferencePageBudget))
	defer cancelLong()
	if !inferencePageReady(long) {
		t.Fatal("adequately bounded claim should start the next page")
	}
}

func TestInferencePageYieldRemainsPendingAndIdentifiable(t *testing.T) {
	err := inferencePageYield()
	if !errors.Is(err, ErrPending) || !errors.Is(err, errInferencePageBudget) {
		t.Fatal("page-budget yield must retain pending queue semantics", err)
	}
}
