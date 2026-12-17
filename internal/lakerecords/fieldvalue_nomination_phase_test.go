package lakerecords

import (
	"context"
	"testing"
	"time"
)

func TestFieldValueNominationPhaseObserverIsOptionalAndValueFree(t *testing.T) {
	observeFieldValueNominationPhase(context.Background(), FieldValueNominationPhaseEvent{Phase: "ignored"})

	var got []FieldValueNominationPhaseEvent
	ctx := WithFieldValueNominationPhaseObserver(context.Background(), func(event FieldValueNominationPhaseEvent) {
		got = append(got, event)
	})
	want := FieldValueNominationPhaseEvent{
		Phase: "posting_scan", Success: true, Elapsed: 3 * time.Second,
		References: 4, ProbeValues: 5, CoverageCollections: 6,
		PostingCuts: 7, Candidates: 8,
	}
	observeFieldValueNominationPhase(ctx, want)
	if len(got) != 1 || got[0] != want {
		t.Fatalf("unexpected nomination phase event: %#v", got)
	}

	ctx = WithFieldValueNominationPhaseObserver(context.Background(), nil)
	observeFieldValueNominationPhase(ctx, want)
}
