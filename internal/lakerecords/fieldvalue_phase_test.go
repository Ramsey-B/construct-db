package lakerecords

import (
	"context"
	"testing"
	"time"
)

func TestFieldValuePhaseObserverIsOptionalAndValueFree(t *testing.T) {
	observeFieldValuePhase(context.Background(), FieldValuePhaseEvent{Phase: "ignored"})

	var got []FieldValuePhaseEvent
	ctx := WithFieldValuePhaseObserver(context.Background(), func(event FieldValuePhaseEvent) {
		got = append(got, event)
	})
	want := FieldValuePhaseEvent{
		Phase: "group_stage", Success: true, Elapsed: 3 * time.Second,
		Units: 4, DeclaredSourceRecords: 5, DeclaredSourceBytes: 6,
		SourceRecords: 7, IndexedRecords: 8, OccurrenceRows: 9,
		PostingRows: 10, OutputFiles: 11, OutputBytes: 12,
		SourceReadElapsed: 13 * time.Millisecond, ExtractElapsed: 14 * time.Millisecond,
		OccurrenceWriteElapsed: 15 * time.Millisecond, PostingWriteElapsed: 16 * time.Millisecond,
		FinishElapsed: 17 * time.Millisecond,
	}
	observeFieldValuePhase(ctx, want)
	if len(got) != 1 || got[0] != want {
		t.Fatalf("unexpected field-value phase event: %#v", got)
	}

	ctx = WithFieldValuePhaseObserver(context.Background(), nil)
	observeFieldValuePhase(ctx, want)
}
