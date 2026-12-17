package collectionapi

import (
	"context"
	"errors"
	"testing"
)

func TestDiscoveryFieldGenerationReconciliation(t *testing.T) {
	for _, kind := range []string{"equal", "catch-up", "still-behind", "advanced-again", "regressed-header", "changed-evidence", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			known := map[string]int64{"a": 7, "b": 7}
			schemas := map[string]Schema{"a": {Generation: 8}, "b": {Generation: 7}}
			if kind == "equal" {
				schemas["a"] = Schema{Generation: 7}
			}
			if kind == "regressed-header" {
				schemas["a"] = Schema{Generation: 6}
			}
			calls := 0
			err := reconcileDiscoveryFieldGenerations(known, schemas, func() error {
				calls++
				switch kind {
				case "changed-evidence":
					return errQuestionSchemaChanged
				case "canceled":
					return context.Canceled
				case "still-behind":
					return nil
				case "advanced-again":
					known["a"] = 9
				default:
					known["a"] = 8
				}
				return nil
			})
			var want error
			switch kind {
			case "still-behind", "advanced-again":
				want = errQuestionPublicationRace
			case "regressed-header":
				want = ErrConflict
			case "changed-evidence":
				want = errQuestionSchemaChanged
			case "canceled":
				want = context.Canceled
			}
			wantCalls := 1
			if kind == "equal" || kind == "regressed-header" {
				wantCalls = 0
			}
			if !errors.Is(err, want) || calls != wantCalls {
				t.Fatalf("error=%v calls=%d want=%v/%d", err, calls, want, wantCalls)
			}
		})
	}
}
