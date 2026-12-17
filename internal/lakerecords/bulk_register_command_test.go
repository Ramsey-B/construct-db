package lakerecords

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestValidBulkExistingPageResult(t *testing.T) {
	for _, test := range []struct {
		name   string
		result bulkRegisterResult
		valid  bool
	}{
		{"new page", bulkRegisterResult{Before: 7, After: 8}, true},
		{"current replay", bulkRegisterResult{Before: 8, After: 8, Replay: true}, true},
		{"ancestor replay", bulkRegisterResult{Before: 11, After: 8, Replay: true}, false},
		{"wrong predecessor", bulkRegisterResult{Before: 6, After: 8}, false},
		{"no advance", bulkRegisterResult{Before: 7, After: 7}, false},
		{"replay of predecessor", bulkRegisterResult{Before: 7, After: 7, Replay: true}, false},
		{"missing result", bulkRegisterResult{Before: 7}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := validBulkExistingPageResult(test.result, 7); got != test.valid {
				t.Fatalf("valid=%t want=%t", got, test.valid)
			}
		})
	}
}

func TestBulkExistingPageCommandBoundsBeforeSpawn(t *testing.T) {
	register, err := NewBulkExistingPageCommand(MaintenanceCommandConfig{Binary: "/does-not-exist", Catalog: "http://catalog", Warehouse: "test", Namespace: "test"})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 129} {
		if err = register(context.Background(), "prepared", TableSnapshot{TableUUID: strings.Repeat("x", 36)}, "page", "018f0000-0000-7000-8000-000000000001", make([]BulkRegistrationFile, n)); !errors.Is(err, ErrEvidence) {
			t.Fatal("page bound must reject before process creation", n, err)
		}
	}
}

func TestValidBulkRegisterResultAcceptsAncestorReplay(t *testing.T) {
	tests := []struct {
		name   string
		result bulkRegisterResult
		valid  bool
	}{
		{"new commit", bulkRegisterResult{Before: 7, After: 8}, true},
		{"current replay", bulkRegisterResult{Before: 8, After: 8, Replay: true}, true},
		{"ancestor replay", bulkRegisterResult{Before: 11, After: 8, Replay: true}, true},
		{"wrong base", bulkRegisterResult{Before: 6, After: 8}, false},
		{"missing replay current", bulkRegisterResult{After: 8, Replay: true}, false},
		{"missing result", bulkRegisterResult{Before: 7}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := validBulkRegisterResult(test.result, 7); got != test.valid {
				t.Fatalf("valid=%t want=%t", got, test.valid)
			}
		})
	}
}

func TestValidBulkReplaceResultRejectsAncestorReplay(t *testing.T) {
	for _, test := range []struct {
		name   string
		result bulkRegisterResult
		valid  bool
	}{
		{"new replacement", bulkRegisterResult{Before: 7, After: 8}, true},
		{"current replay", bulkRegisterResult{Before: 8, After: 8, Replay: true}, true},
		{"ancestor replay", bulkRegisterResult{Before: 11, After: 8, Replay: true}, false},
		{"wrong base", bulkRegisterResult{Before: 6, After: 8}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := validBulkReplaceResult(test.result, 7); got != test.valid {
				t.Fatalf("valid=%t want=%t", got, test.valid)
			}
		})
	}
}
