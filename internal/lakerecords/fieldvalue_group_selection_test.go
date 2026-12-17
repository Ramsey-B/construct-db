package lakerecords

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

type fieldValueGroupInventory struct {
	units []schemacatalog.SourceUnit
	errAt int
}

func (i fieldValueGroupInventory) Count() int     { return len(i.units) }
func (i fieldValueGroupInventory) Digest() string { return "unused" }
func (i fieldValueGroupInventory) Prefix(context.Context, int) (string, error) {
	return "unused", nil
}
func (i fieldValueGroupInventory) Unit(_ context.Context, at int) (schemacatalog.SourceUnit, error) {
	if at == i.errAt {
		return schemacatalog.SourceUnit{}, errors.New("inventory read failed")
	}
	return i.units[at], nil
}

func TestSelectFieldValueGroupUsesIndependentPhysicalBounds(t *testing.T) {
	unit := func(records, bytes int64) schemacatalog.SourceUnit {
		return schemacatalog.SourceUnit{MaxRecords: records, MaxBytes: bytes}
	}
	tests := []struct {
		name  string
		units []schemacatalog.SourceUnit
		want  int
	}{
		{"compressed-bytes", []schemacatalog.SourceUnit{
			unit(1, fieldValueGroupMaxBytes/2+1), unit(1, fieldValueGroupMaxBytes/2), unit(1, 1),
		}, 1},
		{"records", []schemacatalog.SourceUnit{
			unit(fieldValueGroupMaxRecords-1, 1), unit(2, 1),
		}, 1},
		{"unknown-bytes-use-other-bounds", []schemacatalog.SourceUnit{
			unit(1, 0), unit(1, 0), unit(1, 0),
		}, 3},
		{"single-oversized-unit-progresses", []schemacatalog.SourceUnit{
			unit(fieldValueGroupMaxRecords+1, fieldValueGroupMaxBytes+1), unit(1, 1),
		}, 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := selectFieldValueGroup(context.Background(), fieldValueGroupInventory{units: test.units, errAt: -1}, 0)
			if err != nil || len(got) != test.want {
				t.Fatalf("got %d units, want %d: %v", len(got), test.want, err)
			}
		})
	}
}

func TestSelectFieldValueGroupRejectsInvalidOrUnavailableInventory(t *testing.T) {
	valid := schemacatalog.SourceUnit{MaxRecords: 1, MaxBytes: 1}
	for _, inventory := range []fieldValueGroupInventory{
		{units: []schemacatalog.SourceUnit{{MaxRecords: -1}}, errAt: -1},
		{units: []schemacatalog.SourceUnit{{MaxBytes: -1}}, errAt: -1},
		{units: []schemacatalog.SourceUnit{valid}, errAt: 0},
	} {
		if _, err := selectFieldValueGroup(context.Background(), inventory, 0); err == nil {
			t.Fatal("invalid inventory was accepted")
		}
	}
	if _, err := selectFieldValueGroup(context.Background(), fieldValueGroupInventory{}, 0); err == nil {
		t.Fatal("empty inventory was accepted")
	}
}

func TestFieldValuePendingProgressIsNotReportedAsFailure(t *testing.T) {
	if reportableFieldValueError(schemacatalog.ErrPending) {
		t.Fatal("bounded inventory progress was classified as a failure")
	}
	if !reportableFieldValueError(ErrEvidence) || reportableFieldValueError(nil) {
		t.Fatal("real failure classification changed")
	}
}
