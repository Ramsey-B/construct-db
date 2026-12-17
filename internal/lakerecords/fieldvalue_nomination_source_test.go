package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

func TestNominationRejectsStaleSchemaBeforeNativeScan(t *testing.T) {
	ctx, a, old := countControlFixture(t)
	defer a.ReleaseFieldValueCut(context.Background(), old)
	want, ok := fieldValueSchemaSource(old.Coverage)
	if !ok {
		t.Fatal("invalid fixture source")
	}
	opened := 0
	stop := errors.New("native scan reached")
	r := &FieldValueLakeReader{admission: a, load: func(context.Context, string) (TableSnapshot, error) { return old.Snapshot, nil },
		open: func(context.Context) (*sql.DB, error) { opened++; return nil, stop }}
	request := fieldvalue.BatchNominationRequest{References: []fieldvalue.FieldRef{{Scope: old.Coverage.Scope,
		FieldID: hashString("field"), Type: fieldvalue.TypeInteger}}, MaxValues: 16, MaxFieldsPerValue: 8, MaxCandidates: 8, ExpectedSchema: want}
	stale := request
	stale.ExpectedSchema.Snapshot = hashString("different-generation")
	if _, err := r.NominateBatch(ctx, stale); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) || opened != 0 {
		t.Fatal("stale schema performed native work", opened, err)
	}
	wrongScope := request
	wrongScope.ExpectedSchema.CollectionID = "other"
	if _, err := r.NominateBatch(ctx, wrongScope); !errors.Is(err, fieldvalue.ErrInvalid) || opened != 0 {
		t.Fatal("cross-scope constraint accepted", opened, err)
	}
	if _, err := r.NominateBatch(ctx, request); !errors.Is(err, stop) || opened != 1 {
		t.Fatal("matching source did not reach normal scan", opened, err)
	}
	request.ExpectedSchema = jsonprofile.Source{}
	if _, err := r.NominateBatch(ctx, request); !errors.Is(err, stop) || opened != 2 {
		t.Fatal("legacy source discovery changed", opened, err)
	}
}
