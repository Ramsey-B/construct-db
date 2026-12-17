package lakerecords

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestFieldValueGroupWithoutSelectedValues(t *testing.T) {
	ctx := context.Background()
	p, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "generic"}, Slice: "current", Snapshot: "cut"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"enabled":true,"fraction":0.25,"date":"2026-01-01"}`)
	if err = p.Observe(raw); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "group")
	units := []schemacatalog.SourceUnit{{ID: fmt.Sprintf("%064x", 1), Version: fmt.Sprintf("%064x", 2), MaxRecords: 1, MaxBytes: 100}}
	source := fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "42"}
	plan, err := prepareFieldValueGroupPlan(ctx, dir, "fv", p.Summary(), p.DiscoverySignatures(), source, units, fieldvalue.Extractor{DigestKeyID: "key", DigestKey: []byte("0123456789abcdef0123456789abcdef")}, 16, FieldValueBulkOptions{}, func(_ context.Context, _ schemacatalog.SourceUnit, yield func(fieldValueBulkRecord) error) error {
		return yield(fieldValueBulkRecord{ID: "one", Revision: 1, Raw: raw, Proof: hashString(string(raw))})
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.IndexedRecords != 1 || plan.OccurrenceRows != 0 || plan.PostingRows != 0 {
		t.Fatal("fixture", plan)
	}
	lake := &FieldValueLake{baseTable: "occurrences", shards: 1, buckets: 16,
		load: func(context.Context, string) (TableSnapshot, error) {
			t.Fatal("empty group read catalog")
			return TableSnapshot{}, nil
		},
		register: func(context.Context, string, TableSnapshot, string, []BulkRegistrationFile) error {
			t.Fatal("empty group submitted append")
			return nil
		}}
	for i := 0; i < 2; i++ {
		out, err := lake.ApplyBulkGroup(ctx, dir)
		if err != nil || out.IndexedRecords != 1 || out.SourceRecords != 1 || out.OccurrenceRows != 0 || out.PostingRows != 0 || out.ManifestDigest == "" {
			t.Fatal(out, err)
		}
	}
}
