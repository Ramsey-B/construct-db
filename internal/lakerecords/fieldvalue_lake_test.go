package lakerecords

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func TestBulkFieldValueTablesRequireExplicitReplaceableGeneration(t *testing.T) {
	open := func(context.Context) (*sql.DB, error) { return nil, nil }
	load := func(context.Context, string) (TableSnapshot, error) { return TableSnapshot{}, nil }
	register := func(context.Context, string, TableSnapshot, string, []BulkRegistrationFile) error { return nil }
	for _, name := range []string{"occurrences_v1", "occurrences_v2", "occurrences_v3", "tenant_sidecar_v27"} {
		lake, err := NewShardedFieldValueLake(open, "lake", "fieldvalue", name, 16, 16)
		if err != nil {
			t.Fatal(name, err)
		}
		if _, err = lake.WithBulkFileRegistrar(load, register); err != nil {
			t.Fatal("explicit generation rejected", name, err)
		}
	}
	for _, name := range []string{"occurrences", "occurrences_v", "occurrences_v0", "occurrences_v01", "occurrences_v3_next"} {
		lake, err := NewShardedFieldValueLake(open, "lake", "fieldvalue", name, 16, 16)
		if err != nil {
			t.Fatal(name, err)
		}
		if _, err = lake.WithBulkFileRegistrar(load, register); err == nil {
			t.Fatal("ambiguous generation accepted", name)
		}
	}
}

func TestFieldValuePostingRowsAreTypedDeduplicatedAndNoiseFiltered(t *testing.T) {
	scope := fieldvalue.Scope{Tenant: "tenant", Namespace: "namespace", Collection: "collection"}
	record := fieldvalue.RecordMutation{RecordID: "record", Revision: 2, ContentProof: "proof"}
	add := func(field, kind, digest string, count int64, noise bool) {
		record.Occurrences = append(record.Occurrences, fieldvalue.Occurrence{Scope: scope, FieldID: field,
			RecordID: record.RecordID, RecordRevision: record.Revision, Type: kind, ValueDigest: digest,
			DigestKeyID: "key", KnownNoise: noise, Count: count})
	}
	add("string", fieldvalue.TypeString, strings.Repeat("a", 64), 2, false)
	add("string", fieldvalue.TypeString, strings.Repeat("a", 64), 3, false)
	add("integer", fieldvalue.TypeInteger, strings.Repeat("b", 64), 1, false)
	add("placeholder", fieldvalue.TypeString, strings.Repeat("c", 64), 1, true)
	add("boolean", fieldvalue.TypeBoolean, strings.Repeat("d", 64), 1, false)
	add("decimal", fieldvalue.TypeDecimal, strings.Repeat("e", 64), 1, false)
	add("wide", fieldvalue.TypeWideInteger, strings.Repeat("f", 64), 1, false)
	rows := fieldValuePostingRows(fieldvalue.WriteBatch{Scope: scope, Records: []fieldvalue.RecordMutation{record}})
	if len(rows) != 2 || rows[0].FieldID != "string" || rows[0].Occurrences != 5 ||
		rows[1].FieldID != "integer" || rows[1].Occurrences != 1 {
		t.Fatal("posting eligibility or per-record distinct aggregation changed", rows)
	}
}
