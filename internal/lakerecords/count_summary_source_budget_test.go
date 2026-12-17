package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
)

func sourceBudgetFixture() fieldvalue.CountSummarySource {
	return fieldvalue.CountSummarySource{Coverage: fieldvalue.Coverage{
		Scope:  fieldvalue.Scope{Tenant: "tenant", Namespace: "namespace", Collection: "collection"},
		Source: fieldvalue.SourceCut{TableUUID: "source-table", Snapshot: "11"}, Status: "complete",
		ExpectedRecords: 100, IndexedRecords: 100, Extraction: fieldvalue.ExtractionVersion,
		Normalization: fieldvalue.NormalizationVersion, DigestKeyID: "key"},
		Occurrences: fieldvalue.SourceCut{TableUUID: "occurrence-table", Snapshot: "21"}}
}

func TestCountSummarySourceBudgetExactBoundary(t *testing.T) {
	s := sourceBudgetFixture()
	wire, _ := json.Marshal([]fieldvalue.CountSummarySource{s})
	s.Coverage.Collection += strings.Repeat("x", countSummarySourceBytes-len(wire))
	var budget countSummarySourceBudget
	if err := budget.add(s); err != nil || budget.bytes != countSummarySourceBytes {
		t.Fatal("exact boundary", budget, err)
	}
	before := budget
	if err := budget.add(sourceBudgetFixture()); !errors.Is(err, ErrCountSummarySourceBudget) || budget != before {
		t.Fatal("overflow retained or wrong error", budget, err)
	}
	s.Coverage.Collection += "x"
	if err := checkCountSummarySourceBudget([]fieldvalue.CountSummarySource{s}); !errors.Is(err, ErrQueryBudget) {
		t.Fatal("one byte over accepted", err)
	}
	// A short identifier can still expand substantially under JSON escaping.
	s = sourceBudgetFixture()
	s.Coverage.Collection = strings.Repeat("\x00", countSummarySourceBytes/6)
	if err := checkCountSummarySourceBudget([]fieldvalue.CountSummarySource{s}); !errors.Is(err, ErrCountSummarySourceBudget) {
		t.Fatal("escaped source accepted", err)
	}
	s.Coverage.Collection = strings.Repeat("x", countSummarySourceBytes+1)
	if err := checkCountSummarySourceBudget([]fieldvalue.CountSummarySource{s}); !errors.Is(err, ErrCountSummarySourceBudget) {
		t.Fatal("single oversized identifier accepted", err)
	}
}

func TestCountSummarySourceBudgetMatchesEncoding(t *testing.T) {
	var budget countSummarySourceBudget
	var sources []fieldvalue.CountSummarySource
	for _, name := range []string{"a", "<>&", "line\nquote\"", "é😀", "\u2028\u2029", string([]byte{0xff})} {
		s := sourceBudgetFixture()
		s.Coverage.Collection = name
		sources = append(sources, s)
		if err := budget.add(s); err != nil {
			t.Fatal(err)
		}
		wire, _ := json.Marshal(sources)
		if budget.bytes != len(wire) || budget.count != len(sources) {
			t.Fatal("encoding accounting", budget, len(wire))
		}
	}
	s := sourceBudgetFixture()
	s.Coverage.IndexedRecords--
	if err := budget.add(s); !errors.Is(err, ErrEvidence) {
		t.Fatal("incomplete evidence accepted", err)
	}
}

func TestCountSummarySourceBudgetCollectionCapacity(t *testing.T) {
	var budget countSummarySourceBudget
	for i := 0; i < 20000; i++ {
		s := sourceBudgetFixture()
		s.Coverage.Collection = fmt.Sprintf("collection-%06d", i)
		if err := budget.add(s); err != nil {
			if !errors.Is(err, ErrCountSummarySourceBudget) || i < 1000 {
				t.Fatal(i, err)
			}
			t.Logf("inline_limit_bytes=%d accepted_collections=%d accepted_bytes=%d next_collection=rejected", countSummarySourceBytes, budget.count, budget.bytes)
			return
		}
	}
	t.Fatal("missing source budget")
}

func TestCountSummarySourceBudgetBeforePublication(t *testing.T) {
	if !errors.Is(ErrCountSummarySourceBudget, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("metadata budget must preserve authoritative query fallback")
	}
	s := sourceBudgetFixture()
	s.Coverage.Collection = strings.Repeat("x", countSummarySourceBytes+1)
	// No database connection: overflow must be classified before any write/IO.
	a := &Admission{}
	if err := a.PublishCountSummaryProjection(context.Background(), "values", "fields",
		fieldvalue.CountSummaryProjection{Sources: []fieldvalue.CountSummarySource{s}}); !errors.Is(err, ErrCountSummarySourceBudget) {
		t.Fatal(err)
	}
}

func TestCountSummarySourceBudgetControl(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	// Set-based synthetic control metadata, not record/ingestion evidence.
	seed := func(first, last int) {
		t.Helper()
		_, err := a.control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
SELECT $1,'budget-'||i,$2,'budget-'||lpad(i::text,8,'0') FROM generate_series($3::int,$4::int) i`, a.namespace, cut.Coverage.Tenant, first, last)
		if err != nil {
			t.Fatal(err)
		}
		_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
SELECT w.namespace,c.scope,w.coverage_status,w.source_table_uuid,w.source_snapshot,w.derived_table_name,w.derived_table_uuid,w.derived_snapshot,w.expected_records,w.indexed_records,w.extraction_version,w.normalization_version,w.digest_key_id
FROM lake_admission.collections c CROSS JOIN LATERAL (SELECT * FROM lake_admission.field_value_work WHERE namespace=$1 ORDER BY scope LIMIT 1) w
WHERE c.namespace=$1 AND c.scope LIKE 'budget-%' ON CONFLICT DO NOTHING`, a.namespace)
		if err != nil {
			t.Fatal(err)
		}
	}
	seed(1, 999)
	sources, err := a.CountSummaryProjectionSources(ctx, cut.Coverage.Tenant)
	if err != nil || len(sources) != 1000 {
		t.Fatal("1000 collection vector", len(sources), err)
	}
	wire, _ := json.Marshal(sources)
	t.Logf("control_only=true collections=%d canonical_source_bytes=%d", len(sources), len(wire))
	seed(1000, 9999)
	if sources, err = a.CountSummaryProjectionSources(ctx, cut.Coverage.Tenant); !errors.Is(err, ErrCountSummarySourceBudget) || sources != nil {
		t.Fatal("oversized catalog returned partial sources", len(sources), err)
	}
	var rows int
	if err = a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.count_summary_projections WHERE namespace=$1`, a.namespace).Scan(&rows); err != nil || rows != 0 {
		t.Fatal("source read published a summary", rows, err)
	}
}
