package records

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func checkCatalogTotals(t *testing.T, s *Store, tenant string, want, incomplete int64) {
	t.Helper()
	var scanned, truncated int64
	if err := s.db.QueryRow("SELECT count(*),count(*) FILTER(WHERE truncated) FROM record_profiles WHERE tenant_id=?", tenant).Scan(&scanned, &truncated); err != nil {
		t.Fatal(err)
	}
	count, partial, err := s.catalogTotalsLocked(context.Background(), tenant)
	if err != nil || count != want || partial != incomplete || count != scanned || partial != truncated {
		t.Fatalf("maintained=%d/%d profiles=%d/%d oracle=%d/%d error=%v", count, partial, scanned, truncated, want, incomplete, err)
	}
	cat, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: tenant})
	if err != nil || cat.RecordCount != want || cat.Complete != (incomplete == 0) {
		t.Fatalf("catalog count/coverage mismatch: %+v %v", cat, err)
	}
}

func TestCatalogTotalsMutationOracle(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	long, _ := json.Marshal(map[string]any{"n": 1, strings.Repeat("x", maxProfilePathBytes): 1})
	docs := []string{`{"n":1}`, `{"items":[{"name":"x"}],"optional":null}`, `null`, string(long)}
	current := map[string]int{}
	rng := rand.New(rand.NewSource(14617))
	put(t, s, "foreign", "r", string(long))
	check := func() {
		var incomplete int64
		for _, index := range current {
			if index == 3 {
				incomplete++
			}
		}
		checkCatalogTotals(t, s, "t", int64(len(current)), incomplete)
		checkCatalogTotals(t, s, "foreign", 1, 1)
		checkCatalogTotals(t, s, "unknown", 0, 0)
	}
	check()
	for step := 0; step < 60; step++ {
		id := fmt.Sprintf("r%d", rng.Intn(8))
		index := rng.Intn(len(docs))
		deleting := step%5 == 0
		in := Input{RecordID: id}
		if !deleting {
			if old, ok := current[id]; ok && step%7 == 0 {
				index = old
			}
			in.Data = json.RawMessage(docs[index])
			in.Metadata = json.RawMessage(fmt.Sprintf(`{"collection":"c%d"}`, step%3))
		}
		if _, err := s.Write(ctx, "t", []Input{in}, deleting, ""); err != nil {
			t.Fatal(err)
		}
		if deleting {
			delete(current, id)
		} else {
			current[id] = index
		}
		check()
		// Exact same write must not double count, including deleted identities.
		if _, err := s.Write(ctx, "t", []Input{in}, deleting, ""); err != nil {
			t.Fatal(err)
		}
		check()
	}
	before, err := s.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	badRevision := int64(9999)
	_, err = s.Write(ctx, "t", []Input{{RecordID: "new", Data: long}, {RecordID: "conflict", Data: json.RawMessage(`null`), ExpectedRevision: &badRevision}}, false, "failed")
	assertCode(t, err, "revision_conflict")
	check()
	after, err := s.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("failed batch changed catalog", err)
	}
	request := []Input{{RecordID: "retry", Data: long}}
	first, err := s.Write(ctx, "t", request, false, "stable-retry")
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Write(ctx, "t", request, false, "stable-retry")
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatal("retry changed result", err)
	}
	current["retry"] = 3
	check()
	for id := range current {
		if _, err = s.Write(ctx, "t", []Input{{RecordID: id}}, true, ""); err != nil {
			t.Fatal(err)
		}
	}
	current = map[string]int{}
	check() // Persistent empty cohort rows must not retain truncation.
}

func TestCatalogLookupDoesNotReadProfilesOrDescriptionSummaries(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "r", `{"n":1}`)
	before, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t", Query: "n"})
	if err != nil {
		t.Fatal(err)
	}
	// Keep the description accelerator in overflow mode, then remove its data
	// and profile source in this disposable store. Catalog reads must not depend
	// on either path. No writes or query execution follow this test-only removal.
	if _, err = s.db.Exec("UPDATE description_summary_state SET overflow=true; DROP TABLE record_profiles; DROP TABLE description_summaries"); err != nil {
		t.Fatal(err)
	}
	after, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t", Query: "n"})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("catalog read per-record/description data", err)
	}
	if _, err = s.db.Exec("UPDATE schema_cohorts SET truncated_count=record_count+1"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"}); err == nil {
		t.Fatal("invalid completeness totals silently accepted")
	}
}

func TestCatalogTotalsLegacyAndResumedMigration(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(fmt.Sprint(resume), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "old.duckdb")
			s, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			long, _ := json.Marshal(map[string]any{strings.Repeat("x", maxProfilePathBytes): 1})
			put(t, s, "t", "z-seed", string(long))
			const n = catalogTotalsPageSize + 6
			// Clone a real truncated profile to exercise a multi-page migration
			// without timing thousands of unrelated record-write transactions.
			for _, table := range []string{"heads", "record_profiles"} {
				_, err = s.db.Exec("INSERT INTO "+table+" SELECT h.* REPLACE ('copy-'||lpad(CAST(r.i AS VARCHAR),6,'0') AS record_id) FROM "+table+" h CROSS JOIN range(?) r(i) WHERE record_id='z-seed'", n-1)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err = s.db.Exec("UPDATE schema_cohorts SET record_count=?,truncated_count=?", n, n); err != nil {
				t.Fatal(err)
			}
			before, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"})
			if err != nil {
				t.Fatal(err)
			}
			// Simulate an older volume before this column/checkpoint existed.
			if _, err = s.db.Exec("DROP TABLE catalog_totals_migration; ALTER TABLE schema_cohorts DROP COLUMN truncated_count"); err != nil {
				t.Fatal(err)
			}
			if resume {
				if err = initCatalogTotals(s.db); err != nil {
					t.Fatal(err)
				}
				var cohort string
				if err = s.db.QueryRow("SELECT cohort_id FROM schema_cohorts WHERE tenant_id='t'").Scan(&cohort); err != nil {
					t.Fatal(err)
				}
				tx, err := s.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				if err = addCohortTruncation(context.Background(), tx, "t", cohort, catalogTotalsPageSize); err != nil {
					t.Fatal(err)
				}
				if _, err = tx.Exec("UPDATE catalog_totals_migration SET tenant_id='t',record_id='copy-001023'"); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			s.Close()
			for round := 0; round < 2; round++ {
				s, err = Open(path)
				if err != nil {
					t.Fatal(err)
				}
				checkCatalogTotals(t, s, "t", n, n)
				after, err := s.SearchFields(context.Background(), CatalogRequest{TenantID: "t"})
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatal("migration changed logical catalog", err)
				}
				s.Close()
			}
		})
	}
}

func TestCatalogTotalsMigrationFailureRollsBack(t *testing.T) {
	s := newStore(t)
	long, _ := json.Marshal(map[string]any{strings.Repeat("x", maxProfilePathBytes): 1})
	put(t, s, "t", "r", string(long))
	if _, err := s.db.Exec("UPDATE schema_cohorts SET truncated_count=0,record_count=0; UPDATE catalog_totals_migration SET tenant_id='',record_id='',complete=false"); err != nil {
		t.Fatal(err)
	}
	if err := s.backfillCatalogTotals(context.Background()); err == nil {
		t.Fatal("inconsistent cohort admitted")
	}
	var cursor string
	var complete bool
	if err := s.db.QueryRow("SELECT record_id,complete FROM catalog_totals_migration").Scan(&cursor, &complete); err != nil || cursor != "" || complete {
		t.Fatal("failed page advanced checkpoint", err)
	}
	if _, err := s.db.Exec("UPDATE schema_cohorts SET record_count=1"); err != nil {
		t.Fatal(err)
	}
	if err := s.backfillCatalogTotals(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkCatalogTotals(t, s, "t", 1, 1)
}

func TestCatalogTotalsLateProfilingLimits(t *testing.T) {
	for _, mode := range []string{"cohort_limit", "field_limit"} {
		t.Run(mode, func(t *testing.T) {
			s := newStore(t)
			var err error
			if mode == "cohort_limit" {
				_, err = s.db.Exec("INSERT INTO schema_cohorts (tenant_id,cohort_id,signature,record_count) SELECT 't','fixture-'||CAST(i AS VARCHAR),'[]',0 FROM range(?) r(i)", maxCohorts)
			} else {
				// Only cardinality matters here; no fixture card is queried.
				_, err = s.db.Exec("INSERT INTO catalog_fields SELECT 't','fixture-'||CAST(i AS VARCHAR),'{}' FROM range(?) r(i)", maxCatalogFields)
			}
			if err != nil {
				t.Fatal(err)
			}
			put(t, s, "t", "r", `{"fresh":1}`)
			count, partial, err := s.catalogTotalsLocked(context.Background(), "t")
			if err != nil || count != 1 || partial != 1 {
				t.Fatal("late profiling truncation lost", count, partial, err)
			}
			if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "r"}}, true, ""); err != nil {
				t.Fatal(err)
			}
			count, partial, err = s.catalogTotalsLocked(context.Background(), "t")
			if err != nil || count != 0 || partial != 0 {
				t.Fatal("late truncation decrement lost", count, partial, err)
			}
		})
	}
}

func TestCatalogTotalsRejectInvalidMetadata(t *testing.T) {
	for _, mode := range []string{"negative", "null", "overflow", "too_many_cohorts"} {
		t.Run(mode, func(t *testing.T) {
			s := newStore(t)
			put(t, s, "t", "r", `{"n":1}`)
			var err error
			switch mode {
			case "negative":
				_, err = s.db.Exec("UPDATE schema_cohorts SET record_count=-1")
			case "null":
				_, err = s.db.Exec("UPDATE schema_cohorts SET truncated_count=NULL")
			case "overflow":
				_, err = s.db.Exec("INSERT INTO schema_cohorts (tenant_id,cohort_id,signature,record_count) VALUES ('t','huge','[]',?)", int64(math.MaxInt64))
			case "too_many_cohorts":
				_, err = s.db.Exec("INSERT INTO schema_cohorts (tenant_id,cohort_id,signature,record_count) SELECT 't','extra-'||CAST(i AS VARCHAR),'[]',0 FROM range(?) r(i)", maxCohorts+1)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = s.catalogTotalsLocked(context.Background(), "t"); err == nil {
				t.Fatal("invalid metadata admitted", mode)
			}
		})
	}
}

func BenchmarkCatalogTotals(b *testing.B) {
	for _, n := range []int{100, 1000, 10000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := descriptionScaleFixture(b, n)
			for _, mode := range []string{"cohort_totals", "profile_scan"} {
				b.Run(mode, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						var count, partial int64
						var err error
						if mode == "cohort_totals" {
							count, partial, err = s.catalogTotalsLocked(context.Background(), "bench")
						} else {
							err = s.db.QueryRow("SELECT count(*),count(*) FILTER(WHERE truncated) FROM record_profiles WHERE tenant_id=?", "bench").Scan(&count, &partial)
						}
						if err != nil || count != int64(n) || partial != 0 {
							b.Fatal(count, partial, err)
						}
					}
				})
			}
		})
	}
}
