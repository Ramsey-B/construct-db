package records

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func compareQueryCosts(t *testing.T, s *Store, p Plan) Validation {
	t.Helper()
	fast, err := s.ValidateQuery(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE description_summary_state SET overflow=true WHERE tenant_id=?", p.TenantID); err != nil {
		t.Fatal(err)
	}
	slow, err := s.ValidateQuery(context.Background(), p)
	if _, resetErr := s.db.Exec("UPDATE description_summary_state SET overflow=false WHERE tenant_id=?", p.TenantID); resetErr != nil {
		t.Fatal(resetErr)
	}
	if err != nil || !reflect.DeepEqual(fast, slow) {
		t.Fatalf("summary/scan disagreement: fast=%+v slow=%+v error=%v", fast, slow, err)
	}
	return fast
}

func TestQueryCostsMutationDifferential(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	put(t, s, "t", "seed", `{"items":[1,2],"a.b":[true],"nested":{"items":["x"]}}`)
	put(t, s, "foreign", "seed", `{"items":[1,2,3,4,5]}`)
	f := fieldsByPath(t, s, "t")
	paths := []string{`$["items"]`, `$["a.b"]`, `$["nested"]["items"]`}
	docs := []string{`{"items":[1,null,3],"a.b":[]}`, `{"items":[],"nested":{"items":[1,2]}}`, `{"items":null}`, `{}`, `{"items":false}`, `{"items":[{},{}]}`}
	meta := []string{`{"collection":"a"}`, `{"collection":"b"}`, `{"collection":""}`, `{}`, `{"collection":false}`, `{"collection":"null"}`}
	for step := 0; step < 18; step++ {
		in := Input{RecordID: fmt.Sprintf("r%d", step%5), Data: json.RawMessage(docs[step%len(docs)]), Metadata: json.RawMessage(meta[(step/2)%len(meta)])}
		deleting := step%7 == 6
		if deleting {
			in = Input{RecordID: in.RecordID}
		}
		if _, err := s.Write(ctx, "t", []Input{in}, deleting, ""); err != nil {
			t.Fatal(err)
		}
		// Identical writes and idempotent replays cannot double-charge costs.
		if !deleting {
			key := fmt.Sprint(step)
			for repeat := 0; repeat < 2; repeat++ {
				if _, err := s.Write(ctx, "t", []Input{in}, false, key); err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, scope := range []Scope{{}, {Collections: []string{"a", "b"}}, {Collections: []string{""}}, {Collections: []string{"absent"}}, {CohortIDs: []string{f[paths[0]].CohortID}}} {
			for _, path := range paths {
				p := planCount(nil)
				p.Scope = scope
				p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f[path].FieldID}
				compareQueryCosts(t, s, p)
			}
		}
	}
	p := planCount(nil)
	before := compareQueryCosts(t, s, p)
	bad := int64(999)
	_, err := s.Write(ctx, "t", []Input{{RecordID: "new", Data: json.RawMessage(`{"items":[1,2,3]}`)}, {RecordID: "seed", ExpectedRevision: &bad, Data: json.RawMessage(`{}`)}}, false, "rollback")
	assertCode(t, err, "revision_conflict")
	if after := compareQueryCosts(t, s, p); !reflect.DeepEqual(before, after) {
		t.Fatal("rolled-back batch changed costs or versions")
	}
}

func TestQueryCostsRepeatedArraysAndBoundaries(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "a", `{"items":[1,null,3]}`)
	f := fieldsByPath(t, s, "t")
	array, element := f[`$["items"]`], f[`$["items"][*]`]
	any := &Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: array.FieldID, Where: leaf(element, "eq", "999")}}
	p := planCount(&Predicate{And: []*Predicate{any, any}})
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: array.FieldID}
	v := compareQueryCosts(t, s, p)
	if v.EstimatedArrayElements != 9 {
		t.Fatal("each repeated access must be charged before filtering", v)
	}
	p.Limits.MaxArrayElements, p.Limits.MaxScanBytes = 9, v.EstimatedScanBytes
	compareQueryCosts(t, s, p)
	p.Limits.MaxArrayElements = 8
	_, err := s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	p.Limits.MaxArrayElements, p.Limits.MaxScanBytes = 9, v.EstimatedScanBytes-1
	_, err = s.ValidateQuery(context.Background(), p)
	assertCode(t, err, "budget_exceeded")
	// Raw JSON is unnecessary for complete-summary validation in heads mode.
	p.Limits.MaxScanBytes = v.EstimatedScanBytes
	if _, err = s.db.Exec("DROP TABLE heads; DROP TABLE record_profiles"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ValidateQuery(context.Background(), p); err != nil || got.EstimatedArrayElements != 9 || got.EstimatedScanBytes != v.EstimatedScanBytes {
		t.Fatal(got, err)
	}
}

func TestQueryCostsTruncationFallback(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "seed", `{"items":[1,2]}`)
	f := fieldsByPath(t, s, "t")[`$["items"]`]
	raw, _ := json.Marshal(map[string]any{"items": []any{1, 2, 3}, strings.Repeat("z", maxProfilePathBytes): true})
	if _, err := s.Write(context.Background(), "t", []Input{{RecordID: "truncated", Data: raw}}, false, ""); err != nil {
		t.Fatal(err)
	}
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f.FieldID}
	// Incomplete per-profile lengths must never be interpreted as zero.
	if _, err := s.db.Exec("UPDATE description_summaries SET array_lengths='{}'"); err != nil {
		t.Fatal(err)
	}
	if v := compareQueryCosts(t, s, p); v.EstimatedArrayElements != 5 {
		t.Fatal(v)
	}
}

func TestQueryCostsLegacyMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "a", `{"items":[1,2],"n":0.123456789123456781}`)
	put(t, s, "t", "b", `{"items":[null]}`)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: fieldsByPath(t, s, "t")[`$["items"]`].FieldID}
	before := compareQueryCosts(t, s, p)
	// Simulate the prior schema; reopening must rebuild costs, not use zeros.
	if _, err = s.db.Exec("ALTER TABLE record_profiles DROP COLUMN query_costs; ALTER TABLE description_summaries DROP COLUMN scan_bytes; ALTER TABLE description_summaries DROP COLUMN array_lengths"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	for attempt := 0; attempt < 2; attempt++ {
		s, err = Open(path)
		if err != nil {
			t.Fatal(err)
		}
		after := compareQueryCosts(t, s, p)
		if !reflect.DeepEqual(before, after) {
			t.Fatal("migration changed exact costs or logical versions", before, after)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestQueryCostsRootArray(t *testing.T) {
	s := newStore(t)
	put(t, s, "t", "array", `[1,null,{"nested":[1,2,3]}]`)
	put(t, s, "t", "empty", `[]`)
	put(t, s, "t", "object", `{"nested":[1,2]}`)
	f := fieldsByPath(t, s, "t")["$"]
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f.FieldID}
	if v := compareQueryCosts(t, s, p); v.EstimatedArrayElements != 3 {
		t.Fatal("root-array work must not include nested arrays", v)
	}
}

func TestQueryCostOverflowGuards(t *testing.T) {
	for _, pair := range [][2]int64{{-1, 1}, {0, -1}, {math.MaxInt64, 1}, {0, math.MinInt64}} {
		if _, err := addQueryCost(pair[0], pair[1]); err == nil {
			t.Fatal("invalid contribution accepted", pair)
		}
	}
	if got, err := addQueryCost(math.MaxInt64, -math.MaxInt64); err != nil || got != 0 {
		t.Fatal(got, err)
	}
}

func BenchmarkQueryCostPreflight(b *testing.B) {
	for _, n := range []int{1000, 100000} {
		for _, fallback := range []bool{false, true} {
			b.Run(fmt.Sprintf("records=%d/fallback=%t", n, fallback), func(b *testing.B) {
				s := descriptionScaleFixture(b, n)
				if _, err := s.db.Exec("UPDATE description_summary_state SET overflow=?", fallback); err != nil {
					b.Fatal(err)
				}
				// Empty scope avoids the default byte budget at 100k records while
				// still exercising scope selection on both preflight routes.
				p := Plan{PlanVersion: 1, TenantID: "bench", Scope: Scope{Collections: []string{"absent"}}, Aggregate: &Aggregate{Op: "record_count"}}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := s.ValidateQuery(context.Background(), p); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
