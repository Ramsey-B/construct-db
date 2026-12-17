package records

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func compareDescriptionRoutes(t *testing.T, s *Store, tenant string, scope Scope) DescriptionResolution {
	t.Helper()
	in := DescriptionResolveRequest{TenantID: tenant, Scope: scope}
	fast, err := s.ResolveDescriptions(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE description_summary_state SET overflow=true WHERE tenant_id=?", tenant); err != nil {
		t.Fatal(err)
	}
	slow, err := s.ResolveDescriptions(context.Background(), in)
	if _, resetErr := s.db.Exec("UPDATE description_summary_state SET overflow=false WHERE tenant_id=?", tenant); resetErr != nil {
		t.Fatal(resetErr)
	}
	if err != nil || !reflect.DeepEqual(fast, slow) {
		t.Fatalf("summary differs from profile resolution: fast=%+v slow=%+v error=%v", fast, slow, err)
	}
	return fast
}

// Independent presence oracle over raw JSON, rather than profiles or summaries.
// Null is present; array descendants are observed if any element has the path.
func rawPathPresent(value any, path []Segment) bool {
	if len(path) == 0 {
		return true
	}
	if path[0].Array {
		array, ok := value.([]any)
		if !ok {
			return false
		}
		for _, child := range array {
			if rawPathPresent(child, path[1:]) {
				return true
			}
		}
		return false
	}
	object, ok := value.(map[string]any)
	if !ok {
		return false
	}
	child, exists := object[path[0].Key]
	return exists && rawPathPresent(child, path[1:])
}

func TestDescriptionSummariesMutationDifferential(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	addScope(t, s, "t", "a", Scope{Collections: []string{"a"}})
	addScope(t, s, "t", "ab", Scope{Collections: []string{"a", "b"}})
	addDescription(t, s, "t", "general", DescriptionBody{TenantWide: true, Text: "All records"})
	addDescription(t, s, "t", "a", DescriptionBody{ScopeID: "a", Text: "Collection a"})
	addDescription(t, s, "t", "optional", DescriptionBody{TenantWide: true, Field: &FieldTarget{Segments: []Segment{{Key: "optional"}}}, Text: "Optional field"})
	addDescription(t, s, "t", "optional-ab", DescriptionBody{ScopeID: "ab", Field: &FieldTarget{Segments: []Segment{{Key: "optional"}}}, Text: "Optional scoped field"})
	addDescription(t, s, "t", "element", DescriptionBody{TenantWide: true, Field: &FieldTarget{Segments: []Segment{{Key: "items"}, {Array: true}, {Key: "value"}}}, Text: "Array value"})
	addDescription(t, s, "t", "literal", DescriptionBody{TenantWide: true, Field: &FieldTarget{Segments: []Segment{{Key: "a.b"}}}, Text: "Literal key"})
	addDescription(t, s, "t", "absent", DescriptionBody{TenantWide: true, Field: &FieldTarget{Segments: []Segment{{Key: "absent"}}}, Text: "Missing field"})
	scopedPut(t, s, "foreign", "x", "a", `{"optional":"foreign"}`)
	documents := []string{`{"optional":null,"items":[{"value":1},{"value":2}],"a.b":true}`, `{"items":[{}, {"value":null}]}`, `{"items":[],"optional":false}`, `{"items":null,"a":{"b":1}}`, `{"items":true}`, `null`, `[1,null]`}
	metadata := []string{`{"collection":"a"}`, `{"collection":"b"}`, `{}`, `{"collection":null}`, `{"collection":false}`, `{"collection":7}`, `{"collection":""}`, `{"collection":"null"}`}
	current := map[string]Input{}
	rng := rand.New(rand.NewSource(9173))
	for step := 0; step < 60; step++ {
		id := fmt.Sprintf("r%d", rng.Intn(10))
		deleting := step%5 == 0
		in := Input{RecordID: id, Data: json.RawMessage(documents[rng.Intn(len(documents))]), Metadata: json.RawMessage(metadata[rng.Intn(len(metadata))])}
		if prior, ok := current[id]; ok && step%7 == 0 {
			in, deleting = prior, false // Identical re-ingestion must not add counts.
		}
		if deleting {
			in = Input{RecordID: id}
		}
		if _, err := s.Write(ctx, "t", []Input{in}, deleting, ""); err != nil {
			t.Fatal(step, err)
		}
		if deleting {
			delete(current, id)
		} else {
			current[id] = in
		}
		for _, scope := range []Scope{{}, {Collections: []string{"a"}}, {Collections: []string{"a", "b"}}, {Collections: []string{"future"}}} {
			out := compareDescriptionRoutes(t, s, "t", scope)
			for _, d := range out.Descriptions {
				var matching, present int64
				for _, record := range current {
					var meta map[string]any
					json.Unmarshal(record.Metadata, &meta)
					collection, _ := meta["collection"].(string)
					matches := func(wanted []string) bool {
						if len(wanted) == 0 {
							return true
						}
						for _, x := range wanted {
							if x == collection {
								return true
							}
						}
						return false
					}
					if !matches(scope.Collections) || !matches(d.Selector.Collections) {
						continue
					}
					matching++
					if d.Entry.Description.Field != nil {
						var value any
						json.Unmarshal(record.Data, &value)
						if rawPathPresent(value, d.Entry.Description.Field.Segments) {
							present++
						}
					}
				}
				if d.MatchingRecords != matching || d.FieldRecords != present {
					t.Fatalf("step %d, %s: raw oracle=%d/%d summaries=%d/%d", step, d.Entry.ID, matching, present, d.MatchingRecords, d.FieldRecords)
				}
			}
		}
	}
	cat, err := s.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range cat.Fields {
		compareDescriptionRoutes(t, s, "t", Scope{Collections: []string{"a"}, CohortIDs: []string{f.CohortID}})
	}
	before := compareDescriptionRoutes(t, s, "t", Scope{})
	badRevision := int64(9999)
	_, err = s.Write(ctx, "t", []Input{{RecordID: "first", Data: json.RawMessage(`{"optional":true}`)}, {RecordID: "conflict", Data: json.RawMessage(`{}`), ExpectedRevision: &badRevision}}, false, "rollback")
	assertCode(t, err, "revision_conflict")
	after := compareDescriptionRoutes(t, s, "t", Scope{})
	if !reflect.DeepEqual(before, after) {
		t.Fatal("failed batch changed summary or versions")
	}
	// Real truncated profile: a path exceeding the canonical path budget.
	raw, _ := json.Marshal(map[string]any{strings.Repeat("x", maxProfilePathBytes): 1})
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "long", Data: raw}}, false, ""); err != nil {
		t.Fatal(err)
	}
	if out := compareDescriptionRoutes(t, s, "t", Scope{}); out.CoverageComplete {
		t.Fatal("truncation lost")
	}
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "long"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	if out := compareDescriptionRoutes(t, s, "t", Scope{}); !out.CoverageComplete {
		t.Fatal("truncation decrement lost")
	}
}

func TestDescriptionSummaryBackfillRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.duckdb")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 0; i < 35; i++ {
		scopedPut(t, s, "t", fmt.Sprintf("r%03d", i), "a", `{"v":null}`)
	}
	addDescription(t, s, "t", "v", DescriptionBody{TenantWide: true, Field: &FieldTarget{Segments: []Segment{{Key: "v"}}}, Text: "Value"})
	before := compareDescriptionRoutes(t, s, "t", Scope{})
	if err = resetDescriptionSummaries(s.db); err != nil {
		t.Fatal(err)
	}
	// Simulate one committed page, followed by interruption before the next.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 32; i++ {
		if err = changeDescriptionSummary(ctx, tx, "t", fmt.Sprintf("r%03d", i), `{"collection":"a"}`, 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = tx.Exec("UPDATE description_summary_migration SET tenant_id='t',record_id='r031' WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	after := compareDescriptionRoutes(t, s, "t", Scope{})
	if !reflect.DeepEqual(before, after) {
		t.Fatal("resumed backfill changed counts/versions")
	}
	s.Close()
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if again := compareDescriptionRoutes(t, s, "t", Scope{}); !reflect.DeepEqual(before, again) {
		t.Fatal("restart double counted")
	}
	// No raw/profile read is needed once complete; removal is test-only and
	// occurs after all mutation/backfill checks on this disposable store.
	if _, err = s.db.Exec("DROP TABLE record_profiles"); err != nil {
		t.Fatal(err)
	}
	if out, err := s.ResolveDescriptions(ctx, DescriptionResolveRequest{TenantID: "t"}); err != nil || !reflect.DeepEqual(before, out) {
		t.Fatal("summary path read profiles", err)
	}
}

func TestDescriptionSummaryOverflowPreservesIngestion(t *testing.T) {
	s := newStore(t)
	// Seed a valid boundary using isolated derived rows, avoiding thousands of
	// unrelated ingestion operations in this admission test.
	put(t, s, "t", "seed", `{"v":1}`)
	if _, err := s.db.Exec(`INSERT INTO description_summaries SELECT s.* REPLACE ('cell-'||CAST(r.i AS VARCHAR) AS collection_id) FROM description_summaries s CROSS JOIN range(?) r(i) WHERE collection_id NOT LIKE 'cell-%'`, maxDescriptionSummaryCells-1); err != nil {
		t.Fatal(err)
	}
	badRevision := int64(9999)
	_, err := s.Write(context.Background(), "t", []Input{
		{RecordID: "new", Data: json.RawMessage(`{"v":2}`), Metadata: json.RawMessage(`{"collection":"new-collection"}`)},
		{RecordID: "conflict", Data: json.RawMessage(`{}`), ExpectedRevision: &badRevision},
	}, false, "")
	assertCode(t, err, "revision_conflict")
	var rolledBack bool
	if err = s.db.QueryRow("SELECT overflow FROM description_summary_state WHERE tenant_id='t'").Scan(&rolledBack); err != nil || rolledBack {
		t.Fatal("failed batch committed overflow marker", err)
	}
	scopedPut(t, s, "t", "new", "new-collection", `{"v":2}`)
	var overflow bool
	if err := s.db.QueryRow("SELECT overflow FROM description_summary_state WHERE tenant_id='t'").Scan(&overflow); err != nil || !overflow {
		t.Fatal("missing overflow", err)
	}
	var count int
	if err := s.db.QueryRow("SELECT count(*) FROM description_summaries WHERE tenant_id='t'").Scan(&count); err != nil || count != 0 {
		t.Fatal("partial summary retained", err)
	}
	if out := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"}); out.RecordCount != 2 {
		t.Fatal("fallback lost committed record")
	}
	scopedPut(t, s, "t", "later", "a", `{"v":3}`)
	if out := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"}); out.RecordCount != 3 {
		t.Fatal("overflow blocked later ingestion")
	}
}

func TestDescriptionSummaryFieldAndByteLimits(t *testing.T) {
	for _, column := range []string{"field_entries", "body_bytes"} {
		t.Run(column, func(t *testing.T) {
			s := newStore(t)
			put(t, s, "t", "seed", `{"v":1}`)
			limit := maxDescriptionSummaryFields
			if column == "body_bytes" {
				limit = maxDescriptionSummaryBytes
			}
			// Inject a boundary counter in a disposable derived cell; this
			// tests admission without generating 65K field memberships.
			if _, err := s.db.Exec("UPDATE description_summaries SET "+column+"=? WHERE tenant_id='t'", limit); err != nil {
				t.Fatal(err)
			}
			scopedPut(t, s, "t", "new", "new", `{"v":2}`)
			var overflow bool
			if err := s.db.QueryRow("SELECT overflow FROM description_summary_state WHERE tenant_id='t'").Scan(&overflow); err != nil || !overflow {
				t.Fatal("budget not enforced", err)
			}
			if out := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "t"}); out.RecordCount != 2 {
				t.Fatal("budget lost committed records")
			}
		})
	}
}

func TestDescriptionSummaryLargeScopeExact(t *testing.T) {
	s := descriptionScaleFixture(t, 100000)
	out := resolveDescriptions(t, s, DescriptionResolveRequest{TenantID: "bench"})
	if out.RecordCount != 100000 || out.Descriptions[0].FieldRecords != 100000 || !out.CoverageComplete {
		t.Fatal(out)
	}
}
