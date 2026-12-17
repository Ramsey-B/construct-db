package lakerecords

import (
	"context"
	"encoding/json"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

func TestSelectedJoinEquality(t *testing.T) {
	cat, _, _ := querytest.PlanFixture()
	base := publishedCostPlan("field_selective")
	for _, tc := range []struct {
		name, side, field, kind, op, literal, want string
		valid                                      bool
	}{
		{"array", "assets", "user", "string", "eq", `"u1"`, "u1", true},
		{"exact integer", "assets", "user", "integer", "eq", `9007199254740993`, "9007199254740993", true},
		{"negative integer", "assets", "user", "integer", "eq", `-9223372036854775808`, "-9223372036854775808", true},
		{"other collection", "people", "user", "string", "eq", `"u1"`, "", false},
		{"other field", "assets", "realm", "string", "eq", `"u1"`, "", false},
		{"not equality", "assets", "user", "string", "ne", `"u1"`, "", false},
		{"null", "assets", "user", "string", "eq", `null`, "", false},
		{"wrong type", "assets", "user", "string", "eq", `1`, "", false},
		{"wide integer", "assets", "user", "integer", "eq", `9223372036854775808`, "", false},
		{"boolean", "assets", "user", "boolean", "eq", `true`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := base
			p.Predicates = []queryspec.Predicate{{Side: tc.side, Field: tc.field, Op: tc.op, Value: json.RawMessage(tc.literal)}}
			f := cat.Collections["assets"].Fields["user"]
			f.Type = tc.kind
			values, ok := selectedJoinEquality(p, "assets", "user", f)
			if ok != tc.valid || ok && (len(values) != 1 || values[0] != tc.want) {
				t.Fatal(values, ok)
			}
		})
	}
	// Branch-only predicates cannot restrict a whole source. The helper only
	// consumes the required conjunction, never a predicate in an OR branch.
	base.Predicates = nil
	base.AnyOf = []queryspec.FilterBranch{
		{Predicates: []QueryPredicate{{Side: "assets", Field: "user", Op: "eq", Value: []byte(`"u1"`)}}},
		{Predicates: []QueryPredicate{{Side: "assets", Field: "user", Op: "eq", Value: []byte(`"u2"`)}}},
	}
	if err := base.ValidateShape(); err != nil {
		t.Fatal(err)
	}
	if values, ok := selectedJoinEquality(base, "assets", "user", cat.Collections["assets"].Fields["user"]); ok || values != nil {
		t.Fatal(values, ok)
	}
	base.AnyOf = nil
	base.Predicates = []QueryPredicate{{Side: "people", Field: "principal", Op: "eq", Value: []byte(`"u1"`)}}
	if values, ok := selectedJoinEquality(base, "people", "principal", cat.Collections["people"].Fields["principal"]); !ok || !reflect.DeepEqual(values, []string{"u1"}) {
		t.Fatal(values, ok)
	}
}

func TestJoinSelectionEmptyDoesNotRead(t *testing.T) {
	r := &QueryReader{}
	for _, ids := range [][]string{nil, {}} {
		values, complete, err := r.joinSelection(context.Background(), nil, QueryCut{}, QueryPlan{}, "a", "b", ids, "f", QueryField{}, "g", QueryField{})
		if err != nil || len(values) != 0 || complete != (ids != nil) {
			t.Fatal(values, complete, err)
		}
	}
}

func TestPostingNoiseCannotAuthorizeEmpty(t *testing.T) {
	cat, _, _ := querytest.PlanFixture()
	f := cat.Collections["assets"].Fields["user"]
	id, err := selectionFieldID(cat.Tenant, "assets", f)
	if err != nil {
		t.Fatal(err)
	}
	layout := preparedDecisionLayouts(cat)["assets"]
	s := byteVolumeSnapshot("assets", 1, layout)
	s.publication, err = queryspec.NewPreparedPublication(*s.projectionArtifact, layout, cat.Tenant, "assets")
	if err != nil {
		t.Fatal(err)
	}
	cat.Collections["assets"] = QueryCollection{Fields: map[string]QueryField{id: f}}
	r := &QueryReader{protectCuts: true, publishedFieldContracts: true, postingReader: &FieldValueLakeReader{}}
	cut := QueryCut{tenant: cat.Tenant, tables: map[string]TableSnapshot{"assets": s}}
	for _, value := range fieldvalue.KnownNoiseTokens() {
		wire, _ := json.Marshal(value)
		plan := publishedCostPlan("field_selective")
		plan.Predicates = []QueryPredicate{{Side: "assets", Field: id, Op: queryspec.OpEqual, Value: wire}}
		out, err := r.withPostingSelections(context.Background(), cut, cat, plan)
		if err != nil || out.tables["assets"].selection != nil {
			t.Fatal(value, err)
		}
		// Both paths must stop before accessing the deliberately nil admission/DB.
		ids, complete, err := r.joinSelection(context.Background(), nil, cut, plan, "assets", "people", []string{"a"}, id, f, "principal", f)
		if err != nil || complete || ids != nil {
			t.Fatal(value, ids, complete, err)
		}
	}
}

func TestSelectedTypedJoinValues(t *testing.T) {
	ctx := context.Background()
	db := stageTestDB(t)
	cat, records, _ := querytest.PlanFixture()
	for col, layout := range preparedDecisionLayouts(cat) {
		path := filepath.Join(t.TempDir(), col+".parquet")
		if _, err := writeByteVolumeUnit(ctx, db, col, 0, 4, path, layout); err != nil {
			t.Fatal(err)
		}
		s := byteVolumeSnapshot(col, 4, layout)
		s.artifactFilesVariable = "selected_" + col
		if _, err := db.Exec("SET VARIABLE " + s.artifactFilesVariable + " = [" + bulkSQLLiteral(path) + "]"); err != nil {
			t.Fatal(err)
		}
		s.projectionArtifact.FileCount = 1
		s.projectionArtifact.FilesHash = hashString("local selected join values fixture")
		var err error
		s.fieldContracts, err = queryspec.NewPreparedFieldContracts(*s.projectionArtifact, layout, publishedCostWitnesses(col, layout, cat))
		if err != nil {
			t.Fatal(err)
		}
		s.publication, err = queryspec.NewPreparedPublication(*s.projectionArtifact, layout, cat.Tenant, col)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for id := range records[col] {
			ids = append(ids, id+"/cfcd208495d565ef66e7dff9f98764da")
		}
		sort.Strings(ids)
		wantValues := map[string][]string{
			"assets/label":     {"A", "B", "C", "D"},
			"assets/user":      {"u1", "u1", "u1", "u2", "u1", "u3", "u1", "u1"},
			"assets/realm":     {"r1", "r1", "r1", "r1", "r2", "r1", "r1", "r1"},
			"people/principal": {"u1", "u2", "u3"},
			"people/realm":     {"r1", "r1", "r1"},
			"people/team":      {"g1", "g2", "g2"},
			"teams/code":       {"g1", "g2"},
		}
		for id, f := range cat.Collections[col].Fields {
			if f.Type != "string" {
				continue
			}
			t.Run(col+"/"+id, func(t *testing.T) {
				values, ok, err := readSelectionValues(ctx, db, cat.Tenant, col, s, f, ids, nil)
				if !s.fieldContracts.Covers(*s.projectionArtifact, layout, []QueryField{f}) {
					if err != nil || ok {
						t.Fatal("unproven field must fall back", ok, err)
					}
					return
				}
				if err != nil || !ok {
					t.Fatal(ok, err)
				}
				want, exists := wantValues[col+"/"+id]
				if !exists {
					t.Fatal("missing exact-value oracle", col, id)
				}
				for i := range want {
					if id != "label" {
						want[i] += "/cfcd208495d565ef66e7dff9f98764da"
					}
				}
				sort.Strings(want)
				sort.Strings(values)
				if !reflect.DeepEqual(values, want) {
					t.Fatal("selected values differ", values, want)
				}
				for _, value := range values {
					if strings.Contains(value, "/") && !strings.HasSuffix(value, "/cfcd208495d565ef66e7dff9f98764da") {
						t.Fatal("unselected copy", value)
					}
				}
				missing, ok, err := readSelectionValues(ctx, db, cat.Tenant, col, s, f, []string{"absent"}, nil)
				if err != nil || !ok || len(missing) != 0 {
					t.Fatal(missing, ok, err)
				}
				untrusted := s
				untrusted.publication = nil
				if _, ok, err := readSelectionValues(ctx, db, cat.Tenant, col, untrusted, f, ids, nil); err != nil || ok {
					t.Fatal("untrusted read", ok, err)
				}
			})
		}
	}
}
