package collectionapi

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestCompactDiscoveryInstructionsKeepApplicableRules(t *testing.T) {
	for _, followUp := range []bool{false, true} {
		got := compactDiscoveryInstructions(discoveryDescriptionQueryInstructions, followUp)
		if strings.Contains(got, questionFollowUpInstructions) != followUp {
			t.Fatal("follow-up contract lost or needlessly included")
		}
		queryRules := strings.TrimPrefix(questionPlanningInstructions, questionFollowUpInstructions)
		if !strings.Contains(got, queryRules) || !strings.Contains(got, "ALL requested conditions") || !strings.Contains(got, "more_descriptions/more_relations") || !strings.Contains(got, compactDiscoveryReferenceInstructions) {
			t.Fatal("query, completeness or grounding rules changed")
		}
		if !followUp && len(discoveryDescriptionQueryInstructions)-len(got) < 2400 {
			t.Fatal("dormant and repeated instructions not removed")
		}
	}
}

func TestQuestionFieldWireOmitsProfilerCountsAndInternals(t *testing.T) {
	profile := jsonprofile.Field{
		Types:            map[string]int64{"string": 9000, "null": 2},
		Formats:          map[string]int64{"uuid-shaped": 8000},
		DistinctEstimate: 8999,
		Cardinality:      jsonprofile.Cardinality{Algorithm: "kmv", Coverage: "complete"},
	}
	field := QuestionField{
		ID: "field", Types: profile.Types, Formats: profile.Formats,
		CardinalityClass: questionCardinalityClass(profile),
	}
	raw, err := json.Marshal(field)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if field.CardinalityClass != "near_unique" || strings.Contains(text, "9000") ||
		strings.Contains(text, "8000") || strings.Contains(text, "kmv") ||
		!strings.Contains(text, `"cardinality_class":"near_unique"`) {
		t.Fatalf("unsafe field wire: %s", text)
	}
}

func TestDiscoveryFieldCompactionRoundTrip(t *testing.T) {
	meta := QuestionContext{}
	for c := 0; c < 8; c++ {
		col := QuestionCollection{Collection: fmt.Sprint(c), FieldsPartial: true}
		for f := 0; f < 4; f++ {
			field := QuestionField{ID: fmt.Sprintf("%064d", c*4+f), Path: fmt.Sprintf(`$["array"][]["f%d"]`, f), Arrays: []string{`$["array"][]`}, Types: map[string]int64{"number": 9007199254740993}, ExactInt64: true, CardinalityClass: "near_unique"}
			// Different model-visible contracts must not alias another definition.
			if c == 7 && f == 3 {
				field.Types = map[string]int64{"string": 1}
				field.ExactInt64 = false
				field.CardinalityClass = "unknown"
			}
			col.Fields = append(col.Fields, field)
		}
		meta.Collections = append(meta.Collections, col)
	}
	original, _ := json.Marshal(discoveryContext{QueryMetadata: &meta})
	wire, err := compactDiscoveryFields(original, &meta)
	if err != nil || len(wire)*100 >= len(original)*85 {
		t.Fatal("missing compaction", len(original), len(wire), err)
	}
	var root struct {
		Query struct {
			Collections []struct {
				Fields []map[string]json.RawMessage `json:"fields"`
			} `json:"collections"`
		} `json:"query_metadata"`
	}
	if err := json.Unmarshal(wire, &root); err != nil {
		t.Fatal(err)
	}
	seen := map[string]QuestionField{}
	for i, col := range root.Query.Collections {
		for j, raw := range col.Fields {
			var got QuestionField
			var id, ref string
			_ = json.Unmarshal(raw["field_id"], &id)
			if b, ok := raw["definition_ref"]; ok {
				_ = json.Unmarshal(b, &ref)
				var found bool
				got, found = seen[ref]
				if !found {
					t.Fatal("dangling definition", ref)
				}
				got.ID = id
			} else {
				b, _ := json.Marshal(raw)
				if json.Unmarshal(b, &got) != nil {
					t.Fatal("invalid full field")
				}
				seen[id] = got
			}
			want := meta.Collections[i].Fields[j]
			want.Types = presenceMap(want.Types)
			want.Formats = presenceMap(want.Formats)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("lossy field", i, j, got)
			}
		}
	}
	after, _ := json.Marshal(discoveryContext{QueryMetadata: &meta})
	if string(after) != string(original) {
		t.Fatal("retained evidence mutated")
	}
	if strings.Contains(string(wire), `"algorithm"`) || strings.Contains(string(wire), `"eligible_occurrences"`) {
		t.Fatal("private cardinality evidence leaked")
	}
	fresh := QuestionContext{Collections: meta.Collections[:1]}
	b, _ := json.Marshal(discoveryContext{QueryMetadata: &fresh})
	out, _ := compactDiscoveryFields(b, &fresh)
	if strings.Contains(string(out), "definition_ref") {
		t.Fatal("cross-request definitions")
	}
}

func TestCompactQuestionSchemaIsLossless(t *testing.T) {
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "c"}}}
	for i := 0; i < 40; i++ {
		meta.Collections[0].Fields = append(meta.Collections[0].Fields, QuestionField{ID: fmt.Sprintf("%064d", i), ExactInt64: true})
	}
	schema := questionSchema(meta)
	before, _ := json.Marshal(schema)
	compact := compactQuestionSchema(schema)
	wire, _ := json.Marshal(compact)
	if len(wire) >= len(before)*3/4 {
		t.Fatal("repeated enums not factored", len(before), len(wire))
	}
	defs := compact["$defs"].(map[string]any)
	var expand func(any) any
	expand = func(v any) any {
		switch v := v.(type) {
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				full, ok := defs[strings.TrimPrefix(ref, "#/$defs/")]
				if !ok {
					t.Fatal("dangling schema ref", ref)
				}
				return full
			}
			out := map[string]any{}
			for k, child := range v {
				if k != "$defs" {
					out[k] = expand(child)
				}
			}
			return out
		case []any:
			out := make([]any, len(v))
			for i, child := range v {
				out[i] = expand(child)
			}
			return out
		default:
			return v
		}
	}
	restored, _ := json.Marshal(expand(compact))
	after, _ := json.Marshal(schema)
	if string(restored) != string(before) || string(after) != string(before) {
		t.Fatal("schema constraints changed")
	}
}
