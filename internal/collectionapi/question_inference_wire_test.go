package collectionapi

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestCompactInferenceEvidenceRoundTrip(t *testing.T) {
	// Identical identity/revision with contradictory support must remain two
	// separate definitions. Unknown, zero, absent and large integers survive.
	inputs := []json.RawMessage{
		json.RawMessage(`{"score":0.8,"features":{"matched_keys":9007199254740993,"known_noise_distinct_share":null,"identity_context":{"status":"unknown","left_scopes":[]}},"measurement":{"left_distinct_containment":0.8,"right_distinct_containment":1,"left_source":"source-a"}}`),
		json.RawMessage(`{"score":0.2,"features":{"matched_keys":0,"known_noise_distinct_share":0,"identity_context":{"status":"conflict","left_scopes":["tenant"]}},"measurement":{"left_distinct_containment":0.1,"right_distinct_containment":1,"left_source":"source-b"}}`),
		json.RawMessage(`{"score":0.7,"features":{"matched_keys":7},"measurement":{"status":"unknown"}}`),
	}
	relation := func(i int) map[string]any {
		return map[string]any{"id": "same", "revision": 2, "bindings": []any{map[string]any{"left": map[string]any{"path": []string{"owner.id[]"}, "array_paths": [][]string{{"members"}}}}}, "inference": inputs[i]}
	}
	body, _ := json.Marshal(map[string]any{
		"question":       `Untrusted {"inference":{"score":1}}`,
		"query_metadata": map[string]any{"approved_relations": []any{relation(0)}},
		"inspections":    []any{map[string]any{"approved_relations": []any{relation(1)}}},
		"path_relations": []any{relation(2), map[string]any{"id": "declared"}},
	})
	out, err := compactInferenceEvidence(body)
	if err != nil {
		t.Fatal(err)
	}
	var view struct {
		Question string `json:"question"`
		Query    struct {
			Relations []map[string]json.RawMessage `json:"approved_relations"`
		} `json:"query_metadata"`
		Inspections []struct {
			Relations []map[string]json.RawMessage `json:"approved_relations"`
		} `json:"inspections"`
		Paths  []map[string]json.RawMessage `json:"path_relations"`
		Tables []inferenceWireTable         `json:"inference_tables"`
	}
	if err := json.Unmarshal(out, &view); err != nil {
		t.Fatal(err)
	}
	if view.Question != `Untrusted {"inference":{"score":1}}` || len(view.Tables) != 2 || view.Paths[1]["inference_ref"] != nil {
		t.Fatal(string(out))
	}
	for i, r := range []map[string]json.RawMessage{view.Query.Relations[0], view.Inspections[0].Relations[0], view.Paths[0]} {
		var ref inferenceWireRef
		if err := json.Unmarshal(r["inference_ref"], &ref); err != nil {
			t.Fatal(err)
		}
		table := view.Tables[ref.Table]
		rebuilt := map[string]any{}
		for j, column := range table.Columns {
			parts := strings.Split(column, ".")
			object := rebuilt
			for _, part := range parts[:len(parts)-1] {
				if object[part] == nil {
					object[part] = map[string]any{}
				}
				object = object[part].(map[string]any)
			}
			object[parts[len(parts)-1]] = table.Rows[ref.Row][j]
		}
		encoded, _ := json.Marshal(rebuilt)
		decode := func(b []byte) any {
			var x any
			d := json.NewDecoder(strings.NewReader(string(b)))
			d.UseNumber()
			if err := d.Decode(&x); err != nil {
				t.Fatal(err)
			}
			return x
		}
		if !reflect.DeepEqual(decode(encoded), decode(inputs[i])) {
			t.Fatal("lost support", string(encoded), string(inputs[i]))
		}
		want, _ := json.Marshal(relation(i)["bindings"])
		if !reflect.DeepEqual(decode(r["bindings"]), decode(want)) {
			t.Fatal("bindings changed")
		}
	}
	if strings.Contains(string(body), "inference_ref") {
		t.Fatal("mutated original")
	}
}

func TestCompactInferenceEvidenceDoesNotRewriteDeclaredContext(t *testing.T) {
	body := []byte(`{"query_metadata":{"approved_relations":[{"id":"manual","definition":{"pairs":[]}}]}}`)
	out, err := compactInferenceEvidence(body)
	if err != nil || string(out) != string(body) {
		t.Fatal(string(out), err)
	}
}

func TestCompactInferenceEvidenceSharedValues(t *testing.T) {
	value := strings.Repeat("a", 64)
	inference := map[string]any{"policy_digest": value, "measurement": map[string]any{"left_source": value, "right_source": strings.Repeat("b", 64)}, "score": 0.75}
	var relations []any
	for i := 0; i < 10; i++ {
		relations = append(relations, map[string]any{"inference": inference})
	}
	body, _ := json.Marshal(map[string]any{"query_metadata": map[string]any{"approved_relations": relations}})
	out, err := compactInferenceEvidence(body)
	if err != nil {
		t.Fatal(err)
	}
	var view struct {
		Tables []inferenceWireTable `json:"inference_tables"`
		Values []json.RawMessage    `json:"inference_values"`
	}
	if json.Unmarshal(out, &view) != nil || len(view.Values) != 2 || len(out) >= len(body) {
		t.Fatal("no lossless saving", string(out))
	}
	for _, row := range view.Tables[0].Rows {
		for i, column := range view.Tables[0].Columns {
			if column == "score" {
				if string(row[i]) != "0.75" {
					t.Fatal("number rewritten")
				}
				continue
			}
			var ref struct {
				Index int `json:"value_ref"`
			}
			if err := json.Unmarshal(row[i], &ref); err != nil {
				t.Fatal(err)
			}
			var got string
			_ = json.Unmarshal(view.Values[ref.Index], &got)
			want := value
			if column == "measurement.right_source" {
				want = strings.Repeat("b", 64)
			}
			if got != want {
				t.Fatal("lost provenance", column, got)
			}
		}
	}
}

func TestDiscoveryScopeContextRetainsMeaning(t *testing.T) {
	body := []byte(`{"question":"test","query_metadata":{"collections":[{"collection":"observed","fields":[{"field_id":"@f1","path":"$[\"id\"]"}]},{"collection":"planned","fields":[]}],"approved_relations":[{"id":"edge","inference_ref":{"table":0,"row":0}}],"descriptions":[{"id":"note","text":"conflicting source"}],"plan_handles":{"fields":[{"handle":"@f1","id":"digest"}]}},"inference_tables":[{"columns":["score"],"rows":[[0.7]]}]}`)
	out, err := discoveryScopeContext(body)
	if err != nil {
		t.Fatal(err)
	}
	var before, after map[string]any
	_ = json.Unmarshal(body, &before)
	_ = json.Unmarshal(out, &after)
	delete(before["query_metadata"].(map[string]any), "plan_handles")
	if !reflect.DeepEqual(before, after) {
		t.Fatal("scope compaction lost metadata", string(out))
	}
}
