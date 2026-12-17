package collectionapi

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func expandCandidateMatches(t *testing.T, body []byte) []byte {
	t.Helper()
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		t.Fatal(err)
	}
	if root["candidate_match_definitions"] == nil {
		return body
	}
	var definitions []map[string]json.RawMessage
	var cards []map[string]json.RawMessage
	if err := json.Unmarshal(root["candidate_match_definitions"], &definitions); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(root["candidates"], &cards); err != nil {
		t.Fatal(err)
	}
	for _, card := range cards {
		if card["matches"] == nil || string(card["matches"]) == "null" {
			continue
		}
		var matches []map[string]json.RawMessage
		if err := json.Unmarshal(card["matches"], &matches); err != nil {
			t.Fatal(err)
		}
		for i, match := range matches {
			if match["match_ref"] == nil {
				continue
			}
			var index int
			if err := json.Unmarshal(match["match_ref"], &index); err != nil || index < 0 || index >= len(definitions) {
				t.Fatal("dangling reference", index, err)
			}
			full := map[string]json.RawMessage{}
			for k, v := range definitions[index] {
				full[k] = v
			}
			if id, ok := match["field_id"]; ok {
				full["field_id"] = id
			}
			matches[i] = full
		}
		card["matches"], _ = json.Marshal(matches)
	}
	root["candidates"], _ = json.Marshal(cards)
	delete(root, "candidate_match_definitions")
	out, _ := json.Marshal(root)
	return out
}

func TestCompactCandidateEvidenceLossless(t *testing.T) {
	var cards []any
	for i := 0; i < 20; i++ {
		var matches []any
		for j := 0; j < 4; j++ {
			match := map[string]any{"kind": "field", "text": "material", "path": `$["literal.key[]"][]["material"]`, "field_id": fmt.Sprintf("%064d", i*4+j), "large": json.RawMessage("9007199254740993")}
			if i == 0 && j == 0 {
				delete(match, "field_id")
			}
			if i == 0 && j == 1 {
				match["field_id"] = ""
			}
			if i == 0 && j == 2 {
				match["field_id"] = nil
			}
			matches = append(matches, match)
		}
		cards = append(cards, map[string]any{"collection": fmt.Sprint(i), "score": i, "matches": matches})
	}
	before, _ := json.Marshal(map[string]any{"candidates": cards, "question": `untrusted {"match_ref":0}`})
	compact, instructions, err := compactCandidateEvidence(before, "original instructions")
	if err != nil || len(compact)+len(candidateMatchInstructions) >= len(before) || !strings.HasPrefix(instructions, candidateMatchInstructions) {
		t.Fatal("no saving", err)
	}
	decode := func(b []byte) any {
		var v any
		d := json.NewDecoder(strings.NewReader(string(b)))
		d.UseNumber()
		if err := d.Decode(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	if !reflect.DeepEqual(decode(before), decode(expandCandidateMatches(t, compact))) {
		t.Fatal("lost candidate property or exact value")
	}
	again, againInstructions, err := compactCandidateEvidence(compact, instructions)
	if err != nil || string(again) != string(compact) || againInstructions != instructions {
		t.Fatal("non-idempotent references")
	}
	t.Logf("candidate wire bytes before=%d after_with_instructions=%d", len(before), len(compact)+len(candidateMatchInstructions))
}
