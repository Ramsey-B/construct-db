package collectionapi

import "encoding/json"

const candidateMatchInstructions = `A candidate match with match_ref inherits its retrieval properties (kind, text, path)
from candidate_match_definitions[match_ref] in THIS input; its field_id stays on the match.
These are retrieval hints, not selectable query fields or relationship authority.

`

// Repeated path evidence across competing collections is common. Factor the
// identical retrieval properties, not the candidates or their distinct field IDs.
func compactCandidateEvidence(body []byte, instructions string) ([]byte, string, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, "", err
	}
	if _, exists := root["candidate_match_definitions"]; exists || root["candidates"] == nil {
		return body, instructions, nil
	}
	var cards []map[string]json.RawMessage
	if err := json.Unmarshal(root["candidates"], &cards); err != nil {
		return nil, "", err
	}
	definitions := []json.RawMessage{}
	indices := map[string]int{}
	for _, card := range cards {
		if card["matches"] == nil || string(card["matches"]) == "null" {
			continue
		}
		var matches []map[string]json.RawMessage
		if err := json.Unmarshal(card["matches"], &matches); err != nil {
			return nil, "", err
		}
		for i, match := range matches {
			// Already referenced matches cannot acquire a dangling second level.
			if match["match_ref"] != nil {
				return body, instructions, nil
			}
			id, hasID := match["field_id"]
			delete(match, "field_id")
			definition, _ := json.Marshal(match)
			index, exists := indices[string(definition)]
			if !exists {
				index = len(definitions)
				indices[string(definition)] = index
				definitions = append(definitions, definition)
			}
			ref, _ := json.Marshal(index)
			matches[i] = map[string]json.RawMessage{"match_ref": ref}
			if hasID {
				matches[i]["field_id"] = id
			}
		}
		card["matches"], _ = json.Marshal(matches)
	}
	if len(definitions) == 0 {
		return body, instructions, nil
	}
	root["candidates"], _ = json.Marshal(cards)
	root["candidate_match_definitions"], _ = json.Marshal(definitions)
	compact, err := json.Marshal(root)
	if err != nil {
		return nil, "", err
	}
	if len(compact)+len(candidateMatchInstructions) >= len(body) {
		return body, instructions, nil
	}
	return compact, candidateMatchInstructions + instructions, nil
}
