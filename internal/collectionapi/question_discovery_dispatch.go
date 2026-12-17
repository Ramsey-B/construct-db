package collectionapi

import (
	"encoding/json"
	"strings"
)

// Applies only model-wire changes. No evidence, alternatives, scopes or tools
// are removed, and server-side replay retains the original full definitions.
func compactDiscoveryDispatch(body []byte, schema map[string]any, instructions string, followUp bool) ([]byte, map[string]any, string, error) {
	addDiscoveryInspectionPageSchema(schema, body)
	encoded, err := json.Marshal(schema)
	if err != nil {
		return nil, nil, "", err
	}
	if len(body)+len(encoded)+len(instructions) <= discoveryContextBytes {
		return body, schema, instructions, nil
	}
	instructions = compactDiscoveryInstructions(instructions, followUp)
	schema = compactQuestionSchema(schema)
	body, instructions, err = compactCandidateEvidence(body, instructions)
	if err != nil {
		return nil, nil, "", err
	}
	// Prepared-query paths may have already encoded support. Re-encoding would
	// overwrite tables referenced by earlier rows if any full objects remained.
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, nil, "", err
	}
	if _, encoded := root["inference_tables"]; !encoded {
		compact, err := compactInferenceEvidence(body)
		if err != nil {
			return nil, nil, "", err
		}
		if len(compact)+len(inferenceTableInstructions) < len(body) {
			body = compact
			if !strings.Contains(instructions, inferenceTableInstructions) {
				instructions = inferenceTableInstructions + instructions
			}
		}
	}
	return body, schema, instructions, nil
}
