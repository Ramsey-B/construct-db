package lakerecords

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"jsonstorage/internal/jsonprofile"
)

// RecordEvidenceVersion is a compact row-integrity profile. Collection schema,
// cardinality and examples are derived once per immutable lake cut; copying them
// into every record would make both ingest CPU and storage grow unnecessarily.
const RecordEvidenceVersion = "json-record-evidence-v1"

type recordEvidenceDocument struct {
	Version  string             `json:"version"`
	Source   jsonprofile.Source `json:"source"`
	Complete bool               `json:"coverage_complete"`
	Reasons  []string           `json:"incomplete_reasons,omitempty"`
}

type evidenceFrame struct {
	object       bool
	expectingKey bool
	keys         map[string]struct{}
}

// recordEvidence proves whether every object path in one already-valid JSON
// record is unambiguous. On a bounded-parser limit or duplicate key it emits the
// same recoverable reason used by raw query coverage, which validates only the
// requested paths directly before returning data. It never claims absence or
// supplies collection-schema statistics.
func recordEvidence(raw []byte, source jsonprofile.Source, limits jsonprofile.Limits) ([]byte, error) {
	doc := recordEvidenceDocument{Version: RecordEvidenceVersion, Source: source, Complete: true}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	stack := make([]evidenceFrame, 0, min(limits.Depth, 16))
	tokens := 0
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		tokens++
		if tokens > limits.Tokens {
			doc.Complete = false
			doc.Reasons = []string{"token_budget"}
			break
		}
		if delim, ok := token.(json.Delim); ok {
			switch delim {
			case '{', '[':
				if len(stack) > 0 && stack[len(stack)-1].object && !stack[len(stack)-1].expectingKey {
					stack[len(stack)-1].expectingKey = true
				}
				frame := evidenceFrame{object: delim == '{', expectingKey: delim == '{'}
				if frame.object {
					frame.keys = map[string]struct{}{}
				}
				stack = append(stack, frame)
				if len(stack) > limits.Depth {
					doc.Complete = false
					doc.Reasons = []string{"depth_budget"}
					break
				}
			case '}', ']':
				if len(stack) == 0 {
					return nil, errors.New("invalid JSON evidence stack")
				}
				stack = stack[:len(stack)-1]
			}
			if !doc.Complete {
				break
			}
			continue
		}
		if len(stack) == 0 || !stack[len(stack)-1].object {
			continue
		}
		frame := &stack[len(stack)-1]
		if !frame.expectingKey {
			frame.expectingKey = true
			continue
		}
		key, ok := token.(string)
		if !ok {
			return nil, errors.New("non-string JSON object key")
		}
		if _, duplicate := frame.keys[key]; duplicate {
			doc.Complete = false
			doc.Reasons = []string{"duplicate_object_keys"}
			break
		}
		frame.keys[key] = struct{}{}
		frame.expectingKey = false
	}
	return json.Marshal(doc)
}
