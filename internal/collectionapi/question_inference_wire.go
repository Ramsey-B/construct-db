package collectionapi

import (
	"encoding/json"
	"sort"
	"strings"
)

// Model-wire only: each table groups inference objects having exactly the same
// leaf paths. Missing and null are different shapes/values; numbers stay raw JSON.
// Full server-side support, query admission and public responses are unchanged.
type inferenceWireTable struct {
	Columns []string            `json:"columns"`
	Rows    [][]json.RawMessage `json:"rows"`
}

type inferenceWireRef struct {
	Table int `json:"table"`
	Row   int `json:"row"`
}

const inferenceTableInstructions = `inference_tables losslessly encode relationship support. A relationship's inference_ref
selects a zero-based table and row. Match that row's values to the table's columns;
dotted column names are nested inference properties (for example measurement.left_distinct_containment).
Null means unknown, not zero. Scores rank associations, not identity guarantees.
Row cells with {"value_ref":N} refer to inference_values[N] in this SAME input.
All competing relationships remain present; this encoding changes no authority.

`

func compactInferenceEvidence(body []byte) ([]byte, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, err
	}
	var tables []inferenceWireTable
	shapes := map[string]int{}
	encodeRelations := func(raw json.RawMessage) (json.RawMessage, error) {
		var relations []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &relations); err != nil {
			return nil, err
		}
		for _, r := range relations {
			if len(r["inference"]) == 0 || string(r["inference"]) == "null" {
				continue
			}
			leaves := map[string]json.RawMessage{}
			var flatten func(string, json.RawMessage) error
			flatten = func(prefix string, raw json.RawMessage) error {
				var object map[string]json.RawMessage
				if len(raw) > 0 && raw[0] == '{' {
					if err := json.Unmarshal(raw, &object); err != nil {
						return err
					}
				}
				if len(object) == 0 {
					leaves[prefix] = raw
					return nil
				}
				for key, value := range object {
					// InferredSupport has fixed Go field names without dots. Reject
					// unexpected names instead of making the encoding ambiguous.
					if strings.Contains(key, ".") {
						return ErrInvalid
					}
					path := key
					if prefix != "" {
						path = prefix + "." + key
					}
					if err := flatten(path, value); err != nil {
						return err
					}
				}
				return nil
			}
			if err := flatten("", r["inference"]); err != nil {
				return nil, err
			}
			columns := make([]string, 0, len(leaves))
			for key := range leaves {
				columns = append(columns, key)
			}
			sort.Strings(columns)
			shape, _ := json.Marshal(columns)
			i, ok := shapes[string(shape)]
			if !ok {
				i = len(tables)
				shapes[string(shape)] = i
				tables = append(tables, inferenceWireTable{Columns: columns})
			}
			row := make([]json.RawMessage, len(columns))
			for j, column := range columns {
				row[j] = leaves[column]
			}
			r["inference_ref"], _ = json.Marshal(inferenceWireRef{Table: i, Row: len(tables[i].Rows)})
			tables[i].Rows = append(tables[i].Rows, row)
			delete(r, "inference")
		}
		return json.Marshal(relations)
	}
	encodeObject := func(raw json.RawMessage, field string) (json.RawMessage, error) {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(raw, &object); err != nil {
			return nil, err
		}
		if value, ok := object[field]; ok {
			encoded, err := encodeRelations(value)
			if err != nil {
				return nil, err
			}
			object[field] = encoded
		}
		return json.Marshal(object)
	}
	if raw, ok := root["query_metadata"]; ok {
		encoded, err := encodeObject(raw, "approved_relations")
		if err != nil {
			return nil, err
		}
		root["query_metadata"] = encoded
	}
	if raw, ok := root["inspections"]; ok {
		var inspections []json.RawMessage
		if err := json.Unmarshal(raw, &inspections); err != nil {
			return nil, err
		}
		for i, inspection := range inspections {
			encoded, err := encodeObject(inspection, "approved_relations")
			if err != nil {
				return nil, err
			}
			inspections[i] = encoded
		}
		root["inspections"], _ = json.Marshal(inspections)
	}
	if raw, ok := root["path_relations"]; ok {
		encoded, err := encodeRelations(raw)
		if err != nil {
			return nil, err
		}
		root["path_relations"] = encoded
	}
	if len(tables) == 0 {
		return body, nil
	}
	// Source digests and policy/version strings recur across many edges. Intern
	// long repeated strings only when the dictionary actually saves bytes. This
	// preserves full provenance without asking the model to reread the same hash.
	counts := map[string]int{}
	for _, table := range tables {
		for _, row := range table.Rows {
			for _, value := range row {
				if len(value) >= 32 && value[0] == '"' {
					counts[string(value)]++
				}
			}
		}
	}
	keys := make([]string, 0, len(counts))
	for key := range counts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var values []json.RawMessage
	refs := map[string]json.RawMessage{}
	for _, key := range keys {
		ref, _ := json.Marshal(map[string]int{"value_ref": len(values)})
		if counts[key]*(len(key)-len(ref)) <= len(key)+2 {
			continue
		}
		refs[key] = ref
		values = append(values, json.RawMessage(key))
	}
	if len(values) > 0 {
		for i := range tables {
			for j := range tables[i].Rows {
				for k, value := range tables[i].Rows[j] {
					if ref, ok := refs[string(value)]; ok {
						tables[i].Rows[j][k] = ref
					}
				}
			}
		}
		root["inference_values"], _ = json.Marshal(values)
	}
	root["inference_tables"], _ = json.Marshal(tables)
	return json.Marshal(root)
}
