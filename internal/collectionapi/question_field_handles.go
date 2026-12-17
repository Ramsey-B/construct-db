package collectionapi

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"jsonstorage/internal/queryspec"
)

const discoveryHandleInstructions = `Some field_id values in compact metadata are the same request-local @f plan handles.
They never replace literal values, description IDs or prose.

`

// Only issued digest IDs get handles, so an existing opaque field ID cannot
// collide with the handle namespace. No dictionary or handle is persisted.
func discoveryFieldHandles(meta QuestionContext) (map[string]string, map[string]string) {
	ids := map[string]bool{}
	for _, col := range meta.Collections {
		for _, field := range col.Fields {
			b, err := hex.DecodeString(field.ID)
			if err != nil || len(b) != 32 {
				return nil, nil
			}
			// Preserve explicit identity references in prose, not just field paths.
			mentioned := strings.Contains(meta.Question, field.ID)
			for _, note := range meta.Descriptions {
				mentioned = mentioned || strings.Contains(note.Text, field.ID)
			}
			for _, rel := range meta.Relations {
				mentioned = mentioned || strings.Contains(rel.Definition.Description, field.ID)
			}
			if mentioned {
				continue
			}
			ids[field.ID] = true
		}
	}
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	toWire, toStable := map[string]string{}, map[string]string{}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, nil
	}
	prefix := "@f" + base64.RawURLEncoding.EncodeToString(nonce[:]) + "_"
	for i, id := range ordered {
		handle := fmt.Sprintf("%s%d", prefix, i)
		toWire[id], toStable[handle] = handle, id
	}
	return toWire, toStable
}

// Rewrite only typed field-reference positions. Prose, paths, examples, literal
// predicate values and transform prefixes/suffixes remain byte-value equivalent.
func fieldHandleContext(body []byte, handles map[string]string) ([]byte, error) {
	var root any
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if err := d.Decode(&root); err != nil {
		return nil, err
	}
	translate := func(v any) any {
		if id, ok := v.(string); ok {
			if h, found := handles[id]; found {
				return h
			}
		}
		return v
	}
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, child := range v {
				switch k {
				case "examples", "value":
					continue
				case "field_id", "definition_ref", "field", "sum_field", "left", "right":
					v[k] = translate(child)
				case "field_ids", "group_by", "fields":
					if list, ok := child.([]any); ok {
						for i := range list {
							list[i] = translate(list[i])
						}
					}
				}
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(root)
	return json.Marshal(root)
}

// Schema factoring happens AFTER this rewrite. Only plan field enums change;
// a collection whose name happens to equal a field digest is never renamed.
func fieldHandleSchema(schema map[string]any, handles map[string]string) map[string]any {
	var walk func(any) any
	replace := func(v any) any {
		node, ok := v.(map[string]any)
		if !ok {
			return v
		}
		values, ok := node["enum"].([]string)
		if !ok {
			return v
		}
		out := map[string]any{}
		for k, child := range node {
			out[k] = child
		}
		ids := append([]string(nil), values...)
		for i, id := range ids {
			if h, ok := handles[id]; ok {
				ids[i] = h
			}
		}
		out["enum"] = ids
		return out
	}
	walk = func(v any) any {
		switch v := v.(type) {
		case map[string]any:
			out := map[string]any{}
			for k, child := range v {
				if k == "field" || k == "sum_field" {
					child = replace(child)
				}
				if k == "group_by" {
					original := child.(map[string]any)
					clone := map[string]any{}
					for key, item := range original {
						clone[key] = item
					}
					clone["items"] = replace(clone["items"])
					child = clone
				}
				out[k] = walk(child)
			}
			return out
		case []any:
			out := make([]any, len(v))
			for i, child := range v {
				out[i] = walk(child)
			}
			return out
		default:
			return v
		}
	}
	return walk(schema).(map[string]any)
}

func expandQuestionHandles(raw []byte, handles map[string]string) ([]byte, error) {
	// Decode before rewriting: duplicate/unknown keys and malformed shapes must
	// not be sanitized into valid proposals by a JSON round trip.
	p, err := queryspec.Decode(raw)
	if err != nil {
		return nil, err
	}
	fields, err := p.ReferencedFields()
	if err != nil {
		return nil, err
	}
	for _, id := range fields {
		if strings.HasPrefix(id, "@f") && handles[id] == "" {
			return nil, queryspec.ErrPlan
		}
	}
	lookup := func(id string) string {
		if full, ok := handles[id]; ok {
			return full
		}
		return id
	}
	p.SumField = lookup(p.SumField)
	for i := range p.GroupBy {
		p.GroupBy[i] = lookup(p.GroupBy[i])
	}
	for i := range p.Predicates {
		p.Predicates[i].Field = lookup(p.Predicates[i].Field)
	}
	for i := range p.AnyOf {
		for j := range p.AnyOf[i].Predicates {
			p.AnyOf[i].Predicates[j].Field = lookup(p.AnyOf[i].Predicates[j].Field)
		}
	}
	return json.Marshal(p)
}
