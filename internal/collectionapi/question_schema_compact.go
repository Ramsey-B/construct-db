package collectionapi

import (
	"encoding/json"
	"fmt"
	"sort"
)

// Factor repeated enums using standard local JSON Schema definitions. Every
// enum value and constraint is unchanged; no field is removed or made arbitrary.
// Apply after composing discovery branches so references are rooted correctly.
func compactQuestionSchema(schema map[string]any) map[string]any {
	if _, exists := schema["$defs"]; exists {
		return schema
	} // Never overwrite another schema's references.
	counts := map[string]int{}
	var scan func(any)
	scan = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if _, ok := v["enum"]; ok {
				b, _ := json.Marshal(v)
				counts[string(b)]++
			}
			for _, child := range v {
				scan(child)
			}
		case []any:
			for _, child := range v {
				scan(child)
			}
		}
	}
	scan(schema)
	keys := []string{}
	for key, count := range counts {
		if count > 1 && (count-1)*len(key) > count*40+64 {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return schema
	}
	sort.Strings(keys)
	refs, defs := map[string]string{}, map[string]any{}
	for i, key := range keys {
		name := fmt.Sprintf("enum_%d", i)
		refs[key] = name
		var value map[string]any
		_ = json.Unmarshal([]byte(key), &value)
		defs[name] = value
	}
	var rewrite func(any) any
	rewrite = func(v any) any {
		switch v := v.(type) {
		case map[string]any:
			if _, ok := v["enum"]; ok {
				b, _ := json.Marshal(v)
				if name, ok := refs[string(b)]; ok {
					return map[string]any{"$ref": "#/$defs/" + name}
				}
			}
			out := map[string]any{}
			for k, child := range v {
				out[k] = rewrite(child)
			}
			return out
		case []any:
			out := make([]any, len(v))
			for i, child := range v {
				out[i] = rewrite(child)
			}
			return out
		default:
			return v
		}
	}
	out := rewrite(schema).(map[string]any)
	out["$defs"] = defs
	return out
}
