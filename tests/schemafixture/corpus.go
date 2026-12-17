// Package schemafixture supplies synthetic cross-domain acceptance data and an
// independent full-tree reference oracle. It is test support, not product code.
package schemafixture

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
)

type Step struct {
	Key   string
	Array bool
}
type Domain struct {
	Name        string
	Steps       []Step
	Left, Right string
}

func Domains() []Domain {
	return []Domain{
		{"device-inventory", []Step{{Key: "detectedApps"}, {Array: true}}, "displayName", "version"},
		{"identity", []Step{{Key: "profile"}, {Key: "memberships"}, {Array: true}}, "group", "role"},
		{"cloud", []Step{{Key: "Reservations"}, {Array: true}, {Key: "Instances"}, {Array: true}, {Key: "Tags"}, {Array: true}}, "Key", "Value"},
		{"commerce", []Step{{Key: "lines"}, {Array: true}}, "sku", "variant"},
		{"lab", []Step{{Key: "lab.data[]"}, {Key: "runs"}, {Array: true}, {Array: true}}, "analyte", "unit"},
		{"root-array", []Step{{Array: true}}, "name", "state"},
	}
}

func (d Domain) Paths() (string, string) {
	p := "$"
	for _, step := range d.Steps {
		if step.Array {
			p += "[]"
		} else {
			b, _ := json.Marshal(step.Key)
			p += "[" + string(b) + "]"
		}
	}
	a, _ := json.Marshal(d.Left)
	b, _ := json.Marshal(d.Right)
	return p + "[" + string(a) + "]", p + "[" + string(b) + "]"
}

// Document varies shape within each collection. Epoch 1 introduces type drift;
// epoch 2 removes obsolete fields and restores a uniform scalar type. Values are
// synthetic, not exact claims about any vendor's current API contract.
func (d Domain) Document(seed int64, index, epoch int) string {
	r := rand.New(rand.NewSource(seed + int64(index*101+epoch*1009)))
	cell := func(a, b string) map[string]any { return map[string]any{d.Left: a, d.Right: b} }
	var cells []any
	switch (index + epoch) % 4 {
	case 0:
		cells = []any{cell("target", "chosen"), cell("other", "other")}
	case 1:
		cells = []any{cell("target", "other"), cell("other", "chosen")} // cross-element trap
	case 2:
		cells = []any{cell("target", "chosen"), cell("target", "chosen")} // count parents once
	case 3:
		cells = []any{}
	}
	// Build prefix without relying on query path decoding. A final array step
	// denotes the cells already allocated above; preceding array steps wrap them.
	var body any = cells
	for i := len(d.Steps) - 2; i >= 0; i-- {
		step := d.Steps[i]
		if step.Array {
			body = []any{body}
		} else {
			body = map[string]any{step.Key: body}
		}
	}
	meta := map[string]any{
		"ID": fmt.Sprintf("%d-%d", seed, index), "id": index, "": true,
		"literal.dot": map[string]any{"slash/key": true, "[]": "literal", "quote\"": "ok"},
		"uuid":        "550e8400-e29b-41d4-a716-446655440000",
		"date":        "2026-10-12", "timestamp": "2026-10-12T14:15:16.123Z",
		"amount":  json.Number(fmt.Sprintf("%d", 9007199254740993+int64(index))),
		"decimal": json.Number("1.2300"), "exponent": json.Number("123e-2"),
		"wide": json.Number("9223372036854775808"), "emptyObject": map[string]any{}, "emptyArray": []any{},
		"drift": "stable", "mixed": []any{index, "1", true, nil, map[string]any{"child": false}},
	}
	if index%3 == 0 {
		meta["optional"] = nil
	} else if index%3 == 1 {
		meta["optional"] = "present"
	}
	if index%2 == 1 {
		meta["date"] = "2026-02-30"
		meta["uuid"] = "not-a-uuid"
		meta["timestamp"] = "not-a-time"
	}
	if epoch < 2 {
		meta[fmt.Sprintf("retire-%d", index)] = true
	}
	if epoch == 1 && index%2 == 0 {
		meta["drift"] = map[string]any{"nested": index}
	}
	meta["random"] = r.Intn(10000)
	if obj, ok := body.(map[string]any); ok {
		obj["metadata"] = meta
	} else {
		cells = append(cells, map[string]any{"metadata": meta})
		body = cells
	}
	b, _ := json.MarshalIndent(body, "", " ")
	return " \n" + string(b) + "\n" // exact byte retrieval must retain this whitespace
}

func IDs(records map[string]string) []string {
	ids := make([]string, 0, len(records))
	for id := range records {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (d Domain) Matches(raw string) bool {
	root := Decode(raw)
	var visit func(any, int) bool
	visit = func(v any, i int) bool {
		if i == len(d.Steps) {
			obj, ok := v.(map[string]any)
			return ok && obj[d.Left] == "target" && obj[d.Right] == "chosen"
		}
		step := d.Steps[i]
		if step.Array {
			arr, ok := v.([]any)
			if !ok {
				return false
			}
			for _, e := range arr {
				if visit(e, i+1) {
					return true
				}
			}
			return false
		}
		obj, ok := v.(map[string]any)
		return ok && visit(obj[step.Key], i+1)
	}
	return visit(root, 0)
}
