package collectionapi

import (
	"encoding/json"
	"testing"
)

func TestDiscoveryAdmissionIncludesDispatchSchema(t *testing.T) {
	p, _ := questionFixture(t)
	s := questionServer(t, p, nil)
	s.options.Meaning = &pathMeaning{questionMeaning: questionMeaning{revision: 1}}
	known := map[string]int64{"current": 1, "archive": 1, "objects": 1}
	for _, fence := range []bool{false, true} {
		schema := discoverySchema(known, nil, nil)
		before, _ := json.Marshal(schema)
		s.finalizeDiscoverySchema(schema, known, fence)
		admitted, _ := json.Marshal(schema)
		if len(admitted) <= len(before) {
			t.Fatal("boundary fixture must exercise late schema growth")
		}
		// This body fitted the old admission check but exceeds the actual wire
		// limit. Finalization must make admission reject it, before dispatch.
		bodyBytes := discoveryContextBytes - len(discoveryPreparedScopeInstructions) - len(before)
		if bodyBytes+len(discoveryPreparedScopeInstructions)+len(admitted) <= discoveryContextBytes {
			t.Fatal("dispatch schema growth not included")
		}
		s.finalizeDiscoverySchema(schema, known, fence)
		dispatched, _ := json.Marshal(schema)
		if string(admitted) != string(dispatched) {
			t.Fatal("schema changes after admission")
		}
		// A larger known set updates the one path action rather than creating
		// duplicates with stale enum authority.
		expanded := map[string]int64{"current": 1, "archive": 1, "objects": 1, "new": 1}
		s.finalizeDiscoverySchema(schema, expanded, fence)
		paths := 0
		for _, branch := range schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any) {
			props := branch.(map[string]any)["properties"].(map[string]any)
			if from, ok := props["from"].(map[string]any); ok {
				paths++
				if len(from["enum"].([]string)) != 4 {
					t.Fatal("stale path enum")
				}
			}
		}
		if paths != 1 {
			t.Fatal("duplicate/missing path action", paths)
		}
	}
}
