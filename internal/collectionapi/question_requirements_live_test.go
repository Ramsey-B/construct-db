package collectionapi

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/schemacatalog"
)

// A scope-only timing diagnostic, NOT an end-to-end accuracy qualification.
// Reuses failed model INPUTS; reference scopes are used only after the response.
func TestRequirementScopeLiveProbe(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit finite live probe")
	}
	log, err := os.ReadFile("../../tests/lakecontract/questions-growth-live-inferred-mixed-requirement-graph-2026-10-19.log")
	if err != nil {
		t.Fatal(err)
	}
	p, err := modelwire.FromEnv(os.Getenv)
	if err != nil || p == nil {
		t.Fatal("configured provider required", err)
	}
	defer p.Client().CloseIdleConnections()
	tested := 0
	for _, line := range strings.Split(string(log), "\n") {
		at := strings.Index(line, "synthetic_trace call=2 metadata=")
		if at < 0 {
			continue
		}
		raw := line[at+len("synthetic_trace call=2 metadata="):]
		end := strings.Index(raw, " proposal=")
		if end < 0 {
			t.Fatal("missing retained proposal boundary")
		}
		body := []byte(raw[:end])
		var view struct {
			Question   string                         `json:"question"`
			Intent     *RetrievalIntent               `json:"retrieval_intent"`
			Candidates []schemacatalog.CollectionCard `json:"candidates"`
			Groups     []struct {
				Collections []string `json:"collections"`
			} `json:"schema_groups"`
			Edges []discoveryInspectionEdge `json:"relation_overviews"`
		}
		if err := json.Unmarshal(body, &view); err != nil {
			t.Fatal(err)
		}
		want := []string{}
		name := ""
		switch {
		case strings.Contains(view.Question, "total quoted cost"):
			name, want = "sum", []string{"m12", "m28"}
		case strings.Contains(view.Question, "thermal"):
			name, want = "described", []string{"n31"}
		default:
			continue
		}
		tested++
		t.Run(name, func(t *testing.T) {
			n := newRequirementNavigation(view.Intent)
			known := map[string]int64{}
			for _, card := range view.Candidates {
				known[card.Collection] = card.Generation
			}
			for _, group := range view.Groups {
				for _, id := range group.Collections {
					known[id] = 1
				}
			}
			for _, edge := range view.Edges {
				known[edge.Left], known[edge.Right] = 1, 1
			}
			schema := discoverySchema(known, nil, nil)
			server := &Server{options: Options{Meaning: &pagedMeaning{}}}
			server.finalizeDiscoverySchema(schema, known, true)
			_, schema = n.wire(discoveryContext{}, known, schema)
			schema = compactQuestionSchema(schema)
			start := time.Now()
			out, err := p.ProposeStructured(context.Background(), requirementScopeInstructions+discoveryAmbiguityInstructions+questionExclusionInstructions+discoveryRelationshipViewInstructions, body, schema)
			t.Logf("scope_probe case=%s elapsed_ms=%d response=%s error=%v", name, time.Since(start).Milliseconds(), out, err)
			d, ok := decodeDiscovery(out)
			sort.Strings(d.Collections)
			if err != nil || !ok || d.Action != "select" || !reflect.DeepEqual(d.Collections, want) {
				t.Fatal("scope-only diagnostic failed")
			}
		})
	}
	if tested != 2 {
		t.Fatal("expected two retained inputs", tested)
	}
}
