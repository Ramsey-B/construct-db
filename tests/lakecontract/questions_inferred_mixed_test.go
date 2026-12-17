package lakecontract

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/schemacatalog"
)

// Frozen mixed-catalog stress protocol. Existing questions remain regressions;
// combining them with new competitors does not make them unseen holdouts.
// @G@ groups related competitors; @N@ uniquely labels records. Neither the
// expected scopes nor reference plans reach the provider.
//
//go:embed testdata/questions-inferred-mixed-v1.json
var inferredMixedJSON []byte

// These are the five actual failed-run intent outputs, not reference scopes.
// The provider receives only these question-derived phrases and real retrieval.
//
//go:embed testdata/questions-requirement-intents-v1.json
var inferredRequirementIntents []byte

// Additional real paraphrases from the failed graph-navigation trial.
//
//go:embed testdata/questions-requirement-intents-v2.json
var inferredRequirementVariants []byte

const inferredMixedSHA = "15a7201fcfe3883fdc93afeeecc93aa27d690763500be08bab45e475c44b7a63"

func mixedInferredFixture(t *testing.T, size int) inferredDiscoveryFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(inferredMixedJSON)) != inferredMixedSHA {
		t.Fatal("frozen mixed catalog changed")
	}
	var spec struct {
		Version      string                                         `json:"version"`
		Cases        []string                                       `json:"cases"`
		Records      map[string]map[string]string                   `json:"records"`
		Descriptions []struct{ ID, Collection, Field, Text string } `json:"descriptions"`
		Additional   []breadthCase                                  `json:"additional_cases"`
		Templates    []json.RawMessage                              `json:"templates"`
	}
	if err := json.Unmarshal(inferredMixedJSON, &spec); err != nil {
		t.Fatal(err)
	}
	f := inferredDiscoveryFixture{breadthFixture: breadthFixture{Version: spec.Version, Records: spec.Records, Descriptions: spec.Descriptions}}
	cases := map[string]breadthCase{}
	for _, base := range []inferredDiscoveryFixture{loadInferredExclusion(t), loadInferredFixture(t, inferredManufacturingJSON, inferredManufacturingSHA)} {
		for col, records := range base.Records {
			if f.Records[col] != nil {
				t.Fatal("duplicate mixed collection", col)
			}
			f.Records[col] = records
		}
		f.Edges = append(f.Edges, base.Edges...)
		f.ControlEdges = append(f.ControlEdges, base.ControlEdges...)
		for _, c := range base.Cases {
			cases[c.Name] = c
		}
	}
	for _, name := range spec.Cases {
		c, ok := cases[name]
		if !ok {
			t.Fatal("missing regression", name)
		}
		f.Cases = append(f.Cases, c)
	}
	f.Cases = append(f.Cases, spec.Additional...)
	if size < len(f.Records) || len(spec.Templates) == 0 {
		t.Fatal("invalid mixed size")
	}
	remaining := size - len(f.Records)
	for i := 0; i < remaining; i++ {
		// Before the core IDs lexically, so a tied first-page result is not
		// accidentally rescued by naming every distractor after the answers.
		col := fmt.Sprintf("b%04d", i)
		raw := strings.NewReplacer("@N@", fmt.Sprintf("%04d", i), "@G@", fmt.Sprintf("%04d", i/len(spec.Templates))).Replace(string(spec.Templates[i%len(spec.Templates)]))
		f.Records[col] = map[string]string{"one": raw}
	}
	return f
}

func TestInferredMixedOracle(t *testing.T) {
	f := mixedInferredFixture(t, 100)
	g := mixedInferredFixture(t, 1000)
	if len(f.Records) != 100 || len(g.Records) != 1000 || len(f.Cases) != 7 || len(f.Descriptions) != 2 || len(f.Relationships) != 0 {
		t.Fatal("mixed contract")
	}
	for col, rows := range f.Records {
		if !reflect.DeepEqual(rows, g.Records[col]) || strings.HasPrefix(col, "archive_") {
			t.Fatal("non-nested or archive growth", col)
		}
		for _, raw := range rows {
			if !json.Valid([]byte(raw)) || strings.Contains(raw, "@G@") || strings.Contains(raw, "@N@") {
				t.Fatal("invalid expansion", col)
			}
		}
	}
	for _, c := range f.Cases {
		if c.Refusal != "" {
			continue
		}
		if _, err := holdoutOracle(holdoutFixture{Records: f.Records}, c.holdoutCase); err != nil {
			t.Fatal(c.Name, err)
		}
	}
}

func TestLakeInferredDiscoveryMixedCompiler(t *testing.T) {
	runInferredFixture(t, false, 100, mixedInferredFixture(t, 100), inferredMixedSHA)
}
func TestLakeInferredDiscoveryMixedLive(t *testing.T) {
	runInferredFixture(t, true, 100, mixedInferredFixture(t, 100), inferredMixedSHA)
}

// Isolates live query planning from collection discovery. Never count this as
// passing the question-only gate: reference scopes are intentionally supplied.
func TestLakeInferredDiscoveryMixedScopedDiagnostic(t *testing.T) {
	runInferredFixture(t, true, 100, mixedInferredFixture(t, 100), inferredMixedSHA, "scoped")
}

func TestLakeInferredDiscoveryMixedRequirementPreparation(t *testing.T) {
	runInferredFixture(t, false, 100, mixedInferredFixture(t, 100), inferredMixedSHA, "requirements")
}

func TestLakeInferredDiscoveryMixedDrafts(t *testing.T) {
	runInferredFixture(t, false, 100, mixedInferredFixture(t, 100), inferredMixedSHA, "drafts")
}

// Runs the unchanged relationship-discovery and question/path-card contract in
// independent real lake namespaces at the same time. The external qualification
// pairs each additional namespace (and its two relationship engines) with
// proportional runner/database/bucket/catalog capacity. This test never converts
// namespace count into a longer deadline, larger prompt, supplied scope or hidden
// relationship oracle.
func TestLakeInferredDiscoveryManyNamespaceDrafts(t *testing.T) {
	count := 2
	if raw := os.Getenv("LAKE_RELATIONSHIP_NAMESPACE_COUNT"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 4 {
			t.Fatal("LAKE_RELATIONSHIP_NAMESPACE_COUNT must be 1..4")
		}
		count = parsed
	}
	for i := 0; i < count; i++ {
		i := i
		t.Run(fmt.Sprintf("namespace-%02d", i+1), func(t *testing.T) {
			t.Parallel()
			t.Logf("many_namespace_rung namespaces=%d ordinal=%d collections=100 relationship_workers=2", count, i+1)
			runInferredFixture(t, false, 100, mixedInferredFixture(t, 100), inferredMixedSHA, "drafts")
		})
	}
}

// Observe only metadata actually submitted to the provider, never its proposals
// or expected plans. A complete path means all oracle edge definitions appeared
// together in at least one input, not merely somewhere across disconnected calls.
type inferredNavigationEvidence struct {
	first       map[string]bool
	collections map[string]bool
	edgeSets    []map[string]bool
	// Diagnostic-only stable identities for matching the draft's literal
	// bindings. Never passed to retrieval or the provider.
	expectedDraftEdges []collectionapi.QuestionRelation
}

type inferredPreparedEdge struct {
	ID       string                          `json:"id"`
	Left     string                          `json:"left"`
	Right    string                          `json:"right"`
	Mode     string                          `json:"mode"`
	Bindings []schemacatalog.RelationBinding `json:"bindings"`
}

type inferredPreparedCard struct {
	Collections []struct {
		Collection string `json:"collection"`
		Fields     []struct {
			Path string `json:"path"`
		} `json:"relevant_fields"`
	} `json:"collections"`
	Alternatives [][]inferredPreparedEdge `json:"edge_alternatives"`
}

func (n *inferredNavigationEvidence) observe(body []byte) {
	body = expandDraftBindingSets(body)
	var root map[string]any
	if json.Unmarshal(body, &root) != nil {
		return
	}
	if n.collections == nil {
		n.collections = map[string]bool{}
	}
	if cards, ok := root["candidates"].([]any); ok && n.first == nil {
		n.first = map[string]bool{}
		for _, item := range cards {
			if card, ok := item.(map[string]any); ok {
				if col, ok := card["collection"].(string); ok {
					n.first[col] = true
				}
			}
		}
	}
	edges := map[string]bool{}
	if root["draft_contract"] == "literal_paths_v1" {
		var draft struct {
			Groups []struct {
				Collections []string `json:"collections"`
			} `json:"schema_groups"`
			Edges []struct {
				ID          string `json:"id"`
				Left, Right string
				Mode        string                          `json:"mode"`
				Bindings    []schemacatalog.RelationBinding `json:"bindings"`
			} `json:"relation_overviews"`
			Cards []inferredPreparedCard `json:"candidate_paths"`
		}
		if json.Unmarshal(body, &draft) == nil {
			for _, group := range draft.Groups {
				for _, col := range group.Collections {
					n.collections[col] = true
				}
			}
			for _, card := range draft.Cards {
				for _, node := range card.Collections {
					n.collections[node.Collection] = true
				}
			}
			shownEdges := append([]inferredPreparedEdge(nil), func() []inferredPreparedEdge {
				out := make([]inferredPreparedEdge, 0, len(draft.Edges))
				for _, edge := range draft.Edges {
					out = append(out, inferredPreparedEdge{ID: edge.ID, Left: edge.Left, Right: edge.Right, Mode: edge.Mode, Bindings: edge.Bindings})
				}
				return out
			}()...)
			for _, card := range draft.Cards {
				for _, alternative := range card.Alternatives {
					shownEdges = append(shownEdges, alternative...)
				}
			}
			for _, shown := range shownEdges {
				for _, expected := range n.expectedDraftEdges {
					if len(shown.Bindings) > 0 && shown.Left == expected.Definition.Left.Collection &&
						shown.Right == expected.Definition.Right.Collection && shown.Mode == expected.Definition.KeyMode &&
						reflect.DeepEqual(shown.Bindings, expected.Bindings) {
						edges[expected.ID] = true
					}
				}
			}
		}
	}
	var visit func(any)
	visit = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			if col, ok := x["collection"].(string); ok {
				n.collections[col] = true
			}
			for key, value := range x {
				if key == "approved_relations" || key == "path_relations" {
					if list, ok := value.([]any); ok {
						for _, item := range list {
							if r, ok := item.(map[string]any); ok && r["definition"] != nil {
								if id, ok := r["id"].(string); ok {
									edges[id] = true
								}
							}
						}
					}
				}
				visit(value)
			}
		case []any:
			for _, item := range x {
				visit(item)
			}
		}
	}
	visit(root)
	n.edgeSets = append(n.edgeSets, edges)
}

// Test-side lossless wire decoding, never oracle-guided metadata injection.
func expandDraftBindingSets(body []byte) []byte {
	var root map[string]json.RawMessage
	if json.Unmarshal(body, &root) != nil || root["binding_sets"] == nil {
		return body
	}
	var sets []json.RawMessage
	var edges []map[string]json.RawMessage
	if json.Unmarshal(root["binding_sets"], &sets) != nil || json.Unmarshal(root["relation_overviews"], &edges) != nil {
		return body
	}
	for _, edge := range edges {
		var index int
		if edge["binding_set"] != nil && json.Unmarshal(edge["binding_set"], &index) == nil && index >= 0 && index < len(sets) {
			edge["bindings"] = sets[index]
		}
	}
	root["relation_overviews"], _ = json.Marshal(edges)
	var definitions []json.RawMessage
	var groups []map[string]json.RawMessage
	if json.Unmarshal(root["field_definitions"], &definitions) == nil && json.Unmarshal(root["schema_groups"], &groups) == nil {
		for _, group := range groups {
			var refs []int
			if json.Unmarshal(group["field_refs"], &refs) != nil {
				continue
			}
			fields := []json.RawMessage{}
			for _, ref := range refs {
				if ref < 0 || ref >= len(definitions) {
					return body // invalid references cannot earn preparation recall
				}
				fields = append(fields, definitions[ref])
			}
			group["fields"], _ = json.Marshal(fields)
		}
		root["schema_groups"], _ = json.Marshal(groups)
	}
	out, _ := json.Marshal(root)
	return out
}

func (n inferredNavigationEvidence) recall(scope, edges []string) (initial, exposed, edgeCount int, completePath bool) {
	for _, col := range scope {
		if n.first[col] {
			initial++
		}
		if n.collections[col] {
			exposed++
		}
	}
	union := map[string]bool{}
	completePath = len(edges) == 0
	for _, set := range n.edgeSets {
		all := true
		for _, edge := range edges {
			if set[edge] {
				union[edge] = true
			} else {
				all = false
			}
		}
		completePath = completePath || all
	}
	return initial, exposed, len(union), completePath
}

func TestInferredNavigationEvidence(t *testing.T) {
	var n inferredNavigationEvidence
	n.observe([]byte(`{"candidates":[{"collection":"a"}],"query_metadata":{"approved_relations":[{"id":"ab","definition":{"left":{"collection":"a"},"right":{"collection":"b"}}}]}}`))
	n.observe([]byte(`{"approved_relations":[{"id":"bc","definition":{"left":{"collection":"b"},"right":{"collection":"c"}}}]}`))
	a, b, c, path := n.recall([]string{"a", "b", "c"}, []string{"ab", "bc"})
	if a != 1 || b != 3 || c != 2 || path {
		t.Fatal(a, b, c, path)
	}
	n.observe([]byte(`{"approved_relation_refs":[{"id":"ab"},{"id":"bc"}]}`))
	_, _, _, path = n.recall(nil, []string{"ab", "bc"})
	if path {
		t.Fatal("references alone are not definitions")
	}
	n.observe([]byte(`{"approved_relations":[{"id":"ab","definition":{}},{"id":"bc","definition":{}}]}`))
	_, _, _, path = n.recall(nil, []string{"ab", "bc"})
	if !path {
		t.Fatal("complete path missing")
	}
}

func TestDraftNavigationEvidenceRequiresExactTypedBindings(t *testing.T) {
	left, _ := schemacatalog.ParseProfilePath(`$["members"][]["owner"]`)
	right, _ := schemacatalog.ParseProfilePath(`$["id"]`)
	left.Type, right.Type = "string", "string"
	expected := collectionapi.QuestionRelation{ID: "stable",
		Definition: schemacatalog.RelationDefinition{KeyMode: schemacatalog.ElementTupleV1,
			Left: schemacatalog.RelationEndpoint{Collection: "a"}, Right: schemacatalog.RelationEndpoint{Collection: "b"}},
		Bindings: []schemacatalog.RelationBinding{{Left: left, Right: right}}}
	for _, mode := range []string{"exact", "scope-only", "wrong-side", "missing-array", "wrong-mode"} {
		t.Run(mode, func(t *testing.T) {
			shownLeft := left
			keyMode, side, contract := schemacatalog.ElementTupleV1, "a", "literal_paths_v1"
			switch mode {
			case "scope-only":
				contract = ""
			case "wrong-side":
				side = "b"
			case "missing-array":
				shownLeft.ArrayPaths = nil
			case "wrong-mode":
				keyMode = ""
			}
			body, _ := json.Marshal(map[string]any{
				"draft_contract": contract,
				"schema_groups":  []any{map[string]any{"collections": []string{"a", "b"}}},
				"relation_overviews": []any{map[string]any{"id": "edge0", "left": side, "right": "b", "mode": keyMode,
					"bindings": []schemacatalog.RelationBinding{{Left: shownLeft, Right: right}}}},
			})
			n := inferredNavigationEvidence{expectedDraftEdges: []collectionapi.QuestionRelation{expected}}
			n.observe(body)
			_, _, count, path := n.recall([]string{"a", "b"}, []string{"stable"})
			if (mode == "exact") != (count == 1 && path) {
				t.Fatal(mode, count, path, string(body))
			}
		})
	}
}
