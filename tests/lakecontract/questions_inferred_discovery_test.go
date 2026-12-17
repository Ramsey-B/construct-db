package lakecontract

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// Frozen before the first model call. After inspecting that run, this fixture is
// a regression, not a reusable unseen holdout. No mappings, tags, identity scopes,
// descriptions, expected memberships or reference plans are supplied to the model.
//
//go:embed testdata/questions-inferred-discovery-v1.json
var inferredDiscoveryJSON []byte

const inferredDiscoverySHA = "0aab106c85a54892cb7edd5d2241d9f936c861720e6719e77959aa0265d286e4"

//go:embed testdata/questions-inferred-opaque-v1.json
var inferredOpaqueJSON []byte

const inferredOpaqueSHA = "8776338b77da0a1163a05c9bf2388eab0f29f1fa0321199bb08f55a1fdbf21b9"

// Frozen before any manufacturing-family model call. No domain-specific planner
// changes are made for this family; first-run evidence is retained separately.
//
//go:embed testdata/questions-inferred-manufacturing-v1.json
var inferredManufacturingJSON []byte

const inferredManufacturingSHA = "760599b69b62bfa15645a4344c47f2e761fd50d9b119c4aedf0750fbe8e550f5"

func TestInferredManufacturingOracle(t *testing.T) {
	f := loadInferredFixture(t, inferredManufacturingJSON, inferredManufacturingSHA)
	if len(f.Cases) != 4 || len(f.Edges) != 2 || len(f.ControlEdges) != 1 || len(f.Relationships) != 0 || len(f.Descriptions) != 0 {
		t.Fatal("manufacturing fixture contract")
	}
	for _, c := range f.Cases {
		want, err := holdoutOracle(holdoutFixture{Records: f.Records}, c.holdoutCase)
		if err != nil || want.Count != 3 {
			t.Fatal(c.Name, err, want)
		}
		if c.Mode == "sum" && (want.Sum == nil || *want.Sum != "9007199254741309") {
			t.Fatal("exact manufacturing sum", want.Sum)
		}
	}
}

func TestLakeInferredDiscoveryManufacturingCompiler(t *testing.T) {
	runInferredFixture(t, false, 20, loadInferredFixture(t, inferredManufacturingJSON, inferredManufacturingSHA), inferredManufacturingSHA)
}
func TestLakeInferredDiscoveryManufacturingLive(t *testing.T) {
	runInferredFixture(t, true, 20, loadInferredFixture(t, inferredManufacturingJSON, inferredManufacturingSHA), inferredManufacturingSHA)
}
func TestLakeInferredDiscoveryManufacturingGrowthLive(t *testing.T) {
	runInferredFixture(t, true, 100, loadInferredFixture(t, inferredManufacturingJSON, inferredManufacturingSHA), inferredManufacturingSHA)
}

// Explicit correction of an ambiguous regression oracle, not a fresh holdout.
//
//go:embed testdata/questions-inferred-exclusion-v2.json
var inferredExclusionJSON []byte

const inferredExclusionSHA = "a54532d463776ac0a3ee979d71932fad896e436523bb13c3bc78372e78f5a1a6"

func loadInferredExclusion(t *testing.T) inferredDiscoveryFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(inferredExclusionJSON)) != inferredExclusionSHA {
		t.Fatal("frozen exclusion regression changed")
	}
	var overlay struct {
		Version  string `json:"version"`
		BaseSHA  string `json:"base_sha256"`
		Replaces string `json:"replaces_case"`
		Cases    []struct {
			Name      string `json:"name"`
			Question  string `json:"question"`
			Reference string `json:"reference_case"`
			Refusal   string `json:"refusal"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(inferredExclusionJSON, &overlay); err != nil || overlay.BaseSHA != inferredOpaqueSHA {
		t.Fatal("exclusion overlay base contract", err)
	}
	f := loadInferredFixture(t, inferredOpaqueJSON, inferredOpaqueSHA)
	base := map[string]breadthCase{}
	for _, c := range f.Cases {
		base[c.Name] = c
	}
	if _, ok := base[overlay.Replaces]; !ok {
		t.Fatal("missing replaced case", overlay.Replaces)
	}
	originalCases := f.Cases
	f.Cases = nil
	for _, c := range originalCases {
		if c.Name != overlay.Replaces {
			f.Cases = append(f.Cases, c)
			continue
		}
		for _, added := range overlay.Cases {
			var c breadthCase
			if added.Reference != "" {
				var ok bool
				c, ok = base[added.Reference]
				if !ok || added.Refusal != "" {
					t.Fatal("invalid reference", added.Reference)
				}
			} else if added.Refusal == "" {
				t.Fatal("missing exclusion oracle", added.Name)
			}
			c.Name, c.Question, c.Refusal = added.Name, added.Question, added.Refusal
			f.Cases = append(f.Cases, c)
		}
	}
	f.Version = overlay.Version
	return f
}

func TestInferredExclusionOracle(t *testing.T) {
	f := loadInferredExclusion(t)
	if len(f.Cases) != 10 || len(f.Records) != 11 {
		t.Fatal("exclusion regression contract")
	}
	var answers, refusals int
	for _, c := range f.Cases {
		if c.Refusal != "" {
			refusals++
			continue
		}
		answers++
		if _, err := holdoutOracle(holdoutFixture{Records: f.Records}, c.holdoutCase); err != nil {
			t.Fatal(c.Name, err)
		}
		if c.Name == "employee-source-only-exclusion" && (len(c.IDs) != 2 || c.IDs[0] != "erin" || c.IDs[1] != "imani" || len(c.Plan.Relations) != 2) {
			t.Fatal("source-only exclusion must preserve original multihop membership")
		}
	}
	if answers != 6 || refusals != 4 {
		t.Fatal(answers, refusals)
	}
	// These are non-vacuous contrasts: using only the current/customer source
	// returns records, whereas removal by archive/supplier membership removes
	// every eligible entity. The model must not substitute one for the other.
	for _, pair := range [][3]string{{"c29", "c92", "subjectKey"}, {"c68", "c94", "customerCode"}} {
		keys := map[string]bool{}
		for _, raw := range f.Records[pair[1]] {
			var row map[string]string
			if err := json.Unmarshal([]byte(raw), &row); err != nil {
				t.Fatal(err)
			}
			keys[row[pair[2]]] = true
		}
		for _, raw := range f.Records[pair[0]] {
			var row map[string]string
			if err := json.Unmarshal([]byte(raw), &row); err != nil {
				t.Fatal(err)
			}
			if row[pair[2]] == "" || !keys[row[pair[2]]] {
				t.Fatal("exclusion contrast lost", pair)
			}
		}
	}
}

type inferredDiscoveryEdge struct {
	Name, Left, Right string
	LeftPath          string `json:"left_path"`
	RightPath         string `json:"right_path"`
}
type inferredDiscoveryFixture struct {
	breadthFixture
	Edges        []inferredDiscoveryEdge `json:"edges"`
	ControlEdges []inferredDiscoveryEdge `json:"control_edges"`
	// RejectedEdges are independently labelled test-only pairs that must never
	// become executable automatic relationships. They are not sent to a model or
	// used by production scoring.
	RejectedEdges []inferredDiscoveryEdge `json:"-"`
	// CorePlacement changes only fixture enrollment order for catalog-growth
	// qualification. Empty preserves the historical core-first behavior.
	CorePlacement string `json:"-"`
	// AnswerOracleOnly marks a sealed question fixture that intentionally has no
	// reference plan. Exact answers remain independently labelled, while every
	// selected relationship must come from the autonomously discovered edge set.
	// This flag is test-side only and is never decoded from or sent with a fixture.
	AnswerOracleOnly bool `json:"-"`
	// ConcurrentCatalogGrowth starts the normal durable metadata workers before
	// collection enrollment. It changes scheduling only: fixtures, policy,
	// worker resources, readiness deadline and query budgets stay unchanged.
	ConcurrentCatalogGrowth bool `json:"-"`
	// SustainedReplacements runs the release-only existing-record replacement
	// qualification after autonomous edges are ready. It is test-side only.
	SustainedReplacements bool `json:"-"`
	// LowSignalFairness creates an ordinary discovery backlog before workers
	// start, then keeps publishing fresh signal-lane work while it drains. It is
	// release-test orchestration only and never changes production scheduling.
	LowSignalFairness bool `json:"-"`
}

const lateInterleavedPlacementV1 = "late-interleaved-v1"

func inferredCatalogSeedOrder(core []string, total int, placement string) ([]string, error) {
	if total < len(core) {
		return nil, fmt.Errorf("catalog size %d is smaller than %d core collections", total, len(core))
	}
	if placement == "" {
		order := append([]string(nil), core...)
		for i := 0; i < total-len(core); i++ {
			order = append(order, fmt.Sprintf("archive_%03d", i))
		}
		return order, nil
	}
	if placement != lateInterleavedPlacementV1 || len(core) != 4 || total < 64 {
		return nil, fmt.Errorf("unsupported adversarial catalog placement %q for %d core/%d total", placement, len(core), total)
	}
	positions := []int{3 * total / 4, 7 * total / 8, 15 * total / 16, total - 1}
	placed := make(map[int]string, len(core))
	for i, position := range positions {
		if _, duplicate := placed[position]; duplicate {
			return nil, fmt.Errorf("adversarial placement collision at %d", position)
		}
		placed[position] = core[i]
	}
	order := make([]string, 0, total)
	archive := 0
	for i := 0; i < total; i++ {
		if collection := placed[i]; collection != "" {
			order = append(order, collection)
			continue
		}
		order = append(order, fmt.Sprintf("archive_%03d", archive))
		archive++
	}
	return order, nil
}

// answerOracleAllowsRelation accepts an inferred shortcut only when every bound
// endpoint belongs to the same equivalence component as the independently
// labelled relationship topology. This permits a measured A<->C edge when the
// oracle labels A<->B<->C over the same key, but still rejects an unrelated
// high-overlap field pair. It does not inspect question answers or record values.
func answerOracleAllowsRelation(f inferredDiscoveryFixture, edge collectionapi.QuestionRelation) bool {
	parent := map[string]string{}
	key := func(collection string, ref schemacatalog.Reference) string {
		ref.Type = "string"
		b, _ := json.Marshal(ref)
		return collection + "\x00" + string(b)
	}
	find := func(node string) string { return node }
	var root func(string) string
	root = func(node string) string {
		if parent[node] == "" {
			parent[node] = node
		}
		if parent[node] != node {
			parent[node] = root(parent[node])
		}
		return parent[node]
	}
	find = root
	union := func(a, b string) {
		ra, rb := find(a), find(b)
		if ra != rb {
			parent[rb] = ra
		}
	}
	for _, expected := range f.Edges {
		left, leftErr := schemacatalog.ParseProfilePath(expected.LeftPath)
		right, rightErr := schemacatalog.ParseProfilePath(expected.RightPath)
		if leftErr != nil || rightErr != nil {
			return false
		}
		union(key(expected.Left, left), key(expected.Right, right))
	}
	if len(edge.Bindings) == 0 {
		return false
	}
	for _, binding := range edge.Bindings {
		if len(binding.LeftInputs) != 0 || len(binding.RightInputs) != 0 || binding.LeftTransform != nil || binding.RightTransform != nil {
			return false
		}
		left := key(edge.Definition.Left.Collection, binding.Left)
		right := key(edge.Definition.Right.Collection, binding.Right)
		if parent[left] == "" || parent[right] == "" || find(left) != find(right) {
			return false
		}
	}
	return true
}

func loadInferredDiscovery(t *testing.T) inferredDiscoveryFixture {
	return loadInferredFixture(t, inferredDiscoveryJSON, inferredDiscoverySHA)
}

func loadInferredFixture(t *testing.T, data []byte, digest string) inferredDiscoveryFixture {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
		t.Fatal("frozen automatic discovery fixture changed; version corrections explicitly")
	}
	var f inferredDiscoveryFixture
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestInferredOpaqueOracle(t *testing.T) {
	f := loadInferredFixture(t, inferredOpaqueJSON, inferredOpaqueSHA)
	if len(f.Cases) != 7 || len(f.Edges) != 3 || len(f.ControlEdges) != 3 || len(f.Relationships) != 0 || len(f.Descriptions) != 0 {
		t.Fatal("fixture contract")
	}
	for _, c := range f.Cases {
		if c.Refusal != "" {
			continue
		}
		want, err := holdoutOracle(holdoutFixture{Records: f.Records}, c.holdoutCase)
		if err != nil {
			t.Fatal(c.Name, err)
		}
		if c.Mode == "sum" {
			expected := "610"
			if c.Name == "observed-correlated-sum" {
				expected = "9007199254741204"
			}
			if want.Sum == nil || *want.Sum != expected {
				t.Fatal(c.Name, "exact sum", want.Sum)
			}
		}
	}
}

func TestInferredDiscoveryOracle(t *testing.T) {
	f := loadInferredDiscovery(t)
	if len(f.Cases) != 6 || len(f.Edges) != 3 || len(f.Relationships) != 0 || len(f.Descriptions) != 0 {
		t.Fatal("fixture contract")
	}
	for _, c := range f.Cases {
		want, err := holdoutOracle(holdoutFixture{Records: f.Records}, c.holdoutCase)
		if err != nil || want.Count != 2 {
			t.Fatal(c.Name, err, want)
		}
	}
}

func TestLakeInferredDiscoveryCompiler(t *testing.T)       { runInferredDiscovery(t, false, 20) }
func TestLakeInferredDiscoveryLive(t *testing.T)           { runInferredDiscovery(t, true, 20) }
func TestLakeInferredDiscoveryGrowthCompiler(t *testing.T) { runInferredDiscovery(t, false, 100) }
func TestLakeInferredDiscoveryGrowthLive(t *testing.T)     { runInferredDiscovery(t, true, 100) }
func TestLakeInferredDiscoveryOpaqueCompiler(t *testing.T) {
	runInferredFixture(t, false, 20, loadInferredFixture(t, inferredOpaqueJSON, inferredOpaqueSHA), inferredOpaqueSHA)
}
func TestLakeInferredDiscoveryOpaqueLive(t *testing.T) {
	runInferredFixture(t, true, 20, loadInferredFixture(t, inferredOpaqueJSON, inferredOpaqueSHA), inferredOpaqueSHA)
}
func TestLakeInferredDiscoveryExclusionCompiler(t *testing.T) {
	runInferredFixture(t, false, 20, loadInferredExclusion(t), inferredExclusionSHA)
}
func TestLakeInferredDiscoveryExclusionLive(t *testing.T) {
	runInferredFixture(t, true, 20, loadInferredExclusion(t), inferredExclusionSHA)
}
func TestLakeInferredOpaquePreparation(t *testing.T) {
	runInferredFixture(t, false, 20, loadInferredFixture(t, inferredOpaqueJSON, inferredOpaqueSHA), inferredOpaqueSHA, "opaque")
}
func TestLakeInferredExclusionPreparation(t *testing.T) {
	runInferredFixture(t, false, 20, loadInferredExclusion(t), inferredExclusionSHA, "exclusion")
}

func runInferredDiscovery(t *testing.T, live bool, collections int) {
	runInferredFixture(t, live, collections, loadInferredDiscovery(t), inferredDiscoverySHA)
}

func runInferredFixture(t *testing.T, live bool, collections int, f inferredDiscoveryFixture, digest string, diagnose ...string) {
	scopedDiagnostic := len(diagnose) > 0 && diagnose[0] == "scoped"
	preparationDiagnostic := len(diagnose) > 0 && !scopedDiagnostic
	if scopedDiagnostic && !live {
		t.Fatal("scoped diagnostic requires a real model")
	}
	if os.Getenv("LAKE_INTEGRATION") != "1" || live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit isolated qualification")
	}
	b, err := os.ReadFile("../../internal/schemacatalog/testdata/inferred-policy-synthetic-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var policy schemacatalog.InferredPolicy
	if json.Unmarshal(b, &policy) != nil {
		t.Fatal("policy")
	}
	policy.Version = schemacatalog.FrequencyInferredRelationshipVersion
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
	var provider collectionapi.ModelProvider
	var usage *sustainedUsage
	var traces []string
	var navigation inferredNavigationEvidence
	var liveEvidenceMu sync.Mutex
	draftDiagnostic := preparationDiagnostic && diagnose[0] == "drafts"
	requirementDiagnostic := preparationDiagnostic && (diagnose[0] == "requirements" || draftDiagnostic)
	var retainedIntents map[string]json.RawMessage
	var activeIntent json.RawMessage
	if requirementDiagnostic {
		if err := json.Unmarshal(inferredRequirementIntents, &retainedIntents); err != nil {
			t.Fatal(err)
		}
	}
	if preparationDiagnostic {
		provider = lakeProposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
			var envelope struct {
				Version  string `json:"version"`
				Question string `json:"question"`
			}
			_ = json.Unmarshal(body, &envelope)
			if requirementDiagnostic {
				var current breadthCase
				for _, c := range f.Cases {
					if c.Question == envelope.Question {
						current = c
					}
				}
				if envelope.Version == "collection-retrieval-intent-v1" {
					if draftDiagnostic {
						t.Fatal("literal draft path unexpectedly required intent inference")
					}
					intent := retainedIntents[current.Name]
					if activeIntent != nil {
						intent = activeIntent
					}
					raw, _ := json.Marshal(map[string]any{"version": envelope.Version, "intent": intent})
					return raw, nil
				}
				var view struct {
					QueryMetadata *collectionapi.QuestionContext `json:"query_metadata"`
					Groups        []struct {
						Collections []string `json:"collections"`
						Fields      []struct {
							Path string `json:"path"`
						} `json:"fields"`
					} `json:"schema_groups"`
					Edges []inferredPreparedEdge `json:"relation_overviews"`
					Cards []inferredPreparedCard `json:"candidate_paths"`
				}
				if err := json.Unmarshal(expandDraftBindingSets(body), &view); err != nil {
					t.Fatal(err)
				}
				shownEdges := append([]inferredPreparedEdge(nil), view.Edges...)
				for _, card := range view.Cards {
					for _, alternative := range card.Alternatives {
						shownEdges = append(shownEdges, alternative...)
					}
				}
				cols := map[string]bool{}
				for _, group := range view.Groups {
					for _, col := range group.Collections {
						cols[col] = true
					}
				}
				for _, card := range view.Cards {
					for _, node := range card.Collections {
						cols[node.Collection] = true
					}
				}
				for _, col := range current.Scope {
					if !cols[col] {
						t.Errorf("requirement preparation %s omitted %s; model_input=%s", current.Name, col, body)
					}
				}
				for _, name := range current.Plan.Relations {
					for _, expected := range f.Edges {
						if expected.Name != name {
							continue
						}
						left, _ := schemacatalog.ParseProfilePath(expected.LeftPath)
						right, _ := schemacatalog.ParseProfilePath(expected.RightPath)
						left.Type, right.Type = "string", "string"
						found := false
						for _, edge := range shownEdges {
							found = found || edge.Left == expected.Left && edge.Right == expected.Right &&
								len(edge.Bindings) == 1 && reflect.DeepEqual(edge.Bindings[0].Left, left) && reflect.DeepEqual(edge.Bindings[0].Right, right)
						}
						if !found {
							t.Errorf("requirement preparation %s omitted connecting edge %s; model_input=%s", current.Name, name, body)
						}
					}
				}
				if current.Refusal == "" {
					requiredFields := map[string]map[string]bool{}
					addField := func(side, path string) {
						if side == "" || path == "" {
							return
						}
						if requiredFields[side] == nil {
							requiredFields[side] = map[string]bool{}
						}
						requiredFields[side][path] = true
					}
					for _, predicate := range current.Plan.Predicates {
						addField(predicate.Side, predicate.Field)
					}
					for _, branch := range current.Plan.AnyOf {
						for _, predicate := range branch.Predicates {
							addField(predicate.Side, predicate.Field)
						}
					}
					if current.SumField != "" {
						addField(current.Collection, fmt.Sprintf("$[%q]", current.SumField))
					}
					if current.GroupField != "" {
						addField(current.Collection, fmt.Sprintf("$[%q]", current.GroupField))
					}
					completeCard := false
					for _, card := range view.Cards {
						collections := map[string]bool{}
						fields := map[string]map[string]bool{}
						for _, node := range card.Collections {
							collections[node.Collection] = true
							fields[node.Collection] = map[string]bool{}
							for _, field := range node.Fields {
								fields[node.Collection][field.Path] = true
							}
						}
						valid := true
						for _, collection := range current.Scope {
							valid = valid && collections[collection]
						}
						for side, paths := range requiredFields {
							for path := range paths {
								valid = valid && fields[side][path]
							}
						}
						if !valid {
							continue
						}
						if len(current.Plan.Relations) == 0 {
							completeCard = true
							break
						}
						for _, alternative := range card.Alternatives {
							matched := map[string]bool{}
							for _, shown := range alternative {
								for _, expected := range f.Edges {
									left, _ := schemacatalog.ParseProfilePath(expected.LeftPath)
									right, _ := schemacatalog.ParseProfilePath(expected.RightPath)
									left.Type, right.Type = "string", "string"
									if shown.Left == expected.Left && shown.Right == expected.Right && len(shown.Bindings) == 1 &&
										reflect.DeepEqual(shown.Bindings[0].Left, left) && reflect.DeepEqual(shown.Bindings[0].Right, right) {
										matched[expected.Name] = true
									}
								}
							}
							valid = true
							for _, name := range current.Plan.Relations {
								valid = valid && matched[name]
							}
							if valid {
								completeCard = true
								break
							}
						}
						if completeCard {
							break
						}
					}
					if !completeCard {
						t.Errorf("requirement preparation %s lacks one self-contained relevant path card; model_input=%s", current.Name, body)
					}
				}
				preparedCols := []string{}
				if view.QueryMetadata != nil {
					for _, col := range view.QueryMetadata.Collections {
						preparedCols = append(preparedCols, col.Collection)
					}
				}
				t.Logf("requirement_preparation case=%s bytes=%d schema_groups=%d collections=%d relation_overviews=%d card_edges=%d combined_collections=%v", current.Name, len(body), len(view.Groups), len(cols), len(view.Edges), len(shownEdges)-len(view.Edges), preparedCols)
				schemaJSON, _ := json.Marshal(schema)
				t.Logf("requirement_draft_admission case=%s offered=%t total_bytes=%d", current.Name, strings.Contains(instructions, "draft the exact query together"), len(body)+len(instructions)+len(schemaJSON))
				if draftDiagnostic {
					if !strings.Contains(instructions, "draft the exact query together") {
						t.Error("draft not offered within the unchanged context budget")
					}
					if current.Refusal != "" {
						var hints struct {
							Groups [][]string `json:"indistinguishable_sources"`
						}
						_ = json.Unmarshal(body, &hints)
						if len(hints.Groups) == 0 {
							t.Error("genuine ambiguity lost from literal retrieval")
						}
						return []byte(`{"version":"collection-discovery-v1","decision":{"action":"abstained","reason":"ambiguous_request","clarification":"Which indistinguishable population?"}}`), nil
					}
					// Scripted compiler/expansion diagnostic only, NOT model accuracy.
					// Feed the frozen plan through the real draft input contract.
					raw, _ := json.Marshal(current.Plan)
					var plan queryspec.Plan
					_ = json.Unmarshal(raw, &plan)
					plan.Version, plan.Collection, plan.Output, plan.Mode = queryspec.JoinTreeV1, current.Collection, current.Collection, current.Mode
					if current.SumField != "" {
						plan.SumField = fmt.Sprintf("$[%q]", current.SumField)
					}
					if current.GroupField != "" {
						plan.GroupBy = []string{fmt.Sprintf("$[%q]", current.GroupField)}
					}
					visible := map[string]map[string]bool{}
					for _, group := range view.Groups {
						for _, col := range group.Collections {
							visible[col] = map[string]bool{}
							for _, field := range group.Fields {
								visible[col][field.Path] = true
							}
						}
					}
					for _, card := range view.Cards {
						for _, node := range card.Collections {
							if visible[node.Collection] == nil {
								visible[node.Collection] = map[string]bool{}
							}
							for _, field := range node.Fields {
								visible[node.Collection][field.Path] = true
							}
						}
					}
					for _, pred := range append(plan.Predicates, func() []queryspec.Predicate {
						var all []queryspec.Predicate
						for _, branch := range plan.AnyOf {
							all = append(all, branch.Predicates...)
						}
						return all
					}()...) {
						if !visible[pred.Side][pred.Field] {
							t.Errorf("draft predicate hidden: %s %s", pred.Side, pred.Field)
						}
					}
					for i, name := range plan.Relations {
						for _, expected := range f.Edges {
							if expected.Name != name {
								continue
							}
							left, _ := schemacatalog.ParseProfilePath(expected.LeftPath)
							right, _ := schemacatalog.ParseProfilePath(expected.RightPath)
							left.Type, right.Type = "string", "string"
							for _, edge := range shownEdges {
								if edge.Left == expected.Left && edge.Right == expected.Right && len(edge.Bindings) == 1 &&
									reflect.DeepEqual(edge.Bindings[0].Left, left) && reflect.DeepEqual(edge.Bindings[0].Right, right) {
									plan.Relations[i] = edge.ID
								}
							}
						}
					}
					raw, _ = json.Marshal(map[string]any{"version": "collection-discovery-v1", "decision": map[string]any{
						"action": "query", "collections": current.Scope, "plan": plan,
					}})
					t.Logf("scripted_draft case=%s proposal=%s", current.Name, raw)
					return raw, nil
				}
				return []byte(`{"version":"collection-discovery-v1","decision":{"action":"abstained","reason":"ambiguous_request","clarification":"Preparation diagnostic only; no answer attempted."}}`), nil
			}
			if envelope.Version == "collection-retrieval-intent-v1" {
				if diagnose[0] == "exclusion" {
					// Exact long intent from the failed source-only live run. Keep
					// even the model's unnecessary commentary to reproduce its size.
					return []byte(`{"intent":{"aggregate_concepts":[],"attribute_concepts":["original current employee records"],"output_entity":"current employee","predicate_concepts":["assigned endpoints","observed inventory","InkEdit release 5.4","recorded as present","observed installs","use only the current employee source","use only the observed inventory source","use only the observed install source, not the former-employee archive or planned sources, not the former-employee archive or planned sources? maybe too long? Wait must be valid JSON and concise."],"referenced_entities":["people","endpoints","observed inventory","observed installs","InkEdit","former-employee archive","planned sources"],"relationship_hints":["people assigned endpoints in the observed inventory","InkEdit release 5.4 recorded as present in observed installs","keep matching current employees even if their IDs also occur in the archive"]},"version":"collection-retrieval-intent-v1"}`), nil
				}
				// Retained live intent, including its ranking terms: a shorter
				// paraphrase can choose a different first inspection and hide overflow.
				return []byte(`{"version":"collection-retrieval-intent-v1","intent":{"aggregate_concepts":[],"attribute_concepts":["original employee records"],"output_entity":"employee records","predicate_concepts":["assigned endpoints","observed inventory","InkEdit release 5.4","recorded as present","observed installs","exclude former employees","exclude planned inventory","exclude planned installs"],"referenced_entities":["people","endpoints","observed inventory","InkEdit release 5.4","observed installs","former employees","planned inventory","planned installs"],"relationship_hints":["people assigned endpoints","endpoints in the observed inventory","InkEdit release 5.4 recorded as present in observed installs"]}}`), nil
			}
			t.Logf("preparation_context_bytes=%d", len(body))
			var prepared struct {
				Metadata *collectionapi.QuestionContext `json:"query_metadata"`
			}
			if json.Unmarshal(body, &prepared) != nil || prepared.Metadata == nil {
				t.Error("complete candidate schemas must fit the bounded handoff")
				return []byte(`{"version":"collection-discovery-v1","decision":{"action":"abstained","reason":"ambiguous_request","clarification":"Diagnostic missing candidate schemas."}}`), nil
			}
			cols := map[string]bool{}
			for _, col := range prepared.Metadata.Collections {
				cols[col.Collection] = true
			}
			for _, col := range []string{"c17", "c29", "c41", "c91", "c92", "c93"} {
				if !cols[col] {
					t.Fatal("competing candidate omitted", col)
				}
			}
			return []byte(`{"version":"collection-discovery-v1","decision":{"action":"abstained","reason":"ambiguous_request","clarification":"Diagnostic only; no model used."}}`), nil
		})
	}
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured provider required")
		}
		defer p.Client().CloseIdleConnections()
		usage = &sustainedUsage{base: p.Client().Transport}
		p.Client().Transport = usage
		provider = lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
			liveEvidenceMu.Lock()
			navigation.observe(body)
			liveEvidenceMu.Unlock()
			start := time.Now()
			out, err := p.ProposeStructured(ctx, instructions, body, schema)
			var stage struct {
				Version string `json:"version"`
				Draft   string `json:"draft_contract"`
			}
			_ = json.Unmarshal(body, &stage)
			if stage.Draft != "" {
				stage.Version += "/" + stage.Draft
			}
			t.Logf("model_call stage=%s duration_ms=%d failed=%t", stage.Version, time.Since(start).Milliseconds(), err != nil)
			if os.Getenv("LAKE_LOG_MODEL_PROPOSALS") == "1" {
				// Proposal diagnostics contain only the provider's structured output;
				// never log request headers, credentials, or raw stored records.
				t.Logf("model_proposal stage=%s proposal=%s error=%v", stage.Version, out, err)
			}
			// Only fixture-derived metadata and model proposals, never headers/keys.
			liveEvidenceMu.Lock()
			traces = append(traces, fmt.Sprintf("duration_ms=%d metadata=%s proposal=%s error=%v", time.Since(start).Milliseconds(), body, out, err))
			liveEvidenceMu.Unlock()
			return out, err
		})
		t.Logf("model=%s provider=%s", p.PublicConfig().Model, p.PublicConfig().Backend)
	}
	warehouse, db, _, a, _ := queueFixture(t)
	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: a, inferredPolicy: &policy, planner: provider, metadataNavigationV2: true}
	if f.SustainedReplacements {
		collections := make([]string, 0, len(f.Records))
		for collection := range f.Records {
			collections = append(collections, collection)
		}
		sort.Strings(collections)
		h.ingestEvidence = newIngestEvidence(collections...)
		h.measureCatalog = &measuredQuestionCatalog{observe: h.ingestEvidence.schema}
	}
	h.open()
	defer h.close()
	ctx, cancel := context.WithCancel(context.Background())
	var phaseMu sync.Mutex
	phaseDurations := map[string]time.Duration{}
	phaseCounts := map[string]int{}
	ctx = lakerecords.WithQueryPhaseObserver(ctx, func(e lakerecords.QueryPhaseEvent) {
		if e.End {
			phaseMu.Lock()
			phaseDurations[e.Phase] += e.Elapsed
			phaseCounts[e.Phase]++
			phaseMu.Unlock()
		}
	})
	defer func() {
		phaseMu.Lock()
		defer phaseMu.Unlock()
		phases := make([]string, 0, len(phaseCounts))
		for phase := range phaseCounts {
			phases = append(phases, phase)
		}
		sort.Strings(phases)
		for _, phase := range phases {
			t.Logf("discovery_phase=%s calls=%d total_ms=%.3f", phase, phaseCounts[phase], float64(phaseDurations[phase])/float64(time.Millisecond))
		}
	}()
	const discoveryWorkers = 2
	closeReaders := make([]func() error, 0, discoveryWorkers)
	defer func() {
		for _, closeReader := range closeReaders {
			if err := closeReader(); err != nil {
				t.Error("relationship reader close", err)
			}
		}
	}()
	done := make(chan error, discoveryWorkers)
	runners := make([]backgroundwork.Runner, 0, discoveryWorkers)
	for i := 0; i < discoveryWorkers; i++ {
		handlers, closeReader, err := h.ports.BackgroundAutomationHandlers(h.repo, nil)
		if err != nil {
			t.Fatal(err)
		}
		closeReaders = append(closeReaders, closeReader)
		runner := backgroundwork.Runner{Store: h.repo, Handlers: handlers, Budget: backgroundwork.Budget{WallTime: 30 * time.Second, ScanBytes: 512 << 20, MetadataReads: 128, OutputBytes: 256 << 10}, Lease: time.Minute, StepTimeout: 30 * time.Second, PollInterval: 20 * time.Millisecond, CleanupTimeout: time.Second, MaxRetries: 2, BaseBackoff: 20 * time.Millisecond, MaxBackoff: time.Second}
		runners = append(runners, runner)
	}
	workersStarted := false
	startDiscoveryWorkers := func() {
		if workersStarted {
			t.Fatal("relationship workers started twice")
		}
		workersStarted = true
		for _, runner := range runners {
			go func() { done <- runner.Run(ctx) }()
		}
	}
	defer func() {
		cancel()
		if !workersStarted {
			return
		}
		for i := 0; i < discoveryWorkers; i++ {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("relationship worker failed to stop")
			}
		}
	}()
	if f.ConcurrentCatalogGrowth {
		startDiscoveryWorkers()
	}
	tree := treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	cols := []string{}
	for col := range f.Records {
		cols = append(cols, col)
	}
	sort.Strings(cols)
	start := time.Now()
	seedOrder, err := inferredCatalogSeedOrder(cols, collections, f.CorePlacement)
	if err != nil {
		t.Fatal(err)
	}
	for _, col := range seedOrder {
		if records, core := f.Records[col]; core {
			tree.seed(col, records)
			continue
		}
		index, scanErr := strconv.Atoi(strings.TrimPrefix(col, "archive_"))
		if scanErr != nil {
			t.Fatal("invalid generated distractor", col)
		}
		if f.LowSignalFairness && col == "archive_000" {
			// Two distinct values make this collection signal-eligible without
			// adding an ID-shaped field or a relationship to the core fixture.
			tree.seed(col, map[string]string{
				"signal-a": `{"fairnessSignal":"initial-a","active":true,"state":"unknown"}`,
				"signal-b": `{"fairnessSignal":"initial-b","active":true,"state":"unknown"}`,
			})
			continue
		}
		tree.seed(col, map[string]string{"old": fmt.Sprintf(`{"archiveLabel":"historical:%03d","active":true,"state":"unknown"}`, index)})
	}
	for _, d := range f.Descriptions {
		field := ""
		if d.Field != "" {
			field = tree.fields[d.Collection][d.Field]
			if field == "" {
				t.Fatal("missing described field", d.ID)
			}
		}
		h.metadata("primary", "PUT", "descriptions/"+d.ID, schemacatalog.DescriptionWrite{Scope: schemacatalog.DescriptionScope{Collections: []string{d.Collection}, Field: field}, Text: d.Text}, 200)
	}
	publication := time.Since(start)
	if f.LowSignalFairness {
		runLowSignalFairness(t, h, warehouse, startDiscoveryWorkers)
	}
	if !workersStarted {
		startDiscoveryWorkers()
	}
	known := map[string]schemacatalog.AutomaticRelationshipRecord{}
	allEdges := append(append([]inferredDiscoveryEdge(nil), f.Edges...), f.ControlEdges...)
	requiredNames := map[string]bool{}
	for _, edge := range f.Edges {
		requiredNames[edge.Name] = true
	}
	var firstUsable time.Duration
	var peakActiveQueueAgeMS int64
	nextQueueSample := time.Time{}
	deadline := time.Now().Add(60 * time.Second)
	findEdge := func(edge inferredDiscoveryEdge) (schemacatalog.AutomaticRelationshipRecord, bool) {
		after := ""
		for pages := 0; pages < 8; pages++ {
			page, findErr := h.repo.ListAutomaticRelationships(context.Background(), "acceptance-primary", edge.Left, after, 32)
			if findErr != nil {
				t.Fatal(findErr)
			}
			for _, r := range page.Relations {
				d := r.Evidence.Definition
				direct := d.Left.Collection == edge.Left && d.Right.Collection == edge.Right && len(d.Pairs) == 1 && d.Pairs[0].Left == tree.fields[edge.Left][edge.LeftPath] && d.Pairs[0].Right == tree.fields[edge.Right][edge.RightPath]
				reverse := d.Left.Collection == edge.Right && d.Right.Collection == edge.Left && len(d.Pairs) == 1 && d.Pairs[0].Left == tree.fields[edge.Right][edge.RightPath] && d.Pairs[0].Right == tree.fields[edge.Left][edge.LeftPath]
				if r.State == schemacatalog.AutomaticInferredState && (direct || reverse) {
					return r, true
				}
			}
			if page.NextID == "" {
				break
			}
			after = page.Relations[len(page.Relations)-1].ID
		}
		return schemacatalog.AutomaticRelationshipRecord{}, false
	}
	for time.Now().Before(deadline) {
		for _, edge := range allEdges {
			if known[edge.Name].ID != "" {
				continue
			}
			if relation, found := findEdge(edge); found {
				known[edge.Name] = relation
			}
		}
		for _, edge := range f.RejectedEdges {
			if relation, found := findEdge(edge); found {
				t.Fatalf("rejected relationship became executable: %s (%s)", edge.Name, relation.ID)
			}
		}
		if firstUsable == 0 {
			for name := range requiredNames {
				if known[name].ID != "" {
					firstUsable = time.Since(start)
					break
				}
			}
		}
		if time.Now().After(nextQueueSample) {
			var age int64
			if err := h.db.QueryRowContext(context.Background(), `SELECT COALESCE(max(EXTRACT(EPOCH FROM (clock_timestamp()-created_at))*1000),0)::bigint FROM json_schema.background_jobs WHERE namespace=$1 AND state IN ('pending','leased','retry','checkpoint')`, warehouse).Scan(&age); err != nil {
				t.Fatal(err)
			}
			if age > peakActiveQueueAgeMS {
				peakActiveQueueAgeMS = age
			}
			nextQueueSample = time.Now().Add(time.Second)
		}
		if len(known) == len(allEdges) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	var maxCompletedJobAgeMS int64
	if err := h.db.QueryRowContext(context.Background(), `SELECT COALESCE(max(EXTRACT(EPOCH FROM (updated_at-created_at))*1000),0)::bigint FROM json_schema.background_jobs WHERE namespace=$1 AND state='completed'`, warehouse).Scan(&maxCompletedJobAgeMS); err != nil {
		t.Fatal(err)
	}
	firstUsableAfterPublication := firstUsable - publication
	if firstUsableAfterPublication < 0 {
		firstUsableAfterPublication = 0
	}
	t.Logf("inferred_discovery fixture=%s sha256=%s warehouse=%s live=%t collections=%d placement=%s workers=%d workers_during_publication=%t publication_ms=%d first_usable_after_publication_ms=%d ready_ms=%d peak_active_queue_age_ms=%d max_completed_job_age_ms=%d discovered=%d/%d controls=%d rejected=%d policy=%s", f.Version, digest, warehouse, live, collections, f.CorePlacement, discoveryWorkers, f.ConcurrentCatalogGrowth, publication.Milliseconds(), firstUsableAfterPublication.Milliseconds(), time.Since(start).Milliseconds(), peakActiveQueueAgeMS, maxCompletedJobAgeMS, len(known), len(allEdges), len(f.ControlEdges), len(f.RejectedEdges), policy.Digest())
	if len(known) != len(allEdges) {
		for _, e := range allEdges {
			t.Logf("edge=%s present=%t", e.Name, known[e.Name].ID != "")
		}
		t.Fatal("candidate discovery failed before model evaluation")
	}
	if f.LowSignalFairness {
		runFairnessExactQueries(t, h, tree, f, known)
		return
	}
	if f.SustainedReplacements {
		runReleaseSustainedReplacements(t, h, f, known, policy.Digest())
		return
	}
	if requirementDiagnostic {
		checkAnswer := func(question string, out collectionapi.QuestionResult) bool {
			if !draftDiagnostic {
				return out.Reason == "ambiguous_request"
			}
			for _, c := range f.Cases {
				if c.Question == question {
					if err := gradeHoldout(holdoutFixture{Records: f.Records}, c.holdoutCase, out); err != nil {
						t.Error("scripted draft exact result", c.Name, err)
						return false
					}
					if c.Refusal != "" {
						return out.Attempts == 1
					}
					if out.Discovery == nil || !out.Discovery.CombinedPlanning || out.Attempts != 1 {
						t.Error("draft added inference", out.Attempts)
						return false
					}
					want := map[string]bool{}
					for _, name := range c.Plan.Relations {
						want[known[name].ID] = true
					}
					for _, edge := range out.SelectedRelationships {
						if !want[edge.ID] || edge.Origin != schemacatalog.AutomaticInferredState || edge.Inference == nil || edge.Inference.PolicyDigest != policy.Digest() {
							t.Error("scripted draft selected wrong inferred edge", edge.ID)
							return false
						}
						delete(want, edge.ID)
					}
					if len(want) != 0 {
						t.Error("scripted draft omitted edges", want)
						return false
					}
					assertQuestionReplay(t, h, out)
					return true
				}
			}
			return false
		}
		checkCompact := func(question string, intent json.RawMessage) {
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(intent, &fields); err != nil {
				t.Fatal(err)
			}
			delete(fields, "referenced_entities")
			delete(fields, "aggregate_concepts")
			delete(fields, "relationship_hints")
			activeIntent, _ = json.Marshal(fields)
			reply := followupLoadRequest(context.Background(), h.server.URL, map[string]any{"question": question})
			var out collectionapi.QuestionResult
			if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil || !checkAnswer(question, out) {
				t.Errorf("compact requirement preparation failed: status=%d err=%v body=%s", reply.status, reply.err, reply.body)
			}
			activeIntent = nil
		}
		for _, c := range f.Cases {
			if !draftDiagnostic && retainedIntents[c.Name] == nil {
				continue
			}
			reply := followupLoadRequest(context.Background(), h.server.URL, map[string]any{"question": c.Question})
			var out collectionapi.QuestionResult
			if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil || !checkAnswer(c.Question, out) {
				t.Errorf("requirement preparation %s failed: status=%d err=%v body=%s", c.Name, reply.status, reply.err, reply.body)
			}
			if !draftDiagnostic {
				checkCompact(c.Question, retainedIntents[c.Name])
			}
		}
		var variants []struct {
			Question string          `json:"question"`
			Intent   json.RawMessage `json:"intent"`
		}
		if err := json.Unmarshal(inferredRequirementVariants, &variants); err != nil {
			t.Fatal(err)
		}
		for _, variant := range variants {
			activeIntent = variant.Intent
			reply := followupLoadRequest(context.Background(), h.server.URL, map[string]any{"question": variant.Question})
			var out collectionapi.QuestionResult
			if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil || !checkAnswer(variant.Question, out) {
				t.Errorf("requirement variant failed: status=%d err=%v body=%s", reply.status, reply.err, reply.body)
			}
			if !draftDiagnostic {
				checkCompact(variant.Question, variant.Intent)
			}
		}
		t.Logf("requirement_preparation_stats=%+v", h.api.QuestionPreparationStats())
		return
	}
	if preparationDiagnostic {
		reply := followupLoadRequest(context.Background(), h.server.URL, map[string]any{"question": f.Cases[2].Question})
		t.Logf("preparation_stats=%+v", h.api.QuestionPreparationStats())
		if reply.err != nil || reply.status != 200 {
			t.Fatal(reply.status, reply.err, string(reply.body))
		}
		if stats := h.api.QuestionPreparationStats(); stats["admission/prepared"].Count != 1 || stats["admission/context_budget"].Count != 0 {
			t.Fatal("metadata handoff did not fit unchanged budget", stats)
		}
		// Early required-edge readiness is not a settled candidate catalog. The
		// live sequence gives background discovery time to add competing edges.
		// Exercise that second state without paying for another provider call.
		settle := time.Now().Add(50 * time.Second)
		for {
			var pending int
			if err := h.db.QueryRowContext(context.Background(), `SELECT count(*) FROM json_schema.background_jobs WHERE namespace=$1 AND state IN ('pending','leased','retry','checkpoint')`, warehouse).Scan(&pending); err != nil {
				t.Fatal(err)
			}
			if pending == 0 {
				break
			}
			if time.Now().After(settle) {
				t.Fatal("background catalog did not settle within diagnostic budget", pending)
			}
			time.Sleep(100 * time.Millisecond)
		}
		reply = followupLoadRequest(context.Background(), h.server.URL, map[string]any{"question": f.Cases[2].Question})
		t.Logf("settled_preparation_stats=%+v", h.api.QuestionPreparationStats())
		if reply.err != nil || reply.status != 200 {
			t.Fatal(reply.status, reply.err, string(reply.body))
		}
		if stats := h.api.QuestionPreparationStats(); stats["admission/prepared"].Count != 2 || stats["admission/context_budget"].Count != 0 {
			t.Fatal("settled catalog exceeded unchanged metadata budget", stats)
		}
		return
	}
	for _, c := range f.Cases {
		if (!live || scopedDiagnostic) && c.Refusal != "" {
			continue
		}
		passed := t.Run(c.Name, func(t *testing.T) {
			parent := h.t
			h.t = t
			defer func() { h.t = parent }()
			traces = nil
			navigation = inferredNavigationEvidence{}
			if !f.AnswerOracleOnly {
				for _, name := range c.Plan.Relations {
					record := known[name]
					navigation.expectedDraftEdges = append(navigation.expectedDraftEdges, collectionapi.QuestionRelation{
						ID: record.ID, Definition: record.Evidence.Definition, Bindings: record.Bindings,
					})
				}
			}
			var beforeCalls, beforeIn, beforeOut int64
			if usage != nil {
				usage.mu.Lock()
				beforeCalls, beforeIn, beforeOut = usage.calls, usage.input, usage.output
				usage.mu.Unlock()
			}
			start := time.Now()
			var out collectionapi.QuestionResult
			defer func() {
				if live && !f.AnswerOracleOnly {
					edges := make([]string, 0, len(c.Plan.Relations))
					for _, name := range c.Plan.Relations {
						edges = append(edges, known[name].ID)
					}
					initial, exposed, edgeCount, path := navigation.recall(c.Scope, edges)
					t.Logf("navigation_recall case=%s required_collections=%d initial_candidates=%d exposed_collections=%d required_edges=%d exposed_edges=%d complete_path=%t refusal_control=%t", c.Name, len(c.Scope), initial, exposed, len(edges), edgeCount, path, c.Refusal != "")
					if !scopedDiagnostic && c.Refusal == "" && (exposed != len(c.Scope) || edgeCount != len(edges) || !path) {
						t.Error("required metadata was not exposed to the provider; navigation failure is separate from answer correctness")
					}
				}
				var calls, inTokens, outTokens int64
				if usage != nil {
					usage.mu.Lock()
					calls, inTokens, outTokens = usage.calls-beforeCalls, usage.input-beforeIn, usage.output-beforeOut
					usage.mu.Unlock()
				}
				t.Logf("inferred_trial case=%s live=%t failed=%t status=%s reason=%s calls=%d context_bytes=%d elapsed_ms=%d input_tokens=%d output_tokens=%d selected_edges=%d", c.Name, live, t.Failed(), out.Status, out.Reason, calls, out.ContextBytes, time.Since(start).Milliseconds(), inTokens, outTokens, len(out.SelectedRelationships))
				if t.Failed() {
					t.Logf("preparation_stats=%+v", h.api.QuestionPreparationStats())
					for i, trace := range traces {
						t.Logf("synthetic_trace call=%d %s", i+1, trace)
					}
				}
			}()
			if live {
				request := map[string]any{"question": c.Question}
				if scopedDiagnostic {
					// Deliberately supply the reference scope ONLY in this isolated
					// diagnostic. No plan, field IDs, edge IDs or expected results
					// are supplied. This is not automatic-discovery qualification.
					scope := []collectionapi.QuestionScope{}
					for _, col := range c.Scope {
						scope = append(scope, collectionapi.QuestionScope{Collection: col})
					}
					request["scope"] = scope
					t.Log("diagnostic=oracle_scope; not question-only discovery evidence")
				}
				reply := followupLoadRequest(context.Background(), h.server.URL, request)
				if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil {
					t.Fatalf("question transport status=%d err=%v body=%s", reply.status, reply.err, reply.body)
				}
			} else {
				p := breadthPlan(t, tree, c)
				// Copy before resolving symbolic edge names: the frozen reference
				// plans remain independent of persisted relation identities.
				p.Relations = append([]string(nil), p.Relations...)
				for i, name := range p.Relations {
					p.Relations[i] = known[name].ID
				}
				q := tree.query(c.Collection, c.Scope, p.Relations)
				q.Plan = p
				for i, name := range c.Plan.Relations {
					q.Relationships[i].Revision = known[name].Revision
				}
				b := h.expect("primary", c.Collection, "POST", "/queries/execute", q, "", 200)
				var result collectionapi.Result
				if json.Unmarshal(b, &result) != nil {
					t.Fatal("query result")
				}
				out = collectionapi.QuestionResult{Status: "answered", Plan: &p, Result: &result}
			}
			if err := gradeHoldout(holdoutFixture{Records: f.Records}, c.holdoutCase, out); err != nil {
				b, _ := json.Marshal(out)
				t.Fatalf("%v; synthetic_answer=%s", err, b)
			}
			if live {
				if c.Refusal != "" {
					if len(out.ExecutedQueries) != 0 || len(out.SelectedRelationships) != 0 {
						t.Fatal("clarification exposed executable data")
					}
					return
				}
				if f.AnswerOracleOnly {
					selectedCollections := map[string]bool{}
					if out.Plan != nil {
						selectedCollections[out.Plan.Collection] = true
						selectedCollections[out.Plan.Output] = true
					}
					for _, edge := range out.SelectedRelationships {
						selectedCollections[edge.Definition.Left.Collection] = true
						selectedCollections[edge.Definition.Right.Collection] = true
					}
					for _, collection := range explicitQuestionCollections(c.Question, f.Records) {
						if !selectedCollections[collection] {
							t.Fatalf("explicitly requested collection %q was omitted from the executed relationship path", collection)
						}
					}
				}
				want := map[string]bool{}
				if f.AnswerOracleOnly {
					// The labelled topology may imply a useful directly measured
					// shortcut that was not one of its adjacent edges. Validate that
					// equivalence below instead of requiring an exact edge ID.
				} else {
					for _, name := range c.Plan.Relations {
						want[known[name].ID] = true
					}
				}
				seen := map[string]bool{}
				for _, edge := range out.SelectedRelationships {
					allowed := want[edge.ID]
					if f.AnswerOracleOnly {
						allowed = answerOracleAllowsRelation(f, edge)
					}
					if !allowed || seen[edge.ID] || edge.Origin != schemacatalog.AutomaticInferredState || edge.Inference == nil || edge.Inference.PolicyDigest != policy.Digest() {
						t.Fatalf("wrong or ungrounded selected edge: %+v", edge)
					}
					seen[edge.ID] = true
					if !f.AnswerOracleOnly {
						delete(want, edge.ID)
					}
				}
				if !f.AnswerOracleOnly && len(want) != 0 {
					t.Fatal("missing selected edge evidence", want)
				}
				if len(out.SelectedRelationships) != len(out.Plan.Relations) {
					t.Fatal("selected relationship evidence does not match executed plan")
				}
				assertQuestionReplay(t, h, out)
			}
		})
		// A sealed release run is diagnostic only until the first failure. Avoid
		// spending more provider calls after its result is already decided.
		if f.AnswerOracleOnly && !passed {
			return
		}
	}
}

func fairnessPathValues(t *testing.T, raw, path string) map[string]bool {
	t.Helper()
	ref, err := schemacatalog.ParseProfilePath(path)
	if err != nil {
		t.Fatal(err)
	}
	var root any
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&root); err != nil {
		t.Fatal(err)
	}
	descend := func(node any, keys []string) (any, bool) {
		for _, key := range keys {
			object, ok := node.(map[string]any)
			if !ok {
				return nil, false
			}
			node, ok = object[key]
			if !ok {
				return nil, false
			}
		}
		return node, true
	}
	values := map[string]bool{}
	var visit func(any, int)
	visit = func(node any, arrayIndex int) {
		if arrayIndex < len(ref.ArrayPaths) {
			nested, ok := descend(node, ref.ArrayPaths[arrayIndex])
			if !ok {
				return
			}
			array, ok := nested.([]any)
			if !ok {
				return
			}
			for _, element := range array {
				visit(element, arrayIndex+1)
			}
			return
		}
		value, ok := descend(node, ref.Path)
		if !ok || value == nil {
			return
		}
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		values[string(encoded)] = true
	}
	visit(root, 0)
	return values
}

func fairnessIntersects(left, right map[string]bool) bool {
	for value := range left {
		if right[value] {
			return true
		}
	}
	return false
}

func fairnessExpectedRecords(t *testing.T, f inferredDiscoveryFixture, edges []inferredDiscoveryEdge, root string) map[string]string {
	t.Helper()
	collections := map[string]bool{root: true}
	for _, edge := range edges {
		collections[edge.Left], collections[edge.Right] = true, true
	}
	names := make([]string, 0, len(collections))
	for collection := range collections {
		names = append(names, collection)
	}
	sort.Strings(names)
	type fixtureRecord struct{ id, raw string }
	records := map[string][]fixtureRecord{}
	for _, collection := range names {
		ids := make([]string, 0, len(f.Records[collection]))
		for id := range f.Records[collection] {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			records[collection] = append(records[collection], fixtureRecord{id: id, raw: f.Records[collection][id]})
		}
	}
	assignment := map[string]fixtureRecord{}
	expected := map[string]string{}
	var enumerate func(int)
	enumerate = func(index int) {
		if index < len(names) {
			for _, record := range records[names[index]] {
				assignment[names[index]] = record
				enumerate(index + 1)
			}
			return
		}
		for _, edge := range edges {
			if !fairnessIntersects(
				fairnessPathValues(t, assignment[edge.Left].raw, edge.LeftPath),
				fairnessPathValues(t, assignment[edge.Right].raw, edge.RightPath),
			) {
				return
			}
		}
		expected[assignment[root].id] = assignment[root].raw
	}
	enumerate(0)
	return expected
}

func runFairnessExactQueries(t *testing.T, h *acceptanceHTTP, tree treeFixture, f inferredDiscoveryFixture, known map[string]schemacatalog.AutomaticRelationshipRecord) {
	t.Helper()
	run := func(name, root string, edges []inferredDiscoveryEdge) {
		t.Helper()
		collections := map[string]bool{root: true}
		relations := make([]string, 0, len(edges))
		for _, edge := range edges {
			collections[edge.Left], collections[edge.Right] = true, true
			relations = append(relations, known[edge.Name].ID)
		}
		ordered := []string{root}
		others := make([]string, 0, len(collections)-1)
		for collection := range collections {
			if collection != root {
				others = append(others, collection)
			}
		}
		sort.Strings(others)
		ordered = append(ordered, others...)
		query := tree.query(root, ordered, relations)
		query.Plan.Relations = append([]string(nil), relations...)
		for index, edge := range edges {
			query.Relationships[index].Revision = known[edge.Name].Revision
		}
		body := h.expect("primary", root, "POST", "/queries/execute", query, "", 200)
		var result collectionapi.Result
		if err := json.Unmarshal(body, &result); err != nil || !result.Complete {
			t.Fatalf("%s invalid exact result: %v %s", name, err, body)
		}
		expected := fairnessExpectedRecords(t, f, edges, root)
		if result.Count != int64(len(expected)) || len(result.Records) != len(expected) {
			t.Fatalf("%s membership count=%d/%d want=%d", name, result.Count, len(result.Records), len(expected))
		}
		for _, record := range result.Records {
			if raw, ok := expected[record.ID]; !ok || raw != record.Raw {
				t.Fatalf("%s returned wrong membership/original bytes for %s", name, record.ID)
			}
			delete(expected, record.ID)
		}
		if len(expected) != 0 {
			t.Fatalf("%s omitted records: %v", name, expected)
		}
		t.Logf("fairness_exact_query name=%s edges=%d records=%d replayable_queries=%d", name, len(edges), result.Count, len(result.ExecutedQueries))
	}
	for _, edge := range f.Edges {
		run("edge-"+edge.Name, edge.Left, []inferredDiscoveryEdge{edge})
	}
	if len(f.Edges) == 0 {
		t.Fatal("fairness fixture has no useful relationships")
	}
	run("whole-graph", f.Edges[0].Left, f.Edges)
}

func runLowSignalFairness(t *testing.T, h *acceptanceHTTP, warehouse string, startWorkers func()) {
	t.Helper()
	const (
		ordinaryKind        = "relationship_candidates"
		signalKind          = "relationship_candidates_signal"
		signalCycles        = 48
		completionByCycle   = 44
		minimumOrdinaryJobs = 90
	)
	ctx := context.Background()
	jobCounts := func(kind string) (total, active int) {
		t.Helper()
		if err := h.db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER (WHERE state IN ('pending','leased','retry','checkpoint'))
FROM json_schema.background_jobs WHERE namespace=$1 AND kind=$2`, warehouse, kind).Scan(&total, &active); err != nil {
			t.Fatal(err)
		}
		return total, active
	}
	_, initialOrdinary := jobCounts(ordinaryKind)
	initialSignal, _ := jobCounts(signalKind)
	if initialOrdinary < minimumOrdinaryJobs {
		t.Fatalf("invalid frozen fairness backlog: active_ordinary=%d want >=%d", initialOrdinary, minimumOrdinaryJobs)
	}
	startWorkers()
	completedAtCycle := 0
	for cycle := 1; cycle <= signalCycles; cycle++ {
		a := h.write("primary", "archive_000", "signal-a", fmt.Sprintf(`{"fairnessSignal":"cycle-%02d-a","active":true,"state":"unknown"}`, cycle), false)
		b := h.write("primary", "archive_000", "signal-b", fmt.Sprintf(`{"fairnessSignal":"cycle-%02d-b","active":true,"state":"unknown"}`, cycle), false)
		h.ready("primary", "archive_000", []collectionapi.After{{RecordID: "signal-a", OperationID: a.op}, {RecordID: "signal-b", OperationID: b.op}})
		_, ordinaryActive := jobCounts(ordinaryKind)
		if ordinaryActive == 0 && completedAtCycle == 0 {
			completedAtCycle = cycle
		}
	}
	finalSignal, _ := jobCounts(signalKind)
	if completedAtCycle == 0 || completedAtCycle > completionByCycle {
		t.Fatalf("ordinary relationship discovery starved: completed_at_cycle=%d want 1..%d", completedAtCycle, completionByCycle)
	}
	if signalCycles-completedAtCycle < signalCycles-completionByCycle {
		t.Fatalf("signal producer did not remain active after ordinary completion: completed_at_cycle=%d", completedAtCycle)
	}
	if finalSignal < initialSignal+signalCycles {
		t.Fatalf("signal publications did not reach durable queue: initial=%d final=%d want >=%d", initialSignal, finalSignal, initialSignal+signalCycles)
	}
	deadline := time.Now().Add(30 * time.Second)
	active := -1
	for time.Now().Before(deadline) {
		if err := h.db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.background_jobs
WHERE namespace=$1 AND kind IN ($2,$3) AND state IN ('pending','leased','retry','checkpoint')`, warehouse, ordinaryKind, signalKind).Scan(&active); err != nil {
			t.Fatal(err)
		}
		if active == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if active != 0 {
		t.Fatalf("fairness queue did not recover: active=%d", active)
	}
	t.Logf("low_signal_fairness ordinary_initial=%d ordinary_completed_at_cycle=%d signal_initial=%d signal_final=%d signal_cycles_after_ordinary=%d active_after_recovery=%d", initialOrdinary, completedAtCycle, initialSignal, finalSignal, signalCycles-completedAtCycle, active)
}

func explicitQuestionCollections(question string, records map[string]map[string]string) []string {
	tokens := func(value string) []string {
		parts := strings.FieldsFunc(strings.ToLower(value), func(r rune) bool {
			return r < 'a' || r > 'z'
		})
		for i, part := range parts {
			switch {
			case len(part) > 4 && strings.HasSuffix(part, "ies"):
				parts[i] = strings.TrimSuffix(part, "ies") + "y"
			case len(part) > 3 && strings.HasSuffix(part, "s") && !strings.HasSuffix(part, "ss"):
				parts[i] = strings.TrimSuffix(part, "s")
			}
		}
		return parts
	}
	questionTokens := map[string]bool{}
	for _, token := range tokens(question) {
		questionTokens[token] = true
	}
	out := []string{}
	for collection := range records {
		matched := true
		for _, token := range tokens(collection) {
			matched = matched && questionTokens[token]
		}
		if matched {
			out = append(out, collection)
		}
	}
	sort.Strings(out)
	return out
}
