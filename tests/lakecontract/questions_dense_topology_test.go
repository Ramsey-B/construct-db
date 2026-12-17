package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// These are the bucket-backed counterparts to the component high-degree fixture.
// Explicit modes isolate navigation/hydration/execution; the inferred-strength
// mode retains the same lake path while publishing policy-compatible automatic
// evidence whose measured score is the only relationship-ranking distinction.
func TestLakeQuestionDenseTwoHopBucketBacked(t *testing.T) {
	runLakeQuestionDenseTwoHopBucketBacked(t, false, false, false)
}
func TestLakeQuestionDenseTwoHopBucketBackedLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeQuestionDenseTwoHopBucketBacked(t, true, false, false)
}

func TestLakeQuestionRankedBeyondWindowBucketBacked(t *testing.T) {
	runLakeQuestionDenseTwoHopBucketBacked(t, false, true, false)
}

func TestLakeQuestionInferredStrengthBeyondWindowBucketBacked(t *testing.T) {
	runLakeQuestionDenseTwoHopBucketBacked(t, false, true, true)
}

// This is the hosted-model counterpart to the deterministic inferred-strength
// gate above. It deliberately gives every competing relationship the same
// vocabulary, so the model can reach the correct two-hop query only if bounded
// navigation preserves the materially stronger measured associations and their
// literal bindings. Expected IDs and records are graded after execution and are
// never included in the provider request.
func TestLakeQuestionInferredStrengthBeyondWindowBucketBackedLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeQuestionDenseTwoHopBucketBacked(t, true, true, true)
}

func runLakeQuestionDenseTwoHopBucketBacked(t *testing.T, live, beyondWindow, inferredStrength bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("explicit isolated qualification")
	}

	warehouse, db, _, admission, _ := queueFixture(t)
	var tree treeFixture
	providerCalls := 0
	script := lakeProposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		providerCalls++
		var envelope struct {
			Version string `json:"version"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			return nil, err
		}
		if envelope.Version == "collection-retrieval-intent-v1" {
			return []byte(`{"version":"collection-retrieval-intent-v1","intent":{"output_entity":"assets","required_entities":["assets","installed software packages","vulnerabilities"],"attribute_concepts":["original asset records"],"predicate_concepts":["critical vulnerabilities"],"relationship_hints":["assets have installed software packages","software packages are affected by vulnerabilities"]}}`), nil
		}

		viewBody := expandDraftBindingSets(body)
		var view struct {
			Draft string                 `json:"draft_contract"`
			Edges []inferredPreparedEdge `json:"relation_overviews"`
			Cards []inferredPreparedCard `json:"candidate_paths"`
		}
		if err := json.Unmarshal(viewBody, &view); err != nil {
			return nil, err
		}
		if view.Draft != "literal_paths_v1" {
			return nil, fmt.Errorf("dense topology was not admitted to the literal draft: %s", body)
		}
		shown := append([]inferredPreparedEdge(nil), view.Edges...)
		for _, card := range view.Cards {
			for _, alternative := range card.Alternatives {
				shown = append(shown, alternative...)
			}
		}
		findEdge := func(left, right string) string {
			for _, edge := range shown {
				if edge.Left == left && edge.Right == right && len(edge.Bindings) == 1 {
					return edge.ID
				}
			}
			return ""
		}
		installed := findEdge("assets", "package_inventory")
		vulnerable := findEdge("package_inventory", "vulnerabilities")
		if installed == "" || vulnerable == "" {
			t.Logf("dense two-hop prepared edges incomplete installed=%q vulnerable=%q edges=%+v cards=%+v", installed, vulnerable, view.Edges, view.Cards)
			return nil, fmt.Errorf("dense two-hop candidate was incomplete: %s", body)
		}
		plan := queryspec.Plan{
			Version:    queryspec.JoinTreeV1,
			Collection: "assets",
			Output:     "assets",
			Mode:       "records",
			Relations:  []string{installed, vulnerable},
			Predicates: []queryspec.Predicate{{
				Side: "vulnerabilities", Field: `$["severity"]`, Op: "eq", Value: json.RawMessage(`"critical"`),
			}},
		}
		raw, err := json.Marshal(map[string]any{
			"version": "collection-discovery-v1",
			"decision": map[string]any{
				"action":      "query",
				"collections": []string{"assets", "package_inventory", "vulnerabilities"},
				"plan":        plan,
			},
		})
		return raw, err
	})
	var provider collectionapi.ModelProvider = script
	if live {
		p, err := modelwire.FromEnv(os.Getenv)
		if err != nil || p == nil {
			t.Fatal("configured model required", err)
		}
		defer p.Client().CloseIdleConnections()
		usage := &questionUsageTransport{base: p.Client().Transport}
		p.Client().Transport = usage
		defer func() { t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output) }()
		provider = lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
			providerCalls++
			start := time.Now()
			out, err := p.ProposeStructured(ctx, instructions, body, schema)
			t.Logf("dense continuation model_call duration_ms=%d failed=%t", time.Since(start).Milliseconds(), err != nil)
			return out, err
		})
	}

	var inferredPolicy *schemacatalog.InferredPolicy
	if inferredStrength {
		policy := schemacatalog.InferredPolicy{
			ID:           "synthetic-association-dev-v1",
			Version:      schemacatalog.InferredRelationshipVersion,
			Weights:      [4]float64{0, 0.75, 0.25, 0},
			MinimumScore: 0.3516666666666666,
		}
		if policy.Validate() != nil {
			t.Fatal("invalid inferred relationship policy fixture")
		}
		inferredPolicy = &policy
	}

	h := &acceptanceHTTP{t: t, warehouse: warehouse, db: db, a: admission, planner: provider, metadataNavigationV2: true, inferredPolicy: inferredPolicy}
	h.open()
	defer h.close()
	tree = treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}

	const assetRaw = ` {"assetId":"asset-1","installedSoftwareName":"InkEdit","noiseKey":"asset-noise"} `
	tree.seed("assets", map[string]string{
		"asset-1": assetRaw,
		"asset-2": `{"assetId":"asset-2","installedSoftwareName":"DiagramPro","noiseKey":"asset-noise"}`,
		"asset-3": `{"assetId":"asset-3","installedSoftwareName":"Untracked","noiseKey":"asset-noise"}`,
	})
	tree.seed("package_inventory", map[string]string{
		"pkg-1": `{"packageName":"InkEdit","packageCPE":"cpe:/a:ink:edit:5.4"}`,
		"pkg-2": `{"packageName":"DiagramPro","packageCPE":"cpe:/a:diagram:pro:2.0"}`,
	})
	tree.seed("vulnerabilities", map[string]string{
		"cve-1": `{"cpe":"cpe:/a:ink:edit:5.4","severity":"critical","noiseKey":"vulnerability-noise"}`,
		"cve-2": `{"cpe":"cpe:/a:diagram:pro:2.0","severity":"low","noiseKey":"vulnerability-noise"}`,
	})
	noiseCount := 16
	if beyondWindow {
		noiseCount = 81
	}
	assetNoise := make([]string, 0, noiseCount)
	vulnerabilityNoise := make([]string, 0, noiseCount)
	if inferredStrength {
		const sameVocabulary = "assets installed software packages package inventory affected critical vulnerabilities observations original records"
		installedDefinition := denseRelationDefinition(tree, "assets", "package_inventory", `$["installedSoftwareName"]`, `$["packageName"]`, sameVocabulary)
		vulnerableDefinition := denseRelationDefinition(tree, "package_inventory", "vulnerabilities", `$["packageCPE"]`, `$["cpe"]`, sameVocabulary)
		installedTargetID := denseAutomaticRelationshipID(t, installedDefinition)
		vulnerableTargetID := denseAutomaticRelationshipID(t, vulnerableDefinition)
		// Keep collection identifiers opaque. Identical relationship descriptions
		// provide the lexical tie; competitor collection names must not poison the
		// independent collection-retrieval stage this gate is not trying to test.
		assetNoise = denseEarlierAutomaticCollections(t, tree, "assets", `$["noiseKey"]`, "xan", installedTargetID, noiseCount, sameVocabulary)
		vulnerabilityNoise = denseEarlierAutomaticCollections(t, tree, "vulnerabilities", `$["noiseKey"]`, "xvn", vulnerableTargetID, noiseCount, sameVocabulary)
	} else {
		for i := 0; i < noiseCount; i++ {
			assetNoise = append(assetNoise, fmt.Sprintf("asset_noise_%02d", i))
			vulnerabilityNoise = append(vulnerabilityNoise, fmt.Sprintf("vulnerability_noise_%02d", i))
		}
	}
	for i := 0; i < noiseCount; i++ {
		tree.seed(assetNoise[i], map[string]string{"one": fmt.Sprintf(`{"id":"asset-noise","label":"unrelated asset neighbor %02d"}`, i)})
		tree.seed(vulnerabilityNoise[i], map[string]string{"one": fmt.Sprintf(`{"id":"vulnerability-noise","label":"unrelated vulnerability neighbor %02d"}`, i)})
	}

	putRelation := func(id, left, right, leftPath, rightPath, description string) {
		t.Helper()
		definition := denseRelationDefinition(tree, left, right, leftPath, rightPath, description)
		h.metadata("primary", "PUT", "relationships/"+id, schemacatalog.RelationWrite{Definition: definition}, 200)
		h.metadata("primary", "POST", "relationships/"+id+"/approve", schemacatalog.RevisionRequest{ExpectedRevision: 1}, 200)
	}
	putInferred := func(definition schemacatalog.RelationDefinition, leftPath, rightPath string, associationStrength float64, matched int64) string {
		t.Helper()
		id := denseAutomaticRelationshipID(t, definition)
		features := schemacatalog.InferredFeatures{
			Version:     schemacatalog.InferredRelationshipVersion,
			Values:      [4]float64{0, associationStrength, associationStrength, 0},
			KeyType:     "string",
			MatchedKeys: matched,
		}
		score, err := inferredPolicy.Score(features)
		if err != nil {
			t.Fatal("score inferred relationship", err, features)
		}
		support := &schemacatalog.InferredSupport{
			Policy:       inferredPolicy.ID,
			PolicyDigest: inferredPolicy.Digest(),
			Version:      inferredPolicy.Version,
			Score:        score,
			MinimumScore: inferredPolicy.MinimumScore,
			Features:     features,
			Measurement: schemacatalog.RelationshipMeasurement{
				Version:     "relationship-measurement-v2",
				Status:      "exact",
				Method:      "exact_distinct_keys_v1",
				LeftSource:  tree.generations[definition.Left.Collection].Source,
				RightSource: tree.generations[definition.Right.Collection].Source,
			},
			Meaning: "statistical_association_not_identity_guarantee",
		}
		evidence := schemacatalog.AutomaticRelationshipEvidence{
			Kind:           schemacatalog.AutomaticDirect,
			Definition:     definition,
			Inference:      support,
			SemanticStatus: "unknown",
			Current:        true,
		}
		candidate := schemacatalog.AutomaticRelationshipRecord{
			ID:            id,
			State:         "candidate",
			InputRevision: "dense-strength-" + id,
			Evidence:      evidence,
		}
		stored, _, err := h.repo.UpsertAutomaticCandidate(context.Background(), "acceptance-primary", candidate)
		if err != nil {
			t.Fatal("persist inferred candidate", err, candidate)
		}
		stored.State = schemacatalog.AutomaticInferredState
		stored.Decision = schemacatalog.AutomaticRelationshipDecision{Outcome: schemacatalog.AutomaticUse, Direction: "bidirectional", Reasons: []string{"weighted_association"}}
		stored.Bindings = []schemacatalog.RelationBinding{{
			Left:  schemacatalog.Reference{Path: []string{leftPath}, Type: "string"},
			Right: schemacatalog.Reference{Path: []string{rightPath}, Type: "string"},
		}}
		if _, err = h.repo.SaveAutomaticDecision(context.Background(), "acceptance-primary", stored.Revision, stored); err != nil {
			t.Fatal("publish inferred relationship", err, stored)
		}
		return id
	}

	installedID := "z-installed-software"
	vulnerableID := "z-package-vulnerabilities"
	if inferredStrength {
		const sameVocabulary = "assets installed software packages package inventory affected critical vulnerabilities observations original records"
		for i := 0; i < noiseCount; i++ {
			putInferred(denseRelationDefinition(tree, "assets", assetNoise[i], `$["noiseKey"]`, `$["id"]`, sameVocabulary), "noiseKey", "id", 0.36, 36)
			putInferred(denseRelationDefinition(tree, "vulnerabilities", vulnerabilityNoise[i], `$["noiseKey"]`, `$["id"]`, sameVocabulary), "noiseKey", "id", 0.36, 36)
		}
		installedID = putInferred(denseRelationDefinition(tree, "assets", "package_inventory", `$["installedSoftwareName"]`, `$["packageName"]`, sameVocabulary), "installedSoftwareName", "packageName", 0.95, 95)
		vulnerableID = putInferred(denseRelationDefinition(tree, "package_inventory", "vulnerabilities", `$["packageCPE"]`, `$["cpe"]`, sameVocabulary), "packageCPE", "cpe", 0.95, 95)
	} else {
		for i := 0; i < noiseCount; i++ {
			assetDescription := "Unrelated asset telemetry association"
			vulnerabilityDescription := "Unrelated vulnerability telemetry association"
			if i < 12 {
				// These decoys deliberately cover the same query vocabulary and sort
				// before the required edges. The complete path is available only if
				// bounded adjacency continuation is read and its shared bridge wins.
				assetDescription = "assets installed software packages affected by critical vulnerabilities"
				vulnerabilityDescription = "assets installed software packages affected by critical vulnerabilities"
			}
			putRelation(fmt.Sprintf("a-assets-noise-%02d", i), "assets", assetNoise[i], `$["noiseKey"]`, `$["id"]`, assetDescription)
			putRelation(fmt.Sprintf("a-vulnerabilities-noise-%02d", i), "vulnerabilities", vulnerabilityNoise[i], `$["noiseKey"]`, `$["id"]`, vulnerabilityDescription)
		}
		installedDescription := "Installed software package observations for assets"
		vulnerabilityDescription := "Software package vulnerability observations"
		if beyondWindow {
			installedDescription = "Installed software package inventory observations for assets"
			vulnerabilityDescription = "Package inventory vulnerability observations"
		}
		putRelation(installedID, "assets", "package_inventory", `$["installedSoftwareName"]`, `$["packageName"]`, installedDescription)
		putRelation(vulnerableID, "package_inventory", "vulnerabilities", `$["packageCPE"]`, `$["cpe"]`, vulnerabilityDescription)
	}

	search := schemacatalog.RelationSearch{Collection: "assets", State: "approved", Limit: 8}
	if inferredStrength {
		digest := inferredPolicy.Digest()
		search.InferredPolicyDigest = &digest
	}
	ordinary, err := h.repo.SearchRelations(context.Background(), "acceptance-primary", search)
	if err != nil || ordinary.NextID == "" {
		t.Fatal("fixture did not create a paged bucket-backed neighborhood", err, ordinary)
	}
	for _, edge := range ordinary.Relations {
		if edge.ID == installedID {
			t.Fatal("target relationship unexpectedly entered the ordinary first page")
		}
	}
	relevantTerms := []string{"assets", "installed", "software", "packages", "affected", "critical", "vulnerabilities"}
	if beyondWindow {
		relevantTerms = []string{"inventory", "observations"}
	}
	search.RelevantTerms = relevantTerms
	rankedFirst, err := h.repo.SearchRelations(context.Background(), "acceptance-primary", search)
	if err != nil || rankedFirst.NextID == "" {
		t.Fatal("fixture did not create a partial relevance-ranked adjacency", err, rankedFirst)
	}
	installedRanked := false
	for _, edge := range rankedFirst.Relations {
		installedRanked = installedRanked || edge.ID == installedID
		if !beyondWindow && edge.ID == installedID {
			t.Fatal("target relationship unexpectedly entered the relevance-ranked first page")
		}
	}
	if beyondWindow && !installedRanked {
		t.Fatal("question-relevant target beyond 64 ID-ordered neighbors was not retrieved", rankedFirst)
	}
	if inferredStrength && (len(rankedFirst.Relations) == 0 || rankedFirst.Relations[0].ID != installedID || rankedFirst.Relations[0].Inference == nil || rankedFirst.Relations[0].Inference.Score != 0.95) {
		t.Fatal("strong installed-software association did not rank first", rankedFirst)
	}
	if beyondWindow {
		search.Collection = "vulnerabilities"
		vulnerabilityRanked, err := h.repo.SearchRelations(context.Background(), "acceptance-primary", search)
		found := false
		for _, edge := range vulnerabilityRanked.Relations {
			found = found || edge.ID == vulnerableID
		}
		if err != nil || !found {
			t.Fatal("second question-relevant target beyond 64 ID-ordered neighbors was not retrieved", vulnerabilityRanked, err)
		}
		if inferredStrength && (len(vulnerabilityRanked.Relations) == 0 || vulnerabilityRanked.Relations[0].ID != vulnerableID || vulnerabilityRanked.Relations[0].Inference == nil || vulnerabilityRanked.Relations[0].Inference.Score != 0.95) {
			t.Fatal("strong vulnerability association did not rank first", vulnerabilityRanked)
		}
	}

	questionText := "Which assets have installed software packages affected by critical vulnerabilities? Return their original records."
	if beyondWindow {
		questionText = "Which assets have entries in the installed software package inventory with vulnerability observations classified as critical? Return their original records."
	}
	question := map[string]any{"question": questionText}
	for attempt := 0; attempt < 2; attempt++ {
		reply := followupLoadRequest(context.Background(), h.server.URL, question)
		var out collectionapi.QuestionResult
		if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil {
			t.Fatalf("question transport attempt=%d status=%d err=%v body=%s", attempt, reply.status, reply.err, reply.body)
		}
		if out.Status != "answered" || out.Result == nil || out.Result.Count != 1 || len(out.Result.Records) != 1 || out.Result.Records[0].ID != "asset-1" || out.Result.Records[0].Raw != assetRaw {
			t.Fatalf("wrong dense bucket answer attempt=%d: %s", attempt, reply.body)
		}
		if len(out.ExecutedQueries) != 1 || !reflect.DeepEqual(out.ExecutedQueries[0].Plan.Relations, []string{installedID, vulnerableID}) {
			t.Fatalf("request-local relationship IDs were not hydrated attempt=%d: %s", attempt, reply.body)
		}
		selected := map[string]bool{}
		for _, relation := range out.SelectedRelationships {
			selected[relation.ID] = true
		}
		if len(selected) != 2 || !selected[installedID] || !selected[vulnerableID] {
			t.Fatalf("selected relationship evidence incomplete attempt=%d: %s", attempt, reply.body)
		}
		assertQuestionReplay(t, h, out)
	}
	if providerCalls != 2 {
		t.Fatalf("expected one bounded query proposal per request, got %d calls", providerCalls)
	}
	if inferredStrength {
		t.Logf("inferred-strength bucket-backed two-hop question passed twice across %d collections with %d lexically identical, earlier-ID system-inferred competitors; both required edges won by persisted association strength, returned the exact raw object and executable query, and replayed exactly; warehouse=%s", 3+2*noiseCount, 2*noiseCount, warehouse)
	} else if beyondWindow {
		t.Logf("ranked bucket-backed two-hop question passed twice across %d collections with %d earlier-sorting relationships and both required edges beyond the 64-candidate ID window, one proposal per request, exact raw result, hydrated returned query, and direct replay; warehouse=%s", 3+2*noiseCount, 2*noiseCount, warehouse)
	} else {
		t.Logf("dense bucket-backed two-hop question live=%t passed twice with 32 earlier-sorting competitors and required edges beyond the relevance-ranked first pages, one proposal per request, exact raw result, hydrated returned query, and direct replay; warehouse=%s", live, warehouse)
	}
}

func denseRelationDefinition(tree treeFixture, left, right, leftPath, rightPath, description string) schemacatalog.RelationDefinition {
	return schemacatalog.RelationDefinition{
		Left:        schemacatalog.RelationEndpoint{Collection: left, Generation: tree.generations[left].Generation},
		Right:       schemacatalog.RelationEndpoint{Collection: right, Generation: tree.generations[right].Generation},
		Pairs:       []schemacatalog.RelationPair{{Left: tree.fields[left][leftPath], Right: tree.fields[right][rightPath], Type: "string"}},
		Description: description,
	}
}

func denseAutomaticRelationshipID(t *testing.T, definition schemacatalog.RelationDefinition) string {
	t.Helper()
	id, err := schemacatalog.AutomaticRelationshipID("acceptance-primary", schemacatalog.AutomaticRelationshipEvidence{Kind: schemacatalog.AutomaticDirect, Definition: definition})
	if err != nil {
		t.Fatal("derive automatic relationship ID", err, definition)
	}
	return id
}

func denseFieldID(collection, path string) string {
	raw, _ := json.Marshal([]string{"acceptance-primary", collection, path})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Select only competitors whose stable automatic IDs sort before the target.
// The collections themselves are seeded afterward, so fixture construction does
// not turn a high-degree catalog test into thousands of unnecessary lake writes.
func denseEarlierAutomaticCollections(t *testing.T, tree treeFixture, root, rootPath, prefix, targetID string, count int, description string) []string {
	t.Helper()
	out := make([]string, 0, count)
	for i := 0; len(out) < count && i < 1_000_000; i++ {
		collection := fmt.Sprintf("%s_%06d", prefix, i)
		definition := schemacatalog.RelationDefinition{
			Left:        schemacatalog.RelationEndpoint{Collection: root, Generation: tree.generations[root].Generation},
			Right:       schemacatalog.RelationEndpoint{Collection: collection, Generation: 1},
			Pairs:       []schemacatalog.RelationPair{{Left: tree.fields[root][rootPath], Right: denseFieldID(collection, `$["id"]`), Type: "string"}},
			Description: description,
		}
		if denseAutomaticRelationshipID(t, definition) < targetID {
			out = append(out, collection)
		}
	}
	if len(out) != count {
		t.Fatalf("could not construct %d stable competitors before target %s; got %d", count, targetID, len(out))
	}
	return out
}
