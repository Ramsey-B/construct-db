package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
)

type endpointScaleSemantic struct {
	document metanav.Document
}

func (s *endpointScaleSemantic) SearchMetadata(_ context.Context, tenant, query string, limit int) ([]metanav.Hit, metanav.SemanticCoverage, error) {
	if tenant != "acceptance-primary" || limit < 1 || !strings.Contains(strings.ToLower(query), "notepad") || s.document.ID == "" {
		return nil, metanav.SemanticReady, nil
	}
	return []metanav.Hit{{Document: s.document, Score: 1, Sources: []metanav.Source{metanav.SemanticSource}}}, metanav.SemanticReady, nil
}

// This is the production-endpoint handoff for the already-qualified 10,000-
// collection retrieval rung. The semantic nomination is deterministic so this
// test isolates graph expansion, exact field hydration, natural-language plan
// selection, bucket execution and replay. Live embedding recall remains covered
// by TestLiveMetadataFieldPathTenThousand rather than being injected as gold here.
func TestLakeQuestionMetadataTenThousandEndpoint(t *testing.T) {
	runLakeQuestionMetadataTenThousandEndpoint(t, false)
}

func TestLakeQuestionMetadataTenThousandEndpointLive(t *testing.T) {
	if os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit real-model opt-in required")
	}
	runLakeQuestionMetadataTenThousandEndpoint(t, true)
}

func runLakeQuestionMetadataTenThousandEndpoint(t *testing.T, live bool) {
	if os.Getenv("LAKE_METADATA_ENDPOINT_10000") != "1" {
		t.Skip("explicit 10,000-collection endpoint qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	warehouse, db, _, admission, _ := queueFixture(t)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		// This qualification deliberately publishes ten thousand disposable
		// schemas. Remove their derived control-plane rows even when an oracle
		// fails so repeated local runs do not consume the qualification host.
		for _, table := range []string{
			"range_heads", "background_jobs", "meaning", "automatic_relationships",
			"collection_tags", "current", "generations",
		} {
			if _, err := db.ExecContext(cleanup, "DELETE FROM json_schema."+table+" WHERE namespace=$1", warehouse); err != nil {
				t.Errorf("10k endpoint cleanup %s: %v", table, err)
			}
		}
	})
	semantic := &endpointScaleSemantic{}
	providerCalls := 0
	var lastProposal []byte
	var tree treeFixture
	script := lakeProposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		providerCalls++
		var envelope struct {
			Version string `json:"version"`
		}
		if err := json.Unmarshal(body, &envelope); err != nil {
			return nil, err
		}
		if envelope.Version == "collection-retrieval-intent-v1" {
			return []byte(`{"version":"collection-retrieval-intent-v1","intent":{"output_entity":"workforce accounts","required_entities":["installed software","endpoint assets","workforce accounts"],"attribute_concepts":["principal name"],"predicate_concepts":["Notepad++ release 8.6.2"],"relationship_hints":["software is installed on an endpoint","endpoint is assigned to a workforce account"]}}`), nil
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
			return nil, fmt.Errorf("10k endpoint did not reach literal draft: %s", body)
		}
		shown := append([]inferredPreparedEdge(nil), view.Edges...)
		for _, card := range view.Cards {
			for _, alternative := range card.Alternatives {
				shown = append(shown, alternative...)
			}
		}
		findEdge := func(left, right string) string {
			for _, edge := range shown {
				if ((edge.Left == left && edge.Right == right) || (edge.Left == right && edge.Right == left)) && len(edge.Bindings) == 1 {
					return edge.ID
				}
			}
			return ""
		}
		installed := findEdge("software_presence", "endpoint_assets")
		owner := findEdge("endpoint_assets", "workforce_accounts")
		if installed == "" || owner == "" {
			return nil, fmt.Errorf("10k endpoint path incomplete installed=%q owner=%q", installed, owner)
		}
		plan := queryspec.Plan{
			Version: queryspec.JoinTreeV1, Collection: "workforce_accounts", Output: "workforce_accounts",
			Mode: "records", Relations: []string{installed, owner},
			Predicates: []queryspec.Predicate{
				{Side: "software_presence", Field: `$["packages"][]["productName"]`, Op: "eq", Value: json.RawMessage(`"Notepad++"`)},
				{Side: "software_presence", Field: `$["packages"][]["releaseVersion"]`, Op: "eq", Value: json.RawMessage(`"8.6.2"`)},
			},
		}
		return json.Marshal(map[string]any{
			"version": "collection-discovery-v1",
			"decision": map[string]any{
				"action": "query", "collections": []string{"software_presence", "endpoint_assets", "workforce_accounts"}, "plan": plan,
			},
		})
	})
	var provider collectionapi.ModelProvider = script
	if live {
		configured, err := modelwire.FromEnv(os.Getenv)
		if err != nil || configured == nil {
			t.Fatal("configured model required", err)
		}
		defer configured.Client().CloseIdleConnections()
		usage := &questionUsageTransport{base: configured.Client().Transport}
		configured.Client().Transport = usage
		defer func() { t.Logf("usage input_tokens=%d output_tokens=%d", usage.input, usage.output) }()
		provider = lakeProposalFunc(func(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
			providerCalls++
			started := time.Now()
			out, proposeErr := configured.ProposeStructured(ctx, instructions, body, schema)
			lastProposal = append(lastProposal[:0], out...)
			t.Logf("10k endpoint model_call duration_ms=%d failed=%t error=%v", time.Since(started).Milliseconds(), proposeErr != nil, proposeErr)
			return out, proposeErr
		})
	}
	h := &acceptanceHTTP{
		t: t, warehouse: warehouse, db: db, a: admission, planner: provider,
		metadataNavigationV2: true, semanticNavigation: semantic,
	}
	h.open()
	defer h.close()
	tree = treeFixture{h: h, generations: map[string]collectionapi.Schema{}, fields: map[string]map[string]string{}}
	const expectedAccount = ` {"directoryObjectKey":"user-1","principalName":"ramsey@example.test","accountEnabled":false} `
	tree.seed("software_presence", map[string]string{
		"software-1": `{"endpointRef":"device-1","packages":[{"productName":"Notepad++","releaseVersion":"8.6.2"}]}`,
		"software-2": `{"endpointRef":"device-2","packages":[{"productName":"Other Editor","releaseVersion":"1.0"}]}`,
	})
	tree.seed("endpoint_assets", map[string]string{
		"device-1": `{"machineKey":"device-1","assignedIdentityRef":"user-1","platformName":"Windows","complianceState":"compliant"}`,
		"device-2": `{"machineKey":"device-2","assignedIdentityRef":"user-2","platformName":"Windows","complianceState":"compliant"}`,
	})
	tree.seed("workforce_accounts", map[string]string{
		"user-1": expectedAccount,
		"user-2": `{"directoryObjectKey":"user-2","principalName":"other@example.test","accountEnabled":true}`,
	})
	tree.relation("security-install", "endpoint_assets", "software_presence", `$["machineKey"]`, `$["endpointRef"]`, "")
	tree.relation("security-owner", "endpoint_assets", "workforce_accounts", `$["assignedIdentityRef"]`, `$["directoryObjectKey"]`, "")

	// The endpoint targets are ready. Stop unrelated background discovery while
	// publishing metadata-only distractors directly through the schema repository.
	if h.stop != nil {
		h.stop()
		h.stop = nil
	}
	started := time.Now()
	for i := 3; i < 10_000; i++ {
		collection := fmt.Sprintf("archive_%05d", i)
		profile, err := jsonprofile.New(jsonprofile.Source{
			Collection: jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: collection},
			Slice:      "current", Snapshot: "one",
		}, jsonprofile.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		shape := i % 128
		raw, _ := json.Marshal(map[string]any{
			fmt.Sprintf("archivedReference%03d", shape): "historical",
			fmt.Sprintf("retentionClass%03d", shape):    "cold",
			fmt.Sprintf("processedAt%03d", shape):       "2020-01-01T00:00:00Z",
		})
		if err = profile.Observe(raw); err != nil {
			t.Fatal(err)
		}
		if _, err = h.repo.Replace(ctx, 0, profile.Summary()); err != nil {
			t.Fatal(err)
		}
	}
	publication := time.Since(started)
	var catalogCount int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.current
WHERE namespace=$1 AND tenant='acceptance-primary'`, warehouse).Scan(&catalogCount); err != nil || catalogCount != 10_000 {
		t.Fatalf("catalog count=%d err=%v", catalogCount, err)
	}
	fieldIDs := make([]string, 0, len(tree.fields["software_presence"]))
	for _, id := range tree.fields["software_presence"] {
		fieldIDs = append(fieldIDs, id)
	}
	sort.Strings(fieldIDs)
	semantic.document = metanav.Document{
		ID: "endpoint-scale-software", Kind: metanav.StructuralDocument,
		Tenant: "acceptance-primary", Collection: "software_presence",
		FieldIDs: fieldIDs, Text: "installed software product name release version endpoint reference",
		Digest: strings.Repeat("a", 64), Semantic: true,
	}

	question := "Which workforce accounts own endpoints where Notepad++ release 8.6.2 is present?"
	request := collectionapi.QuestionRequest{Question: question, Discover: true, Limits: queryspec.Limits{Rows: 100, Bytes: 1 << 20}}
	queryStarted := time.Now()
	body := h.metadata("primary", "POST", "questions", request, 200)
	queryElapsed := time.Since(queryStarted)
	var out collectionapi.QuestionResult
	if json.Unmarshal(body, &out) != nil {
		t.Fatal("invalid question response", string(body))
	}
	if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Result.Count != 1 ||
		len(out.Result.Records) != 1 || out.Result.Records[0].ID != "user-1" || out.Result.Records[0].Raw != expectedAccount ||
		len(out.ExecutedQueries) == 0 || out.Discovery == nil {
		t.Fatalf("10k endpoint exact-answer oracle response=%s proposal=%s", body, lastProposal)
	}
	selected := make([]string, 0, len(out.Discovery.SelectedScope))
	for _, scope := range out.Discovery.SelectedScope {
		selected = append(selected, scope.Collection)
	}
	sort.Strings(selected)
	wantScope := []string{"endpoint_assets", "software_presence", "workforce_accounts"}
	if fmt.Sprint(selected) != fmt.Sprint(wantScope) {
		t.Fatalf("selected scope=%v want=%v", selected, wantScope)
	}
	assertQuestionReplay(t, h, out)
	t.Logf("collections=%d provider_calls=%d publication=%s query=%s context_bytes=%d", catalogCount, providerCalls, publication, queryElapsed, out.ContextBytes)
}
