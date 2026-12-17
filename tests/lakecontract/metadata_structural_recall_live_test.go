package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/embeddingwire"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
)

type structuralRecallProtocol struct {
	Version          string `json:"version"`
	Scales           []int  `json:"scales"`
	TopK             int    `json:"top_k"`
	MaxEvidenceBytes int    `json:"max_evidence_bytes"`
	Targets          []struct {
		Collection string   `json:"collection"`
		Fields     []string `json:"fields"`
		Questions  []string `json:"questions"`
	} `json:"targets"`
}

type vectorRecallSearcher struct {
	documents map[string]metanav.Document
	vectors   map[string][]float32
	queries   map[string][]float32
}

func (s vectorRecallSearcher) SearchMetadata(_ context.Context, tenant, query string, limit int) ([]metanav.Hit, metanav.SemanticCoverage, error) {
	queryVector := s.queries[query]
	if len(queryVector) == 0 {
		return nil, metanav.SemanticUnavailable, fmt.Errorf("missing frozen query vector")
	}
	var hits []metanav.Hit
	for id, document := range s.documents {
		if document.Tenant != tenant {
			continue
		}
		score, ok := cosine(queryVector, s.vectors[id])
		if !ok {
			return nil, metanav.SemanticUnavailable, fmt.Errorf("invalid frozen vector")
		}
		hits = append(hits, metanav.Hit{Document: document, Score: score, Sources: []metanav.Source{metanav.SemanticSource}})
	}
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score != hits[j].Score {
			return hits[i].Score > hits[j].Score
		}
		return hits[i].Document.ID < hits[j].Document.ID
	})
	diverse := make([]metanav.Hit, 0, min(limit, len(hits)))
	seenShapes := map[string]bool{}
	for _, hit := range hits {
		key := hit.Document.ID
		if hit.Document.Kind == metanav.StructuralDocument && hit.Document.DiversityKey != "" {
			key = hit.Document.DiversityKey
		}
		if seenShapes[key] {
			continue
		}
		seenShapes[key] = true
		diverse = append(diverse, hit)
		if len(diverse) == limit {
			break
		}
	}
	return diverse, metanav.SemanticReady, nil
}

func cosine(a, b []float32) (float64, bool) {
	if len(a) == 0 || len(a) != len(b) {
		return 0, false
	}
	dot, aa, bb := 0.0, 0.0, 0.0
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot += x * y
		aa += x * x
		bb += y * y
	}
	if aa == 0 || bb == 0 {
		return 0, false
	}
	return dot / math.Sqrt(aa*bb), true
}

func TestLiveStructuralSummaryRecall(t *testing.T) {
	if os.Getenv("LAKE_LIVE_EMBEDDING_RECALL") != "1" {
		t.Skip("live metadata-embedding recall gate only")
	}
	raw, err := os.ReadFile("testdata/navigation-structural-recall-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var protocol structuralRecallProtocol
	if json.Unmarshal(raw, &protocol) != nil || protocol.Version != "metadata-structural-recall-v1" ||
		len(protocol.Scales) != 3 || protocol.TopK != 8 || len(protocol.Targets) != 8 {
		t.Fatal("invalid frozen structural-recall protocol")
	}
	provider, err := embeddingwire.FromEnv(os.Getenv)
	if err != nil || provider == nil {
		t.Fatalf("embedding provider: %v", err)
	}
	defer provider.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	allDocuments, byCollection := structuralRecallDocuments(t, protocol, protocol.Scales[len(protocol.Scales)-1])
	semanticDocuments := map[string]metanav.Document{}
	var documentInputs []metanav.ProviderInput
	for _, document := range allDocuments {
		if !document.Semantic {
			continue
		}
		semanticDocuments[document.ID] = document
		documentInputs = append(documentInputs, metanav.ProviderInput{ID: document.ID, Text: document.Text})
	}
	sort.Slice(documentInputs, func(i, j int) bool { return documentInputs[i].ID < documentInputs[j].ID })
	vectors := embedRecallInputs(t, ctx, provider, documentInputs)

	var queryInputs []metanav.ProviderInput
	expected := map[string]string{}
	for _, target := range protocol.Targets {
		for i, question := range target.Questions {
			id := fmt.Sprintf("q-%s-%d", target.Collection, i)
			queryInputs = append(queryInputs, metanav.ProviderInput{ID: id, Text: question})
			expected[question] = target.Collection
		}
	}
	queryByID := embedRecallInputs(t, ctx, provider, queryInputs)
	queryVectors := map[string][]float32{}
	for i, input := range queryInputs {
		queryVectors[input.Text] = queryByID[input.ID]
		_ = i
	}

	for _, scale := range protocol.Scales {
		t.Run(fmt.Sprintf("%d-collections", scale), func(t *testing.T) {
			allowed := map[string]bool{}
			for _, collection := range byCollection[:scale] {
				allowed[collection] = true
			}
			var documents []metanav.Document
			semantic := map[string]metanav.Document{}
			for _, document := range allDocuments {
				if !allowed[document.Collection] {
					continue
				}
				documents = append(documents, document)
				if document.Semantic {
					semantic[document.ID] = document
				}
			}
			searcher := vectorRecallSearcher{documents: semantic, vectors: vectors, queries: queryVectors}
			lexical, err := metanav.NewIndex(documents, nil)
			if err != nil {
				t.Fatal(err)
			}
			hybrid, err := metanav.NewIndex(documents, searcher)
			if err != nil {
				t.Fatal(err)
			}
			lexicalRecall, semanticRecall, hybridRecall, evidenceBytes := 0, 0, 0, 0
			for question, want := range expected {
				lexicalResult, err := lexical.Search(ctx, "tenant", question, protocol.TopK)
				if err != nil {
					t.Fatal(err)
				}
				if containsCollection(lexicalResult.Hits, want) {
					lexicalRecall++
				}
				semanticHits, _, err := searcher.SearchMetadata(ctx, "tenant", question, protocol.TopK)
				if err != nil {
					t.Fatal(err)
				}
				if containsCollection(semanticHits, want) {
					semanticRecall++
				}
				hybridResult, err := hybrid.Search(ctx, "tenant", question, protocol.TopK)
				if err != nil {
					t.Fatal(err)
				}
				encoded, _ := json.Marshal(hybridResult)
				evidenceBytes += len(encoded)
				if containsCollection(hybridResult.Hits, want) {
					hybridRecall++
					continue
				}
				t.Logf("MISS scale=%d question=%q want=%s semantic=%v hybrid=%v", scale, question, want,
					collectionNames(semanticHits), collectionNames(hybridResult.Hits))
			}
			t.Logf("scale=%d model=%s lexical=%d/%d semantic=%d/%d hybrid=%d/%d evidence_bytes=%d", scale,
				provider.Model(), lexicalRecall, len(expected), semanticRecall, len(expected), hybridRecall, len(expected), evidenceBytes)
			if semanticRecall != len(expected) || hybridRecall != len(expected) || evidenceBytes > protocol.MaxEvidenceBytes {
				t.Fatalf("structural recall gate failed at scale=%d", scale)
			}
		})
	}
}

func structuralRecallDocuments(t *testing.T, protocol structuralRecallProtocol, scale int) ([]metanav.Document, []string) {
	t.Helper()
	var documents []metanav.Document
	collections := make([]string, 0, scale)
	add := func(collection string, paths []string) {
		fields := make([]jsonprofile.Field, 0, len(paths))
		for i, path := range paths {
			fieldPath := path
			if strings.Contains(path, "[]") {
				parts := strings.Split(path, ".")
				fieldPath = "$"
				var ancestors []string
				for _, part := range parts {
					array := strings.HasSuffix(part, "[]")
					part = strings.TrimSuffix(part, "[]")
					fieldPath += fmt.Sprintf("[%q]", part)
					if array {
						fieldPath += "[]"
						ancestors = append(ancestors, fieldPath)
					}
				}
				fields = append(fields, jsonprofile.Field{ID: fmt.Sprintf("%s-%d", collection, i), Path: fieldPath,
					Types: map[string]int64{"string": 1}, ArrayAncestors: ancestors})
				continue
			}
			fieldPath = fmt.Sprintf("$[%q]", path)
			fields = append(fields, jsonprofile.Field{ID: fmt.Sprintf("%s-%d", collection, i), Path: fieldPath, Types: map[string]int64{"string": 1}})
		}
		built, _, err := metanav.Build("tenant", collection, fields, nil)
		if err != nil {
			t.Fatal(err)
		}
		documents = append(documents, built...)
		collections = append(collections, collection)
	}
	for _, target := range protocol.Targets {
		add(target.Collection, target.Fields)
	}
	bundles := []struct {
		name   string
		fields []string
	}{
		{"endpoint_events", []string{"deviceIdentifier", "eventStatus", "eventTimestamp"}},
		{"identity_audits", []string{"actorPrincipal", "operationOutcome", "activityDateTime"}},
		{"application_releases", []string{"packageName", "releaseVersion", "publishedAt"}},
		{"cloud_network_events", []string{"sourceAddress", "destinationPort", "networkAction"}},
		{"order_events", []string{"purchaseReference", "orderState", "createdAt"}},
		{"laboratory_observations", []string{"sampleReference", "observationType", "observedAt"}},
		{"payment_audits", []string{"payerReference", "eventCode", "eventTime"}},
		{"irrigation_events", []string{"zoneReference", "valveState", "startedAt"}},
	}
	for i := len(collections); i < scale; i++ {
		bundle := bundles[(i-len(protocol.Targets))%len(bundles)]
		add(fmt.Sprintf("%s_%04d", bundle.name, i), bundle.fields)
	}
	return documents, collections
}

func embedRecallInputs(t *testing.T, ctx context.Context, provider metanav.EmbeddingProvider, inputs []metanav.ProviderInput) map[string][]float32 {
	t.Helper()
	out := map[string][]float32{}
	for start := 0; start < len(inputs); start += embeddingwire.MaxBatch {
		end := min(start+embeddingwire.MaxBatch, len(inputs))
		result, err := provider.Embed(ctx, inputs[start:end])
		if err != nil {
			t.Fatalf("embed %d:%d: %v", start, end, err)
		}
		for _, vector := range result.Vectors {
			out[vector.ID] = vector.Values
		}
	}
	if len(out) != len(inputs) {
		t.Fatalf("embedding result count=%d want=%d", len(out), len(inputs))
	}
	return out
}

func containsCollection(hits []metanav.Hit, collection string) bool {
	for _, hit := range hits {
		if hit.Document.Collection == collection {
			return true
		}
	}
	return false
}

func collectionNames(hits []metanav.Hit) []string {
	out := make([]string, 0, len(hits))
	for _, hit := range hits {
		out = append(out, hit.Document.Collection)
	}
	return out
}
