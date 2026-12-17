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

	"jsonstorage/internal/embeddingwire"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/schemacatalog"
)

type fieldPathHoldout struct {
	Version                     string `json:"version"`
	Scales                      []int  `json:"scales"`
	TopK                        int    `json:"top_k"`
	MaxEvidenceBytesPerQuestion int    `json:"max_evidence_bytes_per_question"`
	Domains                     []struct {
		ID          string `json:"id"`
		Collections []struct {
			ID     string   `json:"id"`
			Fields []string `json:"fields"`
		} `json:"collections"`
		Relations []struct {
			ID          string   `json:"id"`
			Left        string   `json:"left"`
			Right       string   `json:"right"`
			LeftFields  []string `json:"left_fields"`
			RightFields []string `json:"right_fields"`
			KeyMode     string   `json:"key_mode"`
		} `json:"relations"`
		Questions []struct {
			Text        string              `json:"text"`
			Collections []string            `json:"collections"`
			Fields      map[string][]string `json:"fields"`
			Path        struct {
				From      string   `json:"from"`
				To        string   `json:"to"`
				Relations []string `json:"relations"`
			} `json:"path"`
		} `json:"questions"`
	} `json:"domains"`
}

type holdoutDomain struct {
	tenant       string
	documents    []metanav.Document
	collections  []string
	fieldIDs     map[string]map[string]string
	generations  map[string]schemacatalog.Generation
	relations    []schemacatalog.DeclaredRelation
	questionText []string
}

func loadFieldPathHoldout(t *testing.T) fieldPathHoldout {
	t.Helper()
	raw, err := os.ReadFile("testdata/navigation-field-path-holdout-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var protocol fieldPathHoldout
	if json.Unmarshal(raw, &protocol) != nil || protocol.Version != "metadata-field-path-holdout-v1" ||
		fmt.Sprint(protocol.Scales) != "[10 100 1000]" || protocol.TopK != 12 ||
		protocol.MaxEvidenceBytesPerQuestion != 64<<10 || len(protocol.Domains) != 3 {
		t.Fatal("invalid frozen field/path holdout protocol")
	}
	return protocol
}

// This local contract test guards the holdout itself and the deterministic
// relationship traversal. The live test below separately measures retrieval;
// an embedding outage cannot turn graph correctness into a skipped assertion.
func TestMetadataFieldPathHoldoutContract(t *testing.T) {
	protocol := loadFieldPathHoldout(t)
	for _, domain := range protocol.Domains {
		built := buildHoldoutDomain(t, domain, protocol.Scales[len(protocol.Scales)-1])
		if len(built.collections) != 1000 {
			t.Fatalf("domain=%s collections=%d", domain.ID, len(built.collections))
		}
		for _, question := range domain.Questions {
			for collection, fields := range question.Fields {
				for _, field := range fields {
					if built.fieldIDs[collection][field] == "" {
						t.Fatalf("domain=%s missing gold field %s.%s", domain.ID, collection, field)
					}
				}
			}
			assertHoldoutPath(t, built, question.Path.From, question.Path.To, question.Path.Relations)
		}
	}
}

// TestLiveMetadataFieldPathHoldout is intentionally a separate, frozen holdout
// from the structural-recall development fixture. It embeds value-free schema
// summaries only; no records, examples or value domains are sent to the model.
func TestLiveMetadataFieldPathHoldout(t *testing.T) {
	if os.Getenv("LAKE_LIVE_EMBEDDING_HOLDOUT") != "1" {
		t.Skip("live metadata field/path holdout gate only")
	}
	protocol := loadFieldPathHoldout(t)
	provider, err := embeddingwire.FromEnv(os.Getenv)
	if err != nil || provider == nil {
		t.Fatalf("embedding provider: %v", err)
	}
	defer provider.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	for _, domain := range protocol.Domains {
		domain := domain
		t.Run(domain.ID, func(t *testing.T) {
			built := buildHoldoutDomain(t, domain, protocol.Scales[len(protocol.Scales)-1])
			semanticDocuments := map[string]metanav.Document{}
			var documentInputs []metanav.ProviderInput
			for _, document := range built.documents {
				if !document.Semantic {
					continue
				}
				semanticDocuments[document.ID] = document
				documentInputs = append(documentInputs, metanav.ProviderInput{ID: document.ID, Text: document.Text})
			}
			sort.Slice(documentInputs, func(i, j int) bool { return documentInputs[i].ID < documentInputs[j].ID })
			vectors := embedRecallInputs(t, ctx, provider, documentInputs)
			var queryInputs []metanav.ProviderInput
			for i, question := range domain.Questions {
				queryInputs = append(queryInputs, metanav.ProviderInput{ID: fmt.Sprintf("%s-q-%d", domain.ID, i), Text: question.Text})
			}
			queryByID := embedRecallInputs(t, ctx, provider, queryInputs)
			queries := map[string][]float32{}
			for _, input := range queryInputs {
				queries[input.Text] = queryByID[input.ID]
			}

			for _, scale := range protocol.Scales {
				t.Run(fmt.Sprintf("%d-collections", scale), func(t *testing.T) {
					allowed := map[string]bool{}
					for _, collection := range built.collections[:scale] {
						allowed[collection] = true
					}
					var documents []metanav.Document
					semantic := map[string]metanav.Document{}
					for _, document := range built.documents {
						if !allowed[document.Collection] {
							continue
						}
						documents = append(documents, document)
						if document.Semantic {
							semantic[document.ID] = document
						}
					}
					searcher := vectorRecallSearcher{documents: semantic, vectors: vectors, queries: queries}
					hybrid, err := metanav.NewIndex(documents, searcher)
					if err != nil {
						t.Fatal(err)
					}
					collectionHits, fieldHits, expectedCollections, expectedFields, maxEvidence := 0, 0, 0, 0, 0
					for _, question := range domain.Questions {
						result, err := hybrid.Search(ctx, built.tenant, question.Text, protocol.TopK)
						if err != nil {
							t.Fatal(err)
						}
						encoded, _ := json.Marshal(result)
						if len(encoded) > maxEvidence {
							maxEvidence = len(encoded)
						}
						expectedCollections += len(question.Collections)
						for _, collection := range question.Collections {
							if containsCollection(result.Hits, collection) {
								collectionHits++
							} else {
								t.Logf("COLLECTION MISS scale=%d question=%q collection=%s hits=%v", scale, question.Text, collection, collectionNames(result.Hits))
							}
						}
						semanticHits, _, err := searcher.SearchMetadata(ctx, built.tenant, question.Text, min(100, protocol.TopK*4))
						if err != nil {
							t.Fatal(err)
						}
						for collection, fields := range question.Fields {
							for _, field := range fields {
								expectedFields++
								id := built.fieldIDs[collection][field]
								if semanticHitContainsField(semanticHits, collection, id) {
									fieldHits++
								} else {
									t.Logf("FIELD MISS scale=%d question=%q field=%s.%s semantic=%v", scale, question.Text, collection, field, collectionNames(semanticHits))
								}
							}
						}
					}
					t.Logf("domain=%s scale=%d model=%s collection_recall=%d/%d field_recall=%d/%d max_evidence_bytes=%d", domain.ID, scale,
						provider.Model(), collectionHits, expectedCollections, fieldHits, expectedFields, maxEvidence)
					if collectionHits != expectedCollections || fieldHits != expectedFields || maxEvidence > protocol.MaxEvidenceBytesPerQuestion {
						t.Fatalf("field/path holdout retrieval gate failed")
					}
				})
			}
		})
	}
}

// TestLiveMetadataFieldPathTenThousand is a scale regression over the already
// observed holdout questions, not a second sealed-holdout claim. One tenant mixes
// all three domains with 128 repeated distractor shapes so cross-domain confusion
// and structural diversity are exercised together.
func TestLiveMetadataFieldPathTenThousand(t *testing.T) {
	if os.Getenv("LAKE_LIVE_EMBEDDING_10000") != "1" {
		t.Skip("live 10,000-collection metadata scale gate only")
	}
	protocol := loadFieldPathHoldout(t)
	provider, err := embeddingwire.FromEnv(os.Getenv)
	if err != nil || provider == nil {
		t.Fatalf("embedding provider: %v", err)
	}
	defer provider.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	tenant := "holdout-scale-10000"
	var documents []metanav.Document
	fieldIDs := map[string]map[string]string{}
	firstPageIDs := map[string]map[string]bool{}
	add := func(collection string, names []string) {
		var fields []jsonprofile.Field
		fieldIDs[collection] = map[string]string{}
		firstPageIDs[collection] = map[string]bool{}
		for i, name := range names {
			path, ancestors := holdoutProfilePath(name)
			id := fmt.Sprintf("scale-%s-%02d", collection, i)
			fields = append(fields, jsonprofile.Field{ID: id, Path: path, ArrayAncestors: ancestors, Types: map[string]int64{"string": 1}})
			fieldIDs[collection][name] = id
			firstPageIDs[collection][id] = true // all target schemas have fewer than 16 fields
		}
		built, _, buildErr := metanav.Build(tenant, collection, fields, nil)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		documents = append(documents, built...)
	}
	targets := 0
	for _, domain := range protocol.Domains {
		for _, collection := range domain.Collections {
			add(collection.ID, collection.Fields)
			targets++
		}
	}
	for i := targets; i < 10000; i++ {
		shape := i % 128
		add(fmt.Sprintf("archive_%05d", i), []string{
			fmt.Sprintf("archivedReference%03d", shape),
			fmt.Sprintf("retentionClass%03d", shape),
			fmt.Sprintf("processedAt%03d", shape),
		})
	}

	semanticDocuments := map[string]metanav.Document{}
	var documentInputs []metanav.ProviderInput
	for _, document := range documents {
		if !document.Semantic {
			continue
		}
		semanticDocuments[document.ID] = document
		documentInputs = append(documentInputs, metanav.ProviderInput{ID: document.ID, Text: document.Text})
	}
	sort.Slice(documentInputs, func(i, j int) bool { return documentInputs[i].ID < documentInputs[j].ID })
	vectors := embedRecallInputs(t, ctx, provider, documentInputs)
	var queryInputs []metanav.ProviderInput
	for _, domain := range protocol.Domains {
		for i, question := range domain.Questions {
			queryInputs = append(queryInputs, metanav.ProviderInput{ID: fmt.Sprintf("scale-%s-q-%d", domain.ID, i), Text: question.Text})
		}
	}
	queryByID := embedRecallInputs(t, ctx, provider, queryInputs)
	queries := map[string][]float32{}
	for _, input := range queryInputs {
		queries[input.Text] = queryByID[input.ID]
	}
	searcher := vectorRecallSearcher{documents: semanticDocuments, vectors: vectors, queries: queries}
	hybrid, err := metanav.NewIndex(documents, searcher)
	if err != nil {
		t.Fatal(err)
	}
	semanticCollectionHits, collectionHits, expectedCollections := 0, 0, 0
	semanticFieldHits, fieldHits, expectedFields, maxEvidence := 0, 0, 0, 0
	for _, domain := range protocol.Domains {
		for _, question := range domain.Questions {
			result, searchErr := hybrid.Search(ctx, tenant, question.Text, protocol.TopK)
			if searchErr != nil {
				t.Fatal(searchErr)
			}
			encoded, _ := json.Marshal(result)
			maxEvidence = max(maxEvidence, len(encoded))
			expectedCollections += len(question.Collections)
			expanded := expandHoldoutGraph(result.Hits, protocol, 2)
			for _, collection := range question.Collections {
				if containsCollection(result.Hits, collection) {
					semanticCollectionHits++
				}
				if expanded[collection] {
					collectionHits++
				} else {
					t.Logf("GRAPH COLLECTION MISS question=%q collection=%s hits=%v", question.Text, collection, collectionNames(result.Hits))
				}
			}
			semanticHits, _, searchErr := searcher.SearchMetadata(ctx, tenant, question.Text, min(100, protocol.TopK*4))
			if searchErr != nil {
				t.Fatal(searchErr)
			}
			for collection, fields := range question.Fields {
				for _, field := range fields {
					expectedFields++
					id := fieldIDs[collection][field]
					semanticFound := semanticHitContainsField(semanticHits, collection, id)
					if semanticFound {
						semanticFieldHits++
					}
					if semanticFound || (expanded[collection] && firstPageIDs[collection][id]) {
						fieldHits++
					} else {
						t.Logf("HYDRATED FIELD MISS question=%q field=%s.%s", question.Text, collection, field)
					}
				}
			}
		}
	}
	t.Logf("collections=10000 semantic_documents=%d shapes=128 model=%s semantic_collection_recall=%d/%d graph_collection_recall=%d/%d semantic_field_recall=%d/%d hydrated_field_recall=%d/%d max_evidence_bytes=%d",
		len(documentInputs), provider.Model(), semanticCollectionHits, expectedCollections, collectionHits, expectedCollections,
		semanticFieldHits, expectedFields, fieldHits, expectedFields, maxEvidence)
	if len(documentInputs) != 10000 || collectionHits != expectedCollections || fieldHits != expectedFields || maxEvidence > protocol.MaxEvidenceBytesPerQuestion {
		t.Fatal("10,000-collection metadata scale gate failed")
	}
}

// expandHoldoutGraph emulates the production bounded neighborhood stage without
// using evaluator gold. It expands every retrieved collection through every
// declared holdout relation for a fixed number of hops; question gold is consulted
// only after expansion when recall is scored.
func expandHoldoutGraph(hits []metanav.Hit, protocol fieldPathHoldout, maxHops int) map[string]bool {
	adjacent := map[string][]string{}
	for _, domain := range protocol.Domains {
		for _, relation := range domain.Relations {
			adjacent[relation.Left] = append(adjacent[relation.Left], relation.Right)
			adjacent[relation.Right] = append(adjacent[relation.Right], relation.Left)
		}
	}
	seen := map[string]bool{}
	frontier := []string{}
	for _, hit := range hits {
		if !seen[hit.Document.Collection] {
			seen[hit.Document.Collection] = true
			frontier = append(frontier, hit.Document.Collection)
		}
	}
	for hop := 0; hop < maxHops && len(frontier) > 0; hop++ {
		next := []string{}
		for _, collection := range frontier {
			for _, peer := range adjacent[collection] {
				if !seen[peer] {
					seen[peer] = true
					next = append(next, peer)
				}
			}
		}
		frontier = next
	}
	return seen
}

func buildHoldoutDomain(t *testing.T, domain struct {
	ID          string `json:"id"`
	Collections []struct {
		ID     string   `json:"id"`
		Fields []string `json:"fields"`
	} `json:"collections"`
	Relations []struct {
		ID          string   `json:"id"`
		Left        string   `json:"left"`
		Right       string   `json:"right"`
		LeftFields  []string `json:"left_fields"`
		RightFields []string `json:"right_fields"`
		KeyMode     string   `json:"key_mode"`
	} `json:"relations"`
	Questions []struct {
		Text        string              `json:"text"`
		Collections []string            `json:"collections"`
		Fields      map[string][]string `json:"fields"`
		Path        struct {
			From      string   `json:"from"`
			To        string   `json:"to"`
			Relations []string `json:"relations"`
		} `json:"path"`
	} `json:"questions"`
}, scale int) holdoutDomain {
	t.Helper()
	out := holdoutDomain{
		tenant: "holdout-" + domain.ID, fieldIDs: map[string]map[string]string{},
		generations: map[string]schemacatalog.Generation{},
	}
	paths := map[string]map[string]string{}
	add := func(collection string, names []string) {
		var fields []jsonprofile.Field
		out.fieldIDs[collection] = map[string]string{}
		paths[collection] = map[string]string{}
		for i, name := range names {
			path, ancestors := holdoutProfilePath(name)
			id := fmt.Sprintf("%s-%s-%02d", domain.ID, collection, i)
			fields = append(fields, jsonprofile.Field{ID: id, Path: path, ArrayAncestors: ancestors, Types: map[string]int64{"string": 1}})
			out.fieldIDs[collection][name] = id
			paths[collection][name] = path
		}
		built, _, err := metanav.Build(out.tenant, collection, fields, nil)
		if err != nil {
			t.Fatal(err)
		}
		out.documents = append(out.documents, built...)
		out.collections = append(out.collections, collection)
		source := jsonprofile.Source{
			Collection: jsonprofile.Collection{TenantID: out.tenant, CollectionID: collection},
			Slice:      "holdout", Snapshot: "one",
		}
		out.generations[collection] = schemacatalog.Generation{Revision: 1, Profile: jsonprofile.Summary{
			Version: jsonprofile.Version, Source: source, Complete: true,
			RecordsSeen: 1, RecordsProfiled: 1, Fields: fields,
		}}
	}
	for _, collection := range domain.Collections {
		add(collection.ID, collection.Fields)
	}
	distractors := [][]string{
		{"archiveObjectKey", "retentionClass", "archivedAt"},
		{"eventReference", "processingOutcome", "observedAt"},
		{"locationCode", "displayLabel", "activeState"},
		{"batchReference", "workflowStage", "completedAt"},
	}
	for i := len(out.collections); i < scale; i++ {
		add(fmt.Sprintf("%s_archive_%04d", domain.ID, i), distractors[(i-len(domain.Collections))%len(distractors)])
	}
	for _, relation := range domain.Relations {
		if len(relation.LeftFields) == 0 || len(relation.LeftFields) != len(relation.RightFields) {
			t.Fatalf("domain=%s invalid relation %s", domain.ID, relation.ID)
		}
		declared := schemacatalog.DeclaredRelation{ID: relation.ID, Revision: 1, State: "approved", Actor: "holdout-fixture"}
		declared.Definition = schemacatalog.RelationDefinition{
			KeyMode:     relation.KeyMode,
			Left:        schemacatalog.RelationEndpoint{Collection: relation.Left, Generation: 1},
			Right:       schemacatalog.RelationEndpoint{Collection: relation.Right, Generation: 1},
			Description: "Frozen holdout relationship.",
		}
		for i := range relation.LeftFields {
			leftID := out.fieldIDs[relation.Left][relation.LeftFields[i]]
			rightID := out.fieldIDs[relation.Right][relation.RightFields[i]]
			if leftID == "" || rightID == "" || paths[relation.Left][relation.LeftFields[i]] == "" || paths[relation.Right][relation.RightFields[i]] == "" {
				t.Fatalf("domain=%s invalid relation binding %s", domain.ID, relation.ID)
			}
			declared.Definition.Pairs = append(declared.Definition.Pairs, schemacatalog.RelationPair{Left: leftID, Right: rightID, Type: "string"})
		}
		bindings, bindErr := schemacatalog.BindRelation(declared.Definition, out.generations[relation.Left], out.generations[relation.Right])
		if bindErr != nil {
			t.Fatalf("domain=%s relation %s is not executable: %v", domain.ID, relation.ID, bindErr)
		}
		declared.Bindings = bindings
		if declared.ValidateRetrieved(out.tenant) != nil {
			t.Fatalf("domain=%s invalid declared relation %s", domain.ID, relation.ID)
		}
		out.relations = append(out.relations, declared)
	}
	for _, question := range domain.Questions {
		out.questionText = append(out.questionText, question.Text)
	}
	return out
}

func holdoutProfilePath(name string) (string, []string) {
	path := "$"
	var ancestors []string
	for _, part := range strings.Split(name, ".") {
		array := strings.HasSuffix(part, "[]")
		part = strings.TrimSuffix(part, "[]")
		encoded, _ := json.Marshal(part)
		path += "[" + string(encoded) + "]"
		if array {
			path += "[]"
			ancestors = append(ancestors, strings.TrimSuffix(path, "[]"))
		}
	}
	return path, ancestors
}

func semanticHitContainsField(hits []metanav.Hit, collection, fieldID string) bool {
	for _, hit := range hits {
		if hit.Document.Collection != collection {
			continue
		}
		for _, id := range hit.Document.FieldIDs {
			if id == fieldID {
				return true
			}
		}
	}
	return false
}

func assertHoldoutPath(t *testing.T, domain holdoutDomain, from, to string, expected []string) {
	t.Helper()
	read := func(_ context.Context, tenant string, search schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
		if tenant != domain.tenant || search.State != "approved" {
			return schemacatalog.RelationPage{}, fmt.Errorf("invalid relation read")
		}
		var matches []schemacatalog.DeclaredRelation
		for _, relation := range domain.relations {
			if (relation.Definition.Left.Collection == search.Collection || relation.Definition.Right.Collection == search.Collection) && relation.ID > search.AfterID {
				matches = append(matches, relation)
			}
		}
		sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
		page := schemacatalog.RelationPage{ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}
		if len(matches) > search.Limit {
			page.Relations = matches[:search.Limit]
			page.NextID = page.Relations[len(page.Relations)-1].ID
		} else {
			page.Relations = matches
		}
		return page, nil
	}
	result, err := schemacatalog.FindApprovedRelationPaths(context.Background(), domain.tenant, from, to, 8, read)
	if err != nil || !result.Exhaustive || len(result.Paths) == 0 {
		t.Fatalf("domain=%s path %s->%s result=%+v err=%v", domain.tenant, from, to, result, err)
	}
	for _, path := range result.Paths {
		var ids []string
		for _, relation := range path.Relations {
			ids = append(ids, relation.ID)
		}
		if fmt.Sprint(ids) == fmt.Sprint(expected) {
			return
		}
	}
	t.Fatalf("domain=%s path %s->%s missing relations=%v in %+v", domain.tenant, from, to, expected, result.Paths)
}
