package metanav

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestBuildSeparatesSemanticTextFromProfilerChanges(t *testing.T) {
	fields := []jsonprofile.Field{
		{ID: "root", Path: "$", Types: map[string]int64{"object": 8}},
		{ID: "device", Path: `$["device"]`, Types: map[string]int64{"object": 8}},
		{ID: "compliance", Path: `$["device"]["complianceState"]`, Types: map[string]int64{"string": 8}, Formats: map[string]int64{}},
		{ID: "serial", Path: `$["device"]["hardware"][]["serialNumber"]`, Types: map[string]int64{"string": 10}, ArrayAncestors: []string{`$["device"]["hardware"][]`}},
	}
	descriptions := []Description{{ID: "device-purpose", Text: "Managed laptops and desktops enrolled by employees.", Revision: 1}, {ID: "compliance-meaning", FieldID: "compliance", Text: "Whether the managed endpoint satisfies company security policy.", Revision: 3}}
	first, cards, err := Build("tenant", "intune_devices", fields, descriptions)
	if err != nil {
		t.Fatal(err)
	}
	if len(cards) != 5 {
		t.Fatalf("cards=%d", len(cards))
	}
	children, next, err := Children(cards, `$["device"]`, "", 10)
	if err != nil || next != "" || len(children) != 2 {
		t.Fatalf("children=%+v next=%q err=%v", children, next, err)
	}
	if children[0].Types["string"] != 1 && children[1].Types["string"] != 1 {
		t.Fatalf("tree cards must expose type presence, not profiler counts: %+v", children)
	}
	fields[2].Types["string"] = 9000
	fields[2].Documents = 9000
	descriptions[1].Revision = 4
	second, _, err := Build("tenant", "intune_devices", fields, descriptions)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != len(second) {
		t.Fatal("document count changed")
	}
	for i := range first {
		if first[i].ID != second[i].ID || first[i].Digest != second[i].Digest {
			t.Fatalf("non-semantic change scheduled document %s", first[i].ID)
		}
	}
	plan, err := PlanEmbeddingWork(first, second, "text-embedding-test")
	if err != nil || len(plan.Upsert) != 0 || len(plan.Delete) != 0 {
		t.Fatalf("unexpected work: %+v err=%v", plan, err)
	}
}

func TestBuildEmbedsDescriptionsAndBoundedStructureButNotIndividualUndescribedFields(t *testing.T) {
	fields := []jsonprofile.Field{
		{ID: "opaque", Path: `$["x7"]`, Types: map[string]int64{"string": 2}},
		{ID: "named", Path: `$["enrolledAt"]`, Types: map[string]int64{"string": 2}},
	}
	docs, _, err := Build("tenant", "devices", fields, []Description{{ID: "opaque-note", FieldID: "opaque", Text: "Device warranty approval code.", Revision: 1}})
	if err != nil {
		t.Fatal(err)
	}
	semanticFields := map[string]bool{}
	structural := 0
	for _, doc := range docs {
		if doc.Kind == FieldDocument {
			semanticFields[doc.FieldID] = semanticFields[doc.FieldID] || doc.Semantic
		}
		if doc.Kind == StructuralDocument && doc.Semantic {
			structural++
		}
	}
	if !semanticFields["opaque"] || semanticFields["named"] || structural != 1 {
		t.Fatalf("semantic fields=%v structural=%d", semanticFields, structural)
	}
	plan, err := PlanEmbeddingWork(nil, docs, "text-embedding-test")
	if err != nil {
		t.Fatal(err)
	}
	var collectionID string
	for _, doc := range docs {
		if doc.Kind == CollectionDocument {
			collectionID = doc.ID
		}
	}
	if len(plan.Upsert) != 2 || plan.Upsert[0].DocumentID == collectionID {
		t.Fatalf("description plus one structural summary should be embedded: %+v", plan)
	}
}

func TestStructuralSummariesCoverWideSchemasWithoutProfilerValuesOrCounts(t *testing.T) {
	fields := []jsonprofile.Field{{ID: "root", Path: "$", Types: map[string]int64{"object": 1}}}
	for i := 0; i < 2304; i++ {
		fields = append(fields, jsonprofile.Field{
			ID: fmt.Sprintf("field-%04d", i), Path: fmt.Sprintf(`$["branch%02d"]["attribute%04d"]`, i%37, i),
			Types: map[string]int64{"string": int64(i + 1)}, Formats: map[string]int64{"uuid-shaped": int64(i + 1)},
			Documents: int64(i + 1), DistinctEstimate: float64(i),
		})
	}
	docs, _, err := Build("tenant", "wide_assets", fields, nil)
	if err != nil {
		t.Fatal(err)
	}
	structural := []Document{}
	seenFieldIDs := map[string]bool{}
	for _, document := range docs {
		if document.Kind == StructuralDocument {
			structural = append(structural, document)
			if len(document.Text) > structuralDocumentBytes+256 || strings.Contains(document.Text, "2304") ||
				len(document.FieldIDs) < 1 || len(document.FieldIDs) > structuralDocumentFields {
				t.Fatalf("unbounded or count-bearing structural document: bytes=%d text=%q", len(document.Text), document.Text)
			}
			for _, id := range document.FieldIDs {
				if seenFieldIDs[id] {
					t.Fatalf("field %s appears in multiple structural chunks", id)
				}
				seenFieldIDs[id] = true
			}
		}
	}
	if len(structural) != 144 || len(seenFieldIDs) != 2304 {
		t.Fatalf("wide schema was not chunked: %d", len(structural))
	}
	joined := ""
	for _, document := range structural {
		joined += " " + document.Text
	}
	for _, expected := range []string{"attribute0000", "attribute1152", "attribute2303"} {
		if !strings.Contains(joined, expected) {
			t.Fatalf("structural summaries dropped %s", expected)
		}
	}
	before := append([]Document(nil), structural...)
	for i := range fields {
		fields[i].Documents += 100000
		fields[i].DistinctEstimate += 99999
		for kind := range fields[i].Types {
			fields[i].Types[kind] += 100000
		}
		for format := range fields[i].Formats {
			fields[i].Formats[format] += 100000
		}
	}
	afterDocs, _, err := Build("tenant", "wide_assets", fields, nil)
	if err != nil {
		t.Fatal(err)
	}
	after := []Document{}
	for _, document := range afterDocs {
		if document.Kind == StructuralDocument {
			after = append(after, document)
		}
	}
	plan, err := PlanEmbeddingWork(before, after, "text-embedding-test")
	if err != nil || len(plan.Upsert) != 0 || len(plan.Delete) != 0 {
		t.Fatalf("count churn scheduled structural embeddings: %+v err=%v", plan, err)
	}
}

func TestStructuralDiversityKeyGroupsEquivalentShapesWithoutHidingIdentity(t *testing.T) {
	fields := []jsonprofile.Field{
		{ID: "status-a", Path: `$["complianceState"]`, Types: map[string]int64{"string": 2}},
		{ID: "owner-a", Path: `$["primaryUserId"]`, Types: map[string]int64{"string": 2}},
	}
	first, _, err := Build("tenant", "intune_devices", fields, nil)
	if err != nil {
		t.Fatal(err)
	}
	fields[0].ID, fields[1].ID = "status-b", "owner-b"
	fields[0].Types["string"], fields[1].Types["string"] = 9000, 9000
	second, _, err := Build("tenant", "crowdstrike_devices", fields, nil)
	if err != nil {
		t.Fatal(err)
	}
	structural := func(documents []Document) Document {
		for _, document := range documents {
			if document.Kind == StructuralDocument {
				return document
			}
		}
		return Document{}
	}
	a, b := structural(first), structural(second)
	if a.DiversityKey == "" || a.DiversityKey != b.DiversityKey {
		t.Fatalf("equivalent structural shapes were not grouped: %q %q", a.DiversityKey, b.DiversityKey)
	}
	if a.ID == b.ID || a.Digest == b.Digest || a.Text == b.Text {
		t.Fatal("diversity grouping erased collection identity")
	}
}

func TestPathTreeHandlesEscapesAndArrays(t *testing.T) {
	fields := []jsonprofile.Field{{ID: "quoted", Path: `$["a\"b"][]["value"]`, Types: map[string]int64{"number": 1}, ArrayAncestors: []string{`$["a\"b"][]`}}}
	cards, err := BuildFieldCards(fields)
	if err != nil {
		t.Fatal(err)
	}
	if len(cards) != 3 || cards[0].Label != `a"b` || !cards[1].Array || !cards[2].Leaf {
		t.Fatalf("cards=%+v", cards)
	}
}

func TestFieldTreePagesTwoThousandFields(t *testing.T) {
	fields := []jsonprofile.Field{{ID: "root", Path: "$", Types: map[string]int64{"object": 2000}}}
	for i := 0; i < 2000; i++ {
		fields = append(fields, jsonprofile.Field{
			ID:    fmt.Sprintf("field-%04d", i),
			Path:  fmt.Sprintf(`$["branch%02d"]["field%04d"]`, i%20, i),
			Types: map[string]int64{"string": 1000},
		})
	}
	cards, err := BuildFieldCards(fields)
	if err != nil {
		t.Fatal(err)
	}
	if len(cards) != 2020 {
		t.Fatalf("cards=%d", len(cards))
	}
	roots, next, err := Children(cards, "$", "", 16)
	if err != nil || len(roots) != 16 || next == "" {
		t.Fatalf("root page=%d next=%q err=%v", len(roots), next, err)
	}
	leaves, next, err := Children(cards, `$["branch00"]`, "", 16)
	if err != nil || len(leaves) != 16 || next == "" || leaves[0].Types["string"] != 1 {
		t.Fatalf("leaf page=%d next=%q err=%v", len(leaves), next, err)
	}
}

type fixedSemantic struct {
	hits []Hit
}

func (s fixedSemantic) SearchMetadata(context.Context, string, string, int) ([]Hit, SemanticCoverage, error) {
	return append([]Hit(nil), s.hits...), SemanticReady, nil
}

func TestHybridRetrievalFindsNaturalUserConceptsAtCatalogScale(t *testing.T) {
	var docs []Document
	for i := 0; i < 1000; i++ {
		collection := fmt.Sprintf("archive_%04d", i)
		built, _, err := Build("tenant", collection, []jsonprofile.Field{{ID: fmt.Sprintf("f%d", i), Path: fmt.Sprintf(`$["archiveField%d"]`, i), Types: map[string]int64{"string": 1}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, built...)
	}
	target, _, err := Build("tenant", "intune_devices", []jsonprofile.Field{
		{ID: "compliance", Path: `$["complianceState"]`, Types: map[string]int64{"string": 8}},
		{ID: "owner", Path: `$["primaryUserId"]`, Types: map[string]int64{"string": 8}},
	}, []Description{{ID: "purpose", Text: "Managed employee laptops and desktops, including security compliance.", Revision: 1}})
	if err != nil {
		t.Fatal(err)
	}
	docs = append(docs, target...)
	work, err := PlanEmbeddingWork(nil, docs, "text-embedding-test")
	if err != nil || len(work.Upsert) != 1002 {
		t.Fatalf("embedding work must scale with changed collection summaries, not records or fields: jobs=%d err=%v", len(work.Upsert), err)
	}
	idx, err := NewIndex(docs, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, question := range []string{
		"Which managed laptops are out of compliance?",
		"Find employee desktops that fail security policy.",
	} {
		result, err := idx.Search(context.Background(), "tenant", question, 8)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, hit := range result.Hits {
			found = found || hit.Document.Collection == "intune_devices"
		}
		if !found {
			t.Fatalf("%q did not retrieve target: %+v", question, result.Hits)
		}
	}
}

func TestHybridFusionAddsSemanticSynonymAndIsConcurrent(t *testing.T) {
	device, _, _ := Build("tenant", "devices", nil, []Description{{ID: "purpose", Text: "Managed endpoints.", Revision: 1}})
	people, _, _ := Build("tenant", "okta_users", nil, []Description{{ID: "purpose", Text: "Workforce identities and authentication factors.", Revision: 1}})
	all := append(device, people...)
	var semanticDoc Document
	for _, doc := range all {
		if doc.Collection == "okta_users" && doc.Kind == DescriptionDocument {
			semanticDoc = doc
		}
	}
	idx, err := NewIndex(all, fixedSemantic{hits: []Hit{{Document: semanticDoc, Score: .92}}})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 24
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for n := 0; n < workers; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				result, err := idx.Search(context.Background(), "tenant", "Who has MFA disabled?", 4)
				if err != nil {
					errs <- err
					return
				}
				if result.SemanticCoverage != SemanticReady || len(result.Hits) == 0 || result.Hits[0].Document.Collection != "okta_users" {
					errs <- fmt.Errorf("unexpected result: %+v", result)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestFusionUsesOneCandidateAndVotePerCollection(t *testing.T) {
	lexicalField := Document{ID: "field", Tenant: "tenant", Collection: "people", Digest: "a"}
	lexicalDescription := Document{ID: "description", Tenant: "tenant", Collection: "people", Digest: "b"}
	semanticStructure := Document{ID: "structure", Tenant: "tenant", Collection: "people", Digest: "c"}
	other := Document{ID: "other", Tenant: "tenant", Collection: "devices", Digest: "d"}
	hits := Fuse([][]Hit{
		{
			{Document: lexicalField, Sources: []Source{LexicalSource}},
			{Document: lexicalDescription, Sources: []Source{LexicalSource}},
			{Document: other, Sources: []Source{LexicalSource}},
		},
		{{Document: semanticStructure, Sources: []Source{SemanticSource}}},
	}, 8)
	if len(hits) != 2 || hits[0].Document.Collection != "people" ||
		fmt.Sprint(hits[0].Sources) != fmt.Sprint([]Source{LexicalSource, SemanticSource}) {
		t.Fatalf("collection-level fusion failed: %+v", hits)
	}
}

func TestLexicalQuestionTermsDoNotPromoteStopwordSubstrings(t *testing.T) {
	target, _, err := Build("tenant", "devices", []jsonprofile.Field{{
		ID: "policy", Path: `$["compliancePolicy"]`, Types: map[string]int64{"string": 1},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	distractor, _, err := Build("tenant", "identity_audit", []jsonprofile.Field{{
		ID: "outcome", Path: `$["operationOutcome"]`, Types: map[string]int64{"string": 1},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	index, err := NewIndex(append(target, distractor...), nil)
	if err != nil {
		t.Fatal(err)
	}
	result, err := index.Search(context.Background(), "tenant", "Which endpoints are out of policy?", 8)
	if err != nil || len(result.Hits) == 0 || result.Hits[0].Document.Collection != "devices" {
		t.Fatalf("stopword substring polluted lexical results: %+v err=%v", result, err)
	}
}

func TestEmbeddingWorkCoalescesAndReusesSemanticDigest(t *testing.T) {
	first, _, err := Build("tenant", "devices", nil, []Description{{ID: "purpose-a", Text: "Managed endpoints.", Revision: 1}})
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := Build("tenant", "laptops", nil, []Description{{ID: "purpose-b", Text: "Managed endpoints.", Revision: 1}})
	if err != nil {
		t.Fatal(err)
	}
	current := append(append([]Document(nil), first...), second...)
	work, err := PlanEmbeddingWork(nil, current, "text-embedding-test")
	if err != nil || len(work.Upsert) != 1 || len(work.Upsert[0].DocumentIDs) != 2 {
		t.Fatalf("duplicate semantic text was not coalesced: %+v err=%v", work, err)
	}
	work, err = PlanEmbeddingWork(first, current, "text-embedding-test")
	if err != nil || len(work.Upsert) != 0 {
		t.Fatalf("existing digest was not reused: %+v err=%v", work, err)
	}
}

func TestFieldDescriptionEditReembedsOnlyChangedDocument(t *testing.T) {
	fields := []jsonprofile.Field{{ID: "opaque", Path: `$["x7"]`, Types: map[string]int64{"string": 2}}}
	before, _, err := Build("tenant", "devices", fields, []Description{
		{ID: "warranty", FieldID: "opaque", Text: "Device warranty approval code.", Revision: 1},
		{ID: "owner", FieldID: "opaque", Text: "Employee responsible for the device.", Revision: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	after, _, err := Build("tenant", "devices", fields, []Description{
		{ID: "warranty", FieldID: "opaque", Text: "Hardware warranty approval code.", Revision: 2},
		{ID: "owner", FieldID: "opaque", Text: "Employee responsible for the device.", Revision: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	work, err := PlanEmbeddingWork(before, after, "text-embedding-test")
	if err != nil || len(work.Upsert) != 1 || len(work.Delete) != 0 {
		t.Fatalf("work=%+v err=%v", work, err)
	}
}

func TestEmbeddingBatchEnforcesProviderSpendBounds(t *testing.T) {
	jobs := []EmbeddingJob{
		{Tenant: "tenant", Digest: "a", Model: "model", Text: "collection purpose"},
		{Tenant: "tenant", Digest: "b", Model: "model", Text: "field meaning"},
		{Tenant: "tenant", Digest: "c", Model: "model", Text: "another meaning"},
	}
	batch, err := BatchEmbeddingWork(jobs, 2, 64)
	if err != nil || len(batch.Jobs) != 2 || batch.Deferred != 1 ||
		batch.TextBytes != len(jobs[0].Text)+len(jobs[1].Text) {
		t.Fatalf("batch=%+v err=%v", batch, err)
	}
	if _, err := BatchEmbeddingWork(jobs, 64, 4); err == nil {
		t.Fatal("oversized semantic document admitted")
	}
}
