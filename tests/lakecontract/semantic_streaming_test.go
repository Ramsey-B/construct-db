package lakecontract

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/metasemantic"
	"jsonstorage/internal/schemapg"
)

const semanticStreamingDocuments = 100_001

type semanticStreamingSource struct {
	documents int
	text      string
	digest    string
}

func newSemanticStreamingSource(documents int) *semanticStreamingSource {
	text := strings.Repeat("bounded value free metadata for managed endpoint inventory ", 8)
	digest := sha256.Sum256([]byte(text))
	return &semanticStreamingSource{documents: documents, text: text, digest: fmt.Sprintf("%x", digest)}
}

func (s *semanticStreamingSource) document(i int) metanav.Document {
	return metanav.Document{
		ID: fmt.Sprintf("%064x", i+1), Kind: metanav.StructuralDocument,
		Tenant: "primary", Collection: fmt.Sprintf("collection-%06d", i),
		DiversityKey: "shared-streaming-shape", Text: s.text, Digest: s.digest, Semantic: true,
	}
}

func (s *semanticStreamingSource) SemanticDocuments(_ context.Context, _ string, after metanav.DocumentCursor, limit int) (metanav.DocumentPage, error) {
	start := 0
	if after.DocumentID != "" {
		var err error
		start, err = strconv.Atoi(after.DocumentID)
		if err != nil {
			return metanav.DocumentPage{}, err
		}
	}
	end := min(start+limit, s.documents)
	page := metanav.DocumentPage{Documents: make([]metanav.Document, 0, end-start)}
	for i := start; i < end; i++ {
		page.Documents = append(page.Documents, s.document(i))
	}
	if end < s.documents {
		page.Next = metanav.DocumentCursor{Phase: "stream", DocumentID: strconv.Itoa(end)}
	}
	return page, nil
}

type semanticStreamingProvider struct{}

func (semanticStreamingProvider) Model() string { return "fixture-streaming-v1" }
func (semanticStreamingProvider) Embed(_ context.Context, inputs []metanav.ProviderInput) (metanav.ProviderResult, error) {
	result := metanav.ProviderResult{Usage: metanav.ProviderUsage{PromptTokens: len(inputs)}}
	for _, input := range inputs {
		result.Vectors = append(result.Vectors, metanav.ProviderVector{ID: input.ID, Values: []float32{1, 0}})
	}
	return result, nil
}

func cleanupSemanticStreamingNamespace(t *testing.T, db *sql.DB, namespace string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, table := range []string{
		"semantic_refresh_runs", "embedding_reservations", "embedding_budget_state",
		"embedding_usage", "embedding_jobs", "embedding_vectors", "semantic_documents",
	} {
		if _, err := db.ExecContext(ctx, "DELETE FROM json_schema."+table+" WHERE namespace=$1", namespace); err != nil {
			t.Errorf("cleanup %s: %v", table, err)
		}
	}
}

func TestLakeSemanticDocumentSnapshotConsistency(t *testing.T) {
	if os.Getenv("LAKE_EMBEDDING_INTEGRATION") != "1" {
		t.Skip("optional pgvector Compose profile only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("semantic-snapshot-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := db.ExecContext(cleanup, `DELETE FROM json_schema.current WHERE namespace=$1`, namespace); err != nil {
			t.Errorf("snapshot cleanup: %v", err)
		}
	})
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	seed := func(collection string) {
		t.Helper()
		profile, profileErr := jsonprofile.New(jsonprofile.Source{
			Collection: jsonprofile.Collection{TenantID: "primary", CollectionID: collection},
			Slice:      "current", Snapshot: "one",
		}, jsonprofile.DefaultLimits())
		if profileErr != nil {
			t.Fatal(profileErr)
		}
		raw, _ := json.Marshal(map[string]string{"observedField": "private-value"})
		if profileErr = profile.Observe(raw); profileErr != nil {
			t.Fatal(profileErr)
		}
		if _, profileErr = repo.Replace(ctx, 0, profile.Summary()); profileErr != nil {
			t.Fatal(profileErr)
		}
	}
	seed("first")
	seed("second")
	snapshot, err := repo.BeginSemanticSnapshot(ctx, "primary")
	if err != nil {
		t.Fatal(err)
	}
	page, err := snapshot.SemanticDocuments(ctx, "primary", metanav.DocumentCursor{}, 1)
	if err != nil || len(page.Documents) != 1 || page.Next.Empty() {
		t.Fatalf("first snapshot page=%+v err=%v", page, err)
	}
	seed("added-during-scan")
	snapshotCount := 1
	cursor := page.Next
	for !cursor.Empty() {
		page, err = snapshot.SemanticDocuments(ctx, "primary", cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		snapshotCount += len(page.Documents)
		cursor = page.Next
	}
	if err = snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if snapshotCount != 2 {
		t.Fatalf("snapshot mixed concurrent publication: documents=%d", snapshotCount)
	}
	freshCount := 0
	cursor = metanav.DocumentCursor{}
	for {
		page, err = repo.SemanticDocuments(ctx, "primary", cursor, 2)
		if err != nil {
			t.Fatal(err)
		}
		freshCount += len(page.Documents)
		if page.Next.Empty() {
			break
		}
		cursor = page.Next
	}
	if freshCount != 3 {
		t.Fatalf("fresh inventory missed concurrent publication: documents=%d", freshCount)
	}
}

func TestLakeSemanticStreamingRefresh(t *testing.T) {
	if os.Getenv("LAKE_EMBEDDING_INTEGRATION") != "1" {
		t.Skip("optional pgvector Compose profile only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("semantic-streaming-%d", time.Now().UnixNano())
	defer cleanupSemanticStreamingNamespace(t, db, namespace)
	store, err := metasemantic.NewStore(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	provider := semanticStreamingProvider{}
	oldText := "previous complete semantic inventory"
	oldDigest := sha256.Sum256([]byte(oldText))
	old := metanav.Document{
		ID: fmt.Sprintf("%064x", 0), Kind: metanav.StructuralDocument, Tenant: "primary",
		Collection: "previous", Text: oldText, Digest: fmt.Sprintf("%x", oldDigest), Semantic: true,
	}
	if err = store.Refresh(ctx, "primary", provider.Model(), []metanav.Document{old}); err != nil {
		t.Fatal(err)
	}

	// An incomplete staging run must not alter the inventory visible to search.
	staged, err := store.BeginRefresh(ctx, "primary", provider.Model())
	if err != nil {
		t.Fatal(err)
	}
	source := newSemanticStreamingSource(semanticStreamingDocuments)
	if err = store.RefreshPage(ctx, "primary", provider.Model(), staged, []metanav.Document{source.document(0)}); err != nil {
		t.Fatal(err)
	}
	var visible int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.semantic_documents
WHERE namespace=$1 AND tenant='primary'`, namespace).Scan(&visible); err != nil || visible != 1 {
		t.Fatalf("partial refresh became visible: count=%d err=%v", visible, err)
	}
	superseding, err := store.BeginRefresh(ctx, "primary", provider.Model())
	if err != nil {
		t.Fatal(err)
	}
	if err = store.CommitRefresh(ctx, "primary", provider.Model(), staged); err == nil {
		t.Fatal("superseded refresh committed")
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM json_schema.semantic_documents
WHERE namespace=$1 AND tenant='primary'`, namespace).Scan(&visible); err != nil || visible != 1 {
		t.Fatalf("supersession altered visible inventory: count=%d err=%v", visible, err)
	}
	if err = store.AbortRefresh(ctx, "primary", provider.Model(), superseding); err != nil {
		t.Fatal(err)
	}

	firstRaw, err := json.Marshal(source.document(0))
	if err != nil {
		t.Fatal(err)
	}
	logicalBytes := int64(len(firstRaw)+1) * semanticStreamingDocuments
	if logicalBytes <= 32<<20 {
		t.Fatalf("fixture does not exceed former snapshot bound: %d", logicalBytes)
	}
	worker := metanav.Worker{
		Tenant: "primary", Source: source, Store: store, Provider: provider,
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 256 << 10,
	}
	started := time.Now()
	if err = worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	var documents, digests, jobs, vectors, refreshes, stagedDocuments int
	if err = db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT digest)
FROM json_schema.semantic_documents WHERE namespace=$1 AND tenant='primary'`, namespace).Scan(&documents, &digests); err != nil {
		t.Fatal(err)
	}
	if err = db.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM json_schema.embedding_jobs WHERE namespace=$1),
 (SELECT count(*) FROM json_schema.embedding_vectors WHERE namespace=$1),
 (SELECT count(*) FROM json_schema.semantic_refresh_runs WHERE namespace=$1),
 (SELECT count(*) FROM json_schema.semantic_refresh_documents WHERE namespace=$1)`, namespace).
		Scan(&jobs, &vectors, &refreshes, &stagedDocuments); err != nil {
		t.Fatal(err)
	}
	if documents != semanticStreamingDocuments || digests != 1 || jobs != 0 || vectors != 1 ||
		refreshes != 0 || stagedDocuments != 0 {
		t.Fatalf("documents=%d digests=%d jobs=%d vectors=%d refreshes=%d staged=%d",
			documents, digests, jobs, vectors, refreshes, stagedDocuments)
	}
	t.Logf("streamed documents=%d logical_bytes=%d elapsed=%s", documents, logicalBytes, elapsed)
}
