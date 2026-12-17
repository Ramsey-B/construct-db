package metanav

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"
)

type workerSource struct{ documents []Document }

func (s workerSource) SemanticDocuments(_ context.Context, _ string, after DocumentCursor, _ int) (DocumentPage, error) {
	if !after.Empty() {
		return DocumentPage{}, nil
	}
	return DocumentPage{Documents: s.documents}, nil
}

type disabledWorkerSource struct{ workerSource }

func (disabledWorkerSource) EmbeddingAutomationEnabled(context.Context, string) (bool, error) {
	return false, nil
}

type workerStore struct {
	refreshed []Document
	claimed   []ClaimedJob
	completed ProviderResult
	retried   []ClaimedJob
	reserveOK bool
	released  int
}

func (*workerStore) Init(context.Context) error { return nil }
func (s *workerStore) Refresh(_ context.Context, _, _ string, documents []Document) error {
	s.refreshed = append([]Document(nil), documents...)
	return nil
}
func (s *workerStore) Claim(context.Context, string, string, int, time.Duration) ([]ClaimedJob, error) {
	claimed := append([]ClaimedJob(nil), s.claimed...)
	s.claimed = nil
	return claimed, nil
}
func (s *workerStore) Complete(_ context.Context, _, _ string, _ []ClaimedJob, result ProviderResult) error {
	s.completed = result
	return nil
}
func (s *workerStore) Retry(_ context.Context, _, _ string, jobs []ClaimedJob, _ time.Time) error {
	s.retried = append(s.retried, jobs...)
	return nil
}
func (s *workerStore) Reserve(context.Context, string, string, WorkBudget, int64, time.Duration) (string, bool, error) {
	if !s.reserveOK {
		return "", false, nil
	}
	return "reservation", true, nil
}
func (s *workerStore) Release(context.Context, string, string, string) error {
	s.released++
	return nil
}

type workerProvider struct{}

func (workerProvider) Model() string { return "embedding-test" }
func (workerProvider) Embed(_ context.Context, inputs []ProviderInput) (ProviderResult, error) {
	out := ProviderResult{Usage: ProviderUsage{PromptTokens: len(inputs)}}
	for _, input := range inputs {
		out.Vectors = append(out.Vectors, ProviderVector{ID: input.ID, Values: []float32{1, 0}})
	}
	return out, nil
}

type countingWorkerProvider struct{ calls int }

func (*countingWorkerProvider) Model() string { return "embedding-test" }
func (p *countingWorkerProvider) Embed(_ context.Context, _ []ProviderInput) (ProviderResult, error) {
	p.calls++
	return ProviderResult{}, nil
}

type drainingWorkerStore struct {
	workerStore
	jobs      []ClaimedJob
	refreshes int
	completed int
}

func (s *drainingWorkerStore) Refresh(_ context.Context, _, _ string, _ []Document) error {
	s.refreshes++
	return nil
}
func (s *drainingWorkerStore) Claim(_ context.Context, _, _ string, limit int, _ time.Duration) ([]ClaimedJob, error) {
	limit = min(limit, len(s.jobs))
	claimed := append([]ClaimedJob(nil), s.jobs[:limit]...)
	s.jobs = s.jobs[limit:]
	return claimed, nil
}
func (s *drainingWorkerStore) Complete(_ context.Context, _, _ string, jobs []ClaimedJob, result ProviderResult) error {
	if len(jobs) != len(result.Vectors) {
		return errors.New("fixture completion mismatch")
	}
	s.completed += len(jobs)
	return nil
}

type drainingWorkerProvider struct{ calls int }

func (*drainingWorkerProvider) Model() string { return "embedding-test" }
func (p *drainingWorkerProvider) Embed(_ context.Context, inputs []ProviderInput) (ProviderResult, error) {
	p.calls++
	result := ProviderResult{Usage: ProviderUsage{PromptTokens: len(inputs)}}
	for _, input := range inputs {
		result.Vectors = append(result.Vectors, ProviderVector{ID: input.ID, Values: []float32{1, 0}})
	}
	return result, nil
}

type streamingWorkerSource struct {
	documents int
	failAt    int
}

func (s streamingWorkerSource) SemanticDocuments(_ context.Context, _ string, after DocumentCursor, limit int) (DocumentPage, error) {
	start := 0
	if after.DocumentID != "" {
		var err error
		start, err = strconv.Atoi(after.DocumentID)
		if err != nil {
			return DocumentPage{}, err
		}
	}
	if s.failAt > 0 && start >= s.failAt {
		return DocumentPage{}, errors.New("fixture source failure")
	}
	end := min(start+limit, s.documents)
	page := DocumentPage{Documents: make([]Document, 0, end-start)}
	for i := start; i < end; i++ {
		page.Documents = append(page.Documents, Document{
			ID: fmt.Sprintf("%064x", i+1), Tenant: "tenant", Collection: "devices",
			Digest: fmt.Sprintf("%064x", i+1), Text: "managed endpoints", Semantic: true,
		})
	}
	if end < s.documents {
		page.Next = DocumentCursor{Phase: "stream", DocumentID: strconv.Itoa(end)}
	}
	return page, nil
}

type streamingWorkerStore struct {
	workerStore
	pages, documents, maxPage int
	begun, committed, aborted bool
}

func (s *streamingWorkerStore) BeginRefresh(context.Context, string, string) (string, error) {
	s.begun = true
	return "refresh", nil
}
func (s *streamingWorkerStore) RefreshPage(_ context.Context, _, _, refresh string, documents []Document) error {
	if refresh != "refresh" {
		return errors.New("wrong refresh")
	}
	s.pages++
	s.documents += len(documents)
	s.maxPage = max(s.maxPage, len(documents))
	return nil
}
func (s *streamingWorkerStore) CommitRefresh(_ context.Context, _, _, refresh string) error {
	if refresh != "refresh" {
		return errors.New("wrong refresh")
	}
	s.committed = true
	return nil
}
func (s *streamingWorkerStore) AbortRefresh(_ context.Context, _, _, refresh string) error {
	if refresh == "refresh" {
		s.aborted = true
	}
	return nil
}

func TestSemanticWorkerRefreshesAndCompletesBoundedBatch(t *testing.T) {
	documents := []Document{{ID: "document", Tenant: "tenant", Collection: "devices", Digest: "digest", Text: "managed endpoints", Semantic: true}}
	store := &workerStore{claimed: []ClaimedJob{{EmbeddingJob: EmbeddingJob{
		Tenant: "tenant", Digest: "digest", Model: "embedding-test", Text: "managed endpoints",
	}, Lease: "lease"}}}
	worker := Worker{
		Tenant: "tenant", Source: workerSource{documents}, Store: store, Provider: workerProvider{},
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 1024,
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.refreshed) != 1 || len(store.completed.Vectors) != 1 || len(store.retried) != 0 {
		t.Fatalf("store=%+v", store)
	}
}

func TestSemanticWorkerStopsBeforeProviderWhenBudgetExhausted(t *testing.T) {
	documents := []Document{{ID: "document", Tenant: "tenant", Collection: "devices", Digest: "digest", Text: "managed endpoints", Semantic: true}}
	store := &workerStore{claimed: []ClaimedJob{{EmbeddingJob: EmbeddingJob{
		Tenant: "tenant", Digest: "digest", Model: "embedding-test", Text: "managed endpoints",
	}, Lease: "lease"}}}
	provider := &countingWorkerProvider{}
	worker := Worker{
		Tenant: "tenant", Source: workerSource{documents}, Store: store, Provider: provider,
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 1024,
		Budget: WorkBudget{DailyRequests: 1, DailyPromptTokens: 100},
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if provider.calls != 0 || len(store.retried) != 1 || len(store.completed.Vectors) != 0 {
		t.Fatalf("calls=%d store=%+v", provider.calls, store)
	}
}

func TestSemanticWorkerHardOptOutRemovesCoverageWithoutProviderCall(t *testing.T) {
	store := &workerStore{refreshed: []Document{{ID: "old"}}}
	provider := &countingWorkerProvider{}
	worker := Worker{
		Tenant: "tenant", Source: disabledWorkerSource{}, Store: store, Provider: provider,
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 1024,
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if provider.calls != 0 || len(store.refreshed) != 0 {
		t.Fatalf("opt-out retained work or called provider: calls=%d refreshed=%+v", provider.calls, store.refreshed)
	}
}

func TestSemanticWorkerStreamsInventoryPastSnapshotLimit(t *testing.T) {
	store := &streamingWorkerStore{}
	worker := Worker{
		Tenant: "tenant", Source: streamingWorkerSource{documents: 100_101}, Store: store, Provider: workerProvider{},
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 1024,
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !store.begun || !store.committed || store.aborted || store.documents != 100_101 ||
		store.pages != 1002 || store.maxPage != 100 || len(store.refreshed) != 0 {
		t.Fatalf("streaming store=%+v", store)
	}
}

func TestSemanticWorkerAbortsIncompleteStreamingInventory(t *testing.T) {
	store := &streamingWorkerStore{}
	worker := Worker{
		Tenant: "tenant", Source: streamingWorkerSource{documents: 500, failAt: 200}, Store: store, Provider: workerProvider{},
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 1024,
	}
	if err := worker.RunOnce(context.Background()); err == nil {
		t.Fatal("expected source failure")
	}
	if !store.begun || store.committed || !store.aborted || store.documents != 200 {
		t.Fatalf("incomplete stream was not aborted: %+v", store)
	}
}

func TestSemanticWorkerDrainsQueuedBatchesAfterOneInventoryRefresh(t *testing.T) {
	store := &drainingWorkerStore{}
	for i := 0; i < 130; i++ {
		store.jobs = append(store.jobs, ClaimedJob{EmbeddingJob: EmbeddingJob{
			Tenant: "tenant", Model: "embedding-test", Digest: fmt.Sprintf("%064x", i+1), Text: "metadata",
		}, Lease: "lease"})
	}
	provider := &drainingWorkerProvider{}
	worker := Worker{
		Tenant: "tenant", Source: workerSource{}, Store: store, Provider: provider,
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 256 << 10,
	}
	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.refreshes != 1 || provider.calls != 3 || store.completed != 130 || len(store.jobs) != 0 {
		t.Fatalf("refreshes=%d calls=%d completed=%d remaining=%d", store.refreshes, provider.calls, store.completed, len(store.jobs))
	}
}
