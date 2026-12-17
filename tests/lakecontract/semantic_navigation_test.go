package lakecontract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/metasemantic"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

type semanticFixtureProvider struct {
	calls int
	model string
	fail  bool
}

type semanticDiversityProvider struct{}

func (semanticDiversityProvider) Model() string { return "fixture-diversity-v1" }

func (semanticDiversityProvider) Embed(_ context.Context, inputs []metanav.ProviderInput) (metanav.ProviderResult, error) {
	result := metanav.ProviderResult{Usage: metanav.ProviderUsage{PromptTokens: len(inputs)}}
	for _, input := range inputs {
		vector := []float32{0, 1}
		text := strings.ToLower(input.Text)
		switch {
		case input.ID == "query", strings.Contains(text, "operation outcome"):
			vector = []float32{1, 0}
		case strings.Contains(text, "compliance policy"):
			vector = []float32{.98, .2}
		}
		result.Vectors = append(result.Vectors, metanav.ProviderVector{ID: input.ID, Values: vector})
	}
	return result, nil
}

func (p *semanticFixtureProvider) Model() string {
	if p.model == "" {
		return "fixture-embedding-v1"
	}
	return p.model
}
func (p *semanticFixtureProvider) Embed(_ context.Context, inputs []metanav.ProviderInput) (metanav.ProviderResult, error) {
	p.calls++
	if p.fail {
		return metanav.ProviderResult{}, errors.New("fixture provider outage")
	}
	out := metanav.ProviderResult{Usage: metanav.ProviderUsage{PromptTokens: len(inputs)}}
	for _, input := range inputs {
		vector := []float32{0, 1}
		if input.ID == "query" || strings.Contains(strings.ToLower(input.Text), "workforce") {
			vector = []float32{1, 0}
		}
		out.Vectors = append(out.Vectors, metanav.ProviderVector{ID: input.ID, Values: vector})
	}
	return out, nil
}

type semanticDocumentSource struct{ documents []metanav.Document }

func (s semanticDocumentSource) SemanticDocuments(_ context.Context, _ string, after metanav.DocumentCursor, _ int) (metanav.DocumentPage, error) {
	if !after.Empty() {
		return metanav.DocumentPage{}, nil
	}
	return metanav.DocumentPage{Documents: append([]metanav.Document(nil), s.documents...)}, nil
}

func TestLakeSemanticMetadataNavigation(t *testing.T) {
	if os.Getenv("LAKE_EMBEDDING_INTEGRATION") != "1" {
		t.Skip("optional pgvector Compose profile only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("semantic-navigation-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	profile, err := jsonprofile.New(jsonprofile.Source{
		Collection: jsonprofile.Collection{TenantID: "primary", CollectionID: "okta_users"},
		Slice:      "current", Snapshot: "one",
	}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]string{"subject": "private-value"})
	if err = profile.Observe(raw); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Replace(ctx, 0, profile.Summary()); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.SaveDescription(ctx, "primary", 0, schemacatalog.Description{
		ID: "identity-purpose", Scope: schemacatalog.DescriptionScope{Collections: []string{"okta_users"}},
		Text: "Workforce identities and authentication factors.", Actor: "user",
	}); err != nil {
		t.Fatal(err)
	}
	store, err := metasemantic.NewStore(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	provider := &semanticFixtureProvider{}
	budget := metanav.WorkBudget{DailyRequests: 10, DailyPromptTokens: 1000}
	worker := metanav.Worker{
		Tenant: "primary", Source: repo, Store: store, Provider: provider,
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 256 << 10,
		Budget: budget,
	}
	if err = worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	calls := provider.calls
	if err = worker.RunOnce(ctx); err != nil || provider.calls != calls {
		t.Fatalf("unchanged semantic text re-embedded: calls=%d before=%d err=%v", provider.calls, calls, err)
	}
	searcher, err := metasemantic.NewBudgetedSearcher(store, provider, budget)
	if err != nil {
		t.Fatal(err)
	}
	calls = provider.calls
	hits, coverage, err := searcher.SearchMetadata(ctx, "other-tenant", "MFA disabled", 8)
	if err != nil || coverage != metanav.SemanticUnavailable || len(hits) != 0 || provider.calls != calls {
		t.Fatalf("empty tenant embedded or leaked metadata: hits=%+v coverage=%s calls=%d err=%v", hits, coverage, provider.calls, err)
	}
	reservation, ok, err := store.Reserve(ctx, "primary", provider.Model(), metanav.WorkBudget{
		DailyRequests: 2, DailyPromptTokens: 1000,
	}, 1, time.Minute)
	if err != nil || !ok {
		t.Fatalf("budget reservation=%q ok=%v err=%v", reservation, ok, err)
	}
	tight, err := metasemantic.NewBudgetedSearcher(store, provider, metanav.WorkBudget{
		DailyRequests: 2, DailyPromptTokens: 1000,
	})
	calls = provider.calls
	hits, coverage, err = tight.SearchMetadata(ctx, "primary", "MFA disabled", 8)
	if err != nil || coverage != metanav.SemanticBudget || len(hits) != 0 || provider.calls != calls {
		t.Fatalf("budget did not stop provider call: hits=%+v coverage=%s calls=%d err=%v", hits, coverage, provider.calls, err)
	}
	if err = store.Release(ctx, "primary", provider.Model(), reservation); err != nil {
		t.Fatal(err)
	}
	globalBudget := metanav.WorkBudget{
		DailyRequests: 1, DailyPromptTokens: 1000,
		GlobalDailyRequests: 1, GlobalDailyPromptTokens: 1000,
	}
	first, ok, err := store.Reserve(ctx, "budget-a", "global-budget-fixture", globalBudget, 1, time.Minute)
	if err != nil || !ok {
		t.Fatalf("global first reservation=%q ok=%v err=%v", first, ok, err)
	}
	if _, ok, err = store.Reserve(ctx, "budget-b", "global-budget-fixture", globalBudget, 1, time.Minute); err != nil || ok {
		t.Fatalf("global budget admitted second tenant: ok=%v err=%v", ok, err)
	}
	if err = store.Release(ctx, "budget-a", "global-budget-fixture", first); err != nil {
		t.Fatal(err)
	}
	page, err := repo.WithSemantic(searcher).NavigationCandidates(ctx, "primary", schemacatalog.NavigationSearch{
		Terms: []string{"MFA", "disabled"}, Limit: 8,
	})
	if err != nil || page.SemanticCoverage != string(metanav.SemanticReady) ||
		len(page.Cards) != 1 || page.Cards[0].Collection != "okta_users" {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	provider.fail = true
	outage, err := repo.WithSemantic(searcher).NavigationCandidates(ctx, "primary", schemacatalog.NavigationSearch{
		Terms: []string{"okta"}, Limit: 8,
	})
	provider.fail = false
	if err != nil || outage.SemanticCoverage != string(metanav.SemanticUnavailable) ||
		len(outage.Cards) != 1 || outage.Cards[0].Collection != "okta_users" {
		t.Fatalf("provider outage removed lexical fallback: page=%+v err=%v", outage, err)
	}

	documents, err := repo.SemanticDocuments(ctx, "primary", metanav.DocumentCursor{}, 100)
	if err != nil || len(documents.Documents) != 2 {
		t.Fatalf("semantic documents=%+v err=%v", documents, err)
	}
	changed := append([]metanav.Document(nil), documents.Documents...)
	changedIndex := -1
	for i := range changed {
		if changed[i].Kind == metanav.DescriptionDocument {
			changedIndex = i
			break
		}
	}
	if changedIndex < 0 {
		t.Fatal("description semantic document missing")
	}
	changed[changedIndex].Text = "Corporate identity accounts and sign-in methods."
	digest := sha256.Sum256([]byte(changed[changedIndex].Text))
	changed[changedIndex].Digest = fmt.Sprintf("%x", digest)
	if err = store.Refresh(ctx, "primary", provider.Model(), changed); err != nil {
		t.Fatal(err)
	}
	calls = provider.calls
	hits, coverage, err = searcher.SearchMetadata(ctx, "primary", "MFA disabled", 8)
	if err != nil || coverage != metanav.SemanticPartial || len(hits) != 1 ||
		hits[0].Document.Kind != metanav.StructuralDocument || provider.calls != calls+1 {
		t.Fatalf("partial structural fallback missing: hits=%+v coverage=%s calls=%d err=%v", hits, coverage, provider.calls, err)
	}
	changedWorker := worker
	changedWorker.Source = semanticDocumentSource{documents: changed}
	if err = changedWorker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, coverage, err = searcher.SearchMetadata(ctx, "primary", "MFA disabled", 8); err != nil || coverage != metanav.SemanticReady {
		t.Fatalf("changed index not ready: coverage=%s err=%v", coverage, err)
	}

	nextProvider := &semanticFixtureProvider{model: "fixture-embedding-v2"}
	nextSearcher, err := metasemantic.NewBudgetedSearcher(store, nextProvider, budget)
	if err != nil {
		t.Fatal(err)
	}
	calls = nextProvider.calls
	if hits, coverage, err = nextSearcher.SearchMetadata(ctx, "primary", "MFA disabled", 8); err != nil ||
		coverage != metanav.SemanticUnavailable || len(hits) != 0 || nextProvider.calls != calls {
		t.Fatalf("unbuilt model migration leaked old vectors: coverage=%s calls=%d err=%v", coverage, nextProvider.calls, err)
	}
	nextWorker := changedWorker
	nextWorker.Provider = nextProvider
	if err = nextWorker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, coverage, err = nextSearcher.SearchMetadata(ctx, "primary", "MFA disabled", 8); err != nil || coverage != metanav.SemanticReady {
		t.Fatalf("side-by-side model not ready: coverage=%s err=%v", coverage, err)
	}
	if _, coverage, err = searcher.SearchMetadata(ctx, "primary", "MFA disabled", 8); err != nil || coverage != metanav.SemanticReady {
		t.Fatalf("old model removed during migration: coverage=%s err=%v", coverage, err)
	}

	if err = store.Refresh(ctx, "primary", provider.Model(), nil); err != nil {
		t.Fatal(err)
	}
	calls = provider.calls
	if hits, coverage, err = searcher.SearchMetadata(ctx, "primary", "MFA disabled", 8); err != nil ||
		coverage != metanav.SemanticUnavailable || len(hits) != 0 || provider.calls != calls {
		t.Fatalf("deleted metadata remained searchable: coverage=%s calls=%d err=%v", coverage, provider.calls, err)
	}
	if err = store.Refresh(ctx, "primary", provider.Model(), changed); err != nil {
		t.Fatal(err)
	}
	calls = provider.calls
	if err = changedWorker.RunOnce(ctx); err != nil || provider.calls != calls {
		t.Fatalf("reused digest was re-embedded: calls=%d before=%d err=%v", provider.calls, calls, err)
	}
}

func TestLakeSemanticStructuralDiversity(t *testing.T) {
	if os.Getenv("LAKE_EMBEDDING_INTEGRATION") != "1" {
		t.Skip("optional pgvector Compose profile only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := queueControl(t)
	namespace := fmt.Sprintf("semantic-diversity-%d", time.Now().UnixNano())
	repo, err := schemapg.New(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	seed := func(collection, field string) {
		t.Helper()
		profile, profileErr := jsonprofile.New(jsonprofile.Source{
			Collection: jsonprofile.Collection{TenantID: "primary", CollectionID: collection},
			Slice:      "current", Snapshot: "one",
		}, jsonprofile.DefaultLimits())
		if profileErr != nil {
			t.Fatal(profileErr)
		}
		raw, _ := json.Marshal(map[string]string{field: "private-value"})
		if profileErr = profile.Observe(raw); profileErr != nil {
			t.Fatal(profileErr)
		}
		if _, profileErr = repo.Replace(ctx, 0, profile.Summary()); profileErr != nil {
			t.Fatal(profileErr)
		}
	}
	for i := 0; i < 32; i++ {
		seed(fmt.Sprintf("identity_audit_%02d", i), "operationOutcome")
	}
	seed("intune_devices", "compliancePolicy")
	store, err := metasemantic.NewStore(db, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	provider := semanticDiversityProvider{}
	// This regression exercises pgvector result diversity, not budget rejection.
	// The worker reserves the full UTF-8 byte size as a conservative upper bound
	// before embedding all cloned structural documents, so keep the finite test
	// budget above that batch. Budget exhaustion has dedicated coverage above.
	budget := metanav.WorkBudget{DailyRequests: 10, DailyPromptTokens: 64 << 10}
	worker := metanav.Worker{
		Tenant: "primary", Source: repo, Store: store, Provider: provider,
		Poll: time.Second, Lease: time.Minute, MaxDocuments: 64, MaxTextBytes: 256 << 10,
		Budget: budget,
	}
	if err = worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	searcher, err := metasemantic.NewBudgetedSearcher(store, provider, budget)
	if err != nil {
		t.Fatal(err)
	}
	hits, coverage, err := searcher.SearchMetadata(ctx, "primary", "Which employee endpoints are out of policy?", 8)
	if err != nil || coverage != metanav.SemanticReady {
		t.Fatalf("coverage=%s hits=%+v err=%v", coverage, hits, err)
	}
	found, decoys := false, 0
	for _, hit := range hits {
		found = found || hit.Document.Collection == "intune_devices"
		if strings.HasPrefix(hit.Document.Collection, "identity_audit_") {
			decoys++
		}
	}
	if !found || decoys != 1 {
		t.Fatalf("structural clones crowded semantic result: decoys=%d hits=%+v", decoys, hits)
	}
}
