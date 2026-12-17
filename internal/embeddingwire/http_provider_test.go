package embeddingwire

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProviderBatchesMetadataAndPreservesOrder(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/embeddings" || r.Header.Get("Authorization") != "Bearer secret" {
			t.Fatalf("request path/auth")
		}
		var body struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil || body.Model != "embedding-test" || len(body.Input) != 2 || body.Input[0] != "managed laptops" {
			t.Fatalf("body=%+v", body)
		}
		w.Header().Set("Content-Type", "application/json")
		// Provider order is intentionally different from request order.
		_, _ = w.Write([]byte(`{"data":[{"index":1,"embedding":[0.3,0.4]},{"index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":7,"total_tokens":7}}`))
	}))
	defer server.Close()
	provider, err := New(Config{Backend: "openai_compatible", BaseURL: server.URL + "/v1", Model: "embedding-test", APIKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.CloseIdleConnections()
	result, err := provider.Embed(context.Background(), []Input{{ID: "a", Text: "managed laptops"}, {ID: "b", Text: "workforce identities"}})
	if err != nil {
		t.Fatal(err)
	}
	vectors := result.Vectors
	if len(vectors) != 2 || vectors[0].ID != "a" || vectors[0].Values[1] != float32(.2) || vectors[1].ID != "b" {
		t.Fatalf("vectors=%+v", vectors)
	}
	if result.Usage.PromptTokens != 7 || result.Usage.TotalTokens != 7 {
		t.Fatalf("usage=%+v", result.Usage)
	}
}

func TestProviderRejectsUnboundedOrMalformedWork(t *testing.T) {
	provider, err := New(Config{Backend: "openai_compatible", BaseURL: "http://localhost:8080/v1", Model: "embedding-test"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = provider.Embed(context.Background(), nil); err == nil {
		t.Fatal("empty batch accepted")
	}
	if _, err = provider.Embed(context.Background(), []Input{{ID: "x", Text: strings.Repeat("a", MaxInputBytes+1)}}); err == nil {
		t.Fatal("oversized input accepted")
	}
	if _, err = provider.Embed(context.Background(), []Input{{ID: "x", Text: "one"}, {ID: "x", Text: "two"}}); err == nil {
		t.Fatal("duplicate ID accepted")
	}
}

func TestFromEnvIsDisabledByDefaultAndUsesOnlyEmbeddingSettings(t *testing.T) {
	values := map[string]string{"OPENAI_API_KEY": "planner-secret"}
	provider, err := FromEnv(func(key string) string { return values[key] })
	if err != nil || provider != nil {
		t.Fatalf("provider=%v err=%v", provider, err)
	}
	values = map[string]string{
		"EMBEDDING_PROVIDER": "openai", "EMBEDDING_MODEL": "text-embedding-test",
		"EMBEDDING_API_KEY": "embedding-secret", "EMBEDDING_ALLOW_REMOTE": "true",
	}
	provider, err = FromEnv(func(key string) string { return values[key] })
	if err != nil || provider == nil || provider.Model() != "text-embedding-test" {
		t.Fatalf("provider=%v err=%v", provider, err)
	}
	provider.CloseIdleConnections()
}
