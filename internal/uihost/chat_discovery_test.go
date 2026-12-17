package uihost

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/modelwire"
)

func TestModelDiscoveryExplainsProviderRejectionWithoutLeakingBody(t *testing.T) {
	providerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"private provider details and secret-key"}}`))
	}))
	defer providerServer.Close()
	provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: "llama_cpp", BaseURL: providerServer.URL + "/v1", Model: "local-chat"})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{chatModel: NewChatModel(provider)}
	response := httptest.NewRecorder()
	s.listModelsAuthorized(response, httptest.NewRequest(http.MethodGet, "/ui/models", nil))
	var result struct {
		Models []ModelChoice `json:"models"`
		Reason string        `json:"unavailable_reason"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if response.Code != 200 || len(result.Models) != 0 || !strings.Contains(result.Reason, "rejected its credentials") {
		t.Fatalf("unexpected discovery result: %s", response.Body)
	}
	if strings.Contains(response.Body.String(), "secret-key") || strings.Contains(response.Body.String(), "private provider") {
		t.Fatal("provider response leaked")
	}
}
