package collectionapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
)

func TestQuestionAgentBudgetAndReportedUsage(t *testing.T) {
	ports, _ := questionFixture(t)
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["max_tokens"] != float64(128) {
			t.Error("requested cap not applied")
		}
		proposal := string(queryProposal(queryspec.Plan{Collection: "things", Mode: "count", Output: "left"}))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": proposal}}}, "usage": map[string]int{"prompt_tokens": 37, "completion_tokens": 12}})
	}))
	defer model.Close()
	provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: "llama_cpp", BaseURL: model.URL + "/v1", Model: "budget-fixture"})
	if err != nil {
		t.Fatal(err)
	}
	s := questionServer(t, ports, provider)
	body := strings.TrimSuffix(questionBody, "}") + `,"agent_budget":{"calls":1,"output_tokens":128,"effort":"fast"}}`
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("POST", "/v2/questions", strings.NewReader(body)))
	if w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var out QuestionResult
	if json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || out.Result.Count != 42 || out.Usage == nil || len(out.Usage.Attempts) != 1 || out.Usage.Attempts[0].PromptTokens != 37 {
		t.Fatalf("unexpected answer: %s", w.Body.String())
	}
	if w.Header().Get("X-ConstructDB-Model-Usage") == "" {
		t.Fatal("missing accounting header")
	}
	bad := strings.Replace(body, `"calls":1`, `"calls":999`, 1)
	w = httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("POST", "/v2/questions", strings.NewReader(bad)))
	if w.Code != 400 {
		t.Fatal("invalid budget accepted")
	}
}
