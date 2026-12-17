package planner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func modelEnvelope(backend, proposal string) []byte {
	var body any
	if backend == "openai" {
		body = map[string]any{"status": "completed", "output": []any{map[string]any{"type": "reasoning"}, map[string]any{"type": "message", "role": "assistant", "status": "completed", "content": []any{map[string]any{"type": "output_text", "text": proposal}}}}}
	} else {
		body = map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": proposal}}}}
	}
	raw, _ := json.Marshal(body)
	return raw
}
func stubProvider(t *testing.T, backend string, handler http.HandlerFunc) *HTTPProvider {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c := HTTPConfig{Backend: backend, BaseURL: server.URL + "/v1", Model: "test-model"}
	if backend == "openai" {
		c.AllowRemote = true
		c.APIKey = "test-credential"
	}
	p, err := NewHTTPProvider(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.client.CloseIdleConnections() })
	return p
}

func TestHTTPProviderContracts(t *testing.T) {
	for _, backend := range []string{"openai", "llama_cpp"} {
		t.Run(backend, func(t *testing.T) {
			s := fixture(t)
			p := stubProvider(t, backend, func(w http.ResponseWriter, r *http.Request) {
				wantPath := "/v1/chat/completions"
				wantAuth := ""
				if backend == "openai" {
					wantPath = "/v1/responses"
					wantAuth = "Bearer test-credential"
				}
				if r.Method != "POST" || r.URL.Path != wantPath || r.Header.Get("Authorization") != wantAuth {
					t.Error("incorrect request routing/auth")
				}
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if body["tools"] != nil || body["previous_response_id"] != nil {
					t.Error("unexpected tools/state")
				}
				if string(body["stream"]) != "false" {
					t.Error("unexpected streaming")
				}
				var messages []struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				}
				var input Context
				if backend == "openai" {
					if string(body["store"]) != "false" || string(body["max_output_tokens"]) != "2048" {
						t.Error("storage/output budget")
					}
					json.Unmarshal(body["input"], &messages)
					if len(messages) != 1 || messages[0].Role != "user" {
						t.Fatal("input roles")
					}
					json.Unmarshal([]byte(messages[0].Content), &input)
					var text struct {
						Format map[string]any `json:"format"`
					}
					json.Unmarshal(body["text"], &text)
					if text.Format["strict"] != true || text.Format["type"] != "json_schema" {
						t.Error("strict schema missing")
					}
				} else {
					json.Unmarshal(body["messages"], &messages)
					if len(messages) != 2 || messages[0].Role != "system" || messages[1].Role != "user" {
						t.Fatal("message roles")
					}
					if messages[0].Content != plannerInstructions {
						t.Error("system prompt changed")
					}
					json.Unmarshal([]byte(messages[1].Content), &input)
					var format map[string]any
					json.Unmarshal(body["response_format"], &format)
					if format["type"] != "json_schema" || format["schema"] == nil {
						t.Error("local schema missing")
					}
					if string(body["max_tokens"]) != "2048" || string(body["n"]) != "1" {
						t.Error("output/choice bounds")
					}
				}
				w.Header().Set("Content-Type", "application/json")
				w.Write(modelEnvelope(backend, string(queryProposal(pair(input, false)))))
			})
			out, err := New(s, p).Plan(context.Background(), request())
			if err != nil || out.Status != "planned" {
				t.Fatal(out, err)
			}
			answer, err := s.ExecuteQuery(context.Background(), out.Validation.Plan)
			if err != nil || answer.Count == nil || *answer.Count != 1 {
				t.Fatal(answer, err)
			}
		})
	}
}

func TestHTTPProviderFailuresAndBounds(t *testing.T) {
	for _, tc := range []struct {
		name              string
		status            int
		contentType, body string
		calls             int
	}{
		{"http-error", 429, "application/json", `{"error":"test-credential"}`, 2},
		{"wrong-type", 200, "text/html", "test-credential", 1},
		{"oversized", 200, "application/json", strings.Repeat(" ", MaxProviderResponseBytes+1), 1},
		{"duplicate-json", 200, "application/json", `{"choices":[],"choices":[]}`, 1},
		{"truncated-json", 200, "application/json", `{"choices":`, 1},
		{"token-limit", 200, "application/json", `{"choices":[{"finish_reason":"length","message":{"role":"assistant","content":"{}"}}]}`, 2},
		{"tool-call", 200, "application/json", `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{}","tool_calls":[{}]}}]}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			p := stubProvider(t, "llama_cpp", func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			_, err := p.Propose(context.Background(), Context{Version: Version, Question: "count"})
			if err == nil || strings.Contains(err.Error(), "test-credential") || calls != tc.calls {
				t.Fatal("error/secret/retry contract", err, calls)
			}
		})
	}
	var reached atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached.Add(1) }))
	defer target.Close()
	p := stubProvider(t, "openai", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 307) })
	if _, err := p.Propose(context.Background(), Context{}); err == nil || reached.Load() != 0 {
		t.Fatal("redirect followed", err)
	}
	for _, backend := range []string{"openai", "llama_cpp"} {
		large := modelEnvelope(backend, strings.Repeat("x", MaxProposalBytes+1))
		if _, err := extractProposal(backend, large); err == nil {
			t.Fatal("oversized proposal accepted")
		}
	}
}

func TestHTTPProviderRefusalAndIncomplete(t *testing.T) {
	for _, raw := range []string{
		`{"status":"incomplete","output":[]}`, `{"status":"completed","output":[]}`,
		`{"status":"completed","output":[{"type":"function_call"}]}`,
		`{"status":"completed","output":[{"type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"{}"},{"type":"output_text","text":"{}"}]}]}`,
	} {
		if _, err := extractProposal("openai", []byte(raw)); err == nil {
			t.Fatal(raw)
		}
	}
	for backend, raw := range map[string]string{
		"openai":    `{"status":"completed","output":[{"type":"message","role":"assistant","status":"completed","content":[{"type":"refusal","refusal":"do not echo this"}]}]}`,
		"llama_cpp": `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":null,"refusal":"do not echo this"}}]}`,
	} {
		out, err := extractProposal(backend, []byte(raw))
		proposal, ok := parseProposal(out)
		if err != nil || !ok || proposal.Status != "abstained" || strings.Contains(string(out), "echo") {
			t.Fatal(string(out), err)
		}
	}
}

func TestHTTPProviderCancellationAndEndpointPolicy(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	p := stubProvider(t, "llama_cpp", func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := p.Propose(ctx, Context{}); done <- err }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("request did not start")
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancel did not return")
	}
	for _, base := range []string{"http://example.com/v1", "https://example.com/v1", "http://169.254.169.254/v1", "file:///v1", "http://user:secret@localhost/v1", "http://localhost/v1?key=secret", "http://localhost/v1#secret", "http://localhost/%76%31"} {
		_, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", Model: "test", BaseURL: base})
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal(base, err)
		}
	}
	if !localHost("::1") || !localHost("192.168.1.2") || localHost("169.254.169.254") || localHost("8.8.8.8") {
		t.Fatal("local address policy")
	}
}

func TestHTTPProviderEnvironmentIsolationAndSchema(t *testing.T) {
	values := map[string]string{"OPENAI_API_KEY": "test-openai-key", "ANTHROPIC_API_KEY": "unused", "EMBEDDING_MODEL": "text-embedding-3-small"}
	lookups := []string{}
	get := func(k string) string { lookups = append(lookups, k); return values[k] }
	if p, err := FromEnv(get); err != nil || p != nil {
		t.Fatal(p, err)
	}
	if !reflect.DeepEqual(lookups, []string{"PLANNER_PROVIDER"}) {
		t.Fatal(lookups)
	}
	values["PLANNER_PROVIDER"] = "llama_cpp"
	lookups = nil
	p, err := FromEnv(get)
	if err != nil {
		t.Fatal(err)
	}
	if p.(*HTTPProvider).config.APIKey != "" {
		t.Fatal("OpenAI key reached local provider")
	}
	for _, k := range lookups {
		if k == "OPENAI_API_KEY" || k == "ANTHROPIC_API_KEY" || k == "EMBEDDING_MODEL" {
			t.Fatal(k)
		}
	}
	values["PLANNER_PROVIDER"] = "openai"
	values["PLANNER_MODEL"] = "test-model"
	if _, err = FromEnv(get); err == nil {
		t.Fatal("remote transfer not opted in")
	}
	values["PLANNER_ALLOW_REMOTE"] = "true"
	if _, err = FromEnv(get); err != nil {
		t.Fatal(err)
	}
	values["PLANNER_MODEL"] = "text-embedding-3-small"
	if _, err = FromEnv(get); err == nil {
		t.Fatal("embedding model accepted")
	}
	for _, fields := range [][]Candidate{nil, {{FieldID: "one"}, {FieldID: "two"}}} {
		schema := proposalSchema(fields)
		var visit func(any)
		visit = func(x any) {
			switch v := x.(type) {
			case map[string]any:
				if v["type"] == "object" {
					props := v["properties"].(map[string]any)
					if v["additionalProperties"] != false || len(v["required"].([]string)) != len(props) {
						t.Fatal("schema object not closed/required")
					}
				}
				if ref, ok := v["$ref"].(string); ok {
					if schema["$defs"].(map[string]any)[strings.TrimPrefix(ref, "#/$defs/")] == nil {
						t.Fatal(ref)
					}
				}
				for _, child := range v {
					visit(child)
				}
			case []any:
				for _, child := range v {
					visit(child)
				}
			}
		}
		visit(schema)
		if _, err := json.Marshal(schema); err != nil {
			t.Fatal(fmt.Sprint(err))
		}
	}
}
