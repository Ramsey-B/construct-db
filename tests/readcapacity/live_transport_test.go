package readcapacity

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"
)

// Only the local test client has the real credential. The unmodified API
// sends chat requests over the private Colima host route. Never relay the
// caller's headers, follow a redirect or expose provider errors or prompts.
const liveModel = "gemini-2.5-flash"

type wireObservation struct {
	Status                    int
	Milliseconds              int64
	InputTokens, OutputTokens int
}
type liveTransport struct {
	mu    sync.Mutex
	calls []wireObservation
}

func (b *liveTransport) start(t *testing.T) {
	t.Helper()
	key, secret := os.Getenv("GEMINI_API_KEY"), os.Getenv("LIVE_RELAY_TOKEN")
	if key == "" || len(secret) < 32 {
		t.Fatal("missing local live test configuration")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:19197")
	if err != nil {
		t.Fatal(err)
	}
	client := http.Client{Timeout: 18 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	srv := http.Server{ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 20 * time.Second}
	srv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer "+secret {
			w.WriteHeader(403)
			return
		}
		var in map[string]any
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 512<<10)).Decode(&in) != nil || in["model"] != liveModel || in["max_tokens"] != float64(2048) || in["temperature"] != float64(0) {
			w.WriteHeader(400)
			return
		}
		format, _ := in["response_format"].(map[string]any)
		if format["schema"] == nil {
			w.WriteHeader(400)
			return
		}
		// Gemini rejects the planner's large union in constrained mode.
		// Preserve the full schema in instructions and require JSON. The API
		// remains responsible for strict decoding, binding and query validation.
		schema, err := json.Marshal(format["schema"])
		messages, _ := in["messages"].([]any)
		if err != nil || len(messages) != 2 {
			w.WriteHeader(400)
			return
		}
		system, _ := messages[0].(map[string]any)
		content, ok := system["content"].(string)
		if !ok || system["role"] != "system" {
			w.WriteHeader(400)
			return
		}
		system["content"] = content + "\nReturn a JSON object conforming to this JSON Schema: " + string(schema)
		in["response_format"] = map[string]any{"type": "json_object"}
		body, err := json.Marshal(in)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		b.mu.Lock()
		i := len(b.calls)
		if i >= 20 {
			b.mu.Unlock()
			w.WriteHeader(429)
			return
		}
		b.calls = append(b.calls, wireObservation{})
		b.mu.Unlock()
		start := time.Now()
		var obs wireObservation
		defer func() {
			obs.Milliseconds = time.Since(start).Milliseconds()
			b.mu.Lock()
			b.calls[i] = obs
			b.mu.Unlock()
		}()
		req, err := http.NewRequestWithContext(r.Context(), "POST", "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions", bytes.NewReader(body))
		if err != nil {
			w.WriteHeader(500)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		res, err := client.Do(req)
		if err != nil {
			w.WriteHeader(502)
			return
		}
		defer res.Body.Close()
		obs.Status = res.StatusCode
		if res.StatusCode != 200 {
			w.WriteHeader(res.StatusCode)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(res.Body, 128<<10+1))
		if err != nil || len(raw) > 128<<10 {
			w.WriteHeader(502)
			return
		}
		var response struct {
			Usage struct {
				Prompt     int `json:"prompt_tokens"`
				Completion int `json:"completion_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &response) != nil {
			w.WriteHeader(502)
			return
		}
		obs.InputTokens, obs.OutputTokens = response.Usage.Prompt, response.Usage.Completion
		w.Header().Set("Content-Type", "application/json")
		w.Write(raw)
	})
	go srv.Serve(listener)
	t.Cleanup(func() { srv.Close() })
}
