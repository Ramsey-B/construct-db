package modelwire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type failingTransport struct{ timeout bool }

type imageCaptureTransport struct{ body []byte }

func (c *imageCaptureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.body, _ = io.ReadAll(r.Body)
	return nil, safeTestError{}
}

func TestStructuredImagesUseProviderContentParts(t *testing.T) {
	for _, backend := range []string{"openai", "llama_cpp"} {
		p, err := NewHTTPProvider(HTTPConfig{Backend: backend, AllowRemote: true, BaseURL: "http://127.0.0.1:8080/v1", Model: "test", APIKey: "test-key", MaxOutputTokens: 128})
		if err != nil {
			t.Fatal(err)
		}
		transport := &imageCaptureTransport{}
		p.client.Transport = transport
		_, _, _ = p.ProposeStructuredWithImages(t.Context(), "untrusted image", []byte(`{"filename":"photo.png"}`), map[string]any{"type": "object"}, []Image{{MIME: "image/png", Data: []byte{1, 2, 3}}})
		var payload map[string]any
		if err := json.Unmarshal(transport.body, &payload); err != nil {
			t.Fatal(err)
		}
		key, index, kind := "messages", 1, "image_url"
		if backend == "openai" {
			key, index, kind = "input", 0, "input_image"
		}
		content := payload[key].([]any)[index].(map[string]any)["content"].([]any)
		if len(content) != 2 || content[1].(map[string]any)["type"] != kind || !strings.Contains(string(transport.body), "data:image/png;base64,AQID") {
			t.Fatalf("incorrect image request for %s", backend)
		}
		transport.body = nil
		if _, _, err := p.ProposeStructuredWithImages(t.Context(), "", []byte(`{}`), map[string]any{}, []Image{{MIME: "image/svg+xml", Data: []byte("<svg/>")}}); err == nil || transport.body != nil {
			t.Fatal("non-normalized image reached provider")
		}
	}
}

type safeTestError struct{ timeout bool }

type statusSequenceTransport struct {
	statuses []int
	calls    int
	bodies   []string
}

type responseSequenceTransport struct {
	bodies []string
	calls  int
}

type discoveryUsageTransport struct{ sawAuthorization bool }

func (t *discoveryUsageTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("Authorization") == "Bearer local-secret" {
		t.sawAuthorization = true
	}
	if strings.HasSuffix(req.URL.Path, "/models") {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"data":[{"id":"local-test"}]}`))}, nil
	}
	body := `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{}"}}],"usage":{"prompt_tokens":17,"completion_tokens":5}}`
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (t *responseSequenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	raw, _ := io.ReadAll(req.Body)
	t.bodies = append(t.bodies, string(raw))
	t.calls++
	finish := "length"
	content := ""
	if t.calls > 1 {
		finish = "stop"
		content = `{}`
	}
	body := `{"choices":[{"finish_reason":"` + finish + `","message":{"role":"assistant","content":"` + content + `"}}]}`
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
}

type concurrencyTransport struct {
	active, peak, calls atomic.Int32
}

func (t *concurrencyTransport) RoundTrip(*http.Request) (*http.Response, error) {
	active := t.active.Add(1)
	for peak := t.peak.Load(); active > peak && !t.peak.CompareAndSwap(peak, active); peak = t.peak.Load() {
	}
	t.calls.Add(1)
	time.Sleep(20 * time.Millisecond)
	t.active.Add(-1)
	body := `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{}"}}]}`
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func (s *statusSequenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	raw, _ := io.ReadAll(req.Body)
	s.bodies = append(s.bodies, string(raw))
	status := s.statuses[s.calls]
	s.calls++
	body := `{}`
	header := make(http.Header)
	if status == http.StatusOK {
		header.Set("Content-Type", "application/json")
		body = `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{}"}}]}`
	} else {
		header.Set("Retry-After", "0")
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
}

type reasoningRequestTransport struct {
	t    *testing.T
	want string
}

func (r reasoningRequestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var body map[string]json.RawMessage
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		r.t.Fatal(err)
	}
	if r.want == "" {
		if _, ok := body["reasoning"]; ok {
			r.t.Fatal("default reasoning must be omitted")
		}
	} else {
		var reasoning struct {
			Effort string `json:"effort"`
		}
		if json.Unmarshal(body["reasoning"], &reasoning) != nil || reasoning.Effort != r.want {
			r.t.Fatal("reasoning setting not sent")
		}
	}
	return nil, safeTestError{}
}

func TestOptionalReasoningEffort(t *testing.T) {
	for _, effort := range []string{"", "none", "low", "medium", "high", "xhigh", "invalid"} {
		values := map[string]string{"PLANNER_PROVIDER": "openai", "PLANNER_MODEL": "test-model", "PLANNER_ALLOW_REMOTE": "true", "OPENAI_API_KEY": "test-key", "PLANNER_REASONING_EFFORT": effort}
		p, err := FromEnv(func(key string) string { return values[key] })
		if effort == "invalid" {
			if err == nil {
				t.Fatal("invalid effort admitted")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if p.PublicConfig().ReasoningEffort != effort || p.PublicConfig().APIKey != "" {
			t.Fatal("unsafe or incomplete public reasoning configuration")
		}
		p.client.Transport = reasoningRequestTransport{t, effort}
		if _, err := p.ProposeStructured(context.Background(), "JSON", []byte(`{}`), map[string]any{"type": "object"}); !errors.Is(err, ErrTransport) {
			t.Fatal(err)
		}
	}
	if _, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://localhost:8080/v1", Model: "test", ReasoningEffort: "low"}); err == nil {
		t.Fatal("OpenAI reasoning setting silently applied to local backend")
	}
}

func (e safeTestError) Error() string   { return "SECRET underlying transport diagnostic" }
func (e safeTestError) Timeout() bool   { return e.timeout }
func (e safeTestError) Temporary() bool { return false }
func (f failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, safeTestError{f.timeout}
}

func TestSafeTransportClassification(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "local-test", MaxOutputTokens: 128})
		if err != nil {
			t.Fatal(err)
		}
		p.client.Transport = failingTransport{timeout}
		_, err = p.ProposeStructured(context.Background(), "JSON", json.RawMessage(`{}`), map[string]any{"type": "object"})
		if !errors.Is(err, ErrTransport) || errors.Is(err, ErrTransportTimeout) != timeout {
			t.Fatal(err)
		}
		want := "planner transport failed"
		if timeout {
			want += ": timeout"
		}
		if err.Error() != want {
			t.Fatal("unsafe diagnostic", err)
		}
	}
}

func TestBoundedTransientStatusRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []int
		calls    int
		ok       bool
	}{
		{name: "rate limit then success", statuses: []int{http.StatusTooManyRequests, http.StatusOK}, calls: 2, ok: true},
		{name: "service unavailable exhausted", statuses: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable}, calls: 2},
		{name: "authentication is permanent", statuses: []int{http.StatusUnauthorized}, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "local-test", MaxOutputTokens: 128})
			if err != nil {
				t.Fatal(err)
			}
			transport := &statusSequenceTransport{statuses: tc.statuses}
			p.client.Transport = transport
			out, err := p.ProposeStructured(context.Background(), "JSON", json.RawMessage(`{}`), map[string]any{"type": "object"})
			if (err == nil) != tc.ok || tc.ok && string(out) != `{}` {
				t.Fatal("unexpected result", string(out), err)
			}
			if transport.calls != tc.calls {
				t.Fatalf("calls=%d want=%d", transport.calls, tc.calls)
			}
			for i := 1; i < len(transport.bodies); i++ {
				if transport.bodies[i] != transport.bodies[0] {
					t.Fatal("retry changed encoded request")
				}
			}
		})
	}
}

func TestBoundedIncompleteResponseRetry(t *testing.T) {
	p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "local-test", MaxOutputTokens: 128})
	if err != nil {
		t.Fatal(err)
	}
	transport := &responseSequenceTransport{}
	p.client.Transport = transport
	out, err := p.ProposeStructured(context.Background(), "JSON", json.RawMessage(`{}`), map[string]any{"type": "object"})
	if err != nil || string(out) != `{}` {
		t.Fatal("unexpected result", string(out), err)
	}
	if transport.calls != 2 || len(transport.bodies) != 2 || transport.bodies[0] != transport.bodies[1] {
		t.Fatalf("incomplete retry changed request or call bound: calls=%d bodies=%d", transport.calls, len(transport.bodies))
	}
}

func TestProviderConcurrencyIsBounded(t *testing.T) {
	p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "local-test", MaxOutputTokens: 128, MaxConcurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	transport := &concurrencyTransport{}
	p.client.Transport = transport
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := p.ProposeStructured(context.Background(), "JSON", json.RawMessage(`{}`), map[string]any{"type": "object"})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if transport.calls.Load() != 6 || transport.peak.Load() != 2 {
		t.Fatal("unexpected provider concurrency", transport.calls.Load(), transport.peak.Load())
	}
}

func TestSelectedCredentialAndPublicConfig(t *testing.T) {
	values := map[string]string{"PLANNER_PROVIDER": "llama_cpp", "PLANNER_BASE_URL": "http://127.0.0.1:8080/v1", "PLANNER_MODEL": "test-local", "OPENAI_API_KEY": "must-not-read"}
	read := map[string]bool{}
	p, err := FromEnv(func(k string) string { read[k] = true; return values[k] })
	if err != nil || p == nil {
		t.Fatal(err)
	}
	if read["OPENAI_API_KEY"] || p.config.APIKey != "" {
		t.Fatal("unselected provider credential accessed")
	}
	values["PLANNER_PROVIDER"] = "openai"
	values["PLANNER_ALLOW_REMOTE"] = "true"
	values["PLANNER_MODEL"] = "test-model"
	values["OPENAI_API_KEY"] = "selected-test-key"
	read = map[string]bool{}
	p, err = FromEnv(func(k string) string { read[k] = true; return values[k] })
	if err != nil || p == nil {
		t.Fatal(err)
	}
	if !read["OPENAI_API_KEY"] || read["PLANNER_API_KEY"] || p.config.APIKey != "selected-test-key" {
		t.Fatal("wrong credential selection")
	}
	public := p.PublicConfig()
	if public.APIKey != "" || public.Model != "test-model" || public.Backend != "openai" {
		t.Fatal("unsafe or incomplete measurement config")
	}
}

func TestLiveDiscoveryAndProviderReportedUsage(t *testing.T) {
	p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "local-test", APIKey: "local-secret", MaxOutputTokens: 128})
	if err != nil {
		t.Fatal(err)
	}
	transport := &discoveryUsageTransport{}
	p.client.Transport = transport
	backend, model, err := p.DiscoverConfiguredModel(context.Background())
	if err != nil || backend != "llama_cpp" || model != "local-test" || !transport.sawAuthorization {
		t.Fatalf("discovery = %q %q %v authorization=%v", backend, model, err, transport.sawAuthorization)
	}
	proposal, usage, err := p.ProposeStructuredWithUsage(context.Background(), "JSON", json.RawMessage(`{}`), map[string]any{"type": "object"})
	if err != nil || string(proposal) != `{}` || usage.PromptTokens != 17 || usage.CompletionTokens != 5 {
		t.Fatalf("proposal=%s usage=%+v err=%v", proposal, usage, err)
	}
}

func TestBudgetedServiceRecovery(t *testing.T) {
	for _, tc := range []struct {
		name                string
		calls, tokens, want int
		statuses            []int
		success             bool
	}{
		{"recover", 4, 512, 3, []int{503, 503, 200}, true},
		{"persistent outage", 4, 512, 3, []int{503, 503, 503}, false},
		{"call budget", 2, 512, 2, []int{503, 503}, false},
		{"token budget", 4, 256, 2, []int{503, 503}, false},
		{"mixed errors", 4, 512, 2, []int{429, 503}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: "http://127.0.0.1:8080/v1", Model: "local-test", MaxOutputTokens: 128})
			if err != nil {
				t.Fatal(err)
			}
			transport := &statusSequenceTransport{statuses: tc.statuses}
			p.client.Transport = transport
			ctx, budget := WithBudget(t.Context(), BudgetLimits{Calls: tc.calls, OutputTokens: tc.tokens, Effort: "default"})
			out, err := p.ProposeStructured(ctx, "JSON", json.RawMessage(`{}`), map[string]any{"type": "object"})
			if (err == nil) != tc.success || tc.success && string(out) != "{}" || transport.calls != tc.want || len(budget.Report().Attempts) != tc.want {
				t.Fatal(err, transport.calls, budget.Report())
			}
			for _, wire := range transport.bodies {
				if wire != transport.bodies[0] {
					t.Fatal("recovery changed proposal")
				}
			}
		})
	}
}
