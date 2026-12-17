package modelwire

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRequestTimeoutConfiguration(t *testing.T) {
	for _, value := range []string{"", "1", "60", "120", "0", "-1", "121", "1.5", "bad"} {
		p, err := FromEnv(func(k string) string {
			return map[string]string{
				"PLANNER_PROVIDER": "llama_cpp", "PLANNER_REQUEST_TIMEOUT_SECONDS": value,
			}[k]
		})
		valid := value == "" || value == "1" || value == "60" || value == "120"
		if (err == nil) != valid {
			t.Fatalf("%q: %v", value, err)
		}
		if !valid {
			continue
		}
		want := time.Duration(p.PublicConfig().RequestTimeoutSeconds) * time.Second
		header := want
		if value == "" {
			want, header = 20*time.Second, 15*time.Second
		}
		if p.client.Timeout != want || p.client.Transport.(*http.Transport).ResponseHeaderTimeout != header {
			t.Fatal("header/total budget mismatch")
		}
	}
	for _, value := range []int{-1, 121} {
		if _, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", Model: "test", BaseURL: "http://localhost:8080/v1", RequestTimeoutSeconds: value}); err == nil {
			t.Fatal("unbounded config accepted")
		}
	}
}

func TestProviderTimeoutAndCallerCancellation(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(map[bool]string{false: "headers", true: "body"}[headers], func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if headers {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
				}
				select {
				case <-r.Context().Done():
				case <-time.After(200 * time.Millisecond):
				}
			}))
			defer s.Close()
			p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", Model: "test", BaseURL: s.URL + "/v1", RequestTimeoutSeconds: 1})
			if err != nil {
				t.Fatal(err)
			}
			// Shorten only the test's total budget; the configured transport still
			// allows one second, proving body and header waits share the total cap.
			p.client.Timeout = 30 * time.Millisecond
			started := time.Now()
			_, err = p.ProposeStructured(context.Background(), "JSON", []byte(`{}`), map[string]any{"type": "object"})
			if err == nil || time.Since(started) > time.Second {
				t.Fatal("unbounded wait", err)
			}
			if !errors.Is(err, ErrTransportTimeout) {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err = p.ProposeStructured(ctx, "JSON", []byte(`{}`), map[string]any{"type": "object"})
			if !errors.Is(err, context.Canceled) {
				t.Fatal("caller cancellation lost", err)
			}
			ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			_, err = p.ProposeStructured(ctx, "JSON", []byte(`{}`), map[string]any{"type": "object"})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("caller deadline lost during response", err)
			}
		})
	}
}

// A silent provider followed by a six-second recovery used to exhaust the
// 20-second client deadline before the second proposal could arrive.
func TestBudgetedSlowAttemptRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("real-time recovery within a 20-second question")
	}
	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		requests <- string(body)
		if len(requests) == 1 {
			select {
			case <-r.Context().Done():
			case <-time.After(20 * time.Second):
			}
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(6 * time.Second):
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{}"}}]}`)
		}
	}))
	defer server.Close()
	p, err := NewHTTPProvider(HTTPConfig{Backend: "llama_cpp", BaseURL: server.URL + "/v1", Model: "test", MaxOutputTokens: 2048})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ctx, budget := WithBudget(ctx, BudgetLimits{Calls: 4, OutputTokens: 8192, Effort: "default"})
	out, err := p.ProposeStructured(ctx, "JSON", []byte("{}"), map[string]any{"type": "object"})
	if err != nil || string(out) != "{}" || ctx.Err() != nil || len(budget.Report().Attempts) != 2 || len(requests) != 2 || <-requests != <-requests {
		t.Fatal("recovery failed or changed request", err, budget.Report())
	}
}
