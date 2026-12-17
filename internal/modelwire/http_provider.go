// Package modelwire is the shared, bounded model transport without a storage engine dependency.
package modelwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const MaxProviderResponseBytes = 128 * 1024
const MaxContextBytes = 64 * 1024
const MaxProposalBytes = 32 * 1024
const providerAttempts = 2

var errServiceUnavailable = errors.New("planner returned unsuccessful status 503")

const providerRetryDelay = 200 * time.Millisecond
const providerMaxRetryAfter = 2 * time.Second

// Safe classifications, never the underlying URL, headers or provider body.
var ErrTransport = errors.New("planner transport failed")
var ErrTransportTimeout = fmt.Errorf("%w: timeout", ErrTransport)

type incompleteResponseError struct{ message string }

func (e incompleteResponseError) Error() string           { return e.message }
func (incompleteResponseError) RetryableModelError() bool { return true }

type HTTPConfig struct {
	Backend               string
	BaseURL               string
	Model                 string
	APIKey                string // Never log this configuration or include it in errors.
	AllowRemote           bool
	MaxOutputTokens       int
	ReasoningEffort       string // optional; omitted preserves provider/model defaults
	RequestTimeoutSeconds int    // zero retains historical 15s headers / 20s total
	MaxConcurrency        int    // zero uses the conservative per-process default
}
type HTTPProvider struct {
	config   HTTPConfig
	endpoint string
	client   *http.Client
	slots    chan struct{}
}

// ProposalUsage is the provider-reported usage for one completed structured
// proposal. It intentionally excludes prices and credentials; callers decide
// how a logical model is priced and persisted.
type ProposalUsage struct {
	PromptTokens     int64
	CompletionTokens int64
}

// FromEnv reads only the selected provider's key. An OpenAI key is never sent to
// llama.cpp, and unrelated embedding/Anthropic/Gemini settings are not consumed.
func FromEnv(get func(string) string) (*HTTPProvider, error) {
	backend := get("PLANNER_PROVIDER")
	if backend == "" || backend == "disabled" {
		return nil, nil
	}
	c := HTTPConfig{Backend: backend, BaseURL: get("PLANNER_BASE_URL"), Model: get("PLANNER_MODEL"), MaxOutputTokens: 2048, ReasoningEffort: get("PLANNER_REASONING_EFFORT")}
	if value := get("PLANNER_ALLOW_REMOTE"); value != "" {
		var err error
		c.AllowRemote, err = strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("PLANNER_ALLOW_REMOTE must be boolean")
		}
	}
	if value := get("PLANNER_MAX_OUTPUT_TOKENS"); value != "" {
		var err error
		c.MaxOutputTokens, err = strconv.Atoi(value)
		if err != nil {
			return nil, fmt.Errorf("PLANNER_MAX_OUTPUT_TOKENS must be an integer")
		}
	}
	if value := get("PLANNER_REQUEST_TIMEOUT_SECONDS"); value != "" {
		var err error
		c.RequestTimeoutSeconds, err = strconv.Atoi(value)
		if err != nil || c.RequestTimeoutSeconds < 1 || c.RequestTimeoutSeconds > 120 {
			return nil, fmt.Errorf("PLANNER_REQUEST_TIMEOUT_SECONDS must be 1..120")
		}
	}
	if value := get("PLANNER_MAX_CONCURRENCY"); value != "" {
		var err error
		c.MaxConcurrency, err = strconv.Atoi(value)
		if err != nil || c.MaxConcurrency < 1 || c.MaxConcurrency > 128 {
			return nil, fmt.Errorf("PLANNER_MAX_CONCURRENCY must be 1..128")
		}
	}
	switch backend {
	case "llama_cpp":
		if c.BaseURL == "" {
			c.BaseURL = "http://llama:8080/v1"
		}
		if c.Model == "" {
			c.Model = "local-planner"
		}
		c.APIKey = get("PLANNER_API_KEY")
	case "openai":
		if c.BaseURL == "" {
			c.BaseURL = get("OPENAI_BASE_URL")
		}
		if c.BaseURL == "" {
			c.BaseURL = "https://api.openai.com/v1"
		}
		c.APIKey = get("OPENAI_API_KEY")
	default:
		return nil, fmt.Errorf("PLANNER_PROVIDER must be disabled, llama_cpp, or openai")
	}
	return NewHTTPProvider(c)
}

func LocalHost(host string) bool {
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate()
	}
	switch strings.ToLower(host) {
	case "localhost", "llama", "host.docker.internal":
		return true
	}
	return false
}

func NewHTTPProvider(c HTTPConfig) (*HTTPProvider, error) {
	if c.Backend != "llama_cpp" && c.Backend != "openai" {
		return nil, fmt.Errorf("unsupported planner backend")
	}
	if strings.TrimSpace(c.Model) == "" || len(c.Model) > 256 || strings.ContainsAny(c.Model, "\r\n\x00") || strings.HasPrefix(c.Model, "text-embedding-") {
		return nil, fmt.Errorf("PLANNER_MODEL must name a generation model, not an embedding model")
	}
	if c.MaxOutputTokens == 0 {
		c.MaxOutputTokens = 2048
	}
	if c.MaxOutputTokens < 128 || c.MaxOutputTokens > 4096 {
		return nil, fmt.Errorf("PLANNER_MAX_OUTPUT_TOKENS must be 128..4096")
	}
	if c.RequestTimeoutSeconds < 0 || c.RequestTimeoutSeconds > 120 {
		return nil, fmt.Errorf("PLANNER_REQUEST_TIMEOUT_SECONDS must be 1..120 when set")
	}
	if c.MaxConcurrency == 0 {
		c.MaxConcurrency = 2
	}
	if c.MaxConcurrency < 1 || c.MaxConcurrency > 128 {
		return nil, fmt.Errorf("PLANNER_MAX_CONCURRENCY must be 1..128")
	}
	if c.ReasoningEffort != "" {
		if c.Backend != "openai" {
			return nil, fmt.Errorf("PLANNER_REASONING_EFFORT requires the openai planner")
		}
		switch c.ReasoningEffort {
		case "none", "low", "medium", "high", "xhigh":
		default:
			return nil, fmt.Errorf("PLANNER_REASONING_EFFORT must be none, low, medium, high, or xhigh")
		}
	}
	if len(c.APIKey) > 4096 || strings.ContainsAny(c.APIKey, "\r\n\x00") {
		return nil, fmt.Errorf("invalid planner credential")
	}
	if c.Backend == "openai" && c.APIKey == "" {
		return nil, fmt.Errorf("OPENAI_API_KEY is required for the openai planner")
	}
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" || (u.Scheme != "http" && u.Scheme != "https") || strings.TrimRight(u.Path, "/") != "/v1" {
		return nil, fmt.Errorf("planner base URL must be an HTTP(S) origin plus /v1 without credentials, query, or fragment")
	}
	local := LocalHost(u.Hostname())
	if !local && (!c.AllowRemote || u.Scheme != "https") {
		return nil, fmt.Errorf("remote planner requires HTTPS and PLANNER_ALLOW_REMOTE=true")
	}
	if c.Backend == "openai" && !c.AllowRemote {
		return nil, fmt.Errorf("openai planner requires PLANNER_ALLOW_REMOTE=true to acknowledge hosted context transfer")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	if c.Backend == "openai" {
		u.Path += "/responses"
	} else {
		u.Path += "/chat/completions"
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	headerTimeout, requestTimeout := 15*time.Second, 20*time.Second
	if c.RequestTimeoutSeconds != 0 {
		requestTimeout = time.Duration(c.RequestTimeoutSeconds) * time.Second
		// Non-streaming generation may produce no headers until the answer is
		// ready. The overall client/context deadline bounds both headers and body.
		headerTimeout = requestTimeout
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: headerTimeout, MaxResponseHeaderBytes: 16 * 1024, MaxIdleConns: 2, MaxIdleConnsPerHost: 1, IdleConnTimeout: 30 * time.Second, DisableCompression: true}
	// No environment proxy, redirects, or DNS transition from a local name to a
	// public/link-local address. Configured remote endpoints are operator-controlled.
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if !local {
			return dialer.DialContext(ctx, network, address)
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, fmt.Errorf("planner connection failed")
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("planner resolution failed")
		}
		for _, ip := range ips {
			if !ip.IP.IsPrivate() && !ip.IP.IsLoopback() {
				return nil, fmt.Errorf("planner local address policy rejected resolution")
			}
		}
		for _, ip := range ips {
			conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
			if err == nil {
				return conn, nil
			}
		}
		return nil, fmt.Errorf("planner connection failed")
	}
	return &HTTPProvider{config: c, endpoint: u.String(), slots: make(chan struct{}, c.MaxConcurrency), client: &http.Client{Transport: transport, Timeout: requestTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// ProposeStructured shares the bounded transport with isolated query-language
// qualification. Instructions/schema are application-owned, never user SQL or
// execution authority. Callers must validate the returned proposal themselves.
func (p *HTTPProvider) ProposeStructured(ctx context.Context, instructions string, contextJSON []byte, schema map[string]any) ([]byte, error) {
	proposal, _, err := p.ProposeStructuredWithUsage(ctx, instructions, contextJSON, schema)
	return proposal, err
}

// ProposeStructuredWithUsage preserves the bounded structured-output contract
// while exposing only the provider's token counters to metered callers.
func (p *HTTPProvider) ProposeStructuredWithUsage(ctx context.Context, instructions string, contextJSON []byte, schema map[string]any) ([]byte, ProposalUsage, error) {
	return p.ProposeStructuredWithImages(ctx, instructions, contextJSON, schema, nil)
}

// Image contains normalized, policy-authorized image bytes supplied by the host.
type Image struct {
	MIME string
	Data []byte
}

func (p *HTTPProvider) ProposeStructuredWithImages(ctx context.Context, instructions string, contextJSON []byte, schema map[string]any, images []Image) ([]byte, ProposalUsage, error) {
	if len(images) > 4 {
		return nil, ProposalUsage{}, fmt.Errorf("too many model images")
	}
	for _, image := range images {
		if image.MIME != "image/png" || len(image.Data) > 8<<20 {
			return nil, ProposalUsage{}, fmt.Errorf("invalid normalized model image")
		}
	}
	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	case <-ctx.Done():
		return nil, ProposalUsage{}, ctx.Err()
	}
	if len(contextJSON) > MaxContextBytes || !json.Valid(contextJSON) || len(instructions) > MaxContextBytes || schema == nil {
		return nil, ProposalUsage{}, fmt.Errorf("planner context exceeds limit or is invalid")
	}
	budget := BudgetFromContext(ctx)
	effort := p.config.ReasoningEffort
	if budget != nil {
		effort = budget.Effort(effort)
	}
	format := map[string]any{"type": "json_schema", "name": "query_proposal", "strict": true, "schema": schema}
	var body map[string]any
	if p.config.Backend == "openai" {
		body = map[string]any{"model": p.config.Model, "instructions": instructions, "input": []any{map[string]any{"role": "user", "content": string(contextJSON)}}, "text": map[string]any{"format": format}, "max_output_tokens": p.config.MaxOutputTokens, "store": false, "stream": false}
		if effort != "" {
			body["reasoning"] = map[string]any{"effort": effort}
		}
	} else {
		body = map[string]any{"model": p.config.Model, "messages": []any{map[string]any{"role": "system", "content": instructions}, map[string]any{"role": "user", "content": string(contextJSON)}}, "response_format": map[string]any{"type": "json_schema", "schema": schema}, "max_tokens": p.config.MaxOutputTokens, "temperature": 0, "stream": false, "n": 1}
	}
	if len(images) > 0 {
		parts := []any{}
		if p.config.Backend == "openai" {
			parts = append(parts, map[string]any{"type": "input_text", "text": string(contextJSON)})
		} else {
			parts = append(parts, map[string]any{"type": "text", "text": string(contextJSON)})
		}
		for _, image := range images {
			url := "data:" + image.MIME + ";base64," + base64.StdEncoding.EncodeToString(image.Data)
			if p.config.Backend == "openai" {
				parts = append(parts, map[string]any{"type": "input_image", "image_url": url})
			} else {
				parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}})
			}
		}
		if p.config.Backend == "openai" {
			body["input"] = []any{map[string]any{"role": "user", "content": parts}}
		} else {
			body["messages"] = []any{map[string]any{"role": "system", "content": instructions}, map[string]any{"role": "user", "content": parts}}
		}
	}
	requestJSON, err := json.Marshal(body)
	requestLimit := 4 * MaxContextBytes
	if len(images) > 0 {
		requestLimit += len(images) * 12 << 20
	}
	if err != nil || len(requestJSON) > requestLimit {
		return nil, ProposalUsage{}, fmt.Errorf("planner request encoding failed")
	}
	attempts := providerAttempts
	onlyUnavailable := true
	for attempt := 0; attempt < attempts; attempt++ {
		budgetIndex := -1
		if budget != nil {
			cap, index, budgetErr := budget.Reserve(p.config.Model, p.config.MaxOutputTokens)
			if budgetErr != nil {
				return nil, ProposalUsage{}, budgetErr
			}
			budgetIndex = index
			if p.config.Backend == "openai" {
				body["max_output_tokens"] = cap
			} else {
				body["max_tokens"] = cap
			}
			requestJSON, _ = json.Marshal(body)
		}
		raw, retryAfter, retryable, err := p.structuredAttempt(ctx, requestJSON, attempt, budget)
		if budgetIndex >= 0 {
			observeBudget(budget, budgetIndex, p.config.Backend, raw)
		}
		if err == nil {
			var proposal []byte
			proposal, err = ExtractProposal(p.config.Backend, raw)
			if err == nil {
				return proposal, extractUsage(p.config.Backend, raw), nil
			}
			// A provider can return HTTP 200 while reporting that generation
			// stopped before the structured proposal completed (most commonly
			// at its output-token boundary). Treat that as the same transient
			// availability class as a retryable wire response. The retry below
			// replays the identical encoded request; it does not repair, alter or
			// broaden the model's proposed query.
			var classified interface{ RetryableModelError() bool }
			retryable = errors.As(err, &classified) && classified.RetryableModelError()
		}
		if ctx.Err() != nil {
			return nil, ProposalUsage{}, ctx.Err()
		}
		// Two explicit service outages produced no proposal. Allow one
		// final attempt only within an explicit caller budget. The next
		// Reserve still charges both a call and its full output allowance.
		onlyUnavailable = onlyUnavailable && errors.Is(err, errServiceUnavailable)
		if onlyUnavailable && budget != nil && attempt+1 == providerAttempts {
			attempts++
		}
		if !retryable || attempt+1 == attempts {
			return nil, ProposalUsage{}, err
		}
		if retryAfter <= 0 {
			retryAfter = providerRetryDelay
		}
		if retryAfter > providerMaxRetryAfter {
			retryAfter = providerMaxRetryAfter
		}
		timer := time.NewTimer(retryAfter)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil, ProposalUsage{}, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, ProposalUsage{}, ErrTransport
}

func extractUsage(backend string, raw []byte) ProposalUsage {
	if backend == "openai" {
		var response struct {
			Usage struct {
				Input  int64 `json:"input_tokens"`
				Output int64 `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &response) == nil {
			return ProposalUsage{PromptTokens: response.Usage.Input, CompletionTokens: response.Usage.Output}
		}
		return ProposalUsage{}
	}
	var response struct {
		Usage struct {
			Prompt     int64 `json:"prompt_tokens"`
			Completion int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(raw, &response) == nil {
		return ProposalUsage{PromptTokens: response.Usage.Prompt, CompletionTokens: response.Usage.Completion}
	}
	return ProposalUsage{}
}

// ModelDiscoveryStatusError carries only the provider's HTTP status, never its body.
type ModelDiscoveryStatusError struct{ StatusCode int }

func (e *ModelDiscoveryStatusError) Error() string {
	return fmt.Sprintf("model discovery returned unsuccessful status %d", e.StatusCode)
}

// DiscoverConfiguredModel asks the selected provider for its current model
// list and succeeds only when the configured model is actually advertised.
// Provider response bodies and credentials never enter the returned error.
func (p *HTTPProvider) DiscoverConfiguredModel(ctx context.Context) (string, string, error) {
	u, err := url.Parse(p.endpoint)
	if err != nil {
		return "", "", fmt.Errorf("model discovery configuration failed")
	}
	u.Path = strings.TrimSuffix(strings.TrimSuffix(u.Path, "/responses"), "/chat/completions") + "/models"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", "", fmt.Errorf("model discovery request failed")
	}
	request.Header.Set("Accept", "application/json")
	if p.config.APIKey != "" {
		request.Header.Set("Authorization", "Bearer "+p.config.APIKey)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return "", "", fmt.Errorf("model discovery unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", "", &ModelDiscoveryStatusError{StatusCode: response.StatusCode}
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 256*1024+1))
	if err != nil || len(raw) > 256*1024 {
		return "", "", fmt.Errorf("model discovery response exceeded limit")
	}
	var catalog struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &catalog) != nil {
		return "", "", fmt.Errorf("model discovery returned invalid JSON")
	}
	for _, candidate := range catalog.Data {
		if candidate.ID == p.config.Model {
			return p.config.Backend, p.config.Model, nil
		}
	}
	return "", "", fmt.Errorf("configured model is not currently advertised")
}

// On a budgeted default proposal a silent first call must leave room for
// recovery. Split the smaller of the caller and transport windows, including
// backoff. Keep explicit deployment timeouts and single-attempt budgets intact.
func (p *HTTPProvider) structuredAttempt(ctx context.Context, body []byte, attempt int, budget *Budget) ([]byte, time.Duration, bool, error) {
	if attempt != 0 || p.config.RequestTimeoutSeconds != 0 || budget == nil || !budget.CanRepeat(p.config.MaxOutputTokens) {
		return p.requestStructured(ctx, body)
	}
	window := p.client.Timeout
	if deadline, ok := ctx.Deadline(); ok {
		window = min(window, time.Until(deadline))
	}
	if window <= providerRetryDelay {
		return p.requestStructured(ctx, body)
	}
	first, cancel := context.WithTimeout(ctx, (window-providerRetryDelay)/2)
	defer cancel()
	raw, delay, retryable, err := p.requestStructured(first, body)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		return nil, 0, true, ErrTransportTimeout
	}
	return raw, delay, retryable, err
}

// requestStructured performs one bounded wire attempt. ProposeStructured may
// repeat the exact encoded request once for transient transport/status failures;
// it never changes metadata, schema, model settings or execution authority.
func (p *HTTPProvider) requestStructured(ctx context.Context, requestJSON []byte) ([]byte, time.Duration, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(requestJSON))
	if err != nil {
		return nil, 0, false, fmt.Errorf("planner request creation failed")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if p.config.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.config.APIKey)
	}
	resp, err := p.client.Do(req)
	if ctx.Err() != nil {
		if resp != nil {
			resp.Body.Close()
		}
		return nil, 0, false, ctx.Err()
	}
	if err != nil {
		var timed net.Error
		if errors.As(err, &timed) && timed.Timeout() {
			return nil, 0, true, ErrTransportTimeout
		}
		return nil, 0, true, ErrTransport
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// A schema rejection contains only application-owned schema diagnostics;
		// do not echo authentication failures or arbitrary provider response text.
		if resp.StatusCode == http.StatusBadRequest {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4097))
			var failure struct {
				Error struct{ Code, Message string } `json:"error"`
			}
			if len(raw) <= 4096 && json.Unmarshal(raw, &failure) == nil && failure.Error.Code == "invalid_json_schema" {
				message := failure.Error.Message
				if len(message) > 512 {
					message = message[:512]
				}
				return nil, 0, false, fmt.Errorf("planner schema rejected: %s", message)
			}
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			return nil, retryAfter(resp.Header.Get("Retry-After")), true, errServiceUnavailable
		}
		retryable := resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return nil, retryAfter(resp.Header.Get("Retry-After")), retryable, fmt.Errorf("planner returned unsuccessful status %d", resp.StatusCode)
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return nil, 0, false, fmt.Errorf("planner returned non-JSON content")
	}
	if encoding := resp.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
		return nil, 0, false, fmt.Errorf("planner returned unsupported content encoding")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxProviderResponseBytes+1))
	if ctx.Err() != nil {
		return nil, 0, false, ctx.Err()
	}
	if err != nil {
		var timed net.Error
		if errors.As(err, &timed) && timed.Timeout() {
			return nil, 0, true, ErrTransportTimeout
		}
	}
	if err != nil || len(raw) > MaxProviderResponseBytes {
		return nil, 0, err != nil, fmt.Errorf("planner response exceeds limit or cannot be read")
	}
	if !json.Valid(raw) {
		return nil, 0, false, fmt.Errorf("planner returned invalid response JSON")
	}
	limits := jsonprofile.DefaultLimits()
	limits.RecordBytes = MaxProviderResponseBytes
	limits.Fields = 512
	prof, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "transport", CollectionID: "response"}, Slice: "one", Snapshot: "one"}, limits)
	if err = prof.Observe(raw); err != nil {
		return nil, 0, false, fmt.Errorf("planner response exceeded structural safety limits")
	}
	return raw, 0, false, nil
}

func retryAfter(value string) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if delay := time.Until(when); delay > 0 {
			return delay
		}
	}
	return 0
}

func ExtractProposal(backend string, raw []byte) ([]byte, error) {
	text := ""
	refused := false
	if backend == "openai" {
		var response struct {
			Status string `json:"status"`
			Output []struct {
				Type    string `json:"type"`
				Role    string `json:"role"`
				Status  string `json:"status"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"output"`
		}
		if json.Unmarshal(raw, &response) != nil {
			return nil, fmt.Errorf("planner response could not be decoded")
		}
		if response.Status == "incomplete" {
			return nil, incompleteResponseError{message: "planner response was not completed"}
		}
		if response.Status != "completed" {
			return nil, fmt.Errorf("planner response was not completed")
		}
		messages, parts := 0, 0
		for _, item := range response.Output {
			if item.Type == "reasoning" {
				continue
			}
			if item.Type != "message" || item.Role != "assistant" || item.Status != "completed" {
				return nil, fmt.Errorf("unexpected planner output item")
			}
			messages++
			for _, part := range item.Content {
				switch part.Type {
				case "refusal":
					refused = true
				case "output_text":
					parts++
					text = part.Text
				default:
					return nil, fmt.Errorf("unexpected planner content")
				}
			}
		}
		if messages != 1 || (!refused && parts != 1) {
			return nil, fmt.Errorf("planner response requires one assistant proposal")
		}
	} else {
		var response struct {
			Choices []struct {
				Finish  string `json:"finish_reason"`
				Message struct {
					Role    string            `json:"role"`
					Content string            `json:"content"`
					Refusal string            `json:"refusal"`
					Tools   []json.RawMessage `json:"tool_calls"`
				} `json:"message"`
			} `json:"choices"`
		}
		if json.Unmarshal(raw, &response) != nil || len(response.Choices) != 1 {
			return nil, fmt.Errorf("planner response requires one choice")
		}
		choice := response.Choices[0]
		if choice.Finish != "stop" && choice.Message.Role == "assistant" && len(choice.Message.Tools) == 0 {
			return nil, incompleteResponseError{message: "planner response was incomplete"}
		}
		if choice.Finish != "stop" || choice.Message.Role != "assistant" || len(choice.Message.Tools) > 0 {
			return nil, fmt.Errorf("planner response was incomplete or attempted tool use")
		}
		text = choice.Message.Content
		refused = choice.Message.Refusal != ""
	}
	if refused {
		return []byte(`{"status":"abstained","reason":"unsupported_request"}`), nil
	}
	if len(text) == 0 || len(text) > MaxProposalBytes {
		return nil, fmt.Errorf("planner proposal is empty or exceeds limit")
	}
	return []byte(text), nil
}

// Client exposes the existing client for measurement transports and idle cleanup.
func (p *HTTPProvider) Client() *http.Client { return p.client }

// PublicConfig supports measurement of the selected backend/model, never keys.
func (p *HTTPProvider) PublicConfig() HTTPConfig { c := p.config; c.APIKey = ""; return c }
