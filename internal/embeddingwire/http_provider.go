// Package embeddingwire is a bounded transport for metadata text embeddings.
// Callers decide which metadata is eligible; this package has no record/storage
// dependency and never retries or logs credentials/provider bodies.
package embeddingwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/metanav"
	"jsonstorage/internal/modelwire"
)

const (
	MaxBatch         = 64
	MaxInputBytes    = 256 << 10
	MaxResponseBytes = 8 << 20
	MaxDimensions    = 4096
)

var ErrTransport = errors.New("embedding transport failed")

type Input = metanav.ProviderInput
type Vector = metanav.ProviderVector
type Usage = metanav.ProviderUsage
type Result = metanav.ProviderResult

type Config struct {
	Backend        string
	BaseURL        string
	Model          string
	APIKey         string
	AllowRemote    bool
	RequestTimeout time.Duration
}

type Provider struct {
	config   Config
	endpoint string
	client   *http.Client
}

func FromEnv(get func(string) string) (*Provider, error) {
	backend := get("EMBEDDING_PROVIDER")
	if backend == "" || backend == "disabled" {
		return nil, nil
	}
	c := Config{
		Backend: backend, BaseURL: get("EMBEDDING_BASE_URL"),
		Model: get("EMBEDDING_MODEL"), APIKey: get("EMBEDDING_API_KEY"),
	}
	if value := get("EMBEDDING_ALLOW_REMOTE"); value != "" {
		var err error
		c.AllowRemote, err = strconv.ParseBool(value)
		if err != nil {
			return nil, fmt.Errorf("EMBEDDING_ALLOW_REMOTE must be boolean")
		}
	}
	if value := get("EMBEDDING_REQUEST_TIMEOUT_SECONDS"); value != "" {
		seconds, err := strconv.Atoi(value)
		if err != nil || seconds < 1 || seconds > 120 {
			return nil, fmt.Errorf("EMBEDDING_REQUEST_TIMEOUT_SECONDS must be 1..120")
		}
		c.RequestTimeout = time.Duration(seconds) * time.Second
	}
	if c.Backend == "openai" && c.BaseURL == "" {
		c.BaseURL = "https://api.openai.com/v1"
	}
	return New(c)
}

func New(c Config) (*Provider, error) {
	if c.Backend != "openai" && c.Backend != "openai_compatible" {
		return nil, fmt.Errorf("EMBEDDING_PROVIDER must be disabled, openai, or openai_compatible")
	}
	if strings.TrimSpace(c.Model) == "" || len(c.Model) > 256 || strings.ContainsAny(c.Model, "\r\n\x00") {
		return nil, fmt.Errorf("EMBEDDING_MODEL is required and invalid")
	}
	if len(c.APIKey) > 4096 || strings.ContainsAny(c.APIKey, "\r\n\x00") {
		return nil, fmt.Errorf("invalid embedding credential")
	}
	if c.Backend == "openai" && c.APIKey == "" {
		return nil, fmt.Errorf("EMBEDDING_API_KEY is required for openai")
	}
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || (u.Scheme != "http" && u.Scheme != "https") || strings.TrimRight(u.Path, "/") != "/v1" {
		return nil, fmt.Errorf("embedding base URL must be an HTTP(S) origin plus /v1")
	}
	local := modelwire.LocalHost(u.Hostname())
	if !local && (!c.AllowRemote || u.Scheme != "https") {
		return nil, fmt.Errorf("remote embeddings require HTTPS and EMBEDDING_ALLOW_REMOTE=true")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/embeddings"
	timeout := c.RequestTimeout
	if timeout == 0 {
		timeout = 20 * time.Second
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: timeout,
		MaxResponseHeaderBytes: 16 << 10, MaxIdleConns: 2, MaxIdleConnsPerHost: 1,
		IdleConnTimeout: 30 * time.Second, DisableCompression: true,
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if !local {
			return dialer.DialContext(ctx, network, address)
		}
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, ErrTransport
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, ErrTransport
		}
		for _, ip := range ips {
			if !ip.IP.IsPrivate() && !ip.IP.IsLoopback() {
				return nil, ErrTransport
			}
		}
		for _, ip := range ips {
			conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
			if err == nil {
				return conn, nil
			}
		}
		return nil, ErrTransport
	}
	client := &http.Client{
		Transport: transport, Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Provider{config: c, endpoint: u.String(), client: client}, nil
}

func (p *Provider) Embed(ctx context.Context, inputs []Input) (Result, error) {
	var result Result
	if len(inputs) < 1 || len(inputs) > MaxBatch {
		return result, fmt.Errorf("embedding batch must contain 1..%d inputs", MaxBatch)
	}
	texts := make([]string, len(inputs))
	total := 0
	seen := map[string]bool{}
	for i, input := range inputs {
		if input.ID == "" || len(input.ID) > 128 || seen[input.ID] || strings.ContainsRune(input.ID, 0) || strings.TrimSpace(input.Text) == "" {
			return result, errors.New("invalid embedding input")
		}
		seen[input.ID] = true
		total += len(input.Text)
		if total > MaxInputBytes {
			return result, errors.New("embedding input exceeds byte budget")
		}
		texts[i] = input.Text
	}
	body, err := json.Marshal(map[string]any{"model": p.config.Model, "input": texts, "encoding_format": "float"})
	if err != nil || len(body) > MaxInputBytes+(32<<10) {
		return result, errors.New("embedding request encoding failed")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return result, ErrTransport
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if p.config.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.config.APIKey)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return result, ErrTransport
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil || len(raw) > MaxResponseBytes || resp.StatusCode != http.StatusOK {
		return result, ErrTransport
	}
	var decoded struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
		Usage Usage `json:"usage"`
	}
	if json.Unmarshal(raw, &decoded) != nil || len(decoded.Data) != len(inputs) {
		return result, ErrTransport
	}
	out := make([]Vector, len(inputs))
	dimensions := 0
	for _, item := range decoded.Data {
		if item.Index < 0 || item.Index >= len(inputs) || len(item.Embedding) < 1 || len(item.Embedding) > MaxDimensions || out[item.Index].ID != "" {
			return result, ErrTransport
		}
		if dimensions == 0 {
			dimensions = len(item.Embedding)
		} else if dimensions != len(item.Embedding) {
			return result, ErrTransport
		}
		values := make([]float32, len(item.Embedding))
		for j, value := range item.Embedding {
			if math.IsNaN(value) || math.IsInf(value, 0) || value > math.MaxFloat32 || value < -math.MaxFloat32 {
				return result, ErrTransport
			}
			values[j] = float32(value)
		}
		out[item.Index] = Vector{ID: inputs[item.Index].ID, Values: values}
	}
	if decoded.Usage.PromptTokens < 0 || decoded.Usage.TotalTokens < decoded.Usage.PromptTokens {
		return result, ErrTransport
	}
	result.Vectors, result.Usage = out, decoded.Usage
	return result, nil
}

func (p *Provider) Model() string         { return p.config.Model }
func (p *Provider) CloseIdleConnections() { p.client.CloseIdleConnections() }
