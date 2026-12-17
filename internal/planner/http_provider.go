package planner

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"jsonstorage/internal/modelwire"
)

const MaxProviderResponseBytes = modelwire.MaxProviderResponseBytes

type HTTPConfig = modelwire.HTTPConfig

// Storage-specific context/validation stays here; wire behavior is shared.
type HTTPProvider struct {
	wire   *modelwire.HTTPProvider
	config HTTPConfig
	client *http.Client
}

func FromEnv(get func(string) string) (Provider, error) {
	wire, err := modelwire.FromEnv(get)
	if err != nil || wire == nil {
		return nil, err
	}
	return &HTTPProvider{wire: wire, config: wire.PublicConfig(), client: wire.Client()}, nil
}
func NewHTTPProvider(c HTTPConfig) (*HTTPProvider, error) {
	wire, err := modelwire.NewHTTPProvider(c)
	if err != nil {
		return nil, err
	}
	return &HTTPProvider{wire: wire, config: c, client: wire.Client()}, nil
}
func localHost(host string) bool { return modelwire.LocalHost(host) }
func extractProposal(backend string, raw []byte) ([]byte, error) {
	return modelwire.ExtractProposal(backend, raw)
}
func (p *HTTPProvider) Propose(ctx context.Context, in Context) ([]byte, error) {
	body, err := json.Marshal(in)
	if err != nil || len(body) > MaxContextBytes || len(in.Fields) > MaxCandidates {
		return nil, fmt.Errorf("planner context exceeds limit")
	}
	return p.ProposeStructured(ctx, plannerInstructions, body, schemaForContext(in))
}
func (p *HTTPProvider) ProposeStructured(ctx context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
	if p.wire == nil {
		return nil, fmt.Errorf("planner transport is not configured")
	}
	return p.wire.ProposeStructured(ctx, instructions, body, schema)
}
