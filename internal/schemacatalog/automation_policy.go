package schemacatalog

import (
	"context"
	"time"
)

const AutomationPolicyVersion = "automation-policy-v1"

// AutomationPolicy is tenant-owned admission configuration. Authorization is
// still an upper bound: enabling samples here never grants record visibility.
type AutomationPolicy struct {
	Version              string    `json:"version"`
	Revision             int64     `json:"revision"`
	EnrichmentEnabled    bool      `json:"enrichment_enabled"`
	SamplesEnabled       bool      `json:"samples_enabled"`
	EmbeddingsEnabled    bool      `json:"embeddings_enabled"`
	DailyModelCalls      int64     `json:"daily_model_calls"`
	DailyInputTokens     int64     `json:"daily_input_tokens"`
	DailySampleBytes     int64     `json:"daily_sample_bytes"`
	MaxSampleBytesPerJob int64     `json:"max_sample_bytes_per_job"`
	MaxSampleRecords     int       `json:"max_sample_records"`
	UpdatedAt            time.Time `json:"updated_at"`
}

func DefaultAutomationPolicy() AutomationPolicy {
	return AutomationPolicy{
		Version: AutomationPolicyVersion, EnrichmentEnabled: true, SamplesEnabled: true,
		EmbeddingsEnabled: true, DailyModelCalls: 100, DailyInputTokens: 250_000,
		DailySampleBytes: 8 << 20, MaxSampleBytesPerJob: 64 << 10, MaxSampleRecords: 16,
	}
}

func (p AutomationPolicy) Validate() error {
	if p.Version != AutomationPolicyVersion || p.Revision < 0 ||
		p.DailyModelCalls < 0 || p.DailyInputTokens < 0 || p.DailySampleBytes < 0 ||
		p.MaxSampleBytesPerJob < 0 || p.MaxSampleBytesPerJob > 1<<20 ||
		p.MaxSampleRecords < 0 || p.MaxSampleRecords > 64 {
		return ErrSearch
	}
	if !p.EnrichmentEnabled && (p.SamplesEnabled || p.EmbeddingsEnabled) {
		return ErrSearch
	}
	return nil
}

type AutomationPolicyStore interface {
	GetAutomationPolicy(context.Context, string) (AutomationPolicy, error)
	SaveAutomationPolicy(context.Context, string, int64, AutomationPolicy) (AutomationPolicy, error)
}
