package lakerecords

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"time"
)

const (
	queryExecutionTimeout     = 20 * time.Second
	maxQueryDiagnosticTimeout = time.Minute
)

// QueryDiagnosticOptions is an explicit qualification hook. It is not wired to
// collection-host configuration or request input: ordinary product execution
// always retains queryExecutionTimeout. The profile contains physical operators
// and resource counters for the exact guarded statement that produced the result.
type QueryDiagnosticOptions struct {
	Timeout     time.Duration
	ProfilePath string
}

type queryDiagnosticKey struct{}

// WithQueryDiagnostic permits one trusted in-process qualification caller to let
// the guarded statement finish and emit a DuckDB JSON profile. It deliberately
// rejects relative paths and unbounded deadlines. Callers must not treat a result
// beyond the normal product deadline as a product pass.
func WithQueryDiagnostic(ctx context.Context, options QueryDiagnosticOptions) (context.Context, error) {
	if ctx == nil || options.Timeout <= queryExecutionTimeout || options.Timeout > maxQueryDiagnosticTimeout {
		return nil, errors.New("invalid lake query diagnostic timeout")
	}
	if options.ProfilePath == "" || len(options.ProfilePath) > 4096 || strings.IndexByte(options.ProfilePath, 0) >= 0 || !filepath.IsAbs(options.ProfilePath) || filepath.Clean(options.ProfilePath) != options.ProfilePath {
		return nil, errors.New("invalid lake query diagnostic profile path")
	}
	return context.WithValue(ctx, queryDiagnosticKey{}, options), nil
}

func queryDiagnostic(ctx context.Context) (QueryDiagnosticOptions, bool) {
	options, ok := ctx.Value(queryDiagnosticKey{}).(QueryDiagnosticOptions)
	return options, ok
}
