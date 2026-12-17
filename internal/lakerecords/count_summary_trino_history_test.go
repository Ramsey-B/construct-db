package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"jsonstorage/internal/execution/trino"
)

// Finite native path: 35 physical cuts, one batch per cut, the actual two-host
// runner, exact seven-statistic oracle and protected historical read after churn.
func TestTrinoSummaryNativeHistory(t *testing.T) {
	if os.Getenv("TRINO_SUMMARY_HISTORY_TEST") != "1" {
		t.Skip("explicit 35-batch native history qualification")
	}
	if os.Getenv("TRINO_SUMMARY_TEST_OBJECTS") == "" {
		t.Fatal("native history gate requires MinIO inventory endpoint")
	}
	testTrinoSummaryPublicationParityMode(t, false, "", true, false, true)
}

func qualifyTrinoHistoryFiles(t *testing.T, ctx context.Context, tablesURL string, published PublishedCountSummaryProjection) {
	t.Helper()
	r := newTrinoPhysicalReclamation(t, ctx, tablesURL, published)
	if r == nil {
		t.Fatal("missing physical metadata-file gate")
	}
	for prefix, objects := range r.protected {
		metadata, parquet := 0, 0
		for key := range objects {
			if strings.HasSuffix(key, ".metadata.json") {
				metadata++
			}
			if strings.HasSuffix(key, ".parquet") {
				parquet++
			}
		}
		if metadata < 1 || metadata > 5 || parquet < 1 {
			t.Fatal("metadata files not natively bounded", prefix, metadata, parquet)
		}
		t.Logf("native_metadata_files prefix=%s metadata_json=%d current_parquet=%d max_previous_versions=4", prefix, metadata, parquet)
	}
}

var errTrinoHistoryReply = errors.New("injected catalog reply loss after native snapshot expiration")

// Observe actual REST history/bytes and lose exactly one post-commit verification
// reply. No fake snapshots, receipt insertion or native metadata edits are used.
type trinoHistoryProbe struct {
	mu              sync.Mutex
	previous        map[string]int
	peak, peakBytes int
	lost            bool
}

func (p *trinoHistoryProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || req.Method != http.MethodGet || resp.StatusCode != http.StatusOK || (!strings.Contains(req.URL.Path, "/tables/tav_") && !strings.Contains(req.URL.Path, "/tables/taf_")) {
		return resp, err
	}
	wire, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(wire))
	var doc struct {
		Metadata struct {
			Snapshots []json.RawMessage `json:"snapshots"`
		} `json:"metadata"`
	}
	if err = json.Unmarshal(wire, &doc); err != nil {
		return resp, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(doc.Metadata.Snapshots)
	p.peak, p.peakBytes = max(p.peak, n), max(p.peakBytes, len(wire))
	previous := p.previous[req.URL.Path]
	p.previous[req.URL.Path] = n
	if !p.lost && previous == trino.SummaryAssemblyHistoryLimit && n == 2 {
		p.lost = true
		resp.Body.Close()
		return nil, errTrinoHistoryReply
	}
	return resp, nil
}

func (p *trinoHistoryProbe) verify(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.lost || p.peak != trino.SummaryAssemblyHistoryLimit || p.peakBytes >= 8<<20 {
		t.Fatal("history probe incomplete/unbounded", p.lost, p.peak, p.peakBytes)
	}
	t.Logf("native_history_observed peak_snapshots=%d peak_metadata_bytes=%d post_trim_reply_loss_recovered=true", p.peak, p.peakBytes)
}
