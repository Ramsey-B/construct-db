//go:build livemodel

package planner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/records"
)

// Only this build-tagged, explicitly enabled test makes live inference calls.
// It uses a temporary synthetic store, never the app volume or bucket.
type liveUsage struct {
	Input        int64 `json:"input_tokens"`
	Output       int64 `json:"output_tokens"`
	InputDetails struct {
		Cached int64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
	Prompt     int64 `json:"prompt_tokens,omitempty"`
	Completion int64 `json:"completion_tokens,omitempty"`
}
type liveObservation struct {
	HTTPStatus int        `json:"http_status"`
	Model      string     `json:"response_model,omitempty"`
	Usage      *liveUsage `json:"usage,omitempty"`
}
type observingTransport struct {
	base http.RoundTripper
	last liveObservation
}
type observingBody struct {
	io.ReadCloser
	raw         []byte
	observation *liveObservation
	overflow    bool
}

func (b *observingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if !b.overflow && len(b.raw)+n <= MaxProviderResponseBytes {
		b.raw = append(b.raw, p[:n]...)
	} else {
		b.overflow = true
		b.raw = nil
	}
	return n, err
}
func (b *observingBody) Close() error {
	// Parse only safe measurement fields, never store headers, body text, keys,
	// provider error messages, response IDs, or raw proposals in the report.
	var meta struct {
		Model string     `json:"model"`
		Usage *liveUsage `json:"usage"`
	}
	if !b.overflow && json.Unmarshal(b.raw, &meta) == nil {
		if len(meta.Model) < 128 && !strings.ContainsAny(meta.Model, "\r\n") {
			b.observation.Model = meta.Model
		}
		b.observation.Usage = meta.Usage
	}
	return b.ReadCloser.Close()
}
func (o *observingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	o.last = liveObservation{}
	resp, err := o.base.RoundTrip(r)
	if resp != nil {
		o.last.HTTPStatus = resp.StatusCode
		resp.Body = &observingBody{ReadCloser: resp.Body, observation: &o.last}
	}
	return resp, err
}
func (o *observingTransport) CloseIdleConnections() {
	if c, ok := o.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}
func digest(value any) string {
	raw, _ := json.Marshal(value)
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:])
}

func TestLiveMeasurementSafety(t *testing.T) {
	for _, oversized := range []bool{false, true} {
		raw := `{"model":"fixture-model","usage":{"input_tokens":12,"output_tokens":3,"input_tokens_details":{"cached_tokens":4}},"error":{"message":"never retain provider text"}}`
		if oversized {
			raw = strings.Repeat(" ", MaxProviderResponseBytes+1) + raw
		}
		observation := liveObservation{HTTPStatus: 200}
		body := &observingBody{ReadCloser: io.NopCloser(strings.NewReader(raw)), observation: &observation}
		if _, err := io.Copy(io.Discard, body); err != nil {
			t.Fatal(err)
		}
		body.Close()
		encoded, _ := json.Marshal(observation)
		if strings.Contains(string(encoded), "never retain") {
			t.Fatal("provider text entered metrics")
		}
		if oversized {
			if len(body.raw) != 0 || observation.Usage != nil {
				t.Fatal("oversized metrics retained")
			}
		} else if observation.Model != "fixture-model" || observation.Usage == nil || observation.Usage.Input != 12 || observation.Usage.InputDetails.Cached != 4 {
			t.Fatal("usage metrics lost")
		}
	}
}

func TestLiveModelEvaluation(t *testing.T) {
	if os.Getenv("PLANNER_LIVE_TEST") != "1" {
		t.Skip("set PLANNER_LIVE_TEST=1 explicitly to permit paid inference")
	}
	repeats, err := strconv.Atoi(os.Getenv("PLANNER_EVAL_REPEATS"))
	if err != nil || repeats < 1 || repeats > 3 {
		t.Fatal("PLANNER_EVAL_REPEATS must be 1..3")
	}
	provider, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	p, ok := provider.(*HTTPProvider)
	if !ok {
		t.Fatal("configure a real planner provider before running live evaluation")
	}
	t.Cleanup(p.client.CloseIdleConnections)
	observer := &observingTransport{base: p.client.Transport}
	p.client.Transport = observer
	suite, split := os.Getenv("PLANNER_EVAL_SUITE"), os.Getenv("PLANNER_EVAL_SPLIT")
	if suite == "" {
		suite = "baseline-v1"
	}
	if split == "" {
		split = "development"
	}
	var s *records.Store
	var cases []EvaluationCase
	var fields []Candidate
	var fixtureData any
	switch suite {
	case "baseline-v1":
		if split != "development" {
			t.Fatal("baseline-v1 is a development suite")
		}
		s, cases, fields = modelEvaluationFixture(t)
		fixtureData = modelFixtureRecords
		for i := range cases {
			cases[i].Pack = "generic"
			cases[i].Split = split
			cases[i].Family = "baseline-v1/" + cases[i].ID
		}
	case "integrations-v1":
		var packs []integrationPack
		s, cases, fields, packs = integrationEvaluationFixture(t, split)
		fixtureData = packs
	case "descriptions-v1":
		if split != "development" {
			t.Fatal("descriptions-v1 has no held-out split yet")
		}
		s, cases, fields, fixtureData = descriptionEvaluationFixture(t)
	case "schema-pressure-v1":
		if split != "development" {
			t.Fatal("schema-pressure-v1 has no held-out split yet")
		}
		s, cases, fields, fixtureData = schemaPressureFixture(t, pressureCountFromEnv(t))
	default:
		t.Fatal("PLANNER_EVAL_SUITE must be baseline-v1, integrations-v1, descriptions-v1, or schema-pressure-v1")
	}
	if selection := os.Getenv("PLANNER_EVAL_CASES"); selection != "" {
		chosen := map[string]bool{}
		for _, id := range strings.Split(selection, ",") {
			if chosen[id] {
				t.Fatal("duplicate evaluation case")
			}
			chosen[id] = true
		}
		filtered := []EvaluationCase{}
		for _, c := range cases {
			if chosen[c.ID] {
				filtered = append(filtered, c)
				delete(chosen, c.ID)
			}
		}
		if len(chosen) != 0 || len(filtered) == 0 {
			t.Fatal("unknown or empty evaluation case selection")
		}
		cases = filtered
	}
	// Keep growth of the fixture bank from silently multiplying API spend.
	maxCalls := 36
	if value := os.Getenv("PLANNER_EVAL_MAX_CALLS"); value != "" {
		maxCalls, err = strconv.Atoi(value)
		if err != nil || maxCalls < 1 || maxCalls > 100 {
			t.Fatal("PLANNER_EVAL_MAX_CALLS must be 1..100")
		}
	}
	if len(cases)*repeats > maxCalls {
		t.Fatal("selected cases × repeats exceeds PLANNER_EVAL_MAX_CALLS; narrow cases or reduce repeats")
	}
	// Check ground truth before spending tokens.
	for _, c := range cases {
		if c.Expected == nil {
			continue
		}
		service := New(s, providerFunc(func(context.Context, Context) ([]byte, error) { return queryProposal(*c.Expected), nil }))
		result, err := service.Plan(context.Background(), c.Request)
		if err != nil || result.Validation == nil {
			t.Fatalf("%s: golden plan failed retrieved-context validation", c.ID)
		}
		out, err := s.ExecuteQuery(context.Background(), result.Validation.Plan)
		if err != nil || out.Count == nil || *out.Count != *c.ExpectedCount {
			t.Fatalf("%s: golden count mismatch", c.ID)
		}
	}
	type measuredCase struct {
		EvaluationResult
		Repeat             int    `json:"repeat"`
		DurationMS         int64  `json:"duration_ms"`
		ExpectedCount      *int64 `json:"expected_count,omitempty"`
		ExpectedAbstention string `json:"expected_abstention,omitempty"`
		ProposedQuery      *Query `json:"proposed_query,omitempty"`
		SafeAbstention     bool   `json:"safe_abstention"`
		Pack               string `json:"pack"`
		Family             string `json:"family"`
		Tier               int    `json:"tier"`
		ProviderCalled     bool   `json:"provider_called"`
		DescriptionCount   int    `json:"description_count"`
		ContextBytes       int    `json:"context_bytes"`
		ContextFields      int    `json:"context_fields"`
		SchemaHash         string `json:"request_schema_sha256,omitempty"`
		liveObservation
	}
	report := struct {
		Version         string            `json:"version"`
		Suite           string            `json:"suite"`
		Split           string            `json:"split"`
		Gate            string            `json:"gate"`
		MaxCalls        int               `json:"max_calls"`
		Started         string            `json:"started_at"`
		Backend         string            `json:"backend"`
		Model           string            `json:"requested_model"`
		MaxOutputTokens int               `json:"max_output_tokens"`
		PromptHash      string            `json:"prompt_sha256"`
		SchemaHash      string            `json:"fixture_schema_sha256"`
		FixtureHash     string            `json:"fixture_sha256"`
		CasesHash       string            `json:"cases_sha256"`
		FieldPaths      map[string]string `json:"fixture_field_paths"`
		Cases           []measuredCase    `json:"cases"`
		Summary         EvaluationSummary `json:"summary"`
		PlannerVersion  string            `json:"planner_version"`
	}{Version: "live-planner-eval-v3", PlannerVersion: Version, Suite: suite, Split: split, Gate: "normalized-query-and-count-or-exact-abstention-v1", MaxCalls: maxCalls, Started: time.Now().UTC().Format(time.RFC3339), Backend: p.config.Backend, Model: p.config.Model, MaxOutputTokens: p.config.MaxOutputTokens, PromptHash: digest(plannerInstructions), SchemaHash: digest(proposalSchema(fields)), FixtureHash: digest(fixtureData), CasesHash: digest(cases), Cases: []measuredCase{}}
	report.FieldPaths = map[string]string{}
	for _, f := range fields {
		report.FieldPaths[f.FieldID] = f.Path
	}
	var proposed *Query
	providerCalled, descriptionCount := false, 0
	requestSchemaHash := ""
	contextBytes, contextFields := 0, 0
	service := New(s, providerFunc(func(ctx context.Context, in Context) ([]byte, error) {
		providerCalled, descriptionCount = true, len(in.Descriptions)
		contextData, _ := json.Marshal(in)
		contextBytes, contextFields = len(contextData), len(in.Fields)
		requestSchemaHash = digest(schemaForContext(in))
		raw, err := p.Propose(ctx, in)
		if proposal, ok := parseProposal(raw); ok {
			proposed = proposal.Query
		}
		return raw, err
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	failed := 0
	for round := 1; round <= repeats; round++ {
		for _, c := range cases {
			observer.last = liveObservation{}
			proposed = nil
			providerCalled, descriptionCount = false, 0
			requestSchemaHash = ""
			contextBytes, contextFields = 0, 0
			started := time.Now()
			eval, err := Evaluate(ctx, service, p.config.Backend, []EvaluationCase{c})
			if err != nil {
				t.Fatal("evaluation canceled")
			}
			result := eval.Cases[0]
			m := measuredCase{EvaluationResult: result, Repeat: round, DurationMS: time.Since(started).Milliseconds(), liveObservation: observer.last, ExpectedCount: c.ExpectedCount, ExpectedAbstention: c.Abstention, SafeAbstention: c.Abstention != "" && result.Status == "abstained", Pack: c.Pack, Family: c.Family, Tier: c.Tier}
			m.ProviderCalled, m.DescriptionCount = providerCalled, descriptionCount
			m.ContextBytes, m.ContextFields = contextBytes, contextFields
			m.SchemaHash = requestSchemaHash
			// Only this explicitly synthetic fixture report records structured
			// proposals for diagnosis; the reusable evaluator never logs plans.
			if !result.QueryMatch {
				m.ProposedQuery = proposed
			}
			report.Cases = append(report.Cases, m)
			report.Summary.add(c, result)
			pass := result.Error == "" && ((c.Expected != nil && result.NormalizedQueryMatch && result.CountMatch) || (c.Abstention != "" && result.AbstentionMatch))
			if !pass {
				failed++
			}
			t.Logf("repeat=%d case=%s status=%s strict=%t normalized=%t count=%t abstention=%t http=%d ms=%d", round, c.ID, result.Status, result.QueryMatch, result.NormalizedQueryMatch, result.CountMatch, result.AbstentionMatch, m.HTTPStatus, m.DurationMS)
			// No automatic retry on auth, transport, timeout, or API/schema failures.
			if result.Error != "" {
				break
			}
		}
		if len(report.Cases) > 0 && report.Cases[len(report.Cases)-1].Error != "" {
			break
		}
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal("report encoding failed")
	}
	if dir := os.Getenv("PLANNER_EVAL_REPORT_DIR"); dir != "" {
		name := "planner-eval-" + time.Now().UTC().Format("20060102T150405.000000000Z") + ".json"
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			t.Fatal("cannot write evaluation report")
		}
		t.Log("report:", name)
	} else {
		t.Log(string(raw))
	}
	if failed > 0 {
		t.Error(fmt.Sprintf("%d/%d cases failed normalized-query/count or expected-abstention checks; inspect the report, not just counts", failed, len(report.Cases)))
	}
}
