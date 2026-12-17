package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

func TestLakeQuestionCapacity(t *testing.T)     { runCapacityLanes(t, false) }
func TestLakeQuestionCapacityLive(t *testing.T) { runCapacityLanes(t, true) }

func runCapacityLanes(t *testing.T, live bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	if live && os.Getenv("LAKE_LIVE_MODEL") != "1" {
		t.Skip("explicit model opt-in")
	}
	quota, err := os.ReadFile("/sys/fs/cgroup/cpu.max")
	if err != nil {
		t.Fatal("capacity trial requires measurable cgroup v2 CPU quota", err)
	}
	parts := strings.Fields(string(quota))
	if len(parts) != 2 {
		t.Fatal("invalid CPU quota")
	}
	q, e1 := strconv.Atoi(parts[0])
	period, e2 := strconv.Atoi(parts[1])
	expected, e3 := strconv.Atoi(os.Getenv("LAKE_CAPACITY_CPUS"))
	if e1 != nil || e2 != nil || e3 != nil || (expected != 1 && expected != 2) || q != expected*period || period <= 0 {
		t.Fatal("trial quota must match explicit LAKE_CAPACITY_CPUS=1 or 2")
	}
	race := "false"
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range build.Settings {
			if setting.Key == "-race" {
				race = setting.Value
			}
		}
	} else {
		t.Fatal("capacity trial requires build information")
	}
	t.Logf("capacity_resources cpu_quota=%s gomaxprocs=%d memory_limit=%s race=%s go=%s", strings.TrimSpace(string(quota)), runtime.GOMAXPROCS(0), capacityFile("memory.max"), race, runtime.Version())
	t.Run("literal", func(t *testing.T) { runLakeQuestionWideFields(t, live, "capacity") })
	t.Run("described", func(t *testing.T) { runLakeQuestionWideFields(t, live, "capacity-described") })
}

type capacityCase struct {
	name, question string
	plan           queryspec.Plan
}
type capacityPlanner struct {
	provider                   collectionapi.ModelProvider
	usage                      *sustainedUsage
	opaque                     bool
	cases                      map[string]capacityCase // immutable before the first HTTP request
	trace                      func(string, ...any)
	calls, nanos, active, peak atomic.Int64
}

func (p *capacityPlanner) configure(work []capacityCase, fields map[string]map[string]string) {
	p.cases = map[string]capacityCase{}
	field := func(col, key string) string { return fields[col][`$["`+key+`"]`] }
	for _, c := range work {
		c.plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "parcels", Output: "parcels", Mode: "records", Predicates: []queryspec.Predicate{
			{Side: "parcels", Field: fields["parcels"][`$["zzReadings"][]["sensor"]`], Op: "eq", Value: json.RawMessage(`"alpha"`)},
			{Side: "parcels", Field: fields["parcels"][`$["zzReadings"][]["value"]`], Op: "gt", Value: json.RawMessage(`10`)},
		}}
		if c.name == "multi-join-sum" {
			c.plan.Mode, c.plan.SumField = "sum", field("parcels", "zzCost")
			c.plan.Relations = []string{"route", "team"}
			c.plan.Predicates = append(c.plan.Predicates, queryspec.Predicate{Side: "teams", Field: field("teams", "zzEnabled"), Op: "eq", Value: json.RawMessage(`true`)})
		}
		if c.name == "zero" {
			c.plan.Mode = "count"
			c.plan.Predicates = []queryspec.Predicate{{Side: "parcels", Field: field("parcels", "zzCost"), Op: "eq", Value: json.RawMessage(`999`)}}
		}
		p.cases[c.question] = c
	}
}

func capacityPeak(peak *atomic.Int64, n int64) {
	for old := peak.Load(); n > old; old = peak.Load() {
		if peak.CompareAndSwap(old, n) {
			return
		}
	}
}

func discoverySchemaOffersCollection(schema map[string]any, collection string) bool {
	properties, _ := schema["properties"].(map[string]any)
	decision, _ := properties["decision"].(map[string]any)
	branches, _ := decision["anyOf"].([]any)
	for _, raw := range branches {
		branch, _ := raw.(map[string]any)
		props, _ := branch["properties"].(map[string]any)
		collections, _ := props["collections"].(map[string]any)
		items, _ := collections["items"].(map[string]any)
		switch values := items["enum"].(type) {
		case []string:
			if slices.Contains(values, collection) {
				return true
			}
		case []any:
			for _, value := range values {
				if value == collection {
					return true
				}
			}
		}
	}
	return false
}

func discoverySchemaOffersActionCollection(schema map[string]any, action, collection string) bool {
	properties, _ := schema["properties"].(map[string]any)
	decision, _ := properties["decision"].(map[string]any)
	branches, _ := decision["anyOf"].([]any)
	for _, raw := range branches {
		branch, _ := raw.(map[string]any)
		props, _ := branch["properties"].(map[string]any)
		actionSchema, _ := props["action"].(map[string]any)
		actions, _ := actionSchema["enum"].([]string)
		collectionSchema, _ := props["collection"].(map[string]any)
		collections, _ := collectionSchema["enum"].([]string)
		if slices.Contains(actions, action) && slices.Contains(collections, collection) {
			return true
		}
	}
	return false
}

func questionMetadataHasCollection(meta *collectionapi.QuestionContext, collection string) bool {
	if meta == nil {
		return false
	}
	for _, candidate := range meta.Collections {
		if candidate.Collection == collection {
			return true
		}
	}
	return false
}

// No shared current-question/step variables and no lock around provider I/O.
// Only the scripted path sees fixture plans. Live proposals pass through unchanged.
func (p *capacityPlanner) ProposeStructured(ctx context.Context, instructions string, b []byte, schema map[string]any) ([]byte, error) {
	start := time.Now()
	p.calls.Add(1)
	capacityPeak(&p.peak, p.active.Add(1))
	defer func() { p.active.Add(-1); p.nanos.Add(time.Since(start).Nanoseconds()) }()
	if p.provider != nil {
		out, err := p.provider.ProposeStructured(ctx, instructions, b, schema)
		if p.trace != nil {
			var meta struct{ Version, Question string }
			var result struct {
				Decision struct {
					Action, Status, Collection string
					Collections                []string
					Search                     json.RawMessage
					FieldSearches              json.RawMessage `json:"field_searches"`
					DescriptionSearches        json.RawMessage `json:"description_searches"`
				}
			}
			_ = json.Unmarshal(b, &meta)
			_ = json.Unmarshal(out, &result)
			p.trace("retrieval_proposal question=%q version=%s action=%s status=%s collection=%s collections=%v context_bytes=%d elapsed_ms=%d failed=%t", meta.Question, meta.Version, result.Decision.Action, result.Decision.Status, result.Decision.Collection, result.Decision.Collections, len(b), time.Since(start).Milliseconds(), err != nil)
			p.trace("retrieval_lookups question=%q search=%s fields=%s descriptions=%s", meta.Question, result.Decision.Search, result.Decision.FieldSearches, result.Decision.DescriptionSearches)
		}
		return out, err
	}
	timer := time.NewTimer(1600 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	var meta struct {
		collectionapi.QuestionContext
		QueryMetadata *collectionapi.QuestionContext         `json:"query_metadata"`
		Navigation    *collectionapi.QuestionFieldNavigation `json:"field_navigation"`
		Searches      []collectionapi.DiscoverySearch        `json:"searches"`
		Inspections   []struct {
			Collection string `json:"collection"`
		} `json:"inspections"`
	}
	if err := json.Unmarshal(b, &meta); err != nil {
		return nil, err
	}
	c, ok := p.cases[meta.Question]
	if !ok {
		return nil, fmt.Errorf("unknown synthetic question")
	}
	scope := []string{"parcels"}
	if c.plan.Mode == "sum" {
		scope = []string{"parcels", "routes", "teams"}
	}
	fields := []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: "zzReadings"}}
	notes := []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "measurement"}}
	if c.plan.Mode == "sum" {
		fields = append(fields, collectionapi.QuestionFieldLookup{Collection: "parcels", Text: "zzCost"}, collectionapi.QuestionFieldLookup{Collection: "teams", Text: "zzEnabled"})
		notes = append(notes, collectionapi.QuestionDescriptionLookup{Collection: "parcels", Text: "insured"}, collectionapi.QuestionDescriptionLookup{Collection: "teams", Text: "operational"})
	}
	if c.plan.Mode == "count" {
		fields = []collectionapi.QuestionFieldLookup{{Collection: "parcels", Text: "zzCost"}}
		notes = []collectionapi.QuestionDescriptionLookup{{Collection: "parcels", Text: "insured"}}
	}
	queryReady := meta.Navigation != nil && questionMetadataHasCollection(meta.QueryMetadata, "parcels")
	if c.plan.Mode == "sum" {
		queryReady = queryReady && questionMetadataHasCollection(meta.QueryMetadata, "routes") && questionMetadataHasCollection(meta.QueryMetadata, "teams")
	}
	decision := map[string]any{"status": "query", "plan": c.plan}
	if meta.Version == "collection-discovery-v1" {
		wire, _ := json.Marshal(schema)
		offers := func(action string) bool { return strings.Contains(string(wire), `"`+action+`"`) }
		decision = map[string]any{"action": "select", "collections": scope}
		if len(meta.Searches) == 0 {
			decision = map[string]any{"action": "search", "search": map[string]any{"text": "parcels", "limit": 20}}
			if p.trace != nil {
				// This fixture's question supplies business meaning, not a name.
				decision = map[string]any{"action": "search", "search": map[string]any{"text": "consignment", "limit": 20}}
			}
		} else {
			switch {
			case queryReady:
				decision = map[string]any{"action": "query", "collections": scope, "plan": c.plan}
			case meta.QueryMetadata != nil && !questionMetadataHasCollection(meta.QueryMetadata, "parcels"):
				decision = map[string]any{"action": "resolve", "collection": "parcels"}
			case c.plan.Mode == "sum" && meta.QueryMetadata != nil && !questionMetadataHasCollection(meta.QueryMetadata, "routes"):
				decision = map[string]any{"action": "resolve", "collection": "routes"}
			case c.plan.Mode == "sum" && meta.QueryMetadata != nil && !questionMetadataHasCollection(meta.QueryMetadata, "teams"):
				decision = map[string]any{"action": "resolve", "collection": "teams"}
			case !discoverySchemaOffersCollection(schema, "parcels"):
				decision = map[string]any{"action": "resolve", "collection": "parcels"}
			case discoverySchemaOffersActionCollection(schema, "inspect", "parcels"):
				decision = map[string]any{"action": "inspect", "collection": "parcels"}
			case c.plan.Mode == "sum" && !discoverySchemaOffersCollection(schema, "routes"):
				decision = map[string]any{"action": "resolve", "collection": "routes"}
			case c.plan.Mode == "sum" && discoverySchemaOffersActionCollection(schema, "inspect", "routes"):
				decision = map[string]any{"action": "inspect", "collection": "routes"}
			case c.plan.Mode == "sum" && !discoverySchemaOffersCollection(schema, "teams"):
				decision = map[string]any{"action": "resolve", "collection": "teams"}
			case p.opaque && offers("select_descriptions"):
				decision = map[string]any{"action": "select_descriptions", "collections": scope, "description_searches": notes}
			case !p.opaque && offers("select_fields"):
				decision = map[string]any{"action": "select_fields", "collections": scope, "field_searches": fields}
			}
		}
	} else if p.opaque && meta.DescriptionNavigation != nil && len(meta.DescriptionNavigation.Searches) == 0 {
		decision = map[string]any{"status": "descriptions", "searches": notes}
	} else if meta.Navigation != nil && len(meta.Navigation.Searches) == 0 {
		decision = map[string]any{"status": "fields", "searches": fields}
	}
	return json.Marshal(map[string]any{"version": meta.Version, "decision": decision})
}

type capacityExecutor struct {
	collectionapi.Executor
	trace                      func(string, ...any)
	calls, nanos, active, peak atomic.Int64
}

func (e *capacityExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q collectionapi.Query) (collectionapi.Result, error) {
	start := time.Now()
	e.calls.Add(1)
	capacityPeak(&e.peak, e.active.Add(1))
	defer func() { e.active.Add(-1); e.nanos.Add(time.Since(start).Nanoseconds()) }()
	out, err := e.Executor.Execute(ctx, c, q)
	if e.trace != nil {
		e.trace("retrieval_execution mode=%s collections=%d predicates=%d elapsed_ms=%d failed=%t", q.Plan.Mode, len(q.Collections), len(q.Plan.Predicates), time.Since(start).Milliseconds(), err != nil)
	}
	return out, err
}

func capacityFile(name string) string {
	b, err := os.ReadFile("/sys/fs/cgroup/" + name)
	if err != nil {
		return "unavailable"
	}
	return strings.TrimSpace(string(b))
}
func capacityCPU() map[string]int64 {
	out := map[string]int64{}
	for _, line := range strings.Split(capacityFile("cpu.stat"), "\n") {
		f := strings.Fields(line)
		if len(f) == 2 {
			out[f[0]], _ = strconv.ParseInt(f[1], 10, 64)
		}
	}
	return out
}

// Four simultaneous HTTP clients, two fixed waves. Only this goroutine writes
// the source ledger; replies are graded after the in-progress write is recorded.
// No provider-return barrier and no retries of failed questions.
func runWideCapacity(t *testing.T, h *acceptanceHTTP, p *capacityPlanner, docs map[string]map[string]string, generations map[string]collectionapi.Schema, work []capacityCase) {
	load := newWideSustained(h, docs, generations, p.opaque)
	defer load.ticker.Stop()
	beforeDB, beforeCPU := h.db.Stats(), capacityCPU()
	m := h.measureCatalog
	headers, pages, exact, catalogNS := m.schemas.Load(), m.pages.Load(), m.exact.Load(), m.nanos.Load()
	started := time.Now()
	var latencies []int64
	for wave := 0; wave < 2; wave++ {
		minimum := map[string]int64{}
		for col, g := range generations {
			minimum[col] = g.Generation
		}
		done := make(chan sustainedReply, 4)
		start := make(chan struct{})
		for i, c := range work {
			go func(i int, c capacityCase) {
				<-start
				done <- sustainedRequest(h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: c.question}, Discover: true}, i)
			}(i, c)
		}
		close(start)
		for left := 4; left > 0; {
			select {
			case reply := <-done:
				left--
				c := work[reply.caseIndex]
				var out collectionapi.QuestionResult
				decodeErr := json.Unmarshal(reply.body, &out)
				var failure struct {
					Error string `json:"error"`
				}
				_ = json.Unmarshal(reply.body, &failure)
				t.Logf("capacity_answer wave=%d case=%s status=%d answer=%s reason=%s error=%s attempts=%d elapsed_ms=%d context_bytes=%d", wave, c.name, reply.status, out.Status, out.Reason, failure.Error, out.Attempts, reply.elapsed.Milliseconds(), out.ContextBytes)
				latencies = append(latencies, reply.elapsed.Milliseconds())
				if reply.err != nil || reply.status != 200 || decodeErr != nil || out.Status != "answered" {
					load.unavailable++
					t.Errorf("supported concurrent question unavailable: wave=%d case=%s", wave, c.name)
					continue
				}
				if err := load.grade(c.name, out, minimum); err != nil {
					t.Errorf("wrong concurrent answer: wave=%d case=%s: %v", wave, c.name, err)
					continue
				}
				load.answered++
			case <-load.ticker.C:
				if time.Since(started) > 120*time.Second {
					t.Fatal("finite capacity deadline")
				}
				load.write()
			}
		}
	}
	load.ticker.Stop()
	loadedElapsed := time.Since(started)
	afterDB, afterCPU := h.db.Stats(), capacityCPU()
	cpuDelta := maps.Clone(afterCPU)
	for k, v := range beforeCPU {
		cpuDelta[k] -= v
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	cache, _ := json.Marshal(h.api.QuestionCacheStats())
	cpu, _ := json.Marshal(cpuDelta)
	t.Logf("capacity_summary answered=%d/8 unavailable=%d writes=%d loaded_ms=%d latency_ms=%v model_calls=%d model_ms=%d provider_peak=%d execution_calls=%d execution_ms=%d execution_peak=%d schema_reads=%d field_page_reads=%d exact_field_reads=%d catalog_ms=%d db_wait_count=%d db_wait_ms=%d cache=%s cpu_delta=%s readiness_ms=%v", load.answered, load.unavailable, load.writes, loadedElapsed.Milliseconds(), latencies, p.calls.Load(), p.nanos.Load()/int64(time.Millisecond), p.peak.Load(), h.measureExecution.calls.Load(), h.measureExecution.nanos.Load()/int64(time.Millisecond), h.measureExecution.peak.Load(), m.schemas.Load()-headers, m.pages.Load()-pages, m.exact.Load()-exact, (m.nanos.Load()-catalogNS)/int64(time.Millisecond), afterDB.WaitCount-beforeDB.WaitCount, (afterDB.WaitDuration - beforeDB.WaitDuration).Milliseconds(), cache, cpu, load.readinessMS)
	if load.answered != 8 || load.unavailable != 0 || load.writes < 6 || p.peak.Load() < 2 {
		t.Error("concurrent availability/overlap gate failed")
	}
	for _, c := range work[:2] {
		reply := sustainedRequest(h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: c.question}, Discover: true}, 0)
		var out collectionapi.QuestionResult
		if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil {
			t.Errorf("recovery unavailable: %s status=%d", c.name, reply.status)
			continue
		}
		if err := load.grade(c.name, out, nil); err != nil {
			t.Errorf("recovery %s: %v", c.name, err)
			continue
		}
		assertQuestionReplay(t, h, out)
		t.Logf("capacity_recovery case=%s exact=true replay=true attempts=%d elapsed_ms=%d", c.name, out.Attempts, reply.elapsed.Milliseconds())
	}
	if p.usage != nil {
		p.usage.mu.Lock()
		t.Logf("capacity_usage calls=%d input_tokens=%d output_tokens=%d", p.usage.calls, p.usage.input, p.usage.output)
		p.usage.mu.Unlock()
	}
}
