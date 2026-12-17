package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
)

// Reuse the qualified wide fixture and questions; this is a concurrency
// regression, not fresh-domain model accuracy evidence. Each lane runs alone so
// publisher/profile lag is distinguishable from multi-reader resource contention.
func TestLakeQuestionDiscoverySustained(t *testing.T) {
	t.Run("literal", func(t *testing.T) { runLakeQuestionWideFields(t, false, "sustained") })
	t.Run("described", func(t *testing.T) { runLakeQuestionWideFields(t, false, "sustained-described") })
}
func TestLakeQuestionDiscoverySustainedLive(t *testing.T) {
	t.Run("literal", func(t *testing.T) { runLakeQuestionWideFields(t, true, "sustained") })
	t.Run("described", func(t *testing.T) { runLakeQuestionWideFields(t, true, "sustained-described") })
}

// Counts real catalog-port reads (not a SQL statement count). The wrapper keeps
// exact lookup capability; instrumenting must not change planner behavior.
type measuredQuestionCatalog struct {
	collectionapi.Catalog
	schemas, pages, exact, nanos atomic.Int64
	observe                      func(jsonprofile.Collection, collectionapi.Schema)
}

func (m *measuredQuestionCatalog) FieldsAnyText(ctx context.Context, c jsonprofile.Collection, generation int64, terms []string, limit int) (collectionapi.FieldPage, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.pages.Add(1)
	return m.Catalog.(collectionapi.FieldTermLookup).FieldsAnyText(ctx, c, generation, terms, limit)
}

func (m *measuredQuestionCatalog) PublishedSchema(ctx context.Context, c jsonprofile.Collection) (collectionapi.Schema, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.schemas.Add(1)
	g, err := m.Catalog.(collectionapi.PublishedCatalog).PublishedSchema(ctx, c)
	if err == nil && m.observe != nil {
		m.observe(c, g)
	}
	return g, err
}

func (m *measuredQuestionCatalog) Schema(ctx context.Context, c jsonprofile.Collection, a []collectionapi.After) (collectionapi.Schema, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.schemas.Add(1)
	g, err := m.Catalog.Schema(ctx, c, a)
	if err == nil && m.observe != nil {
		m.observe(c, g)
	}
	return g, err
}
func (m *measuredQuestionCatalog) Fields(ctx context.Context, c jsonprofile.Collection, q collectionapi.FieldSearch) (collectionapi.FieldPage, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.pages.Add(1)
	return m.Catalog.Fields(ctx, c, q)
}
func (m *measuredQuestionCatalog) FieldByID(ctx context.Context, c jsonprofile.Collection, g int64, id string) (collectionapi.FieldPage, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.exact.Add(1)
	return m.Catalog.(collectionapi.FieldLookup).FieldByID(ctx, c, g, id)
}

func (m *measuredQuestionCatalog) FieldsByID(ctx context.Context, c jsonprofile.Collection, g int64, ids []string) (collectionapi.FieldPage, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.exact.Add(1)
	return m.Catalog.(collectionapi.FieldIDLookup).FieldsByID(ctx, c, g, ids)
}

func (m *measuredQuestionCatalog) CurrentFieldsByID(ctx context.Context, c jsonprofile.Collection, ids []string) (collectionapi.FieldPage, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.exact.Add(1)
	return m.Catalog.(collectionapi.CurrentFieldIDLookup).CurrentFieldsByID(ctx, c, ids)
}

func (m *measuredQuestionCatalog) CurrentSchemaFields(ctx context.Context, c jsonprofile.Collection, limit int) (collectionapi.Schema, collectionapi.FieldPage, error) {
	start := time.Now()
	defer func() { m.nanos.Add(time.Since(start).Nanoseconds()) }()
	m.schemas.Add(1)
	m.pages.Add(1)
	g, page, err := m.Catalog.(collectionapi.CurrentSchemaFieldLookup).CurrentSchemaFields(ctx, c, limit)
	if err == nil && m.observe != nil {
		m.observe(c, g)
	}
	return g, page, err
}

type wideSource struct {
	generation int64
	docs       map[string]string
}
type wideSustained struct {
	h                             *acceptanceHTTP
	docs                          map[string]map[string]string
	generations                   map[string]collectionapi.Schema
	ledger                        map[string]map[string]wideSource
	opaque                        bool
	writes, answered, unavailable int
	ticker                        *time.Ticker
	started                       time.Time
	readinessMS                   []int64
}

func newWideSustained(h *acceptanceHTTP, docs map[string]map[string]string, generations map[string]collectionapi.Schema, opaque bool) *wideSustained {
	s := &wideSustained{h: h, docs: docs, generations: generations, opaque: opaque, ledger: map[string]map[string]wideSource{}, started: time.Now(), ticker: time.NewTicker(time.Second)}
	for col := range docs {
		s.remember(col)
	}
	return s
}
func (s *wideSustained) remember(col string) {
	if s.ledger[col] == nil {
		s.ledger[col] = map[string]wideSource{}
	}
	g := s.generations[col]
	s.ledger[col][g.Source] = wideSource{g.Generation, maps.Clone(s.docs[col])}
}
func (s *wideSustained) write() {
	start := time.Now()
	col, id := []string{"parcels", "routes", "teams"}[s.writes%3], []string{"p1", "r1", "t1"}[s.writes%3]
	epoch := s.writes/3 + 1
	var d map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s.docs[col][id]), &d); err != nil {
		s.h.t.Fatal(err)
	}
	key := func(k string) string {
		if s.opaque {
			return strings.NewReplacer("zzCost", "p9", "zzReadings", "z7", "zzEnabled", "e2").Replace(k)
		}
		return k
	}
	switch col {
	case "parcels":
		d[key("zzCost")] = json.RawMessage(fmt.Sprintf("%d", int64(9007199254740993)+int64(epoch)))
		array := fmt.Sprintf(`[{"sensor":"alpha","value":%d}]`, 5+20*(epoch%2))
		if s.opaque {
			array = strings.NewReplacer("sensor", "k", "value", "v").Replace(array)
		}
		d[key("zzReadings")] = json.RawMessage(array)
	case "routes":
		team := "t"
		if epoch%2 == 1 {
			team = "off"
		}
		d["zzTeam"], _ = json.Marshal(team)
	case "teams":
		d[key("zzEnabled")] = json.RawMessage(fmt.Sprintf("%t", epoch%2 == 0))
	}
	b, err := json.Marshal(d)
	if err != nil {
		s.h.t.Fatal(err)
	}
	raw := " " + string(b) + "\n"
	m := s.h.write("primary", col, id, raw, false)
	g := s.h.ready("primary", col, []collectionapi.After{{RecordID: id, OperationID: m.op}})
	s.docs[col][id], s.generations[col] = raw, g
	s.remember(col)
	s.writes++
	s.readinessMS = append(s.readinessMS, time.Since(start).Milliseconds())
	s.h.t.Logf("independent_write n=%d collection=%s generation=%d readiness_ms=%d", s.writes, col, g.Generation, time.Since(start).Milliseconds())
}

func (s *wideSustained) request(question string) (sustainedReply, map[string]int64) {
	minimum := map[string]int64{}
	for col, g := range s.generations {
		minimum[col] = g.Generation
	}
	done := make(chan sustainedReply, 1)
	go func() {
		done <- sustainedRequest(s.h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: question}, Discover: true}, 0)
	}()
	for {
		select {
		case reply := <-done:
			return reply, minimum
		case <-s.ticker.C:
			if time.Since(s.started) > 180*time.Second {
				s.h.t.Fatal("finite sustained workload deadline")
			}
			s.write()
		}
	}
}

// Expected membership and sums are evaluated directly from the raw source
// ledger, independently of the proposed plan and production query implementation.
func wideOracle(states map[string]map[string]string, name string, opaque bool) (map[string]string, int64, *string, error) {
	matched := map[string]string{}
	total := new(big.Int)
	decode := func(raw string, dst any) error {
		if opaque {
			raw = strings.NewReplacer(`"z7":`, `"zzReadings":`, `"k":`, `"sensor":`, `"v":`, `"value":`, `"p9":`, `"zzCost":`, `"e2":`, `"zzEnabled":`).Replace(raw)
		}
		return json.Unmarshal([]byte(raw), dst)
	}
	for id, raw := range states["parcels"] {
		var p struct {
			ZzAccount, ZzRoute string
			ZzCost             json.Number
			ZzReadings         []struct {
				Sensor string
				Value  int
			}
		}
		if err := decode(raw, &p); err != nil {
			return nil, 0, nil, err
		}
		match := false
		for _, entry := range p.ZzReadings {
			match = match || entry.Sensor == "alpha" && entry.Value > 10
		}
		if name == "zero" {
			match = p.ZzCost.String() == "999"
		}
		if name == "multi-join-sum" && match {
			match = false
			for _, rr := range states["routes"] {
				var r struct{ ZzAccount, ZzRoute, ZzTeam string }
				if err := decode(rr, &r); err != nil {
					return nil, 0, nil, err
				}
				if r.ZzAccount != p.ZzAccount || r.ZzRoute != p.ZzRoute {
					continue
				}
				for _, tr := range states["teams"] {
					var team struct {
						ZzID      string
						ZzEnabled bool
					}
					if err := decode(tr, &team); err != nil {
						return nil, 0, nil, err
					}
					match = match || team.ZzID == r.ZzTeam && team.ZzEnabled
				}
			}
		}
		if match {
			matched[id] = raw
			if name == "multi-join-sum" {
				n, ok := new(big.Int).SetString(p.ZzCost.String(), 10)
				if !ok {
					return nil, 0, nil, fmt.Errorf("noninteger fixture cost")
				}
				total.Add(total, n)
			}
		}
	}
	var sum *string
	if name == "multi-join-sum" && len(matched) > 0 {
		value := total.String()
		sum = &value
	}
	return matched, int64(len(matched)), sum, nil
}
func (s *wideSustained) grade(name string, out collectionapi.QuestionResult, minimum map[string]int64) error {
	if out.Status != "answered" || out.Result == nil || !out.Result.Complete || out.Plan == nil || len(out.ExecutedQueries) != 1 || !reflect.DeepEqual(*out.Plan, out.ExecutedQueries[0].Plan) {
		return fmt.Errorf("missing exact answer/executed plan")
	}
	wantMode := "records"
	if name == "multi-join-sum" {
		wantMode = "sum"
	}
	if name == "zero" {
		wantMode = "count"
	}
	if out.Plan.Mode != wantMode {
		return fmt.Errorf("wrong result mode")
	}
	states := map[string]map[string]string{}
	bindings := map[string]int64{}
	for _, v := range out.ExecutedQueries[0].Collections {
		if bindings[v.Collection] != 0 {
			return fmt.Errorf("duplicate executed binding")
		}
		bindings[v.Collection] = v.Generation
	}
	for _, v := range out.Result.Collections {
		record, ok := s.ledger[v.Collection][v.Source]
		if !ok || record.generation != v.Generation || bindings[v.Collection] != v.Generation || v.Generation < minimum[v.Collection] || states[v.Collection] != nil {
			return fmt.Errorf("unknown/stale/duplicate source binding")
		}
		states[v.Collection] = record.docs
	}
	wantScope := 1
	if name == "multi-join-sum" {
		wantScope = 3
	}
	if len(states) != wantScope || len(bindings) != wantScope || states["parcels"] == nil || wantScope == 3 && (states["routes"] == nil || states["teams"] == nil) {
		return fmt.Errorf("wrong source scope")
	}
	want, count, sum, err := wideOracle(states, name, s.opaque)
	if err != nil {
		return err
	}
	if out.Result.Count != count || !reflect.DeepEqual(out.Result.Sum, sum) {
		return fmt.Errorf("count/sum differs from raw source oracle")
	}
	if name == "array" || name == "discovered-array" {
		actual := map[string]string{}
		for _, r := range out.Result.Records {
			actual[r.ID] = r.Raw
		}
		if len(actual) != len(out.Result.Records) || !reflect.DeepEqual(actual, want) {
			return fmt.Errorf("exact raw oracle mismatch")
		}
	}
	if out.FieldNavigation == nil || out.FieldNavigation.Exhaustive || out.Attempts > 7 {
		return fmt.Errorf("missing bounded field navigation")
	}
	if s.opaque {
		described := 0
		for _, page := range out.FieldNavigation.Searches {
			if page.DescriptionID != "" {
				described++
			}
		}
		if described == 0 || out.DescriptionNavigation == nil || len(out.DescriptionNavigation.Searches) == 0 {
			return fmt.Errorf("description fallback not exercised")
		}
	}
	return nil
}

func TestWideSustainedOracle(t *testing.T) {
	states := map[string]map[string]string{
		"parcels": {
			"match":         `{"zzAccount":"A","zzRoute":"r","zzCost":9007199254740993,"zzReadings":[{"sensor":"alpha","value":20}]}`,
			"split":         `{"zzAccount":"A","zzRoute":"r","zzCost":100,"zzReadings":[{"sensor":"alpha","value":5},{"sensor":"beta","value":20}]}`,
			"wrong-account": `{"zzAccount":"B","zzRoute":"r","zzCost":7,"zzReadings":[{"sensor":"alpha","value":30}]}`,
		},
		"routes": {"a": `{"zzAccount":"A","zzRoute":"r","zzTeam":"t"}`, "duplicate": `{"zzAccount":"A","zzRoute":"r","zzTeam":"t"}`},
		"teams":  {"t": `{"zzID":"t","zzEnabled":true}`},
	}
	for _, opaque := range []bool{false, true} {
		if opaque {
			for _, docs := range states {
				for id, raw := range docs {
					docs[id] = strings.NewReplacer("zzReadings", "z7", "sensor", "k", "value", "v", "zzCost", "p9", "zzEnabled", "e2").Replace(raw)
				}
			}
		}
		got, count, sum, err := wideOracle(states, "array", opaque)
		if err != nil || count != 2 || sum != nil || got["match"] != states["parcels"]["match"] || got["wrong-account"] == "" || got["split"] != "" {
			t.Fatal("array/raw oracle", err)
		}
		_, count, sum, err = wideOracle(states, "multi-join-sum", opaque)
		if err != nil || count != 1 || sum == nil || *sum != "9007199254740993" {
			t.Fatal("compound, fanout, exact integer oracle", err)
		}
		_, count, sum, err = wideOracle(states, "zero", opaque)
		if err != nil || count != 0 || sum != nil {
			t.Fatal("zero oracle", err)
		}
	}
	states["teams"]["t"] = `{"zzID":"t","e2":false}`
	_, count, sum, err := wideOracle(states, "multi-join-sum", true)
	if err != nil || count != 0 || sum != nil {
		t.Fatal("empty sum must be null", err)
	}
}

// Publish while automatic profiling is deliberately stopped. Publication still
// uses the real admission worker; no catalog/source guard or fixture row is forged.
func (s *wideSustained) profileLag(question string, modelCalls func() int) {
	t := s.h.t
	s.h.stop()
	s.h.stop = nil
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s.docs["parcels"]["p1"]), &doc); err != nil {
		t.Fatal(err)
	}
	key := "zzCost"
	if s.opaque {
		key = "p9"
	}
	doc[key] = json.RawMessage("9007199254741999")
	b, _ := json.Marshal(doc)
	raw := " " + string(b) + "\n"
	m := s.h.write("primary", "parcels", "p1", raw, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		if _, err := s.h.a.Step(ctx); err != nil {
			t.Fatal(err)
		}
		r, err := s.h.a.Receipt(ctx, jsonprofile.RecordKey{Collection: jsonprofile.Collection{TenantID: "acceptance-primary", CollectionID: "parcels"}, RecordID: "p1"}, m.op)
		if err != nil {
			t.Fatal(err)
		}
		if r.Complete {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	code, body := s.h.call("primary", "parcels", "POST", "/schema", map[string]any{"after": []collectionapi.After{{RecordID: "p1", OperationID: m.op}}}, "")
	var schema collectionapi.Schema
	if code != 200 || json.Unmarshal(body, &schema) != nil || schema.State != "stale" {
		t.Fatalf("profile lag not exercised: status=%d state=%s", code, schema.State)
	}
	// Explicit scope isolates profile lag. Data is current while field contracts
	// remain published at the old source; neither planning nor execution may wait.
	s.docs["parcels"]["p1"] = raw
	s.generations["parcels"] = schema
	s.remember("parcels")
	before := modelCalls()
	reply := sustainedRequest(s.h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: question}, Scope: []string{"parcels", "routes", "teams"}}, 0)
	var out collectionapi.QuestionResult
	if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil || out.Status != "answered" {
		t.Fatalf("profile-lag availability failed: status=%d", reply.status)
	}
	if modelCalls() <= before {
		t.Fatal("query did not use the planner")
	}
	if err := s.grade("multi-join-sum", out, map[string]int64{"parcels": schema.Generation}); err != nil {
		t.Fatal(err)
	}
	assertQuestionReplay(t, s.h, out)
	t.Logf("profile_lag status=%d elapsed_ms=%d accepted_answers=1 exact=true replay=true inference_stopped=true", reply.status, reply.elapsed.Milliseconds())
	start := time.Now()
	s.h.startWorkers()
	s.docs["parcels"]["p1"] = raw
	s.generations["parcels"] = s.h.ready("primary", "parcels", []collectionapi.After{{RecordID: "p1", OperationID: m.op}})
	s.remember("parcels")
	t.Logf("profile_recovery readiness_ms=%d", time.Since(start).Milliseconds())
	reply = sustainedRequest(s.h.server.URL, breadthCase{holdoutCase: holdoutCase{Question: question}, Discover: true}, 0)
	if reply.err != nil || reply.status != 200 || json.Unmarshal(reply.body, &out) != nil {
		t.Fatalf("profile recovery unavailable: status=%d", reply.status)
	}
	t.Logf("profile_recovery answer=%s reason=%s attempts=%d elapsed_ms=%d", out.Status, out.Reason, out.Attempts, reply.elapsed.Milliseconds())
	if out.Status != "answered" {
		t.Fatal("profile recovery returned no supported answer")
	}
	if err := s.grade("multi-join-sum", out, map[string]int64{"parcels": s.generations["parcels"].Generation}); err != nil {
		t.Fatal(err)
	}
	assertQuestionReplay(t, s.h, out)
	t.Logf("profile_recovery exact=true replay=true attempts=%d elapsed_ms=%d", out.Attempts, reply.elapsed.Milliseconds())
}
