package readcapacity

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type liveObservation struct {
	Question                                      string
	StartedMS, ElapsedMS                          int64
	Status, Reason, Clarification                 string
	Available, PlanCorrect, SourceVerified, Exact bool
	Calls, ContextBytes                           int
	ExpectedCount, ActualCount                    int64
	ExpectedSum, ActualSum                        string
	Plan                                          *queryspec.Plan
	Relations                                     []collectionapi.QuestionRelation
	// Keep immutable identities only. Never record receipts, cursor tokens or rows.
	ExpectedSources, ActualSources []liveSource
}

type liveSource struct {
	Collection, Source string
}

func observedSources(cols []collectionapi.CollectionVersion) []liveSource {
	out := make([]liveSource, 0, len(cols))
	for _, col := range cols {
		out = append(out, liveSource{col.Collection, col.Source})
	}
	return out
}

type liveSuite struct {
	sustained         bool
	AdditionalRecords int
	AdditionalBytes   int64
	Model             string
	Questions         []liveObservation
	Wire              []wireObservation
	Pass              bool
	bridge            liveTransport
	wait              sync.WaitGroup
	inferred          cut
	start             time.Time
}

func newLiveSuite(t *testing.T) *liveSuite {
	t.Helper()
	raw, err := os.ReadFile("live-growth-protocol.json")
	if err != nil {
		t.Fatal(err)
	}
	var p struct{ Questions []string }
	if err = json.Unmarshal(raw, &p); err != nil || len(p.Questions) != 5 {
		t.Fatal("invalid question suite")
	}
	live := &liveSuite{Model: liveModel}
	for _, q := range p.Questions {
		live.Questions = append(live.Questions, liveObservation{Question: q})
	}
	live.bridge.start(t)
	return live
}

// Extra distractors are real collections in the same tenant. No mapping
// is supplied between the differently named shipment and depot keys.
func shippingFixture(growth int) corpus {
	d := corpus{"depots": {}, "shipments": {}}
	for i := 0; i < growth; i++ {
		d[fmt.Sprintf("archive_%02d", i)] = map[string]string{"history": fmt.Sprintf(`{"former_group":"expired","item_cost_estimate":%d,"shipping_note":"audit"}`, i)}
	}
	for i := 0; i < 16*growth; i++ {
		key := fmt.Sprintf("31fa0ac9-b974-42eb-9f32-%012x", i+1)
		d["depots"][fmt.Sprintf("d%04d", i)] = fmt.Sprintf(`{"depotKey":%q,"open":%t}`, key, i%3 != 0)
		for j := 0; j < 2; j++ {
			lines := `[{"sku":"Amber","approved":true},{"sku":"Amber","approved":true}]`
			if j == 1 {
				lines = `[{"sku":"Amber","approved":false},{"sku":"Jade","approved":true}]`
			}
			d["shipments"][fmt.Sprintf("s%04d", i*2+j)] = fmt.Sprintf(`{"originRef":%q,"shippingFee":%d,"lines":%s}`, key, 1+i+j, lines)
		}
	}
	return d
}

func shippingOracle(d corpus) cut {
	open := map[string]bool{}
	for _, raw := range d["depots"] {
		var x struct {
			DepotKey string
			Open     bool
		}
		if err := json.Unmarshal([]byte(raw), &x); err != nil {
			panic(err)
		}
		open[x.DepotKey] = x.Open
	}
	out := cut{Raw: map[string]string{}}
	for id, raw := range d["shipments"] {
		var x struct {
			OriginRef   string
			ShippingFee int64
			Lines       []struct {
				SKU      string
				Approved bool
			}
		}
		if err := json.Unmarshal([]byte(raw), &x); err != nil {
			panic(err)
		}
		for _, line := range x.Lines {
			if open[x.OriginRef] && line.SKU == "Amber" && line.Approved {
				out.Raw[id] = raw
				out.Sum += x.ShippingFee
				break
			}
		}
	}
	return out
}

func (l *liveSuite) seed(c client, growth int) error {
	d := shippingFixture(growth)
	l.inferred = shippingOracle(d)
	for _, col := range slices.Sorted(maps.Keys(d)) {
		var receipts []collectionapi.After
		for i, id := range slices.Sorted(maps.Keys(d[col])) {
			raw := d[col][id]
			a, e := c.write(col, id, raw)
			if e != nil {
				return e
			}
			l.AdditionalRecords++
			l.AdditionalBytes += int64(len(raw))
			receipts = append(receipts, a)
			if len(receipts) == 64 || i+1 == len(d[col]) {
				s, _, err := c.schema(col, receipts, i+1)
				if err != nil {
					return err
				}
				if col == "shipments" || col == "depots" {
					if i+1 == len(d[col]) {
						l.inferred.Sources = append(l.inferred.Sources, collectionapi.CollectionVersion{Collection: col, Generation: s.Generation, Source: s.Source})
					}
				}
				receipts = nil
			}
		}
	}
	return nil
}

func liveField(col, path string) string {
	return jsonprofile.StableFieldID(jsonprofile.Collection{TenantID: os.Getenv("CAPACITY_TENANT"), CollectionID: col}, path)
}

// Plan validation is independent of answer equality. A coincidental total
// cannot hide a missing predicate, wrong relation or changed aggregation.
func livePlanOK(i int, q collectionapi.QuestionResult, matches int64) bool {
	if q.Plan == nil || len(q.ExecutedQueries) != 1 {
		return false
	}
	p := q.ExecutedQueries[0].Plan
	wantMode := []string{"sum", "count", "sum", "count", "records"}[i]
	if int64(p.ArrayMatches) != matches || len(p.AnyOf)+len(p.GroupBy) != 0 || p.Mode != wantMode {
		return false
	}
	want := map[string]string{}
	field := liveField
	if i == 0 {
		if len(q.SelectedRelationships) != 1 || p.SumField != field("shipments", `$["shippingFee"]`) {
			return false
		}
		r := q.SelectedRelationships[0]
		if r.Origin != schemacatalog.AutomaticInferredState || r.Inference == nil || len(r.Definition.Pairs) != 1 {
			return false
		}
		pair := r.Definition.Pairs[0]
		x, y := field("shipments", `$["originRef"]`), field("depots", `$["depotKey"]`)
		if !(pair.Left == x && pair.Right == y || pair.Left == y && pair.Right == x) {
			return false
		}
		want[field("depots", `$["open"]`)] = "true"
		want[field("shipments", `$["lines"][]["sku"]`)] = `"Amber"`
		want[field("shipments", `$["lines"][]["approved"]`)] = "true"
	} else {
		if p.Output != "items" || len(q.SelectedRelationships) != 2 {
			return false
		}
		rels := map[string]bool{}
		for _, r := range q.SelectedRelationships {
			rels[r.ID] = true
		}
		if !rels["ownership"] || !rels["membership"] {
			return false
		}
		if i == 2 && p.SumField != field("items", `$["cost"]`) {
			return false
		}
		want[field("items", `$["links"][]["enabled"]`)] = "true"
		want[field("groups", `$["active"]`)] = "true"
		if i >= 3 {
			want[field("items", `$["label"]`)] = `"bucket0"`
		}
	}
	for _, pred := range p.Predicates {
		if pred.Op != "eq" || want[pred.Field] != string(pred.Value) {
			return false
		}
		delete(want, pred.Field)
	}
	return len(want) == 0
}

func liveSources(actual, expected []collectionapi.CollectionVersion) bool {
	if len(expected) == 0 || len(actual) != len(expected) {
		return false
	}
	for _, e := range expected {
		if e.Source == "" || !slices.ContainsFunc(actual, func(a collectionapi.CollectionVersion) bool {
			return a.Collection == e.Collection && a.Source == e.Source
		}) {
			return false
		}
	}
	return true
}

func (o *liveObservation) grade(i int, q collectionapi.QuestionResult, want cut) {
	o.Clarification = q.Clarification
	o.Status, o.Reason, o.Plan, o.Relations, o.ContextBytes = q.Status, q.Reason, q.Plan, q.SelectedRelationships, q.ContextBytes
	if q.Usage != nil {
		o.Calls = len(q.Usage.Attempts)
	}
	o.PlanCorrect = livePlanOK(i, q, 0)
	r := q.Result
	if r == nil && q.Page != nil && q.Page.PageComplete && !q.Page.HasMore {
		r = &collectionapi.Result{Complete: true, Count: int64(len(q.Page.Records)), Records: q.Page.Records, Collections: q.Page.Collections}
	}
	o.Available = q.Status == "answered" && r != nil && r.Complete
	if !o.Available {
		return
	}
	o.ExpectedSources = observedSources(want.Sources)
	o.ActualSources = observedSources(r.Collections)
	o.SourceVerified = liveSources(r.Collections, want.Sources)
	if i == 0 && len(r.Collections) == 0 && len(want.Sources) == 2 {
		// Single-edge plans return the two source identities directly.
		o.ActualSources = []liveSource{{"left", r.Source}, {"right", r.RightSource}}
		a, b := want.Sources[0].Source, want.Sources[1].Source
		o.SourceVerified = a != "" && b != "" && ((r.Source == a && r.RightSource == b) || (r.Source == b && r.RightSource == a))
	}
	o.ActualCount = r.Count
	if r.Sum != nil {
		o.ActualSum = *r.Sum
	}
	if !o.SourceVerified {
		return
	}
	want.Sources = nil // identities checked above independently of ordering
	switch i {
	case 0, 2:
		o.Exact = check(*r, want, "sum") == nil
	case 4:
		o.Exact = check(*r, want, "records") == nil
	default:
		o.Exact = r.Count == o.ExpectedCount && r.Sum == nil && len(r.Groups) == 0
	}
}

func (l *liveSuite) launch(ctx context.Context, n, i int, want cut) {
	l.wait.Add(1)
	go func() {
		defer l.wait.Done()
		o := &l.Questions[i]
		o.ExpectedCount = int64(len(want.Raw))
		if i >= 3 {
			o.ExpectedCount = int64(len(want.SelectedRaw))
		}
		if i == 0 || i == 2 {
			o.ExpectedSum = fmt.Sprint(want.Sum)
		}
		c := client{base: fmt.Sprintf("http://127.0.0.1:%d", 19094+i%n), ctx: ctx}
		var answer collectionapi.QuestionResult
		began := time.Now()
		o.StartedMS = began.Sub(l.start).Milliseconds()
		err := c.call("POST", "questions", map[string]any{"question": o.Question, "agent_budget": queryspec.BudgetLimits{Calls: 4, OutputTokens: 8192, Effort: "default"}}, "", &answer)
		o.ElapsedMS = time.Since(began).Milliseconds()
		if err != nil {
			o.Status = "unavailable"
			o.Reason = err.Error()
			return
		}
		o.grade(i, answer, want)
	}()
}

func (l *liveSuite) finish() {
	l.wait.Wait()
	l.bridge.mu.Lock()
	defer l.bridge.mu.Unlock()
	l.Wire = slices.Clone(l.bridge.calls)
	window := time.Minute
	if l.sustained {
		window = sustainedWindow
	}
	l.Pass = len(l.Questions) == 5 && len(l.Wire) >= 5
	for _, q := range l.Questions {
		if !q.Available || !q.PlanCorrect || !q.SourceVerified || !q.Exact || q.StartedMS < 0 || q.StartedMS >= window.Milliseconds() || q.ElapsedMS > 20000 || q.Calls < 1 || q.Calls > 4 {
			l.Pass = false
		}
	}
}

func TestShippingOracle(t *testing.T) {
	x := shippingOracle(shippingFixture(1))
	if len(x.Raw) != 10 || x.Sum != 85 {
		t.Fatal(len(x.Raw), x.Sum)
	}
	if liveSources(nil, nil) || liveSources([]collectionapi.CollectionVersion{{Collection: "x", Source: "old"}}, []collectionapi.CollectionVersion{{Collection: "x", Source: "new"}}) {
		t.Fatal("missing or stale source accepted")
	}
}

func retainedShipping(t *testing.T) (client, cut, map[string]map[string]string, collectionapi.Query) {
	t.Helper()
	if os.Getenv("READ_RETAINED_SHIPPING") == "" {
		t.Skip("requires a retained live-growth reader on port 19094")
	}
	growth := map[string]int{"one": 1, "two": 1, "growth": 16}[os.Getenv("READ_RETAINED_SHIPPING")]
	if growth == 0 {
		t.Fatal("unknown live arm")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	c := client{base: "http://127.0.0.1:19094", ctx: ctx}
	d := shippingFixture(growth)
	want := shippingOracle(d)
	var q collectionapi.Query
	fields := map[string]map[string]string{}
	for _, col := range []string{"shipments", "depots"} {
		s, f, err := c.schema(col, nil, len(d[col]))
		if err != nil {
			t.Fatal(err)
		}
		fields[col] = f
		q.Collections = append(q.Collections, collectionapi.CollectionVersion{Collection: col, Generation: s.Generation})
		want.Sources = append(want.Sources, collectionapi.CollectionVersion{Collection: col, Source: s.Source})
	}
	return c, want, fields, q
}

// Every qualifying shipment has two witnesses. This separate control
// checks that exact multiplicity never becomes an existence predicate.
// Neither wording contributes to the frozen live score.
func TestRetainedShippingQuantifiers(t *testing.T) {
	if os.Getenv("READ_SHIPPING_QUANTIFIERS") != "1" {
		t.Skip("explicit live-model reader required")
	}
	c, want, _, _ := retainedShipping(t)
	l := newLiveSuite(t)
	for _, quantifier := range []string{"at least one", "exactly one", "exactly two"} {
		phrase := quantifier + " line"
		if quantifier == "exactly two" {
			phrase += "s"
		}
		text := strings.Replace(l.Questions[0].Question, "a single line", phrase, 1)
		var answer collectionapi.QuestionResult
		if err := c.call("POST", "questions", map[string]any{"question": text, "agent_budget": queryspec.BudgetLimits{Calls: 4, OutputTokens: 8192, Effort: "default"}}, "", &answer); err != nil {
			t.Fatal(err)
		}
		o := liveObservation{ExpectedCount: int64(len(want.Raw))}
		o.grade(0, answer, want)
		matches := map[string]int64{"exactly one": 1, "exactly two": 2}[quantifier]
		o.PlanCorrect = livePlanOK(0, answer, matches)
		if matches == 1 {
			o.Exact = o.Available && answer.Result != nil && answer.Result.Count == 0 && answer.Result.Sum == nil && len(answer.Result.Groups) == 0
		}
		t.Logf("%s status=%s reason=%s calls=%d plan=%t verified=%t exact=%t count=%d sum=%s", quantifier, o.Status, o.Reason, o.Calls, o.PlanCorrect, o.SourceVerified, o.Exact, o.ActualCount, o.ActualSum)
		if !o.Exact || !o.PlanCorrect || !o.SourceVerified || !o.Available {
			t.Errorf("%s: wrong plan, sources, or aggregate", quantifier)
		}
	}
	l.bridge.mu.Lock()
	defer l.bridge.mu.Unlock()
	t.Logf("provider calls=%d", len(l.bridge.calls))
}

// Read-only control on a retained live arm. A known plan can establish
// executability independently of model behavior, never improve its score.
func TestRetainedShippingExecution(t *testing.T) {
	c, want, fields, q := retainedShipping(t)
	var page schemacatalog.RelationPage
	if err := c.call("POST", "relationships/search", schemacatalog.RelationSearch{Collection: "depots", Limit: 20}, "", &page); err != nil {
		t.Fatal(err)
	}
	for _, r := range page.Relations {
		if r.State != schemacatalog.AutomaticInferredState || r.Inference == nil || len(r.Definition.Pairs) != 1 {
			continue
		}
		pair := r.Definition.Pairs[0]
		x, y := fields["shipments"][`$["originRef"]`], fields["depots"][`$["depotKey"]`]
		if pair.Left == x && pair.Right == y || pair.Left == y && pair.Right == x {
			q.Relationships = append(q.Relationships, collectionapi.RelationshipVersion{ID: r.ID, Revision: r.Revision})
		}
	}
	if len(q.Relationships) != 1 {
		t.Fatalf("expected one executable inferred edge, got %d", len(q.Relationships))
	}
	q.Limits = queryspec.Limits{Rows: 512, Bytes: 1 << 20}
	q.Plan = queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "shipments", Output: "shipments",
		Relations: []string{q.Relationships[0].ID}, Mode: "sum", SumField: fields["shipments"][`$["shippingFee"]`],
		Predicates: []queryspec.Predicate{
			{Side: "depots", Field: fields["depots"][`$["open"]`], Op: "eq", Value: json.RawMessage("true")},
			{Side: "shipments", Field: fields["shipments"][`$["lines"][]["sku"]`], Op: "eq", Value: json.RawMessage(`"Amber"`)},
			{Side: "shipments", Field: fields["shipments"][`$["lines"][]["approved"]`], Op: "eq", Value: json.RawMessage("true")},
		}}
	var result collectionapi.Result
	if err := c.call("POST", "collections/shipments/queries/execute", q, "", &result); err != nil {
		t.Fatal(err)
	}
	if !liveSources(result.Collections, want.Sources) {
		t.Fatal("unverified sources")
	}
	want.Sources = nil
	if err := check(result, want, "sum"); err != nil {
		t.Fatal(err)
	}
	t.Logf("inferred=true exact=true count=%d sum=%d", len(want.Raw), want.Sum)
}

func TestLiveGradeSeparatesPlanAndAnswer(t *testing.T) {
	t.Setenv("CAPACITY_TENANT", "grading")
	want := cut{Sources: []collectionapi.CollectionVersion{
		{Collection: "items", Source: "a"},
		{Collection: "groups", Source: "b"},
		{Collection: "owners", Source: "c"},
	}}
	p := queryspec.Plan{Mode: "count", Output: "items", Relations: []string{"membership", "ownership"},
		Predicates: []queryspec.Predicate{
			{Field: liveField("items", `$["links"][]["enabled"]`), Op: "eq", Value: json.RawMessage("true")},
			{Field: liveField("groups", `$["active"]`), Op: "eq", Value: json.RawMessage("true")},
			{Field: liveField("items", `$["label"]`), Op: "eq", Value: json.RawMessage(`"bucket0"`)},
		}}
	q := collectionapi.QuestionResult{
		Status: "answered", Plan: &p, ExecutedQueries: []collectionapi.Query{{Plan: p}},
		SelectedRelationships: []collectionapi.QuestionRelation{{ID: "ownership"}, {ID: "membership"}},
		Result:                &collectionapi.Result{Count: 2, Complete: true, Collections: slices.Clone(want.Sources)},
	}
	checkGrade := func(available, plan, verified, exact bool) {
		t.Helper()
		o := liveObservation{ExpectedCount: 2}
		o.grade(3, q, want)
		if available && (!slices.Equal(o.ExpectedSources, observedSources(want.Sources)) || !slices.Equal(o.ActualSources, observedSources(q.Result.Collections))) {
			t.Fatal("missing source comparison", o)
		}
		if o.Available != available || o.PlanCorrect != plan || o.SourceVerified != verified || o.Exact != exact {
			t.Fatalf("unexpected grade %+v", o)
		}
	}
	checkGrade(true, true, true, true)
	q.Result.Count++
	checkGrade(true, true, true, false)
	q.Result.Count--
	q.Result.Collections[0].Source = "stale"
	checkGrade(true, true, false, false)
	q.Result.Collections[0].Source = "a"
	q.ExecutedQueries[0].Plan.Predicates = p.Predicates[:2]
	checkGrade(true, false, true, true)
	q = collectionapi.QuestionResult{Status: "abstained"}
	checkGrade(false, false, false, false)
}

type liveComparison struct {
	APIThroughputRatio, LargeThroughputRatio, GrowthAPIRetention, SelectiveP95Ratio, BucketBytesRatio float64
	Capacity, Growth, LiveAccuracy, Pass                                                              bool
}

func bytesPerCompletion(r externalCapacityReport) float64 {
	if r.API.MeasurementCost == nil || r.API.ExactQPS+r.LargeExactQPS <= 0 {
		return 0
	}
	var bytes uint64
	for k, v := range r.API.MeasurementCost.BucketCounters {
		if strings.HasPrefix(k, "minio_api_requests_traffic_") {
			bytes += v
		}
	}
	return float64(bytes) / (r.API.window().Seconds() * (r.API.ExactQPS + r.LargeExactQPS))
}

func compareLive(one, two, growth externalCapacityReport) liveComparison {
	var c liveComparison
	capacity, apiRatio, largeRatio := capacitySpeedup(one, two)
	c.APIThroughputRatio, c.LargeThroughputRatio = apiRatio, largeRatio
	_, c.SelectiveP95Ratio, c.GrowthAPIRetention = compareGrowth(two.API, growth.API)
	if baseline := bytesPerCompletion(two); baseline > 0 {
		c.BucketBytesRatio = bytesPerCompletion(growth) / baseline
	}
	c.LiveAccuracy = true
	for _, r := range []externalCapacityReport{one, two, growth} {
		if r.Live == nil || !r.Live.Pass || r.Live.Model != liveModel || len(r.Live.Questions) != 5 {
			c.LiveAccuracy = false
		}
	}
	c.Growth = two.API.window() == growth.API.window() && c.SelectiveP95Ratio > 0 && c.SelectiveP95Ratio <= 4 && c.GrowthAPIRetention >= .5 && c.BucketBytesRatio > 0 && c.BucketBytesRatio <= 4 && two.API.CorpusMultiplier == 1 && growth.API.CorpusMultiplier == 16 && growth.API.Readers == 2
	c.Capacity = capacity && one.API.CorpusMultiplier == 1
	if one.API.Sustained && two.API.Sustained && growth.API.Sustained {
		// An older publisher-served baseline must never be mixed with a
		// reader-served arm when comparing capacity or data volume.
		x, y, z := one.API.captureRoute(), two.API.captureRoute(), growth.API.captureRoute()
		c.Capacity = c.Capacity && x >= 0 && x == y
		c.Growth = c.Growth && y >= 0 && y == z
	}
	c.Pass = c.LiveAccuracy && c.Capacity && c.Growth && one.Pass && two.Pass && growth.Pass
	return c
}

func TestLiveComparison(t *testing.T) {
	dir := os.Getenv("READ_LIVE_COMPARE")
	if dir == "" {
		t.Skip("explicit completed live comparison")
	}
	read := func(name string) externalCapacityReport {
		b, err := os.ReadFile(filepath.Join(dir, name, "report.json"))
		if err != nil {
			t.Fatal(err)
		}
		var r externalCapacityReport
		protocol := "live-growth-protocol.json"
		long := os.Getenv("READ_SUSTAINED_GROWTH") == "1"
		if long {
			protocol = sustainedProtocol
		}
		if err = json.Unmarshal(b, &r); err != nil || r.Protocol != protocol || r.API.Sustained != long {
			t.Fatal("invalid live report", name, err)
		}
		return r
	}
	c := compareLive(read("one"), read("two"), read("growth"))
	f, err := os.OpenFile(filepath.Join(dir, "comparison.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = json.NewEncoder(f).Encode(c); err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", c)
	if !c.Pass {
		t.Error("live growth comparison rejected")
	}
}
