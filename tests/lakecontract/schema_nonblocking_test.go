package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

// Frozen hypothesis: inference may remain stopped for the ENTIRE query phase.
// Compatible replacements must be read from new cuts using published metadata,
// including a write inside the model call. No catch-up, deadline increase, stale
// data fallback or live-model accuracy claim. Original bytes/aggregates and
// selected contract failures are checked independently of the planner.
func TestLakePublishedSchemaNonblocking(t *testing.T) {
	testLakePublishedSchemaNonblocking(t, false)
}

func TestLakePublishedSchemaProjectedNonblocking(t *testing.T) {
	testLakePublishedSchemaNonblocking(t, true)
}

func testLakePublishedSchemaNonblocking(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, store, admission, c := queueFixture(t)
	if projected {
		var err error
		store, err = store.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		admission, err = lakerecords.NewAdmission(db, store, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	r := lakeQueryReader(t, admission, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	repo, err := schemapg.New(db, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.Init(ctx); err != nil {
		t.Fatal(err)
	}
	ports, err := lakerecords.NewCollectionAPI(admission, r, repo)
	if err != nil {
		t.Fatal(err)
	}
	source, err := lakerecords.NewSchemaSource(r)
	if err != nil {
		t.Fatal(err)
	}
	service, err := schemacatalog.New(source, repo, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	right := c
	right.CollectionID = "principals"
	if err = store.EnsureCollection(ctx, right); err != nil {
		t.Fatal(err)
	}
	doc := func(n int) string {
		return fmt.Sprintf(` {"realm":"a","key":"u","n":%d,"items":[{"name":"editor","version":2},{"name":"other","version":1}]} `, n)
	}
	write := func(col jsonprofile.Collection, id, raw string) lakerecords.Write {
		t.Helper()
		w := newQueueWrite(t, admission, col, id, raw)
		publishQueue(t, admission, w)
		return w
	}
	write(c, "one", doc(1))
	write(right, "user", `{"realm":"a","key":"u"}`)
	gens := map[string]schemacatalog.Generation{}
	fields := map[string]map[string]string{}
	for _, col := range []jsonprofile.Collection{c, right} {
		for step := 0; step < 40; step++ {
			g, e := service.Refresh(ctx, col)
			if errors.Is(e, schemacatalog.ErrPending) {
				continue
			}
			if e != nil {
				t.Fatal(e)
			}
			gens[col.CollectionID] = g
			break
		}
		g, e := repo.Load(ctx, col)
		if e != nil || g.Revision == 0 {
			t.Fatal("initial inference", e)
		}
		fields[col.CollectionID] = map[string]string{}
		for _, f := range g.Profile.Fields {
			fields[col.CollectionID][f.Path] = f.ID
		}
	}
	lf, rf := fields[c.CollectionID], fields[right.CollectionID]
	definition := schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: c.CollectionID, Generation: gens[c.CollectionID].Revision}, Right: schemacatalog.RelationEndpoint{Collection: right.CollectionID, Generation: gens[right.CollectionID].Revision}, Pairs: []schemacatalog.RelationPair{
		{Left: lf[`$["realm"]`], Right: rf[`$["realm"]`], Type: "string"},
		{Left: lf[`$["key"]`], Right: rf[`$["key"]`], Type: "string"},
	}}
	decl, err := ports.PutRelation(ctx, c.TenantID, "owner", "fixture", schemacatalog.RelationWrite{Definition: definition})
	if err != nil {
		t.Fatal(err)
	}
	decl, err = ports.TransitionRelation(ctx, c.TenantID, "owner", "fixture", "approve", decl.Revision)
	if err != nil {
		t.Fatal(err)
	}
	// No further Service.Refresh or inference worker until the end of this test.
	w := write(c, "one", doc(9))
	header, err := ports.PublishedSchema(ctx, c)
	if err != nil || header.State != "ready" {
		t.Fatal(header, err)
	}
	diagnostic, err := ports.Schema(ctx, c, nil)
	if err != nil || diagnostic.State != "stale" {
		t.Fatal("fixture must have profile lag", diagnostic, err)
	}
	q := collectionapi.Query{Generation: header.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "sum", SumField: lf[`$["n"]`]}, After: []collectionapi.After{{RecordID: "one", OperationID: w.OperationID}}, Limits: queryspec.Limits{Rows: 10, Bytes: 8192}}
	out, err := ports.Execute(ctx, c, q)
	if err != nil || out.Sum == nil || *out.Sum != "9" || out.Source == header.Source {
		t.Fatal("new-cut sum blocked or stale", out, err)
	}
	q.Plan.Mode = "count"
	q.Plan.SumField = ""
	q.Plan.Predicates = []queryspec.Predicate{{Side: "left", Field: lf[`$["items"][]["name"]`], Op: "eq", Value: json.RawMessage(`"editor"`)}, {Side: "left", Field: lf[`$["items"][]["version"]`], Op: "eq", Value: json.RawMessage(`1`)}}
	out, err = ports.Execute(ctx, c, q)
	if err != nil || out.Count != 0 {
		t.Fatal("cross-element false match", out, err)
	}
	tree := collectionapi.Query{Collections: []collectionapi.CollectionVersion{{Collection: c.CollectionID, Generation: header.Generation, After: q.After}, {Collection: right.CollectionID, Generation: gens[right.CollectionID].Revision}}, Relationships: []collectionapi.RelationshipVersion{{ID: decl.ID, Revision: decl.Revision}}, Plan: queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: c.CollectionID, Output: c.CollectionID, Relations: []string{decl.ID}, Mode: "records"}, Limits: q.Limits}
	out, err = ports.Execute(ctx, c, tree)
	if err != nil || out.Count != 1 || len(out.Records) != 1 || out.Records[0].Raw != doc(9) {
		t.Fatal("compound join raw bytes", out, err)
	}
	tree.Plan.Mode = "sum"
	tree.Plan.SumField = lf[`$["n"]`]
	tree.Plan.GroupBy = []string{lf[`$["realm"]`]}
	out, err = ports.Execute(ctx, c, tree)
	if err != nil || out.Sum == nil || *out.Sum != "9" || len(out.Groups) == 0 {
		t.Fatal("grouped join", out, err)
	}
	tree.Plan.GroupBy = nil
	retained, err := ports.StartQuerySnapshot(ctx, c, tree)
	if err != nil || retained.Snapshot == nil {
		t.Fatal("retain with lagging schema", retained, err)
	}
	defer ports.CloseQuerySnapshot(ctx, c, retained.Snapshot.Token)
	write(c, "one", doc(10))
	historical, err := ports.ExecuteQuerySnapshot(ctx, c, retained.Snapshot.Token, tree)
	if err != nil || historical.Sum == nil || *historical.Sum != "9" {
		t.Fatal("historical lagging contract", historical, err)
	}
	// Pages retain the data cut and its contract checks across later writes.
	pageQuery := tree
	pageQuery.Plan.Mode, pageQuery.Plan.SumField = "records", ""
	pageQuery.Limits.Rows = 1
	write(c, "two", doc(4))
	page, err := ports.StartRecordPage(ctx, c, pageQuery)
	if err != nil || !page.HasMore || len(page.Records) != 1 || page.Records[0].Raw != doc(10) {
		t.Fatal("lagging schema first page", page, err)
	}
	write(c, "two", doc(5))
	nextPage, err := ports.ContinueRecordPage(ctx, c, page.NextCursor)
	if err != nil || nextPage.HasMore || len(nextPage.Records) != 1 || nextPage.Records[0].Raw != doc(4) {
		t.Fatal("lagging schema pinned page", nextPage, err)
	}
	if err = ports.CloseRecordPage(ctx, c, page.NextCursor); err != nil {
		t.Fatal(err)
	}
	deleted := newQueueWrite(t, admission, c, "two", "")
	deleted.Delete = true
	publishQueue(t, admission, deleted)
	calls := 0
	provider := lakeProposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		write(c, "one", doc(11)) // Publication while the model is planning.
		return json.Marshal(map[string]any{"version": collectionapi.QuestionVersion, "decision": map[string]any{"status": "query", "plan": queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "sum", SumField: lf[`$["n"]`]}}})
	})
	handler, err := collectionapi.NewWithOptions(ports, ports, ports, func(*http.Request) (string, error) { return c.TenantID, nil }, collectionapi.Options{Planner: provider})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"question": "Sum n", "scope": []map[string]string{{"collection": c.CollectionID}}})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("POST", "/v2/questions", strings.NewReader(string(body))))
	if response.Code != 200 || calls != 1 || !strings.Contains(response.Body.String(), `"sum":"11"`) {
		t.Fatal("NL blocked or replanned compatible write", response.Code, response.Body.String(), calls)
	}
	discoveryCalls := 0
	discoveryProvider := lakeProposalFunc(func(_ context.Context, _ string, metadata []byte, _ map[string]any) ([]byte, error) {
		discoveryCalls++
		if discoveryCalls == 1 {
			return json.Marshal(map[string]any{"version": "collection-discovery-v1", "decision": map[string]any{"action": "resolve", "collection": c.CollectionID}})
		}
		if discoveryCalls != 2 || !strings.Contains(string(metadata), `"query_metadata"`) {
			t.Fatal("discovery waited for profiling", string(metadata))
		}
		write(c, "one", doc(12))
		return json.Marshal(map[string]any{"version": "collection-discovery-v1", "decision": map[string]any{"action": "query", "collections": []string{c.CollectionID}, "plan": queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: c.CollectionID, Output: c.CollectionID, Mode: "sum", SumField: lf[`$["n"]`]}}})
	})
	discoveryHandler, err := collectionapi.NewWithOptions(ports, ports, ports, func(*http.Request) (string, error) { return c.TenantID, nil }, collectionapi.Options{Planner: discoveryProvider, Collections: repo})
	if err != nil {
		t.Fatal(err)
	}
	discoveryResponse := httptest.NewRecorder()
	discoveryHandler.ServeHTTP(discoveryResponse, httptest.NewRequest("POST", "/v2/questions", strings.NewReader(`{"question":"Sum n"}`)))
	if discoveryResponse.Code != 200 || discoveryCalls != 2 || !strings.Contains(discoveryResponse.Body.String(), `"sum":"12"`) {
		t.Fatal("omitted-scope profile lag", discoveryResponse.Code, discoveryResponse.Body.String(), discoveryCalls)
	}
	// Every type guard must run before filtering, including a provably empty
	// predicate. Never turn a cast failure or changed array into an empty answer.
	for _, raw := range []string{
		`{"realm":"a","key":"u","n":"11","items":[]}`,
		`{"realm":"a","key":"u","n":11.0,"items":[]}`,
		`{"realm":"a","key":"u","n":9223372036854775808,"items":[]}`,
	} {
		write(c, "one", raw)
		tree.Plan.Predicates = []queryspec.Predicate{{Side: c.CollectionID, Field: lf[`$["key"]`], Op: "eq", Value: json.RawMessage(`"no-match"`)}}
		if _, err = ports.Execute(ctx, c, tree); !errors.Is(err, collectionapi.ErrSchemaChanged) {
			t.Fatal("type drift became empty answer", err)
		}
	}
	write(c, "one", `{"realm":"a","key":"u","n":11,"items":{"name":"editor","version":1}}`)
	if _, err = ports.Execute(ctx, c, q); !errors.Is(err, collectionapi.ErrSchemaChanged) {
		t.Fatal("array drift became empty answer", err)
	}
	write(c, "one", doc(11))
	write(right, "user", `{"realm":"a","key":17}`)
	if _, err = ports.Execute(ctx, c, tree); !errors.Is(err, collectionapi.ErrSchemaChanged) {
		t.Fatal("join key drift became empty answer", err)
	}
	// An uncommitted receipt still cannot be acknowledged by a successful query.
	pending := newQueueWrite(t, admission, c, "pending", doc(12))
	if _, err = admission.Submit(ctx, []lakerecords.Write{pending}); err != nil {
		t.Fatal(err)
	}
	q.After = []collectionapi.After{{RecordID: "pending", OperationID: pending.OperationID}}
	if _, err = ports.Execute(ctx, c, q); !errors.Is(err, collectionapi.ErrVisibility) {
		t.Fatal("receipt visibility weakened", err)
	}
	final, err := ports.PublishedSchema(ctx, c)
	if err != nil || final.Generation != header.Generation || final.Source != header.Source {
		t.Fatal("test accidentally caught up profiling", final, err)
	}
	t.Log("inference stopped: current sum/raw/compound join/group/array/NL and historical sum pass; incompatible types/array and invisible receipt reject")
}
