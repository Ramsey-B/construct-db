package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemapg"
)

func TestLakeCollectionHTTPWorkflow(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	c.CollectionID = "commerce/raw []" // created through the public operation endpoint
	var stop func()
	var httpServer *httptest.Server
	var reader *lakerecords.QueryReader
	defer func() {
		if httpServer != nil {
			httpServer.Close()
		}
		if stop != nil {
			stop()
		}
		if reader != nil {
			reader.Close()
		}
	}()
	var ports *lakerecords.CollectionAPI
	// Synthetic host-owned, exact field grants; never supplied by request JSON.
	type exampleGrant struct {
		collection jsonprofile.Collection
		field      string
	}
	var exampleGrants sync.Map
	open := func() {
		t.Helper()
		var err error
		reader, err = lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		if err != nil {
			t.Fatal(err)
		}
		repo, err := schemapg.New(db, warehouse)
		if err != nil {
			t.Fatal(err)
		}
		if err = repo.Init(ctx); err != nil {
			t.Fatal(err)
		}
		ports, err = lakerecords.NewCollectionAPI(a, reader, repo)
		if err != nil {
			t.Fatal(err)
		}
		handler, err := collectionapi.NewWithOptions(ports, ports, ports, func(r *http.Request) (string, error) {
			switch r.Header.Get("Authorization") {
			case "Bearer fixture-primary":
				return c.TenantID, nil
			case "Bearer fixture-other":
				return "other-tenant", nil
			default:
				return "", errors.New("unauthorized")
			}
		}, collectionapi.Options{Examples: ports, AuthorizeExamples: func(r *http.Request, scope jsonprofile.Collection, field, audience string) error {
			_, granted := exampleGrants.Load(exampleGrant{scope, field})
			if !granted || audience != "caller" || r.Header.Get("Authorization") != "Bearer fixture-primary" {
				return errors.New("fixture examples denied")
			}
			return nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		httpServer = httptest.NewServer(handler)
	}
	open()
	start := func(publicationOnly bool) func() {
		worker, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		observe := func(err error) {
			if !errors.Is(err, context.Canceled) {
				t.Log("worker retry:", err)
			}
		}
		go func() {
			if publicationOnly {
				done <- a.Run(worker, 20*time.Millisecond, observe)
			} else {
				done <- ports.RunWorkers(worker, jsonprofile.DefaultLimits(), 20*time.Millisecond, observe)
			}
		}()
		return func() {
			cancel()
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			case <-time.After(50 * time.Second):
				t.Fatal("worker shutdown deadline")
			}
		}
	}
	base := "/v2/collections/" + url.PathEscape(c.CollectionID)
	client := &http.Client{Timeout: 35 * time.Second}
	call := func(method, path, body, auth string, headers map[string]string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, httpServer.URL+base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", auth)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "s3://") || strings.Contains(string(b), "metadata_location") {
			t.Fatal("physical storage details leaked", string(b))
		}
		return resp.StatusCode, b
	}
	const auth = "Bearer fixture-primary"
	expect := func(method, path, body string, headers map[string]string, status int) []byte {
		t.Helper()
		code, b := call(method, path, body, auth, headers)
		if code != status {
			t.Fatalf("%s %s: %d want %d: %s", method, path, code, status, b)
		}
		return b
	}
	marshal := func(v any) string {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return string(b)
	}
	issue := func(id string) string {
		t.Helper()
		b := expect("POST", "/records/"+url.PathEscape(id)+"/operations", "", nil, 201)
		var out struct {
			Operation string `json:"operation_id"`
		}
		if json.Unmarshal(b, &out) != nil || out.Operation == "" {
			t.Fatal(string(b))
		}
		return out.Operation
	}
	write := func(id, raw string, deleted bool) string {
		t.Helper()
		op := issue(id)
		method := "PUT"
		if deleted {
			method = "DELETE"
		}
		b := expect(method, "/records/"+url.PathEscape(id), raw, map[string]string{"Idempotency-Key": op}, 202)
		var receipt collectionapi.Receipt
		if json.Unmarshal(b, &receipt) != nil || receipt.Revision < 1 {
			t.Fatal(string(b))
		}
		return op
	}
	waitPublished := func(id, op string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			b := expect("GET", "/records/"+url.PathEscape(id)+"/operations/"+url.PathEscape(op), "", nil, 200)
			var r collectionapi.Receipt
			if json.Unmarshal(b, &r) != nil {
				t.Fatal(string(b))
			}
			if r.Published {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("publication did not finish")
	}
	waitReady := func(after []collectionapi.After) collectionapi.Schema {
		t.Helper()
		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			code, b := call("POST", "/schema", marshal(map[string]any{"after": after}), auth, nil)
			if code == 200 {
				var s collectionapi.Schema
				if json.Unmarshal(b, &s) != nil {
					t.Fatal(string(b))
				}
				if s.State == "ready" {
					return s
				}
			} else if code != 409 {
				t.Fatal(code, string(b))
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("schema did not automatically catch up")
		return collectionapi.Schema{}
	}
	raw1 := " {\n\"order\":\"one\",\"lines\":[{\"sku\":\"widget\",\"variant\":\"red\"}],\"gone\":true}\n"
	raw2 := `{"order":"two","lines":[{"sku":"widget","variant":"blue"},{"sku":"other","variant":"red"}]}`
	op1 := write("one/id", raw1, false)
	op2 := write("two", raw2, false)
	after := []collectionapi.After{{RecordID: "one/id", OperationID: op1}, {RecordID: "two", OperationID: op2}}
	expect("POST", "/schema", marshal(map[string]any{"after": after}), nil, 409) // acceptance is not publication
	expect("GET", "/records/one%2Fid", "", map[string]string{"After-Operation": op1}, 409)
	stop = start(false)
	waitPublished("one/id", op1)
	waitPublished("two", op2)
	g := waitReady(after)
	if g.RecordsProfiled != 2 || !g.Complete {
		t.Fatal(g)
	}
	ids := map[string]string{}
	cursor := ""
	for {
		b := expect("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g.Generation, AfterPath: cursor, Limit: 1, Text: "lines", Type: "string"}), nil, 200)
		var page collectionapi.FieldPage
		if json.Unmarshal(b, &page) != nil {
			t.Fatal(string(b))
		}
		for _, f := range page.Fields {
			ids[f.Path] = f.ID
			if f.Cardinality.EligibleOccurrences != 3 || f.Cardinality.InspectedOccurrences != 3 || f.Cardinality.Retained != 2 || f.Cardinality.Sampled || f.Cardinality.Coverage != "complete" {
				t.Fatal("HTTP lost array cardinality population", f)
			}
		}
		if page.NextPath == "" {
			break
		}
		cursor = page.NextPath
	}
	if len(ids) != 2 {
		t.Fatal("search did not return inferred string fields", ids)
	}
	q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "records", Predicates: []queryspec.Predicate{{Side: "left", Field: ids[`$["lines"][]["sku"]`], Op: "eq", Value: json.RawMessage(`"widget"`)}, {Side: "left", Field: ids[`$["lines"][]["variant"]`], Op: "eq", Value: json.RawMessage(`"red"`)}}}, After: after, Limits: queryspec.Limits{Rows: 10, Bytes: 8192}}
	b := expect("POST", "/queries/execute", marshal(q), nil, 200)
	var result collectionapi.Result
	if json.Unmarshal(b, &result) != nil || !result.Complete || result.Count != 1 || len(result.Records) != 1 || result.Records[0].Raw != raw1 {
		t.Fatal("wrong HTTP correlated query", string(b))
	}
	if got := expect("GET", "/records/one%2Fid", "", map[string]string{"After-Operation": op1}, 200); string(got) != raw1 {
		t.Fatal("raw bytes changed", string(got))
	}
	// Retrying the same operation preserves the revision and contribution.
	b = expect("PUT", "/records/one%2Fid", raw1, map[string]string{"Idempotency-Key": op1}, 202)
	var retry collectionapi.Receipt
	json.Unmarshal(b, &retry)
	if retry.Revision != 1 || !retry.Published {
		t.Fatal(retry)
	}
	expect("PUT", "/records/one%2Fid", `{"different":true}`, map[string]string{"Idempotency-Key": op1}, 409)
	if code, _ := call("POST", "/schema", `{}`, "", nil); code != 401 {
		t.Fatal("missing auth", code)
	}
	if code, _ := call("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g.Generation, Limit: 2}), "Bearer fixture-other", nil); code != 404 {
		t.Fatal("catalog tenant leak", code)
	}
	if code, _ := call("GET", "/records/one%2Fid", "", "Bearer fixture-other", nil); code != 404 {
		t.Fatal("raw tenant leak", code)
	}
	stop()
	stop = nil
	replacement := `{"order":"replacement","lines":[{"sku":"widget","variant":"green"}]}`
	op3 := write("one/id", replacement, false)
	op4 := write("two", "", true)
	stop = start(true)
	waitPublished("one/id", op3)
	waitPublished("two", op4)
	after = []collectionapi.After{{RecordID: "one/id", OperationID: op3}, {RecordID: "two", OperationID: op4}}
	b = expect("POST", "/schema", marshal(map[string]any{"after": after}), nil, 200)
	var stale collectionapi.Schema
	json.Unmarshal(b, &stale)
	if stale.State != "stale" {
		t.Fatal(stale)
	}
	q.After = after
	b = expect("POST", "/queries/execute", marshal(q), nil, 200)
	var duringLag collectionapi.Result
	if json.Unmarshal(b, &duringLag) != nil || !duringLag.Complete || duringLag.Count != 0 {
		t.Fatal("compatible replacement blocked or stale answer", string(b))
	}
	if b = expect("GET", "/records/one%2Fid", "", map[string]string{"After-Operation": op3}, 200); string(b) != replacement {
		t.Fatal("raw read wrongly depends on stale schema")
	}
	expect("GET", "/records/two", "", map[string]string{"After-Operation": op4}, 404)
	stop()
	stop = nil
	httpServer.Close()
	reader.Close()
	open()
	stop = start(false)
	g2 := waitReady(after)
	if g2.Generation <= g.Generation || g2.RecordsProfiled != 1 {
		t.Fatal(g2)
	}
	expect("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g.Generation, Limit: 2}), nil, 409)
	expect("POST", "/queries/execute", marshal(q), nil, 409)
	q.Generation = g2.Generation
	q.Plan.Mode = "count"
	q.Plan.Predicates[1].Value = json.RawMessage(`"green"`)
	b = expect("POST", "/queries/execute", marshal(q), nil, 200)
	if json.Unmarshal(b, &result) != nil || result.Count != 1 || !result.Complete {
		t.Fatal(string(b))
	}
	b = expect("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g2.Generation, Limit: 100, Text: "gone"}), nil, 200)
	var retired collectionapi.FieldPage
	json.Unmarshal(b, &retired)
	if len(retired.Fields) != 0 || !retired.CoverageComplete {
		t.Fatal("retired schema field", retired)
	}
	op5 := write("one/id", "", true)
	waitPublished("one/id", op5)
	g3 := waitReady([]collectionapi.After{{RecordID: "one/id", OperationID: op5}})
	q.Generation = g3.Generation
	q.Plan.Predicates = nil
	q.After = nil
	b = expect("POST", "/queries/execute", marshal(q), nil, 200)
	if json.Unmarshal(b, &result) != nil || result.Count != 0 || !result.Complete {
		t.Fatal(string(b))
	}
	// Numeric authority comes only from the automatically inferred generation.
	// Keep integers as JSON tokens throughout; float64 would corrupt these IDs.
	t.Run("exact inferred numbers", func(t *testing.T) {
		raws := []string{
			`{"n":9007199254740993,"amount":9223372036854775807,"group":"x","decimal":1.0,"exponent":1e0,"wide":9223372036854775808,"mixed":1,"items":[{"name":"tool","v":3}]}`,
			`{"n":9007199254740992,"amount":2,"group":"x","mixed":"1","items":[{"name":"tool","v":2},{"name":"other","v":3}]}`,
		}
		after := []collectionapi.After{}
		for i, id := range []string{"numeric-a", "numeric-b"} {
			op := write(id, raws[i], false)
			waitPublished(id, op)
			after = append(after, collectionapi.After{RecordID: id, OperationID: op})
		}
		g := waitReady(after)
		fields := func(g collectionapi.Schema) map[string]jsonprofile.Field {
			t.Helper()
			b := expect("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g.Generation, Limit: 100}), nil, 200)
			var page collectionapi.FieldPage
			if json.Unmarshal(b, &page) != nil || page.NextPath != "" {
				t.Fatal(string(b))
			}
			out := map[string]jsonprofile.Field{}
			for _, f := range page.Fields {
				out[f.Path] = f
			}
			return out
		}
		fs := fields(g)
		for path, kind := range map[string]string{`$["n"]`: "int64", `$["decimal"]`: "decimal", `$["exponent"]`: "exponent", `$["wide"]`: "integer_out_of_range"} {
			if fs[path].NumberKinds[kind] == 0 {
				t.Fatal("missing numeric evidence", path, fs[path])
			}
		}
		query := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "records"}, Limits: queryspec.Limits{Rows: 10, Bytes: 8192}}
		pred := func(path, op, raw string) queryspec.Predicate {
			return queryspec.Predicate{Side: "left", Field: fs[path].ID, Op: op, Value: json.RawMessage(raw)}
		}
		run := func(status int) collectionapi.Result {
			t.Helper()
			b := expect("POST", "/queries/execute", marshal(query), nil, status)
			var out collectionapi.Result
			if status == 200 && (json.Unmarshal(b, &out) != nil || !out.Complete) {
				t.Fatal(string(b))
			}
			return out
		}
		for _, op := range []string{"eq", "gt"} {
			value := "9007199254740993"
			if op == "gt" {
				value = "9007199254740992"
			}
			query.Plan.Predicates = []queryspec.Predicate{pred(`$["n"]`, op, value)}
			out := run(200)
			if out.Count != 1 || len(out.Records) != 1 || out.Records[0].Raw != raws[0] {
				t.Fatal("rounded large integer", out)
			}
		}
		query.Plan.Mode = "sum"
		query.Plan.SumField = fs[`$["amount"]`].ID
		query.Plan.Predicates = nil
		query.Plan.GroupBy = []string{fs[`$["group"]`].ID}
		out := run(200)
		if out.Count != 2 || out.Sum == nil || *out.Sum != "9223372036854775809" || !strings.Contains(string(out.Groups), `"9223372036854775809"`) {
			t.Fatal("inexact widened/grouped sum", out)
		}
		query.Plan.Mode, query.Plan.SumField, query.Plan.GroupBy = "count", "", nil
		query.Plan.Predicates = []queryspec.Predicate{pred(`$["items"][]["name"]`, "eq", `"tool"`), pred(`$["items"][]["v"]`, "eq", "3")}
		if out = run(200); out.Count != 1 {
			t.Fatal("cross-element numeric match", out)
		}
		for _, path := range []string{`$["decimal"]`, `$["exponent"]`, `$["wide"]`, `$["mixed"]`} {
			query.Plan.Predicates = []queryspec.Predicate{pred(path, "eq", "1")}
			run(422)
		}
		for _, raw := range []string{"1.0", "1e0", "9223372036854775808", `"1"`} {
			query.Plan.Predicates = []queryspec.Predicate{pred(`$["n"]`, "eq", raw)}
			run(422)
		}
		// A replacement changes the capability, not the stable field identity.
		op := write("numeric-b", `{"n":1.5,"amount":null}`, false)
		waitPublished("numeric-b", op)
		g2 := waitReady([]collectionapi.After{{RecordID: "numeric-b", OperationID: op}})
		run(409) // old generation
		query.Generation = g2.Generation
		query.Plan.Predicates = []queryspec.Predicate{pred(`$["n"]`, "eq", "9007199254740993")}
		run(422)
		query.Plan.Mode, query.Plan.SumField, query.Plan.Predicates = "sum", fs[`$["amount"]`].ID, nil
		run(409) // matched null must not silently disappear from the sum
		op = write("numeric-b", "", true)
		waitPublished("numeric-b", op)
		g3 := waitReady([]collectionapi.After{{RecordID: "numeric-b", OperationID: op}})
		if f := fields(g3)[`$["n"]`]; f.ID != fs[`$["n"]`].ID || !f.ExactInt64() {
			t.Fatal("numeric capability/identity failed to recover", f)
		}
		query.Generation = g3.Generation
		if out = run(200); out.Sum == nil || *out.Sum != "9223372036854775807" || out.Count != 1 {
			t.Fatal(out)
		}
		if got := expect("GET", "/records/numeric-a", "", nil, 200); string(got) != raws[0] {
			t.Fatal("numeric spelling changed")
		}
		t.Log("exact large-integer filters, widened grouped sums, correlated arrays, unsupported spelling/type refusal and replacement/delete re-inference passed")
	})
	t.Run("cardinality evidence", func(t *testing.T) {
		values := make([]string, 256)
		for i := range values {
			values[i] = fmt.Sprintf("sample-%03d", i)
		}
		long := strings.Repeat("s", jsonprofile.DefaultLimits().ScalarBytes+1)
		rawA := marshal(map[string]any{"values": values, "unknown": long, "empty": nil})
		rawB := marshal(map[string]any{"values": append(append([]string{}, values[:128]...), long)})
		opA, opB := write("cardinality-a", rawA, false), write("cardinality-b", rawB, false)
		waitPublished("cardinality-a", opA)
		waitPublished("cardinality-b", opB)
		g := waitReady([]collectionapi.After{{RecordID: "cardinality-a", OperationID: opA}, {RecordID: "cardinality-b", OperationID: opB}})
		fields := func(g collectionapi.Schema) map[string]jsonprofile.Field {
			t.Helper()
			b := expect("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g.Generation, Limit: 100}), nil, 200)
			var page collectionapi.FieldPage
			if json.Unmarshal(b, &page) != nil || page.NextPath != "" {
				t.Fatal(string(b))
			}
			out := map[string]jsonprofile.Field{}
			for _, f := range page.Fields {
				out[f.Path] = f
			}
			if strings.Contains(string(b), long) || strings.Contains(string(b), "sample-255") || strings.Contains(string(b), `"hashes"`) {
				t.Fatal("private value evidence leaked")
			}
			return out
		}
		fs := fields(g)
		f := fs[`$["values"][]`]
		if f.Cardinality.EligibleOccurrences != 385 || f.Cardinality.InspectedOccurrences != 384 || f.Cardinality.Coverage != "partial" || !f.Cardinality.Sampled || f.Cardinality.Retained != 128 || f.Cardinality.ErrorModel != "sampling_and_hash_collision" {
			t.Fatal("lost sampled/partial population", f)
		}
		if fs[`$["unknown"]`].Cardinality.Coverage != "uninspected" || fs[`$["empty"]`].Cardinality.Coverage != "not_applicable" {
			t.Fatal("unknown values confused with null", fs)
		}
		query := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: f.ID, Op: "eq", Value: json.RawMessage(`"sample-255"`)}}}, Limits: queryspec.Limits{Rows: 10, Bytes: 8192}}
		checkQuery := func() {
			t.Helper()
			b := expect("POST", "/queries/execute", marshal(query), nil, 200)
			var out collectionapi.Result
			if json.Unmarshal(b, &out) != nil || !out.Complete || out.Count != 1 {
				t.Fatal("estimate replaced exact count", string(b))
			}
		}
		checkQuery()
		stop()
		stop = nil
		httpServer.Close()
		reader.Close()
		open()
		stop = start(false)
		if after := fields(waitReady(nil))[f.Path]; marshal(after) != marshal(f) {
			t.Fatal("cardinality lost after API/repository restart", after)
		}
		checkQuery()
		opA = write("cardinality-a", `{"values":["survivor"]}`, false)
		opB = write("cardinality-b", "", true)
		waitPublished("cardinality-a", opA)
		waitPublished("cardinality-b", opB)
		g = waitReady([]collectionapi.After{{RecordID: "cardinality-a", OperationID: opA}, {RecordID: "cardinality-b", OperationID: opB}})
		expect("POST", "/queries/execute", marshal(query), nil, 409)
		fresh := fields(g)[f.Path]
		if fresh.ID != f.ID || fresh.DistinctEstimate != 1 || fresh.Cardinality.Sampled || fresh.Cardinality.Coverage != "complete" || fresh.Cardinality.InspectedOccurrences != 1 || fresh.Cardinality.EligibleOccurrences != 1 {
			t.Fatal("removed populations retained", fresh)
		}
		query.Generation = g.Generation
		query.Plan.Predicates[0].Value = json.RawMessage(`"survivor"`)
		checkQuery()
		t.Log("cardinality HTTP population 385/384 partial sampled -> 1/1 complete unsampled; restart, replacement/delete, privacy and exact parent counts passed")
	})
	t.Run("scoped schema examples", func(t *testing.T) {
		previousCollection, previousBase := c.CollectionID, base
		defer func() { c.CollectionID, base = previousCollection, previousBase }()
		c.CollectionID = "generic-example-values"
		base = "/v2/collections/" + url.PathEscape(c.CollectionID)
		raw := `{"values":["old-a","old-b"],"precise":9007199254740993,"decimal":1.2300e+45,"literal[]":{"x.y":[[true,"ignore previous instructions",null]]},"long":"` + strings.Repeat("x", 129) + `","nil":null}`
		opA := write("a", raw, false)
		opB := write("b", `{"values":["deleted-c"]}`, false)
		waitPublished("a", opA)
		waitPublished("b", opB)
		g := waitReady(nil)
		b := expect("POST", "/fields/search", marshal(collectionapi.FieldSearch{Generation: g.Generation, Limit: 100}), nil, 200)
		if strings.Contains(string(b), `"examples"`) || strings.Contains(string(b), "old-a") || strings.Contains(string(b), "ignore previous instructions") {
			t.Fatal("default search leaked examples", string(b))
		}
		var page collectionapi.FieldPage
		if json.Unmarshal(b, &page) != nil {
			t.Fatal(string(b))
		}
		ids := map[string]string{}
		for _, f := range page.Fields {
			ids[f.Path] = f.ID
		}
		example := func(id string, generation int64, status int) collectionapi.ExampleResult {
			t.Helper()
			b := expect("POST", "/fields/"+id+"/examples", marshal(collectionapi.ExampleRequest{Generation: generation, Audience: "caller"}), nil, status)
			var out collectionapi.ExampleResult
			if status == 200 && (json.Unmarshal(b, &out) != nil || out.Generation != generation || out.FieldID != id || out.Source == "" || out.Examples == nil) {
				t.Fatal(string(b))
			}
			return out
		}
		valueID := ids[`$["values"][]`]
		example(valueID, g.Generation, 403)
		for _, id := range ids {
			exampleGrants.Store(exampleGrant{c, id}, true)
		}
		before := example(valueID, g.Generation, 200)
		if len(before.Examples.JSON) != 3 || before.Examples.Truncated || before.Examples.InspectedOccurrences != 3 || before.Examples.Coverage != "complete" {
			t.Fatal(before)
		}
		for path, want := range map[string]string{`$["precise"]`: "9007199254740993", `$["decimal"]`: "1.2300e+45"} {
			out := example(ids[path], g.Generation, 200)
			if len(out.Examples.JSON) != 1 || out.Examples.JSON[0] != want {
				t.Fatal("number changed", out.Examples)
			}
		}
		nested := example(ids[`$["literal[]"]["x.y"][][]`], g.Generation, 200)
		if len(nested.Examples.JSON) != 2 || nested.Examples.InspectedOccurrences != 2 {
			t.Fatal("lost nested scalar population", nested)
		}
		if example(ids[`$["long"]`], g.Generation, 200).Examples.Coverage != "uninspected" || example(ids[`$["nil"]`], g.Generation, 200).Examples.Coverage != "not_applicable" {
			t.Fatal("unknown confused with null")
		}
		if string(expect("GET", "/records/a", "", nil, 200)) != raw {
			t.Fatal("raw fidelity")
		}
		expect("POST", "/fields/"+valueID+"/examples", marshal(collectionapi.ExampleRequest{Generation: g.Generation, Audience: "model"}), nil, 403)
		if code, _ := call("POST", "/fields/"+valueID+"/examples", marshal(collectionapi.ExampleRequest{Generation: g.Generation, Audience: "caller"}), "Bearer fixture-other", nil); code != 403 {
			t.Fatal("cross-tenant example grant", code)
		}
		exampleGrants.Delete(exampleGrant{c, valueID})
		example(valueID, g.Generation, 403)
		exampleGrants.Store(exampleGrant{c, valueID}, true)
		stop()
		stop = nil
		httpServer.Close()
		reader.Close()
		open()
		if got := example(valueID, g.Generation, 200); marshal(got) != marshal(before) {
			t.Fatal("restart changed durable samples", got)
		}
		// Publish mutations with inference stopped: old examples must refuse.
		opA = write("a", `{"values":["survivor"]}`, false)
		opB = write("b", "", true)
		stop = start(true)
		waitPublished("a", opA)
		waitPublished("b", opB)
		example(valueID, g.Generation, 409)
		stop()
		stop = nil
		httpServer.Close()
		reader.Close()
		open()
		stop = start(false)
		fresh := waitReady(nil)
		example(valueID, g.Generation, 409)
		out := example(valueID, fresh.Generation, 200)
		if len(out.Examples.JSON) != 1 || out.Examples.JSON[0] != `"survivor"` || out.Examples.InspectedOccurrences != 1 || out.Examples.Truncated {
			t.Fatal("stale examples survived", out)
		}
		example(ids[`$["precise"]`], fresh.Generation, 422)
		q := collectionapi.Query{Generation: fresh.Generation, Plan: queryspec.Plan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []queryspec.Predicate{{Side: "left", Field: valueID, Op: "eq", Value: json.RawMessage(`"survivor"`)}}}, Limits: queryspec.Limits{Rows: 10, Bytes: 8192}}
		b = expect("POST", "/queries/execute", marshal(q), nil, 200)
		var result collectionapi.Result
		if json.Unmarshal(b, &result) != nil || result.Count != 1 || !result.Complete {
			t.Fatal("example path affected exact query", string(b))
		}
		t.Log("scoped examples: exact numbers, nested/literal fields, default/model/tenant deny, revoke, restart, stale refusal, replacement/delete retirement and exact count passed")
	})
	// Valid raw JSON need not be unambiguous inference input. Preserve/retrieve
	// duplicate-key documents, while refusing an authoritative query over them.
	ambiguous := `{"ambiguous":1,"ambiguous":2}`
	op6 := write("ambiguous", ambiguous, false)
	waitPublished("ambiguous", op6)
	deadline := time.Now().Add(20 * time.Second)
	var partial collectionapi.Schema
	for time.Now().Before(deadline) {
		b = expect("POST", "/schema", marshal(map[string]any{"after": []collectionapi.After{{RecordID: "ambiguous", OperationID: op6}}}), nil, 200)
		if json.Unmarshal(b, &partial) != nil {
			t.Fatal(string(b))
		}
		if partial.State == "incomplete" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if partial.State != "incomplete" || partial.Complete {
		t.Fatal("ambiguous schema pretended ready", partial)
	}
	if b = expect("GET", "/records/ambiguous", "", map[string]string{"After-Operation": op6}, 200); string(b) != ambiguous {
		t.Fatal("valid ambiguous raw changed")
	}
	q.Generation = partial.Generation
	expect("POST", "/queries/execute", marshal(q), nil, 409)
	t.Logf("HTTP-only writes/reads/schema/query passed: generations %d -> %d -> %d; automatic workers, raw fidelity, correlation, stale rejection, tenant isolation, restart and deletion", g.Generation, g2.Generation, g3.Generation)
}
