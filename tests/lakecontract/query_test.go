package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func lakeQueryReader(t *testing.T, a *lakerecords.Admission, warehouse string, options ...lakerecords.QueryReaderOptions) *lakerecords.QueryReader {
	t.Helper()
	if len(options) == 0 && os.Getenv("LAKE_QUERY_REUSE") == "1" {
		options = []lakerecords.QueryReaderOptions{{ReuseEngine: true}}
	}
	if os.Getenv("LAKE_QUERY_PROTECTION") == "1" {
		if len(options) == 0 {
			options = []lakerecords.QueryReaderOptions{{}}
		}
		options[0].ProtectCuts = true
	}
	load := lakeQueryLoader(t, warehouse)
	r, err := lakerecords.NewQueryReader(a, load, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func lakeQueryLoader(t *testing.T, warehouse string) lakerecords.LoadTableSnapshot {
	return lakeNamespaceLoader(t, warehouse, "generic")
}

func lakeNamespaceLoader(t *testing.T, warehouse, namespace string) lakerecords.LoadTableSnapshot {
	t.Helper()
	code, b := management(t, "GET", "/catalog/v1/config?warehouse="+warehouse, nil)
	var cfg struct {
		Defaults map[string]string `json:"defaults"`
	}
	if code != 200 || json.Unmarshal(b, &cfg) != nil {
		t.Fatal("catalog config")
	}
	load, err := lakerecords.RESTSnapshotLoader(&http.Client{Timeout: 5 * time.Second}, lakeTestCatalogEndpoint()+"/v1/"+cfg.Defaults["prefix"]+"/namespaces/"+namespace+"/tables")
	if err != nil {
		t.Fatal(err)
	}
	return load
}

func lakeQueryCatalog(tenant string) lakerecords.QueryCatalog {
	return lakerecords.QueryCatalog{Tenant: tenant, Collections: map[string]lakerecords.QueryCollection{
		"assets": {Fields: map[string]lakerecords.QueryField{
			"owner": {Path: []string{"owner"}, Type: "string"}, "realm": {Path: []string{"realm"}, Type: "string"}, "amount": {Path: []string{"amount"}, Type: "integer"}, "enabled": {Path: []string{"enabled"}, Type: "boolean"}, "optional": {Path: []string{"optional"}, Type: "string"},
			"name": {Array: []string{"items"}, Path: []string{"name"}, Type: "string"}, "version": {Array: []string{"items"}, Path: []string{"version"}, Type: "string"},
			"odd": {Path: []string{"a.b", "/~[]'"}, Type: "string"}, "Name": {Path: []string{"Name"}, Type: "string"}, "namecase": {Path: []string{"name"}, Type: "string"}, "zero": {Path: []string{"object", "0"}, Type: "string"},
		}}, "people": {Fields: map[string]lakerecords.QueryField{"key": {Path: []string{"key"}, Type: "string"}, "realm": {Path: []string{"realm"}, Type: "string"}}},
	}, Relations: map[string]lakerecords.QueryRelation{"owner": {Left: "assets", Right: "people", Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
}

func lakeEq(side, field, value string) lakerecords.QueryPredicate {
	return lakerecords.QueryPredicate{Side: side, Field: field, Op: "eq", Value: json.RawMessage(value)}
}

// Independent oracle: Go JSON token values, object-only traversal and big.Int
// summation. No compiler SQL, DuckDB extraction or profiler output is reused.
type oracleRow struct {
	id, raw string
	doc     any
}

func oraclePath(v any, path []string) (any, bool) {
	for _, key := range path {
		m, ok := v.(map[string]any)
		if !ok {
			return nil, false
		}
		v, ok = m[key]
		if !ok {
			return nil, false
		}
	}
	return v, true
}
func oracleScalar(v any, kind string) (any, bool) {
	switch kind {
	case "string":
		s, ok := v.(string)
		return s, ok
	case "boolean":
		b, ok := v.(bool)
		return b, ok
	case "integer":
		n, ok := v.(json.Number)
		if !ok {
			return nil, false
		}
		i, e := strconv.ParseInt(string(n), 10, 64)
		return i, e == nil
	}
	return nil, false
}
func oraclePredicate(doc any, f lakerecords.QueryField, p lakerecords.QueryPredicate) bool {
	v, present := oraclePath(doc, f.Path)
	if p.Op == "missing" {
		return !present
	}
	if p.Op == "null" {
		return present && v == nil
	}
	v, ok := oracleScalar(v, f.Type)
	if !ok {
		return false
	}
	d := json.NewDecoder(strings.NewReader(string(p.Value)))
	d.UseNumber()
	var want any
	if d.Decode(&want) != nil {
		return false
	}
	want, ok = oracleScalar(want, f.Type)
	if !ok {
		return false
	}
	switch p.Op {
	case "eq":
		return v == want
	case "gt":
		return v.(int64) > want.(int64)
	case "lt":
		return v.(int64) < want.(int64)
	}
	return false
}
func oracleFilter(row oracleRow, side string, col lakerecords.QueryCollection, p lakerecords.QueryPlan) bool {
	levels := map[int][]lakerecords.QueryPredicate{}
	var paths [][]string
	for _, pred := range p.Predicates {
		if pred.Side != side {
			continue
		}
		f := col.Fields[pred.Field]
		if f.Array != nil {
			chain := append([][]string{f.Array}, f.Nested...)
			levels[len(chain)] = append(levels[len(chain)], pred)
			if len(chain) > len(paths) {
				paths = chain
			}
		} else if !oraclePredicate(row.doc, f, pred) {
			return false
		}
	}
	var visit func(any, int) bool
	visit = func(value any, depth int) bool {
		for _, pred := range levels[depth] {
			if !oraclePredicate(value, col.Fields[pred.Field], pred) {
				return false
			}
		}
		if depth == len(paths) {
			return true
		}
		v, _ := oraclePath(value, paths[depth])
		items, _ := v.([]any)
		for _, item := range items {
			if visit(item, depth+1) {
				return true
			}
		}
		return false
	}
	return visit(row.doc, 0)
}
func queryOracle(t *testing.T, raw map[string]map[string]string, cat lakerecords.QueryCatalog, p lakerecords.QueryPlan) lakerecords.QueryResult {
	t.Helper()
	cols := map[string]string{"left": p.Collection}
	relation := cat.Relations[p.Relation]
	if p.Relation != "" {
		cols["left"], cols["right"] = relation.Left, relation.Right
	}
	sides := map[string][]oracleRow{}
	for side, col := range cols {
		for id, b := range raw[col] {
			d := json.NewDecoder(strings.NewReader(b))
			d.UseNumber()
			var doc any
			if err := d.Decode(&doc); err != nil {
				t.Fatal(err)
			}
			row := oracleRow{id, b, doc}
			if oracleFilter(row, side, cat.Collections[col], p) {
				sides[side] = append(sides[side], row)
			}
		}
	}
	matched := map[string]oracleRow{}
	if p.Relation == "" {
		for _, row := range sides["left"] {
			matched[row.id] = row
		}
	} else {
		joinKey := func(row oracleRow, side string) (string, bool) {
			var values []any
			for _, pair := range relation.Pairs {
				id := pair.Left
				if side == "right" {
					id = pair.Right
				}
				f := cat.Collections[cols[side]].Fields[id]
				v, _ := oraclePath(row.doc, f.Path)
				v, ok := oracleScalar(v, f.Type)
				if !ok {
					return "", false
				}
				values = append(values, f.Type, v)
			}
			key, _ := json.Marshal(values)
			return string(key), true
		}
		index := map[string][]oracleRow{}
		for _, r := range sides["right"] {
			if key, ok := joinKey(r, "right"); ok {
				index[key] = append(index[key], r)
			}
		}
		for _, l := range sides["left"] {
			key, ok := joinKey(l, "left")
			if !ok {
				continue
			}
			for _, r := range index[key] {
				row := l
				if p.Output == "right" {
					row = r
				}
				matched[row.id] = row
			}
		}
	}
	out := lakerecords.QueryResult{Complete: true, Count: int64(len(matched))}
	sum := new(big.Int)
	for _, row := range matched {
		if p.Mode == "records" {
			out.Records = append(out.Records, lakerecords.QueryRecord{ID: row.id, Raw: row.raw})
		}
		if p.Mode == "sum" {
			f := cat.Collections[cols[p.Output]].Fields[p.SumField]
			v, _ := oraclePath(row.doc, f.Path)
			n, ok := oracleScalar(v, f.Type)
			if !ok {
				t.Fatal("oracle fixture sum unsupported")
			}
			sum.Add(sum, big.NewInt(n.(int64)))
		}
	}
	if p.Mode == "sum" && len(matched) > 0 {
		x := sum.String()
		out.Sum = &x
	}
	if len(p.GroupBy) > 0 {
		groups := map[string]*lakerecords.QueryGroup{}
		sums := map[string]*big.Int{}
		for _, row := range matched {
			var keys []lakerecords.QueryGroupKey
			for _, id := range p.GroupBy {
				f := cat.Collections[cols[p.Output]].Fields[id]
				v, present := oraclePath(row.doc, f.Path)
				key := lakerecords.QueryGroupKey{Type: f.Type, State: "value", Value: json.RawMessage(`null`)}
				if !present {
					key.State = "missing"
				} else if v == nil {
					key.State = "null"
				} else {
					value, ok := oracleScalar(v, f.Type)
					if !ok {
						t.Fatal("oracle group type mismatch")
					}
					key.Value, _ = json.Marshal(value)
				}
				keys = append(keys, key)
			}
			encoded, _ := json.Marshal(keys)
			key := string(encoded)
			if groups[key] == nil {
				groups[key] = &lakerecords.QueryGroup{Keys: keys}
				sums[key] = new(big.Int)
			}
			groups[key].Count++
			if p.Mode == "sum" {
				f := cat.Collections[cols[p.Output]].Fields[p.SumField]
				v, _ := oraclePath(row.doc, f.Path)
				n, _ := oracleScalar(v, f.Type)
				sums[key].Add(sums[key], big.NewInt(n.(int64)))
				x := sums[key].String()
				groups[key].Sum = &x
			}
		}
		for _, group := range groups {
			out.Groups = append(out.Groups, *group)
		}
		sortQueryGroups(out.Groups)
	}
	sort.Slice(out.Records, func(i, j int) bool { return out.Records[i].ID < out.Records[j].ID })
	return out
}

func TestLakeQuery(t *testing.T) {
	testLakeQuery(t, false)
}

func TestLakeProjectedQuery(t *testing.T) {
	testLakeQuery(t, true)
}

func testLakeQuery(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, control, s, a, c := queueFixture(t)
	if projected {
		var err error
		s, err = s.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		a, err = lakerecords.NewAdmission(control, s, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	tenant := c.TenantID
	cat := lakeQueryCatalog(tenant)
	raw := map[string]map[string]string{
		"assets": {
			"a": " {\"owner\":\"1\",\"realm\":\"A\",\"amount\":9007199254740993,\"enabled\":true,\"optional\":null,\"items\":[{\"name\":\"editor\",\"version\":\"8\"},{\"name\":\"editor\",\"version\":\"8\"}],\"a.b\":{\"/~[]'\":\"ok\"},\"Name\":\"upper\",\"name\":\"lower\",\"object\":{\"0\":\"literal\"}} \n",
			"b": `{"owner":1,"realm":"A","amount":7,"enabled":"true","items":[{"name":"editor","version":"8"}],"object":["literal"]}`,
			"c": `{"owner":"1","realm":"B","amount":-2,"enabled":false,"items":[{"name":"editor","version":"7"},{"name":"other","version":"8"}]}`,
			"d": `{"owner":"2","realm":"A","amount":"9","items":[]}`,
			"e": `{"owner":"2","realm":"A","amount":9223372036854775807,"items":{"name":"editor","version":"8"}}`,
			"f": `{"owner":null,"amount":-9223372036854775808,"items":[null,"editor",{"name":"editor","version":8}]}`,
		}, "people": {"p1": `{"key":"1","realm":"A"}`, "p2": `{"key":"1","realm":"A"}`, "p3": `{"key":1,"realm":"A"}`},
	}
	var first lakerecords.Write
	for col, records := range raw {
		collection := jsonprofile.Collection{TenantID: tenant, CollectionID: col}
		if err := s.EnsureCollection(ctx, collection); err != nil {
			t.Fatal(err)
		}
		var writes []lakerecords.Write
		for id, b := range records {
			w := newQueueWrite(t, a, collection, id, b)
			writes = append(writes, w)
			if col == "assets" && id == "a" {
				first = w
			}
		}
		publishQueue(t, a, writes...)
	}
	// Another tenant with the same collection names and matching keys cannot join.
	other := jsonprofile.Collection{TenantID: "other-tenant", CollectionID: "people"}
	if err := s.EnsureCollection(ctx, other); err != nil {
		t.Fatal(err)
	}
	publishQueue(t, a, newQueueWrite(t, a, other, "foreign", `{"key":"2","realm":"A"}`))
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, tenant, []string{"assets", "people"}, []lakerecords.ReadAfter{{Key: first.Key, OperationID: first.OperationID}})
	if err != nil {
		t.Fatal(err)
	}
	limits := lakerecords.QueryLimits{Rows: 100, Bytes: 1 << 20}
	base := lakerecords.QueryPlan{Collection: "assets", Output: "left", Mode: "records"}
	plans := []lakerecords.QueryPlan{base}
	for _, preds := range [][]lakerecords.QueryPredicate{
		{lakeEq("left", "owner", `"1"`)}, {lakeEq("left", "amount", `9007199254740993`)}, {lakeEq("left", "enabled", `true`)},
		{{Side: "left", Field: "optional", Op: "null"}}, {{Side: "left", Field: "optional", Op: "missing"}},
		{lakeEq("left", "name", `"editor"`), lakeEq("left", "version", `"8"`)}, {lakeEq("left", "odd", `"ok"`)}, {lakeEq("left", "Name", `"upper"`)}, {lakeEq("left", "namecase", `"upper"`)}, {lakeEq("left", "zero", `"literal"`)},
	} {
		p := base
		p.Predicates = preds
		plans = append(plans, p)
	}
	join := lakerecords.QueryPlan{Relation: "owner", Output: "left", Mode: "count"}
	plans = append(plans, join)
	join.Mode = "sum"
	join.SumField = "amount"
	plans = append(plans, join)
	join.Mode = "records"
	join.SumField = ""
	join.Output = "right"
	plans = append(plans, join)
	wideSum := base
	wideSum.Mode = "sum"
	wideSum.SumField = "amount"
	wideSum.Predicates = []lakerecords.QueryPredicate{{Side: "left", Field: "amount", Op: "gt", Value: json.RawMessage(`0`)}}
	plans = append(plans, wideSum)
	emptySum := wideSum
	emptySum.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "owner", `"absent"`)}
	plans = append(plans, emptySum)
	for i, p := range plans {
		got, e := reader.Execute(ctx, cut, cat, p, limits)
		if e != nil {
			t.Fatalf("case %d: %v", i, e)
		}
		want := queryOracle(t, raw, cat, p)
		if !got.Complete || got.Count != want.Count || !reflect.DeepEqual(got.Sum, want.Sum) || !reflect.DeepEqual(got.Records, want.Records) {
			t.Fatalf("case %d got %+v want %+v", i, got, want)
		}
	}
	for _, limit := range []lakerecords.QueryLimits{{Rows: 1, Bytes: 1 << 20}, {Rows: 100, Bytes: 1}} {
		got, e := reader.Execute(ctx, cut, cat, base, limit)
		if !errors.Is(e, lakerecords.ErrQueryBudget) || got.Complete || len(got.Records) != 0 {
			t.Fatalf("partial budget result: %+v %v", got, e)
		}
	}
	sum := base
	sum.Mode = "sum"
	sum.SumField = "amount"
	if got, e := reader.Execute(ctx, cut, cat, sum, limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
		t.Fatalf("invalid sum silently ignored: %+v %v", got, e)
	}
	// A held cut survives replacement, deletion and a mixed update+insert commit.
	changed := newQueueWrite(t, a, first.Key.Collection, "a", `{"owner":"2","realm":"A","amount":11}`)
	inserted := newQueueWrite(t, a, first.Key.Collection, "new", `{"owner":"1","realm":"A","amount":12}`)
	publishQueue(t, a, changed, inserted)
	deleted := newQueueWrite(t, a, first.Key.Collection, "b", `{}`)
	deleted.Delete = true
	deleted.Raw = nil
	publishQueue(t, a, deleted)
	for _, p := range plans {
		got, e := reader.Execute(ctx, cut, cat, p, limits)
		want := queryOracle(t, raw, cat, p)
		if e != nil || got.Count != want.Count || !reflect.DeepEqual(got.Records, want.Records) || !reflect.DeepEqual(got.Sum, want.Sum) {
			t.Fatalf("held cut drifted: %+v %v", got, e)
		}
	}
	// A completed no-op's logical revision must not be compared to the lake row.
	same := changed
	same.OperationID = issueOperation(t, a, same.Key)
	receipt := publishQueue(t, a, same)[0]
	if !receipt.Unchanged || receipt.Revision == receipt.PayloadRevision {
		t.Fatal("fixture lacks no-op revision gap")
	}
	fresh, e := reader.Capture(ctx, tenant, []string{"assets", "people"}, []lakerecords.ReadAfter{{Key: same.Key, OperationID: same.OperationID}, {Key: deleted.Key, OperationID: deleted.OperationID}})
	if e != nil {
		t.Fatal(e)
	}
	var oldSnapshot lakerecords.TableSnapshot
	for _, snap := range cut.Snapshots() {
		if snap.Collection == "assets" {
			oldSnapshot = snap.TableSnapshot
		}
	}
	staleReader, _ := lakerecords.NewQueryReader(a, func(context.Context, string) (lakerecords.TableSnapshot, error) { return oldSnapshot, nil })
	if _, e := staleReader.Capture(ctx, tenant, []string{"assets"}, []lakerecords.ReadAfter{{Key: changed.Key, OperationID: changed.OperationID}}); !errors.Is(e, lakerecords.ErrQueryVisibility) {
		t.Fatalf("stale catalog missed completed write: %v", e)
	}
	raw["assets"]["a"], raw["assets"]["new"] = string(changed.Raw), string(inserted.Raw)
	delete(raw["assets"], "b")
	got, e := reader.Execute(ctx, fresh, cat, base, limits)
	want := queryOracle(t, raw, cat, base)
	if e != nil || !reflect.DeepEqual(got.Records, want.Records) {
		t.Fatalf("fresh cut: %+v %v", got, e)
	}
	// An ambiguous queried field must block even a query matching no rows.
	publishQueue(t, a, newQueueWrite(t, a, first.Key.Collection, "bad", `{"owner":"1","owner":"2"}`))
	badCut, e := reader.Capture(ctx, tenant, []string{"assets"}, nil)
	if e != nil {
		t.Fatal(e)
	}
	filter := base
	filter.Mode = "count"
	filter.Predicates = []lakerecords.QueryPredicate{lakeEq("left", "owner", `"absent"`)}
	if got, e = reader.Execute(ctx, badCut, cat, filter, limits); !errors.Is(e, lakerecords.ErrQueryCoverage) || got.Complete {
		t.Fatalf("incomplete evidence became empty answer: %+v %v", got, e)
	}
	// Query cancellation cannot return a valid empty result, and cross-tenant
	// catalogs cannot reinterpret a captured vector.
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if got, e = reader.Execute(cancelled, cut, cat, base, limits); e == nil || got.Complete {
		t.Fatalf("cancelled query answered: %+v %v", got, e)
	}
	wrongTenant := cat
	wrongTenant.Tenant = "other-tenant"
	if _, e = reader.Execute(ctx, cut, wrongTenant, base, limits); !errors.Is(e, lakerecords.ErrQueryPlan) {
		t.Fatalf("cross-tenant cut used: %v", e)
	}
	t.Logf("%d independent-oracle cases before/after live replacements and deletes; pinned snapshots, no-op visibility, compound joins, same-element arrays and exact raw; warehouse=%s", len(plans), warehouse)
}

func TestLakeQueryFailureAndRootArray(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, _, _, a, c := queueFixture(t)
	publishFirstQueryRecord(t, ctx, a, newQueueWrite(t, a, c, "root", `[{"x":"match","v":1},{"x":"other","v":2}]`), newQueueWrite(t, a, c, "root2", `[{"x":"match","v":2},{"x":"match","v":2}]`))
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {Fields: map[string]lakerecords.QueryField{
		"x": {Array: []string{}, Path: []string{"x"}, Type: "string"}, "v": {Array: []string{}, Path: []string{"v"}, Type: "integer"},
	}}}}
	plan := lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count", Predicates: []lakerecords.QueryPredicate{lakeEq("left", "x", `"match"`), lakeEq("left", "v", `2`)}}
	limits := lakerecords.QueryLimits{Rows: 10, Bytes: 4096}
	if got, e := reader.Execute(ctx, cut, cat, plan, limits); e != nil || !got.Complete || got.Count != 1 {
		t.Fatalf("root array correlation: %+v %v", got, e)
	}
	// An unavailable pinned metadata object must fail, never scan latest or
	// reinterpret a missing snapshot as an empty collection.
	missing := cut.Snapshots()[0].TableSnapshot
	missing.MetadataLocation = "s3://lake-preflight/intentionally-missing-query-object.metadata.json"
	broken, _ := lakerecords.NewQueryReader(a, func(context.Context, string) (lakerecords.TableSnapshot, error) { return missing, nil }, lakerecords.QueryReaderOptions{ReuseEngine: os.Getenv("LAKE_QUERY_REUSE") == "1"})
	defer broken.Close()
	opens := 0
	observed := lakerecords.WithQueryEngineObserver(ctx, func(e lakerecords.QueryEngineEvent) {
		if e.Phase == "open" {
			opens++
		}
	})
	badCut, e := broken.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	if got, e := broken.Execute(observed, badCut, cat, plan, limits); e == nil || got.Complete {
		t.Fatalf("missing snapshot answered: %+v %v", got, e)
	}
	missing = cut.Snapshots()[0].TableSnapshot
	recovered, e := broken.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if e != nil {
		t.Fatal(e)
	}
	if got, e := broken.Execute(observed, recovered, cat, plan, limits); e != nil || !got.Complete || got.Count != 1 || opens != 2 {
		t.Fatal("failed reader did not reopen correctly", got, e, opens)
	}
	t.Logf("root arrays keep same-element/parent-distinct semantics; unavailable pinned metadata fails closed; warehouse=%s", warehouse)
}

func TestLakeQueryConcurrent(t *testing.T) {
	testLakeQueryConcurrent(t, false)
}

func TestLakeProjectedQueryConcurrent(t *testing.T) {
	testLakeQueryConcurrent(t, true)
}

func testLakeQueryConcurrent(t *testing.T, projected bool) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	warehouse, db, s, a, c := queueFixture(t)
	if projected {
		var err error
		s, err = s.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
		a, err = lakerecords.NewAdmission(db, s, warehouse)
		if err != nil {
			t.Fatal(err)
		}
	}
	orders := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "orders"}
	customers := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "customers"}
	for _, col := range []jsonprofile.Collection{orders, customers} {
		if err := s.EnsureCollection(ctx, col); err != nil {
			t.Fatal(err)
		}
	}
	order := newQueueWrite(t, a, orders, "order", `{"customer":"C","total":9007199254740993}`)
	publishQueue(t, a, order)
	publishQueue(t, a, newQueueWrite(t, a, customers, "C", `{"number":"C"}`))
	cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{
		"orders":    {Fields: map[string]lakerecords.QueryField{"customer": {Path: []string{"customer"}, Type: "string"}, "total": {Path: []string{"total"}, Type: "integer"}}},
		"customers": {Fields: map[string]lakerecords.QueryField{"number": {Path: []string{"number"}, Type: "string"}}},
	}, Relations: map[string]lakerecords.QueryRelation{"purchase": {Left: "orders", Right: "customers", Pairs: []lakerecords.QueryPair{{Left: "customer", Right: "number"}}}}}
	reader := lakeQueryReader(t, a, warehouse)
	cut, err := reader.Capture(ctx, c.TenantID, []string{"orders", "customers"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	emptyCat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {}}}
	if got, e := reader.Execute(ctx, empty, emptyCat, lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096}); e != nil || got.Count != 0 || !got.Complete {
		t.Fatalf("empty pinned table: %+v %v", got, e)
	}
	staged := make(chan struct{}, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/transactions/commit") {
			select {
			case staged <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-ctx.Done():
				return false
			}
		}
		return true
	}, nil)
	writerStore, _ := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
	writer, _ := lakerecords.NewAdmission(db, writerStore, warehouse)
	change := newQueueWrite(t, a, orders, "order", `{"customer":"C","total":17}`)
	if _, err = a.Submit(ctx, []lakerecords.Write{change}); err != nil {
		t.Fatal(err)
	}
	if _, err = reader.Capture(ctx, c.TenantID, []string{"orders"}, []lakerecords.ReadAfter{{Key: change.Key, OperationID: change.OperationID}}); !errors.Is(err, lakerecords.ErrQueryVisibility) {
		t.Fatalf("pending claimed visible: %v", err)
	}
	done := make(chan error, 1)
	go func() { _, e := writer.Step(ctx); done <- e }()
	select {
	case <-staged:
	case e := <-done:
		t.Fatalf("writer did not stage: %v", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	plan := lakerecords.QueryPlan{Relation: "purchase", Output: "left", Mode: "sum", SumField: "total"}
	limits := lakerecords.QueryLimits{Rows: 10, Bytes: 4096}
	checkOld := func() {
		t.Helper()
		for _, grouped := range []bool{false, true} {
			candidate := plan
			if grouped {
				candidate.GroupBy = []string{"customer"}
			}
			got, e := reader.Execute(ctx, cut, cat, candidate, limits)
			if e != nil || got.Count != 1 || got.Sum == nil || *got.Sum != "9007199254740993" {
				t.Fatalf("read blocked or mixed states: %+v %v", got, e)
			}
			if grouped && (len(got.Groups) != 1 || got.Groups[0].Count != 1 || got.Groups[0].Sum == nil || *got.Groups[0].Sum != "9007199254740993") {
				t.Fatal("grouped held result incorrect")
			}
		}
	}
	checkOld() // Must complete before the paused writer is released.
	close(release)
	for i := 0; i < 4; i++ {
		checkOld()
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	fresh, e := reader.Capture(ctx, c.TenantID, []string{"orders", "customers"}, []lakerecords.ReadAfter{{Key: change.Key, OperationID: change.OperationID}})
	if e != nil {
		t.Fatal(e)
	}
	got, e := reader.Execute(ctx, fresh, cat, plan, limits)
	if e != nil || got.Sum == nil || *got.Sum != "17" {
		t.Fatalf("new cut did not see completed write: %+v %v", got, e)
	}
	// Previously empty cut must stay empty after its first real publication.
	publishFirstQueryRecord(t, ctx, a, newQueueWrite(t, a, c, "new", `{}`))
	if got, e = reader.Execute(ctx, empty, emptyCat, lakerecords.QueryPlan{Collection: c.CollectionID, Output: "left", Mode: "count"}, limits); e != nil || got.Count != 0 {
		t.Fatalf("empty cut scanned latest: %+v %v", got, e)
	}
	t.Logf("non-IT compound query reads while publication is paused, remains stable during commit; new cut sees receipt, old empty cut stays empty; warehouse=%s", warehouse)
}

// First publication after holding an empty cut may return an unknown verification
// outcome. Exercise normal automatic reconciliation, without resubmission or
// relaxing receipt/held-empty assertions. This helper is only for that fixture.
func publishFirstQueryRecord(t *testing.T, ctx context.Context, a *lakerecords.Admission, writes ...lakerecords.Write) {
	t.Helper()
	receipts, e := a.Submit(ctx, writes)
	if e != nil {
		t.Fatal(e)
	}
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	fatalWorker := make(chan error, 1)
	go func() {
		defer close(done)
		failures := 0
		_ = a.Run(workerCtx, 20*time.Millisecond, func(e error) {
			if workerCtx.Err() != nil {
				return
			}
			failures++
			t.Logf("QUERY_FIRST_PUBLICATION_RECOVERY attempt=%d error=%v", failures, e)
			if !errors.Is(e, lakerecords.ErrUnknown) || failures > 3 {
				select {
				case fatalWorker <- e:
				default:
				}
				stop()
			}
		})
	}()
	defer func() { stop(); <-done }()
	for i, w := range writes {
		waitReceipt(t, a, w, receipts[i].Revision)
	}
	stop()
	<-done
	select {
	case e := <-fatalWorker:
		t.Fatal(e)
	default:
	}
}
