package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func queryUnitCatalog() QueryCatalog {
	return QueryCatalog{Tenant: "t", Collections: map[string]QueryCollection{"c": {Fields: map[string]QueryField{"x": {Path: []string{"a.b", "/~[]'"}, Type: "string"}, "n": {Path: []string{"n"}, Type: "integer"}}}}}
}

func TestLakeQueryValidation(t *testing.T) {
	for _, b := range []string{`{"mode":"count","mode":"records"}`, `{"Mode":"count"}`, `{"predicates":[{"Field":"x"}]}`, `{"sql":"drop table x"}`, `null`, `{} {}`, `{"mode":"count","nested":{"x":1,"x":2}}`} {
		if _, err := DecodeQueryPlan([]byte(b)); !errors.Is(err, ErrQueryPlan) {
			t.Fatalf("accepted %q: %v", b, err)
		}
	}
	if _, err := DecodeQueryPlan([]byte(`{"collection":"c","output":"left","mode":"count"}`)); err != nil {
		t.Fatal(err)
	}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	cat := queryUnitCatalog()
	base := QueryPlan{Collection: "c", Output: "left", Mode: "count"}
	for _, mutate := range []func(*QueryPlan){
		func(p *QueryPlan) { p.Collection = "missing" }, func(p *QueryPlan) { p.Output = "right" }, func(p *QueryPlan) { p.Relation = "unapproved" }, func(p *QueryPlan) { p.SumField = "n" }, func(p *QueryPlan) { p.Mode = "sql" },
		func(p *QueryPlan) { p.Predicates = []QueryPredicate{{Side: "right", Field: "x", Op: "missing"}} },
		func(p *QueryPlan) {
			p.Predicates = []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(`1`)}}
		},
		func(p *QueryPlan) {
			p.Predicates = []QueryPredicate{{Side: "left", Field: "n", Op: "eq", Value: json.RawMessage(`9007199254740993.0`)}}
		},
	} {
		p := base
		mutate(&p)
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1024}); !errors.Is(err, ErrQueryPlan) {
			t.Fatalf("invalid plan %+v: %v", p, err)
		}
	}
	p := base
	p.Predicates = []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(`"'); DROP TABLE x; --"`)}}
	q, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1024})
	if err != nil || strings.Contains(q.text, "DROP TABLE") || strings.Contains(q.text, "a.b") {
		t.Fatalf("unparameterized value/path: %v", err)
	}
	cat.Tenant = "other"
	if _, err = compileLakeQuery(cut, cat, base, QueryLimits{10, 1024}); !errors.Is(err, ErrQueryPlan) {
		t.Fatal("tenant mismatch accepted")
	}
	r := &QueryReader{}
	for _, cut := range []QueryCut{{}, {reader: r, tables: map[string]TableSnapshot{"c": {}}, until: time.Now().Add(-time.Second)}} {
		if _, err := r.Execute(context.Background(), cut, cat, base, QueryLimits{10, 1024}); !errors.Is(err, ErrQueryCut) {
			t.Fatal("invalid cut reached database")
		}
	}
}

func TestQueryLiteralTypesRemainStrict(t *testing.T) {
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	cat := queryUnitCatalog()
	for _, literal := range []string{"0042", "42", "false", "03.10", "null", "4.2e1"} {
		value, _ := json.Marshal(literal)
		p := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: value}}}
		q, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1024})
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, arg := range q.args {
			if text, ok := arg.(string); ok && text == literal {
				found = true
			}
		}
		if !found {
			t.Fatalf("literal spelling/type changed: %q", literal)
		}
		p.Predicates[0].Op = "gt"
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1024}); !errors.Is(err, ErrQueryPlan) {
			t.Fatal("string ordering accepted", literal)
		}
	}
	for _, raw := range []string{`42`, `false`, `null`} {
		p := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: "x", Op: "eq", Value: json.RawMessage(raw)}}}
		if _, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1024}); !errors.Is(err, ErrQueryPlan) {
			t.Fatal("non-string equality coerced to string", raw)
		}
	}
}

func TestRESTPublishedSnapshot(t *testing.T) {
	current := int64(30)
	mode := "valid"
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/c_table") {
			t.Error("unexpected table lookup")
		}
		switch mode {
		case "missing":
			w.WriteHeader(http.StatusNotFound)
			return
		case "forbidden":
			w.WriteHeader(http.StatusForbidden)
			return
		case "http":
			w.WriteHeader(503)
			return
		case "large":
			fmt.Fprint(w, strings.Repeat("x", (8<<20)+1))
			return
		case "empty":
			fmt.Fprint(w, `{"metadata-location":"s3://bucket/table/metadata/v1.metadata.json","metadata":{"format-version":2,"table-uuid":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","current-snapshot-id":-1,"snapshots":[]}}`)
			return
		}
		fmt.Fprintf(w, `{"metadata-location":"s3://bucket/table/metadata/v1.metadata.json","metadata":{"format-version":2,"table-uuid":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa","properties":{"comment":"root-marker"},"current-snapshot-id":%d,"snapshots":[{"snapshot-id":20,"manifest-list":"s3://bucket/old.avro","summary":{"total-records":"999999","jsonstorage.bulk.operation":"old"}},{"snapshot-id":30,"manifest-list":"s3://bucket/current.avro","summary":{"total-records":"17","jsonstorage.bulk.operation":"page","jsonstorage.bulk.existing-page-proof":"receipt-proof"}},{"snapshot-id":99}]}}`, current)
	})
	client := &http.Client{Transport: queryTestTransport(func(req *http.Request) (*http.Response, error) {
		if mode == "transport" {
			return nil, errors.New("catalog unavailable")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Result(), nil
	})}
	load, err := RESTSnapshotLoader(client, "http://catalog.invalid/tables")
	if err != nil {
		t.Fatal(err)
	}
	s, err := load(context.Background(), "c_table")
	if err != nil || s.SnapshotID != 30 {
		t.Fatalf("selected history instead of published pointer: %+v %v", s, err)
	}
	if s.registrationMarker != "root-marker" || s.registrationOperation != "page" || s.registrationProof != "receipt-proof" {
		t.Fatal("native registration binding lost or selected from history", s)
	}
	if s.manifestList != "s3://bucket/current.avro" || s.manifestSnapshot != 30 {
		t.Fatal("native manifest selected from another snapshot", s)
	}
	if s.recordCountSnapshot != 30 || s.recordCountUpperBound != 17 {
		t.Fatal("physical row bound taken from another snapshot", s)
	}
	mode = "missing"
	if _, err = load(context.Background(), "c_table"); !errors.Is(err, ErrQueryTableNotFound) || !errors.Is(err, ErrQueryCut) {
		t.Fatal("explicit catalog absence not distinguished", err)
	}
	mode = "transport"
	if _, err = load(context.Background(), "c_table"); err == nil || errors.Is(err, ErrQueryTableNotFound) {
		t.Fatal("transport failure mistaken for absence", err)
	}
	for _, m := range []string{"http", "forbidden", "large"} {
		mode = m
		if _, err = load(context.Background(), "c_table"); !errors.Is(err, ErrQueryCut) || errors.Is(err, ErrQueryTableNotFound) {
			t.Fatalf("invalid response: %v", err)
		}
	}
	mode = "empty"
	if s, err = load(context.Background(), "c_table"); err != nil || s.SnapshotID != 0 {
		t.Fatalf("empty snapshot: %+v %v", s, err)
	}
	mode = "valid"
	for _, bad := range []int64{777, 0, -2} {
		current = bad
		if _, err = load(context.Background(), "c_table"); !errors.Is(err, ErrQueryCut) {
			t.Fatal("invalid/unlisted published snapshot accepted")
		}
	}
	if _, err = load(context.Background(), "x/../other"); !errors.Is(err, ErrQueryCut) {
		t.Fatal("unsafe table alias accepted")
	}
}

type queryTestTransport func(*http.Request) (*http.Response, error)

func (f queryTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
