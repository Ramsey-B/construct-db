package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestQueryFieldContractOnUnprofiledData(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = ensureQueryContractValidator(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, raw string
		f         QueryField
		valid     bool
	}{
		{"string", `{"x":"new"}`, QueryField{Path: []string{"x"}, Type: "string"}, true},
		{"missing", `{}`, QueryField{Path: []string{"x"}, Type: "string"}, true},
		{"null", `{"x":null}`, QueryField{Path: []string{"x"}, Type: "string"}, true},
		{"unrelated", `{"x":"ok","other":[1,false]}`, QueryField{Path: []string{"x"}, Type: "string"}, true},
		{"wrong_scalar", `{"x":3}`, QueryField{Path: []string{"x"}, Type: "string"}, false},
		{"object_instead", `{"x":{}}`, QueryField{Path: []string{"x"}, Type: "string"}, false},
		{"boolean", `{"x":false}`, QueryField{Path: []string{"x"}, Type: "boolean"}, true},
		{"boolean_string", `{"x":"false"}`, QueryField{Path: []string{"x"}, Type: "boolean"}, false},
		{"large_integer", `{"x":9007199254740993}`, QueryField{Path: []string{"x"}, Type: "integer"}, true},
		{"minimum_integer", `{"x":-9223372036854775808}`, QueryField{Path: []string{"x"}, Type: "integer"}, true},
		{"overflow", `{"x":9223372036854775808}`, QueryField{Path: []string{"x"}, Type: "integer"}, false},
		{"decimal", `{"x":1.0}`, QueryField{Path: []string{"x"}, Type: "integer"}, false},
		{"exponent", `{"x":1e2}`, QueryField{Path: []string{"x"}, Type: "integer"}, false},
		{"object_parent", `{"p":{"x":"yes"}}`, QueryField{Path: []string{"p", "x"}, Type: "string"}, true},
		{"null_parent", `{"p":null}`, QueryField{Path: []string{"p", "x"}, Type: "string"}, true},
		{"changed_parent", `{"p":[{"x":"yes"}]}`, QueryField{Path: []string{"p", "x"}, Type: "string"}, false},
		{"array", `{"a":[{"x":"a"},{"x":"b"}]}`, QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, true},
		{"empty_array", `{"a":[]}`, QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, true},
		{"null_array", `{"a":null}`, QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, true},
		{"changed_array", `{"a":{"x":"a"}}`, QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, false},
		{"bad_nonmatching_element", `{"a":[{"x":"wanted"},{"x":17}]}`, QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, false},
		{"changed_element_shape", `{"a":[{"x":"wanted"},17]}`, QueryField{Array: []string{"a"}, Path: []string{"x"}, Type: "string"}, false},
		{"root_array", `["a","b"]`, QueryField{Array: []string{}, Path: []string{}, Type: "string"}, true},
		{"nested_array", `{"a":[{"b":[{"x":"yes"}]}]}`, QueryField{Array: []string{"a"}, Nested: [][]string{{"b"}}, Path: []string{"x"}, Type: "string"}, true},
		{"nested_array_drift", `{"a":[{"b":{"x":"yes"}}]}`, QueryField{Array: []string{"a"}, Nested: [][]string{{"b"}}, Path: []string{"x"}, Type: "string"}, false},
		{"whitespace_root", " \t\r\n{\"x\":\"yes\"}", QueryField{Path: []string{"x"}, Type: "string"}, true},
		{"null_root", " \t\r\nnull", QueryField{Path: []string{"x"}, Type: "string"}, true},
		{"array_parent_not_pointer", `{"a":[{"x":"yes"}]}`, QueryField{Path: []string{"a", "0", "x"}, Type: "string"}, false},
		{"escaped_pointer", `{"a/b":{"~x":"yes"}}`, QueryField{Path: []string{"a/b", "~x"}, Type: "string"}, true},
		{"scalar_root", `false`, QueryField{Path: []string{"x"}, Type: "string"}, false},
		{"integer_root", `9007199254740993`, QueryField{Path: []string{}, Type: "integer"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var q querySQL
			input := q.param(tc.raw)
			guard, err := q.schemaContractGuard("input", []QueryField{tc.f})
			if err != nil {
				t.Fatal(err)
			}
			var blocked int
			if err = db.QueryRow("WITH input AS (SELECT "+input+"::JSON j) "+guard, q.args...).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if (blocked == 0) != tc.valid || (blocked != 0 && blocked != -1) {
				t.Fatal("contract guard", blocked)
			}
		})
	}
}

// An unrelated large string must not become a correlated hash-join key for
// every array field contract. Keep the engine budget fixed as payload grows.
func TestQueryArrayContractLargeUnrelatedPayload(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = ensureQueryContractValidator(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`SET memory_limit='256MB'; SET threads=2; CREATE TABLE input(j JSON)`); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < 512; start += 32 {
		if _, err = db.Exec(`INSERT INTO input SELECT json_object('padding',repeat(md5(i::VARCHAR),2048),'a',json('[{"x":"yes","active":true}]')) FROM range(?,?) r(i)`, start, start+32); err != nil {
			t.Fatal(err)
		}
	}
	var q querySQL
	guard, err := q.schemaContractGuard("input", []QueryField{
		{Array: []string{"a"}, Path: []string{"x"}, Type: "string"},
		{Array: []string{"a"}, Path: []string{"active"}, Type: "boolean"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []struct {
		name, sql string
		args      []any
		want      int
	}{
		{"count", `SELECT count(*) FROM input`, nil, 512},
		{"root_type", `SELECT count(*) FILTER (WHERE json_type(j)='OBJECT') FROM input`, nil, 512},
		{"array_extract", `SELECT sum(json_array_length(json_extract(j,'/a'))) FROM input`, nil, 512},
		{"contract", guard, q.args, 0},
	} {
		var result int
		err = db.QueryRow(phase.sql, phase.args...).Scan(&result)
		if err != nil || result != phase.want {
			t.Fatalf("phase=%s result=%d error=%v", phase.name, result, err)
		}
	}
}

func TestQuerySchemaMismatchCannotCancelIntegrityFailure(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		checks []string
		want   int
	}{
		{[]string{"SELECT -1 blocked", "SELECT 1 blocked"}, 1},
		{[]string{"SELECT -1 blocked", "SELECT 0 blocked"}, -1},
		{[]string{"SELECT 0 blocked", "SELECT 0 blocked"}, 0},
	} {
		var got int
		if err := db.QueryRow("WITH " + queryCoverageCTE(tc.checks) + " SELECT blocked FROM coverage").Scan(&got); err != nil || got != tc.want {
			t.Fatal(got, err)
		}
	}
	q := pageSQLFixture(map[string]string{"a": `{}`}, "-1")
	w := queryspec.RecordPageRequest{Limits: queryspec.Limits{Rows: 10, Bytes: 1024}}
	if err := q.recordPageQuery(w); err != nil {
		t.Fatal(err)
	}
	if _, err := executeRecordPage(context.Background(), db, q, QueryCut{}, w); !errors.Is(err, ErrQuerySchemaChanged) {
		t.Fatal(err)
	}
}

func TestQueryGenerationDoesNotRequireCurrentProfile(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "whole", Snapshot: "old"}
	p, err := jsonprofile.New(source, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"x":"a"}`)); err != nil {
		t.Fatal(err)
	}
	g := schemacatalog.Generation{Revision: 1, Profile: p.Summary()}
	current := source
	current.Snapshot = "new"
	if err = requireQueryGeneration(g, current); err != nil || !queryCollection(g, current).ValidateTypes {
		t.Fatal("profile lag blocked", err)
	}
	if queryCollection(g, source).ValidateTypes {
		t.Fatal("matching evidence unnecessarily rescanned")
	}
	other := current
	other.TenantID = "other"
	if requireQueryGeneration(g, other) == nil {
		t.Fatal("cross-tenant contract accepted")
	}
	other = current
	other.Slice = "partial-population"
	if requireQueryGeneration(g, other) == nil {
		t.Fatal("different population contract accepted")
	}
	g.Profile.Complete = false
	if requireQueryGeneration(g, current) == nil {
		t.Fatal("incomplete metadata accepted")
	}
}

type headerOnlyCatalog struct {
	schemacatalog.Catalog
	g     schemacatalog.Generation
	reads int
}

func (c *headerOnlyCatalog) Header(_ context.Context, collection jsonprofile.Collection) (schemacatalog.Generation, error) {
	c.reads++
	if c.g.Profile.Source.Collection != collection {
		return schemacatalog.Generation{}, schemacatalog.ErrNotFound
	}
	return c.g, nil
}

func TestPublishedSchemaHasNoDataPlaneDependency(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: "whole", Snapshot: "published"}
	p, err := jsonprofile.New(source, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"x":1}`)); err != nil {
		t.Fatal(err)
	}
	repo := &headerOnlyCatalog{g: schemacatalog.Generation{Revision: 1, Profile: p.Summary()}}
	api := &CollectionAPI{repo: repo} // Deliberately no admission, reader or bucket client.
	g, err := api.PublishedSchema(context.Background(), source.Collection)
	if err != nil || g.State != "ready" || g.Source != "published" || repo.reads != 1 {
		t.Fatal(g, err, repo.reads)
	}
	other := source.Collection
	other.TenantID = "other"
	g, err = api.PublishedSchema(context.Background(), other)
	if err != nil || g.State != "missing" {
		t.Fatal("tenant isolation", g, err)
	}
}
