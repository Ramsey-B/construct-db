package lakerecords

import (
	"database/sql"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestQueryProfileEvidencePreservesJSON(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, raw := range []string{
		`{}`, `null`, `[]`, `invalid`,
		`{"version":"v","source":{"tenant_id":"t","collection_id":"c","slice":"i","snapshot":"1"},"coverage_complete":true}`,
		`{"version":4,"source":false,"coverage_complete":"true","incomplete_reasons":"bad"}`,
		`{"version":null,"source":null,"coverage_complete":null,"incomplete_reasons":null}`,
		`{"coverage_complete":false,"incomplete_reasons":["duplicate_object_keys",true,null]}`,
		`{"version":"first","version":"second","source":{"slice":"one","slice":"two"}}`,
		`{"fields":["` + strings.Repeat("unused", 100000) + `"],"coverage_complete":true}`,
	} {
		var equal bool
		err = db.QueryRow(`WITH input AS (SELECT ?::BLOB profile_json), projected AS (SELECT `+queryProfileEvidence+` p,TRY_CAST(decode(profile_json) AS JSON) original FROM input) SELECT p[1] IS NOT DISTINCT FROM json_extract(original,'/version') AND p[2] IS NOT DISTINCT FROM json_extract(original,'/source') AND p[3] IS NOT DISTINCT FROM json_extract(original,'/coverage_complete') AND p[4] IS NOT DISTINCT FROM json_extract(original,'/incomplete_reasons') FROM projected`, []byte(raw)).Scan(&equal)
		if err != nil || !equal {
			t.Fatal("coverage JSON changed", err)
		}
	}
}

func TestFieldCoverageCompilerParameters(t *testing.T) {
	cat := queryUnitCatalog()
	cat.Collections["c"].Fields["array"] = QueryField{Array: []string{"a.b", "items"}, Path: []string{"owner", "id"}, Type: "string"}
	cat.Collections["c"].Fields["root"] = QueryField{Array: []string{}, Path: []string{"owner"}, Type: "string"}
	cut := QueryCut{tenant: "t", tables: map[string]TableSnapshot{"c": {}}}
	for _, id := range []string{"x", "array", "root"} {
		p := QueryPlan{Collection: "c", Output: "left", Mode: "count", Predicates: []QueryPredicate{{Side: "left", Field: id, Op: "eq", Value: json.RawMessage(`"match"`)}}}
		q, err := compileLakeQuery(cut, cat, p, QueryLimits{10, 1024})
		if err != nil {
			t.Fatal(err)
		}
		main, err := bindQueryStatement(q.text, q.args)
		if err != nil {
			t.Fatal(err)
		}
		statements := append([]querySourceCheck{main}, q.checks...)
		covered := false
		for _, statement := range statements {
			seen := map[int]bool{}
			for _, match := range regexp.MustCompile(`\$([0-9]+)`).FindAllStringSubmatch(statement.text, -1) {
				n, _ := strconv.Atoi(match[1])
				if n < 1 || n > len(statement.args) {
					t.Fatalf("unbound parameter %d", n)
				}
				seen[n] = true
			}
			if len(seen) != len(statement.args) {
				t.Fatalf("unused SQL parameters: %d used / %d provided", len(seen), len(statement.args))
			}
			covered = covered || strings.Contains(statement.text, "list_filter(json_keys(")
			if strings.Contains(statement.text, "a.b") || strings.Contains(statement.text, "'match'") {
				t.Fatal("unparameterized statement")
			}
		}
		if !covered {
			t.Fatal("coverage guard missing")
		}
	}
}

func TestFieldCoveragePathValidation(t *testing.T) {
	for _, f := range []QueryField{
		{Path: make([]string, 17)}, {Path: []string{strings.Repeat("x", 256)}}, {Path: []string{"nul\x00"}},
		{Array: make([]string, 17)}, {Array: []string{"nul\x00"}}, {Array: []string{}, Path: []string{"\xff"}},
	} {
		var q querySQL
		if _, err := q.fieldCoverage("j", f); err == nil {
			t.Fatal("unsafe coverage path accepted")
		}
	}
}
