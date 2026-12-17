package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
)

func TestQueryStatementParameters(t *testing.T) {
	q, err := bindQueryStatement("SELECT $3,$1,$3", []any{"$3 literal", 42, true, "unused"})
	if err != nil || q.text != "SELECT $1,$2,$1" || !reflect.DeepEqual(q.args, []any{true, "$3 literal"}) {
		t.Fatal(q, err)
	}
	for _, s := range []string{"SELECT $0", "SELECT $5", "SELECT $99999999999999999999999999999"} {
		if _, err = bindQueryStatement(s, []any{1}); !errors.Is(err, ErrQueryPlan) {
			t.Fatal(s, err)
		}
	}
}

func TestQuerySourceCheckPrecedence(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		checks []string
		want   int64
		err    error
	}{
		{[]string{"SELECT 0", "SELECT -1", "SELECT 0"}, -1, nil},
		{[]string{"SELECT -1", "SELECT 1"}, 0, ErrQueryCoverage},
		{[]string{"SELECT -2"}, 0, ErrEvidence},
	} {
		q := querySQL{sourceCheckArg: 1, args: []any{int64(0)}}
		for _, check := range tc.checks {
			q.checks = append(q.checks, querySourceCheck{text: check})
		}
		got, err := q.checkSources(context.Background(), db)
		if !errors.Is(err, tc.err) {
			t.Fatal(err, tc.err)
		}
		if err == nil && got.args[0] != tc.want {
			t.Fatal(got.args)
		}
		if q.args[0] != int64(0) {
			t.Fatal("shared parameter slice mutated")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	q := querySQL{checks: []querySourceCheck{{text: "SELECT 0"}}}
	if _, err = q.checkSources(ctx, db); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestQueryRawValueTraversalEquivalent(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, raw := range []string{`{}`, `null`, `true`, `["one"]`, `{"a":null}`, `{"a":[{"x":"bad"}]}`, `{"a":{"0":{"x":"good"},"b":false}}`, `{"a/b":{"~x":null}}`, " \t\r\n{\"a\":{\"b\":3}}"} {
		for _, path := range [][]string{{}, {"a"}, {"a", "b"}, {"a", "0", "x"}, {"a/b", "~x"}} {
			var q querySQL
			input := q.param(raw)
			original, err := q.path("CAST("+input+" AS JSON)", path)
			if err != nil {
				t.Fatal(err)
			}
			fields := []QueryField{{Path: path, Type: "string"}}
			narrow, err := q.rawValueSide("side", "(SELECT 'id' record_id,1 revision,'hash' content_hash,encode("+input+") raw_bytes,false deleted,'t' tenant_id,'c' collection_id)", q.param("t"), q.param("c"), fields, true)
			if err != nil {
				t.Fatal(err)
			}
			if err = q.bindRawValues("b.j", "b.", fields); err != nil {
				t.Fatal(err)
			}
			value, err := q.path("b.j", path)
			if err != nil {
				t.Fatal(err)
			}
			var same bool
			if q, err = q.checkSources(context.Background(), db); err != nil {
				t.Fatal(err)
			}
			// JSON extraction may remove outer whitespace at the root. Compare
			// JSON values (including SQL missing vs JSON null), not raw rendering;
			// record output is fetched separately as its exact original bytes.
			err = db.QueryRow("WITH "+narrow+" SELECT json_extract("+original+",'') IS NOT DISTINCT FROM json_extract("+value+",'') FROM side_base b", q.args...).Scan(&same)
			if err != nil || !same {
				t.Fatal(raw, path, same, err)
			}
		}
	}
}
