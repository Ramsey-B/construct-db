package lakerecords

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/queryspec/querytest"
)

// The old SQL conversion is retained only as a small independent v2 encoding
// oracle. Production no longer compiles this memory-amplifying expression.
// Convert a certified compact source once, during artifact preparation. Values
// become native Parquet primitives and lists, not JSON strings. Arrays are
// transformed in place; no sibling product or collection-sized Go buffer exists.
func (q *querySQL) typedProjectionValueOracle(p scalarProjection, node *queryspec.TypedProjectionNode, base, ordinal string, depth int) (string, error) {
	parts := []string{"ordinal:=" + ordinal}
	for _, i := range node.Fields {
		f := p.Fields[i]
		value, typ, err := q.value(base, f)
		if err != nil {
			return "", err
		}
		parts = append(parts, fmt.Sprintf("f%d_v:=%s,f%d_s:=%s", i, value, i, typedPresenceSQLOracle(typ)))
	}
	for _, child := range node.Children {
		value, err := q.path(base, child.Path)
		if err != nil {
			return "", err
		}
		member, index := fmt.Sprintf("tv%d", depth), fmt.Sprintf("ti%d", depth)
		item, err := q.typedProjectionValueOracle(p, child, "coalesce("+member+",'null'::JSON)", index+"-1", depth+1)
		if err != nil {
			return "", err
		}
		parts = append(parts, child.Alias+":=struct_pack(s:="+typedPresenceSQLOracle("json_type("+value+")")+",items:=list_transform(TRY_CAST("+value+" AS JSON[]),("+member+","+index+")->"+item+"))")
	}
	return "struct_pack(" + strings.Join(parts, ",") + ")", nil
}

func typedPresenceSQLOracle(typ string) string {
	return "CASE WHEN " + typ + " IS NULL THEN 1 WHEN " + typ + "='NULL' THEN 2 ELSE 4 END::INTEGER"
}

func TestTypedProjectionConverterEncoding(t *testing.T) {
	db := stageTestDB(t)
	ctx := context.Background()
	cat, records, _ := querytest.PlanFixture()
	nested := scalarProjection{Alias: "p_0001", Path: []string{}, Type: subtreeProjectionType, Fields: []QueryField{
		{Path: []string{"a/b", "~key"}, Type: "integer"},
		{Array: []string{"0"}, Path: []string{"a.b"}, Type: "string"},
		{Array: []string{"0"}, Nested: [][]string{{"children"}}, Path: []string{"flag"}, Type: "boolean"},
	}}
	layout := preparedDecisionLayouts(cat)["assets"][0]
	var docs []string
	for _, raw := range records["assets"] {
		docs = append(docs, raw)
	}
	for _, test := range []struct {
		p    scalarProjection
		docs []string
	}{
		{layout, append(docs, "{}", "null", `{"links":null}`, `{"links":[]}`, `{"links":[null,{},{"user":null}]}`)},
		{nested, []string{`{}`, `{"a/b":{"~key":-9223372036854775808},"0":[{"a.b":"雪\\\"é","children":[{"flag":false},null,{},{"flag":null}]},{"children":[]},{"children":null},{}]}`, `{"a/b":{"~key":null},"0":null}`}},
	} {
		if err := ensureTypedProjectionConverter(ctx, db, test.p); err != nil {
			t.Fatal(err)
		}
		// Repeated registration must reuse one immutable converter in this engine.
		if err := ensureTypedProjectionConverter(ctx, db, test.p); err != nil {
			t.Fatal(err)
		}
		node, err := queryspec.TypedProjectionTree(test.p)
		if err != nil {
			t.Fatal(err)
		}
		q := querySQL{}
		expression, err := q.typedProjectionValueOracle(test.p, node, "j", "0::BIGINT", 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, raw := range test.docs {
			args := append(append([]any(nil), q.args...), raw)
			statement := "SELECT CAST(to_json(" + expression + ") AS VARCHAR),CAST(to_json(" + typedProjectionFunction(test.p) + "(CAST(j AS VARCHAR))) AS VARCHAR) FROM (SELECT CAST($" + fmt.Sprint(len(args)) + " AS JSON) j)"
			var before, after string
			if err = db.QueryRowContext(ctx, statement, args...).Scan(&before, &after); err != nil {
				t.Fatal(raw, err)
			}
			if before != after {
				t.Fatalf("v2 representation changed for %s:\n%s\n%s", raw, before, after)
			}
		}
	}
}
