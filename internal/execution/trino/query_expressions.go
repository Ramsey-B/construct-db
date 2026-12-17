package trino

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// queryExpressions lowers trusted field contracts and validated predicates, not
// model SQL. This is the T2 dialect layer; source admission, full-source guards,
// result decoding and remote-query lifetime are required before host cutover.
type queryExpressions struct {
	parameters       []any
	ctes             []string
	lambdaID         int
	prepared         map[string]*preparedQueryNode
	projected        map[string]map[string]preparedValue
	hydration        *recordHydration
	fileScanBranches int // optional extra base-source branches; OR may reuse them
}

// jsonDocument is the only permitted raw-to-JSON entry for this dialect. Trino
// 483 json_parse uses a BigDecimal canonicalizer which changes 4.2e1 to 42,
// losing the integer-versus-decimal distinction before field validation. Root
// extraction preserves that token category. Full syntax/duplicate-key/UTF-8
// admission remains a separate whole-source guard, not this expression's job.
func (*queryExpressions) jsonDocument(raw string) string {
	return "json_extract(" + raw + ",'$')"
}

// Each value is bound once in a one-row relation. Reusing an expression does not
// duplicate positional placeholders. The enclosing query must CROSS JOIN
// query_parameters p. Caller text never enters the prepared statement body.
func (q *queryExpressions) param(value any) string {
	name := fmt.Sprintf("p.p%d", len(q.parameters))
	q.parameters = append(q.parameters, value)
	return name
}

func (q *queryExpressions) statement(body string) (string, error) {
	if len(body) == 0 {
		return "", queryspec.ErrPlan
	}
	var columns, values []string
	for i, value := range q.parameters {
		var typ, encoded string
		switch v := value.(type) {
		case string:
			if !utf8.ValidString(v) {
				return "", queryspec.ErrPlan
			}
			typ = "VARCHAR"
			// SQL expressions in USING are compiler-owned. Hex transport also
			// preserves NUL/control characters without SQL lexical ambiguity.
			encoded = "from_utf8(X'" + hex.EncodeToString([]byte(v)) + "')"
		case int64:
			typ, encoded = "BIGINT", "CAST("+literal(strconv.FormatInt(v, 10))+" AS BIGINT)"
		case bool:
			typ, encoded = "BOOLEAN", strconv.FormatBool(v)
		default:
			return "", queryspec.ErrPlan
		}
		columns = append(columns, fmt.Sprintf("CAST(? AS %s) p%d", typ, i))
		values = append(values, encoded)
	}
	if len(columns) == 0 {
		columns = []string{"TRUE unused"}
	}
	ctes := append([]string{"query_parameters AS (SELECT " + strings.Join(columns, ",") + ")"}, q.ctes...)
	text := "EXECUTE IMMEDIATE " + literal("WITH "+strings.Join(ctes, ",\n")+" "+body)
	if len(values) > 0 {
		text += " USING " + strings.Join(values, ",")
	}
	if len(text) > 1<<20 {
		return "", queryspec.ErrPlan
	}
	return text, nil
}

// Compiler-owned single-member paths, never caller JSONPath programs. Check each
// parent is an object so numeric keys cannot become array indexes. Unlike MAP
// casts, extraction does not reject unrelated duplicate members. Source coverage
// must prove each referenced member unambiguous before this value can be used.
func (q *queryExpressions) path(base string, path []string) (string, error) {
	if err := queryspec.ValidatePath(path); err != nil {
		return "", err
	}
	if len(path) == 0 {
		return base, nil
	}
	var steps []string
	for _, key := range path {
		// Trino 483's quoted-subscript tokenizer escapes only quote/backslash;
		// controls and Unicode remain literal characters, transported via hex.
		steps = append(steps, q.param(objectStep(key)))
	}
	// reduce avoids exponential expression duplication for deep object paths.
	return "reduce(ARRAY[" + strings.Join(steps, ",") + "]," + base + ",(path_node,path_step) -> IF(substr(json_format(path_node),1,1)='{',json_extract(path_node,path_step),CAST(NULL AS JSON)),path_node -> path_node)", nil
}

func objectStep(key string) string {
	return `$["` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(key) + `"]`
}

// JSON's lexical representation preserves null versus absent, strings versus
// numbers, and integer spelling. Trino's bare casts are deliberately not used:
// they coerce strings/booleans/fractions to apparently valid numeric keys.
func (q *queryExpressions) value(base string, f queryspec.Field) (value, kind string, err error) {
	if v, ok := q.projected[base][preparedFieldKey(f)]; ok {
		return v.value, v.kind, nil
	}
	j, err := q.path(base, f.Path)
	if err != nil {
		return "", "", err
	}
	text := "json_format(" + j + ")"
	kind = "CASE WHEN " + j + " IS NULL THEN NULL WHEN " + text + "='null' THEN 'null' WHEN substr(" + text + ",1,1)='\"' THEN 'string' WHEN " + text + " IN ('true','false') THEN 'boolean' WHEN regexp_like(" + text + ",'^-?(0|[1-9][0-9]*)$') AND TRY_CAST(" + text + " AS BIGINT) IS NOT NULL THEN 'integer' ELSE 'other' END"
	switch f.Type {
	case "string":
		value = "CASE WHEN substr(" + text + ",1,1)='\"' THEN CAST(" + j + " AS VARCHAR) END"
	case "boolean":
		value = "CASE WHEN " + text + " IN ('true','false') THEN CAST(" + text + " AS BOOLEAN) END"
	case "integer":
		value = "CASE WHEN regexp_like(" + text + ",'^-?(0|[1-9][0-9]*)$') THEN TRY_CAST(" + text + " AS BIGINT) END"
	default:
		return "", "", queryspec.ErrPlan
	}
	return value, kind, nil
}

func (q *queryExpressions) predicate(base string, f queryspec.Field, p queryspec.Predicate) (string, error) {
	literalValue, err := queryspec.PredicateLiteral(f, p)
	if err != nil {
		return "", err
	}
	v, kind, err := q.value(base, f)
	if err != nil {
		return "", err
	}
	switch p.Op {
	case queryspec.OpNull:
		return "(" + kind + ")='null'", nil
	case queryspec.OpMissing:
		return "(" + kind + ") IS NULL", nil
	case queryspec.OpNotNull:
		return "(" + kind + ") IS NOT NULL AND (" + kind + ")<>'null'", nil
	}
	rhs := q.param(literalValue)
	if p.Op == queryspec.OpContains {
		return "strpos(" + v + "," + rhs + ")>0", nil
	}
	if p.Op == queryspec.OpPrefix {
		return "starts_with(" + v + "," + rhs + ")", nil
	}
	op := map[string]string{queryspec.OpEqual: "=", queryspec.OpNotEqual: "<>", queryspec.OpGreater: ">", queryspec.OpLess: "<"}[p.Op]
	if op == "" {
		return "", queryspec.ErrPlan
	}
	if p.Op == queryspec.OpGreater || p.Op == queryspec.OpLess {
		switch f.Format {
		case "iso-date":
			v, rhs = "TRY_CAST("+v+" AS DATE)", "CAST("+rhs+" AS DATE)"
		case "rfc3339-date-time":
			// Nanosecond precision prevents two valid RFC3339 strings within
			// one millisecond from collapsing to an equal timestamp.
			v, rhs = "TRY(from_iso8601_timestamp_nanos("+v+"))", "from_iso8601_timestamp_nanos("+rhs+")"
		}
	}
	return "(" + v + ")" + op + rhs, nil
}

// witness compiles one node's correlated predicate/key ancestry. Each array
// level is unnested once, so all predicates AND all incident tuple keys use the
// same member. Sibling chains reject instead of creating a cross product.
// source is a compiler-owned relation exposing id,j (j comes from jsonDocument).
func (q *queryExpressions) witness(source string, fields map[string]queryspec.Field, predicates []queryspec.Predicate, keys []string) (from string, conditions []string, keyValues []string, err error) {
	q.projected = nil
	if prepared := q.prepared[source]; prepared != nil {
		return q.preparedWitness(source, prepared, fields, predicates, keys)
	}
	var chains [][][]string
	for _, id := range keys {
		f, ok := fields[id]
		if !ok {
			return "", nil, nil, queryspec.ErrPlan
		}
		chain, e := f.ArrayChain()
		if e != nil {
			return "", nil, nil, e
		}
		chains = append(chains, chain)
	}
	for _, p := range predicates {
		f, ok := fields[p.Field]
		if !ok {
			return "", nil, nil, queryspec.ErrPlan
		}
		chain, e := f.ArrayChain()
		if e != nil {
			return "", nil, nil, e
		}
		chains = append(chains, chain)
	}
	longest, e := schemacatalog.CorrelatedArrayChain(chains...)
	if e != nil {
		return "", nil, nil, queryspec.ErrPlan
	}
	from, base := source+" b CROSS JOIN query_parameters p", "b.j"
	for i, path := range longest {
		array, e := q.path(base, path)
		if e != nil {
			return "", nil, nil, e
		}
		alias := fmt.Sprintf("a%d", i)
		from += " CROSS JOIN UNNEST(TRY_CAST(" + array + " AS ARRAY(JSON))) AS " + alias + "(element)"
		// A null array member is present JSON null, not an absent field.
		base = "coalesce(" + alias + ".element,JSON 'null')"
	}
	fieldBase := func(f queryspec.Field) string {
		chain, _ := f.ArrayChain()
		if len(chain) == 0 {
			return "b.j"
		}
		return fmt.Sprintf("coalesce(a%d.element,JSON 'null')", len(chain)-1)
	}
	conditions = []string{"TRUE"}
	for _, p := range predicates {
		f := fields[p.Field]
		condition, e := q.predicate(fieldBase(f), f, p)
		if e != nil {
			return "", nil, nil, e
		}
		conditions = append(conditions, "("+condition+")")
	}
	for _, id := range keys {
		f := fields[id]
		v, _, e := q.value(fieldBase(f), f)
		if e != nil {
			return "", nil, nil, e
		}
		keyValues = append(keyValues, v)
	}
	return from, conditions, keyValues, nil
}
