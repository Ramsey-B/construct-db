// Package querytest holds engine-independent semantic oracles. It is imported
// by tests only; engine implementations must not specialize for these records.
package querytest

import (
	"encoding/json"

	"jsonstorage/internal/queryspec"
)

type PredicateCase struct {
	Name, Raw string
	Field     queryspec.Field
	Predicate queryspec.Predicate
	Want      bool
}

func Predicates() []PredicateCase {
	var out []PredicateCase
	for _, c := range []struct {
		name, raw, op, literal, typ, format string
		want                                bool
	}{
		{"ne-string-different", `{"v":"other"}`, "ne", `"value"`, "string", "", true},
		{"ne-string-equal", `{"v":"value"}`, "ne", `"value"`, "string", "", false},
		{"ne-integer", `{"v":9007199254740993}`, "ne", `9007199254740992`, "integer", "", true},
		{"ne-boolean", `{"v":true}`, "ne", `false`, "boolean", "", true},
		{"ne-null", `{"v":null}`, "ne", `"value"`, "string", "", false},
		{"ne-missing", `{}`, "ne", `"value"`, "string", "", false},
		{"not-null-value", `{"v":""}`, "not_null", "", "string", "", true},
		{"not-null-null", `{"v":null}`, "not_null", "", "string", "", false},
		{"not-null-missing", `{}`, "not_null", "", "string", "", false},
		{"null-present", `{"v":null}`, "null", "", "string", "", true},
		{"null-absent", `{}`, "null", "", "string", "", false},
		{"missing-present-null", `{"v":null}`, "missing", "", "string", "", false},
		{"missing-absent", `{}`, "missing", "", "string", "", true},
		{"contains-punctuation", `{"v":"before a.b_%' OR 1=1 -- after"}`, "contains", `"a.b_%' OR 1=1 --"`, "string", "", true},
		{"contains-no-wildcard", `{"v":"axb"}`, "contains", `"a%b"`, "string", "", false},
		{"contains-case-sensitive", `{"v":"Alpha"}`, "contains", `"alpha"`, "string", "", false},
		{"prefix-punctuation", `{"v":"a.b_%' OR 1=1 -- after"}`, "prefix", `"a.b_%' OR 1=1 --"`, "string", "", true},
		{"prefix-not-substring", `{"v":"before value"}`, "prefix", `"value"`, "string", "", false},
		{"date-after", `{"v":"2026-10-19"}`, "gt", `"2026-10-18"`, "string", "iso-date", true},
		{"timestamp-offset", `{"v":"2026-10-19T01:00:00-04:00"}`, "lt", `"2026-10-19T06:00:00Z"`, "string", "rfc3339-date-time", true},
		{"integer-exact", `{"v":9007199254740993}`, "eq", `9007199254740993`, "integer", "", true},
		{"integer-max", `{"v":9223372036854775807}`, "eq", `9223372036854775807`, "integer", "", true},
		{"integer-min", `{"v":-9223372036854775808}`, "eq", `-9223372036854775808`, "integer", "", true},
		{"integer-overflow", `{"v":9223372036854775808}`, "eq", `9223372036854775807`, "integer", "", false},
		{"integer-decimal", `{"v":42.0}`, "eq", `42`, "integer", "", false},
		{"integer-exponent", `{"v":4.2e1}`, "eq", `42`, "integer", "", false},
		{"integer-exponent-zero", `{"v":42e0}`, "eq", `42`, "integer", "", false},
		{"integer-negative-exponent", `{"v":420e-1}`, "eq", `42`, "integer", "", false},
		{"integer-string", `{"v":"42"}`, "eq", `42`, "integer", "", false},
		{"integer-boolean", `{"v":true}`, "eq", `1`, "integer", "", false},
		{"string-number", `{"v":42}`, "eq", `"42"`, "string", "", false},
		{"string-null-spelling", `{"v":"null"}`, "eq", `"null"`, "string", "", true},
		{"boolean-string", `{"v":"true"}`, "eq", `true`, "boolean", "", false},
		{"boolean-zero", `{"v":0}`, "eq", `false`, "boolean", "", false},
		{"unicode", `{"v":"日本🙂"}`, "eq", `"日本🙂"`, "string", "", true},
		{"nul-value", `{"v":"a\u0000b"}`, "eq", `"a\u0000b"`, "string", "", true},
	} {
		out = append(out, PredicateCase{c.name, c.raw, queryspec.Field{Path: []string{"v"}, Type: c.typ, Format: c.format}, queryspec.Predicate{Field: "v", Op: c.op, Value: json.RawMessage(c.literal)}, c.want})
	}
	for _, c := range []struct {
		name, raw string
		path      []string
		want      bool
	}{
		{"punctuated-path", `{"a.b":{"/~[]'":"yes"}}`, []string{"a.b", "/~[]'"}, true},
		{"case-sensitive-path", `{"V":"yes"}`, []string{"v"}, false},
		{"numeric-object-key", `{"0":"yes"}`, []string{"0"}, true},
		{"numeric-not-array-index", `["yes"]`, []string{"0"}, false},
		{"empty-object-key", `{"":"yes"}`, []string{""}, true},
		{"null-parent", `{"a":null}`, []string{"a", "v"}, false},
		{"scalar-parent", `{"a":"yes"}`, []string{"a", "v"}, false},
		{"quoted-path", `{"a\"b":"yes"}`, []string{"a\"b"}, true},
		{"backslash-path", `{"a\\b":"yes"}`, []string{"a\\b"}, true},
		{"control-path", `{"a\nb":"yes"}`, []string{"a\nb"}, true},
		{"unrelated-duplicate-path", `{"v":"yes","other":1,"other":2}`, []string{"v"}, true},
		{"nested-unrelated-duplicate-path", `{"a":{"v":"yes","other":1,"other":2},"z":1,"z":2}`, []string{"a", "v"}, true},
	} {
		out = append(out, PredicateCase{c.name, c.raw, queryspec.Field{Path: c.path, Type: "string"}, queryspec.Predicate{Op: "eq", Value: json.RawMessage(`"yes"`)}, c.want})
	}
	for _, c := range []struct {
		name, raw string
		path      []string
		want      bool
	}{
		{"root-integer", `9007199254740993`, nil, true},
		{"root-exponent", `9007199254740993e0`, nil, false},
		{"nested-integer", `{"outer":{"v":9007199254740993}}`, []string{"outer", "v"}, true},
		{"nested-exponent", `{"outer":{"v":9007199254740993e0}}`, []string{"outer", "v"}, false},
	} {
		out = append(out, PredicateCase{c.name, c.raw, queryspec.Field{Path: c.path, Type: "integer"}, queryspec.Predicate{Op: "eq", Value: json.RawMessage(`9007199254740993`)}, c.want})
	}
	return out
}
