package querytest

import (
	"encoding/json"
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

type RecoveryReasonCase struct {
	Name, JSON  string
	Recoverable bool
}

func RecoveryReasonCases() []RecoveryReasonCase {
	cases := []RecoveryReasonCase{
		{"empty", "[]", false}, {"null", "null", false}, {"object", "{}", false},
		{"string", `"token_budget"`, false},
		{"unknown", `["new_reason"]`, false},
		{"malformed", `["malformed_json"]`, false},
		{"mixed-unknown", `["token_budget","new_reason"]`, false},
		{"mixed-null", `["token_budget",null]`, false},
		{"mixed-boolean", `["token_budget",true]`, false},
		{"mixed-integer", `["token_budget",7]`, false},
		{"mixed-valid", `["token_budget","duplicate_object_keys"]`, true},
	}
	for _, reason := range queryspec.RecoverableProfileReasons() {
		raw, _ := json.Marshal([]string{reason})
		cases = append(cases, RecoveryReasonCase{reason, string(raw), true})
	}
	return cases
}

type CoverageCase struct {
	Name, Raw string
	Field     queryspec.Field
	Covered   bool
}

// Exact, non-sampled expectations shared by both native dialects. These cases
// deliberately include duplicate keys that encoding/json maps would discard.
func CoverageCases() []CoverageCase {
	field := func(path ...string) queryspec.Field { return queryspec.Field{Path: path, Type: "string"} }
	x := field("x")
	array := field("x")
	array.Array = []string{"a"}
	nested := array
	nested.Nested = [][]string{{"b"}}
	root := x
	root.Array = []string{}
	cases := []CoverageCase{
		{"present", `{"x":"yes"}`, x, true},
		{"missing", `{"other":1}`, x, true},
		{"null", `{"x":null}`, x, true},
		{"nonobject", `[{"x":"yes"}]`, x, true},
		{"duplicate-selected", `{"x":"no","x":"yes"}`, x, false},
		{"duplicate-identical", `{"x":"yes","x":"yes"}`, x, false},
		{"duplicate-escaped", `{"x":"yes","\u0078":"no"}`, x, false},
		{"unrelated-sibling", `{"x":"yes","other":1,"other":2}`, x, true},
		{"unrelated-subtree", `{"x":"yes","other":{"x":1,"x":2}}`, x, true},
		{"shadowed-nested-keys", `{"x":"yes","other":[{"x":1},[{"x":2}]]}`, x, true},
		{"punctuation-in-values", `{"x":"{ \"x\": } [ ] :","value":"\\","other":1,"other":2}`, x, true},
		{"duplicated-after-escaped-value", `{"x":"quoted \" and slash \\","x":"no"}`, x, false},
		{"ancestor", `{"a":{"x":"yes"},"a":{"x":"no"}}`, field("a", "x"), false},
		{"nested-unrelated", `{"a":{"x":"yes","z":1,"z":2},"other":1,"other":2}`, field("a", "x"), true},
		{"missing-ancestor", `{"z":1,"z":2}`, field("a", "x"), true},
		{"null-ancestor", `{"a":null}`, field("a", "x"), true},
		{"array-numeric-not-object", `{"a":["yes"]}`, field("a", "0"), true},
		{"numeric-object-key", `{"a":{"0":"yes","0":"no"}}`, field("a", "0"), false},
		{"empty-key", `{"":"yes","":"no"}`, field(""), false},
		{"unicode-key", `{"雪":"yes","\u96ea":"no"}`, field("雪"), false},
		{"surrogate-pair-key", `{"🙂":"yes","\ud83d\ude42":"no"}`, field("🙂"), false},
		{"escaped-quote-key", `{"a\"b":"yes","a\u0022b":"no"}`, field("a\"b"), false},
		{"escaped-slash-key", `{"a\\b":"yes","a\u005cb":"no"}`, field("a\\b"), false},
		{"control-key", `{"a\nb":"yes","a\u000ab":"no"}`, field("a\nb"), false},
		{"array-members", `{"a":[{"x":"yes"},{"x":"no"}]}`, array, true},
		{"array-nonobjects", `{"a":[null,17,"yes",{}]}`, array, true},
		{"empty-array", `{"a":[]}`, array, true},
		{"nonarray-container", `{"a":{"x":"yes"}}`, array, true},
		{"nonmatching-member-duplicate", `{"a":[{"x":"yes"},{"x":"no","x":"bad"}]}`, array, false},
		{"array-unrelated-duplicates", `{"a":[{"x":"yes","z":1,"z":2}]}`, array, true},
		{"array-container-duplicate", `{"a":[],"a":[{"x":"yes"}]}`, array, false},
		{"root-array", `[{"x":"yes"},{"x":"no"}]`, root, true},
		{"root-array-duplicate", `[{"x":"yes"},{"x":1,"x":2}]`, root, false},
		{"nested-array", `{"a":[{"b":[{"x":"yes"},{"x":"no"}]}]}`, nested, true},
		{"nested-array-duplicate", `{"a":[{"b":[{"x":"yes"},{"x":1,"x":2}]}]}`, nested, false},
		{"nested-container-duplicate", `{"a":[{"b":[],"b":[{"x":"yes"}]}]}`, nested, false},
	}
	var wide []string
	for i := 0; i < 512; i++ {
		wide = append(wide, fmt.Sprintf("\"f%d\":%d", i, i))
	}
	cases = append(cases, CoverageCase{"late-wide", "{" + strings.Join(wide, ",") + `,"x":"yes"}`, x, true}, CoverageCase{"late-wide-duplicate", "{" + strings.Join(wide, ",") + `,"x":"yes","x":"no"}`, x, false})
	deep := `"yes"`
	var path []string
	for i := 0; i < 16; i++ {
		deep = `{"a":` + deep + `,"z":1,"z":2}`
		path = append(path, "a")
	}
	cases = append(cases, CoverageCase{"deep-unrelated-duplicates", deep, field(path...), true})
	return cases
}
