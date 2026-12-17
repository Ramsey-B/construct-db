package queryspec

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestFieldSharedShape(t *testing.T) {
	for _, f := range []Field{
		{Type: "string"},
		{Array: []string{}, Type: "integer"},
		{Array: []string{"a.b"}, Nested: [][]string{{"/~[]'"}, {}}, Path: []string{"0"}, Type: "string"},
	} {
		wire, _ := json.Marshal(f)
		var decoded Field
		if json.Unmarshal(wire, &decoded) != nil || !reflect.DeepEqual(f, decoded) {
			t.Fatal("field wire shape changed", string(wire))
		}
		chain, err := f.ArrayChain()
		if err != nil {
			t.Fatal(err)
		}
		if f.Array == nil && chain != nil || f.Array != nil && len(chain) != 1+len(f.Nested) {
			t.Fatal("root array lost", chain)
		}
	}
	for _, f := range []Field{
		{Nested: [][]string{{"x"}}},
		{Array: []string{}, Nested: [][]string{{}, {}, {}, {}}},
		{Array: []string{strings.Repeat("x", 256)}},
		{Array: []string{"\x00"}},
		{Array: make([]string, 17)},
	} {
		if _, err := f.ArrayChain(); !errors.Is(err, ErrPlan) {
			t.Fatal("invalid ancestry", f, err)
		}
	}
}

func TestPredicateLiteralExactness(t *testing.T) {
	for _, raw := range []string{"9223372036854775808", "-9223372036854775809", "1e0", "1.0", "+1", "01", "null", "true", `"1"`} {
		if _, err := PredicateLiteral(Field{Type: "integer"}, Predicate{Op: OpEqual, Value: json.RawMessage(raw)}); !errors.Is(err, ErrPlan) {
			t.Fatal(raw, err)
		}
	}
	got, err := PredicateLiteral(Field{Type: "integer"}, Predicate{Op: OpEqual, Value: json.RawMessage("9007199254740993")})
	if err != nil || got != int64(9007199254740993) {
		t.Fatal(got, err)
	}
}
