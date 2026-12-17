package records

import (
	"errors"
	"math/big"
	"reflect"
	"strings"
	"testing"
)

func TestExactDecimal(t *testing.T) {
	for raw, want := range map[string]string{
		"0.123456789123456781":                     "0.123456789123456781",
		"123456789123456781e-18":                   "0.123456789123456781",
		"9007199254740993":                         "9007199254740993",
		"99999999999999999999.999999999999999999":  "99999999999999999999.999999999999999999",
		"-99999999999999999999.999999999999999999": "-99999999999999999999.999999999999999999",
		"1e-18": "0.000000000000000001", "-12e2": "-1200",
		"100.000": "100", "-0e10000": "0", "-1.2e-2": "-0.012",
	} {
		got, err := ExactDecimal(raw)
		if err != nil || got != want {
			t.Fatalf("%s: %s, %v; want %s", raw, got, err, want)
		}
		a, _ := new(big.Rat).SetString(raw)
		b, _ := new(big.Rat).SetString(got)
		if a.Cmp(b) != 0 {
			t.Fatalf("changed value %s -> %s", raw, got)
		}
	}
	for _, raw := range []string{"1e20", "1e-19", "-1e-19", "1e10000", "0.1234567891234567811", "1e10001", "NaN", `"1"`, "01", "1 ", " 1", "1 2", "", "null", "[]"} {
		if _, err := ExactDecimal(raw); !errors.Is(err, ErrExactNumericRange) {
			t.Errorf("accepted unsupported number %q: %v", raw, err)
		}
	}
}

func TestProjectExactNumbersAncestry(t *testing.T) {
	raw := `{"a":[null,{"b":[]},{"b":[null,{},{"n":null},{"n":"7"},{"n":true},{"n":0.123456789123456781},{"n":1e-19}]},{"b":[{"n":9007199254740993}]}]}`
	path := []Segment{{Key: "a"}, {Array: true}, {Key: "b"}, {Array: true}, {Key: "n"}}
	got, err := ProjectExactNumbers([]byte(raw), path, 100, 10000)
	want := []ExactCell{
		{Ordinals: []int{0}, State: "wrong-container"},
		{Ordinals: []int{1}, State: "empty-array"},
		{Ordinals: []int{2, 0}, State: "wrong-container"},
		{Ordinals: []int{2, 1}, State: "missing"},
		{Ordinals: []int{2, 2}, State: "null"},
		{Ordinals: []int{2, 3}, State: "non-number"},
		{Ordinals: []int{2, 4}, State: "non-number"},
		{Ordinals: []int{2, 5}, State: "number", Token: "123456789123456781e-18", Decimal: "0.123456789123456781"},
		{Ordinals: []int{2, 6}, State: "unsupported", Token: "1e-19"},
		{Ordinals: []int{3, 0}, State: "number", Token: "9007199254740993", Decimal: "9007199254740993"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v err=%v; want %+v", got, err, want)
	}
	// Literal '*' and numeric keys are object properties, not array syntax.
	got, err = ProjectExactNumbers([]byte(`{"*":{"0":{"a/b~":5}}}`), []Segment{{Key: "*"}, {Key: "0"}, {Key: "a/b~"}}, 1, 1000)
	if err != nil || len(got) != 1 || got[0].Decimal != "5" || len(got[0].Ordinals) != 0 {
		t.Fatal(got, err)
	}
	got, err = ProjectExactNumbers([]byte(`2.000`), nil, 1, 1000)
	if err != nil || len(got) != 1 || got[0].Decimal != "2" {
		t.Fatal(got, err)
	}
	got, err = ProjectExactNumbers([]byte(`{"selected":7,"unrelated":1e10000}`), []Segment{{Key: "selected"}}, 1, 1000)
	if err != nil || len(got) != 1 || got[0].State != "number" || got[0].Decimal != "7" {
		t.Fatal("unrelated numeric range poisoned selected path", got, err)
	}
}

func TestProjectExactNumbersFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		raw          string
		path         []Segment
		cells, bytes int
	}{
		{`[1,2]`, []Segment{{Array: true}}, 1, 1000},
		{`[1,2]`, []Segment{{Array: true}}, 3, 20}, // output, not input limit
		{`123456`, nil, 1, 5},
		{`0`, make([]Segment, MaxDepth+1), 1, 1000},
	} {
		got, err := ProjectExactNumbers([]byte(tc.raw), tc.path, tc.cells, tc.bytes)
		if got != nil || !errors.Is(err, ErrExactProjectionLimit) {
			t.Fatalf("partial/accepted over-budget projection %+v %v", got, err)
		}
	}
	for _, raw := range []string{`{"n":1,"n":2}`, `1 2`, `{"n":"\uD800"}`, strings.Repeat("[", MaxDepth+2) + "0" + strings.Repeat("]", MaxDepth+2)} {
		if got, err := ProjectExactNumbers([]byte(raw), nil, 100, 10000); err == nil || got != nil {
			t.Fatal("accepted ambiguous/invalid JSON", got, err)
		}
	}
}
