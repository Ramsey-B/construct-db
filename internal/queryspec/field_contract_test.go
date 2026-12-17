package queryspec

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestFieldContractPreparedDataSemantics(t *testing.T) {
	fields := []Field{
		{Path: []string{"amount"}, Type: "integer"},
		{Array: []string{"members"}, Path: []string{"id"}, Type: "string"},
		{Array: []string{"members"}, Nested: [][]string{{"roles"}}, Path: []string{}, Type: "string"},
	}
	c, err := NewFieldContract(fields)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, raw string
		valid     bool
	}{
		{"exact_integer_nested_arrays", `{"amount":9007199254740993,"members":[{"id":"a","roles":["reader","writer"]}]}`, true},
		{"missing", `{}`, true},
		{"null", `{"amount":null,"members":null}`, true},
		{"empty_arrays", `{"members":[{"roles":[]}]}`, true},
		{"literal_numeric_key_is_not_index", `{"members":{"0":{"id":"a"}}}`, false},
		{"nonmatching_member_must_validate", `{"members":[{"id":"wanted"},{"id":42}]}`, false},
		{"nested_shape_drift", `{"members":[{"roles":{"id":"reader"}}]}`, false},
		{"nested_type_drift", `{"members":[{"roles":["reader",true]}]}`, false},
		{"overflow", `{"amount":9223372036854775808}`, false},
		{"decimal_not_integer", `{"amount":1.0}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, err := c.Validate(context.Background(), []byte(tc.raw))
			if err != nil || ok != tc.valid {
				t.Fatalf("valid=%v err=%v", ok, err)
			}
		})
	}
}

func TestFieldContractRejectsInvalidSpecification(t *testing.T) {
	for _, f := range []Field{
		{Type: "float"},
		{Type: "integer", Format: "iso-date"},
		{Type: "string", Format: "unknown"},
		{Type: "string", Path: []string{strings.Repeat("x", 256)}},
		{Type: "string", Nested: [][]string{{"a"}}},
		{Type: "string", Array: []string{}, Nested: [][]string{{}, {}, {}, {}}},
	} {
		if _, err := NewFieldContract([]Field{f}); !errors.Is(err, ErrPlan) {
			t.Fatalf("accepted invalid field %+v: %v", f, err)
		}
	}
}

func TestFieldContractArrayStreaming(t *testing.T) {
	c, err := NewFieldContract([]Field{{Array: []string{}, Type: "integer"}})
	if err != nil {
		t.Fatal(err)
	}
	// Exercise population growth and a mismatch beyond the first large batch.
	// Allocation totals are benchmarked separately: streaming bounds retention,
	// not the number of small allocations made by encoding/json.
	for _, n := range []int{10, 100000} {
		raw := []byte("[" + strings.Repeat("9007199254740993,", n-1) + "9007199254740993]")
		if ok, err := c.Validate(context.Background(), raw); err != nil || !ok {
			t.Fatalf("n=%d valid=%v err=%v", n, ok, err)
		}
	}
	lateMismatch := []byte("[" + strings.Repeat("1,", 100000) + "false]")
	if ok, err := c.Validate(context.Background(), lateMismatch); err != nil || ok {
		t.Fatalf("late type mismatch was missed: %v %v", ok, err)
	}
	for _, raw := range []string{`[1`, `[1,]`, `[1] []`, `[1] trailing`} {
		if ok, err := c.Validate(context.Background(), []byte(raw)); err == nil || ok {
			t.Fatalf("accepted malformed array %q: %v %v", raw, ok, err)
		}
	}
	ctx := &cancelDuringContract{Context: context.Background(), remaining: 8}
	// A whole-array decode would encounter the malformed tail before consulting
	// cancellation. Incremental traversal must stop in the valid prefix instead.
	invalidTail := []byte("[" + strings.Repeat("1,", 100000) + "invalid]")
	if ok, err := c.Validate(ctx, invalidTail); !errors.Is(err, context.Canceled) || ok {
		t.Fatalf("did not cancel during traversal: %v %v", ok, err)
	}
}

type cancelDuringContract struct {
	context.Context
	remaining int
}

func (c *cancelDuringContract) Err() error {
	c.remaining--
	if c.remaining <= 0 {
		return context.Canceled
	}
	return nil
}

func TestFieldContractIntegerSpelling(t *testing.T) {
	c, err := NewFieldContract([]Field{{Type: "integer"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{"+1", "01", "-01", "1.0", "1e2", "-", "9223372036854775808"} {
		if ok, err := c.Validate(context.Background(), []byte(raw)); err != nil || ok {
			t.Fatalf("%q %v %v", raw, ok, err)
		}
	}
	for _, raw := range []string{"-0", "0", "-9223372036854775808", "9007199254740993"} {
		if ok, err := c.Validate(context.Background(), []byte(raw)); err != nil || !ok {
			t.Fatalf("%q %v %v", raw, ok, err)
		}
	}
}

func BenchmarkFieldContractArray(b *testing.B) {
	c, err := NewFieldContract([]Field{{Array: []string{}, Type: "integer"}})
	if err != nil {
		b.Fatal(err)
	}
	raw := []byte("[" + strings.Repeat("9007199254740993,", 99999) + "9007199254740993]")
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if ok, err := c.Validate(context.Background(), raw); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
}
