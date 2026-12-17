package jsonprofile

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestExactNumericKinds(t *testing.T) {
	for _, tc := range []struct{ raw, kind string }{
		{"0", "int64"}, {"-0", "int64"}, {"9007199254740993", "int64"}, {"9223372036854775807", "int64"}, {"-9223372036854775808", "int64"},
		{"9223372036854775808", "integer_out_of_range"}, {"-9223372036854775809", "integer_out_of_range"}, {"18446744073709551615", "integer_out_of_range"},
		{"1.0", "decimal"}, {"0.12345678901234567890123456789", "decimal"}, {"1e0", "exponent"}, {"1e100000000", "exponent"}, {"1.25E-4", "exponent"},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			p := newTestProfiler(t, DefaultLimits())
			observe(t, p, `{"n":`+tc.raw+`}`)
			f := field(t, p.Summary(), `$["n"]`)
			if !reflect.DeepEqual(f.NumberKinds, map[string]int64{tc.kind: 1}) || f.Types["number"] != 1 || f.ExactInt64() != (tc.kind == "int64") {
				t.Fatal(f)
			}
			f.NumberKinds[tc.kind] = 77
			if field(t, p.Summary(), `$["n"]`).NumberKinds[tc.kind] != 1 {
				t.Fatal("mutable counts")
			}
		})
	}
	l := DefaultLimits()
	l.ScalarBytes = 3
	p := newTestProfiler(t, l)
	observe(t, p, `{"n":1234}`)
	f := field(t, p.Summary(), `$["n"]`)
	if f.NumberKinds["uninspected"] != 1 || f.ExactInt64() || f.ValueCoverageComplete {
		t.Fatal(f)
	}
	if (Field{Types: map[string]int64{"number": 1}}).ExactInt64() {
		t.Fatal("legacy missing evidence accepted")
	}
}

func TestNumericKindsSurviveAggregationResumeAndReplacement(t *testing.T) {
	l := DefaultLimits()
	children := emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"n":9007199254740993}`, `{"n":null}`)
	children[1] = evidenceLeaf(t, "1", l, `{"n":1.0}`, `{"n":1e0}`, `{"n":9223372036854775808}`)
	root, e := Aggregate(parentSource("", "v1"), "", children)
	if e != nil {
		t.Fatal(e)
	}
	f := field(t, roundTrip(t, root).Summary(), `$["n"]`)
	if !reflect.DeepEqual(f.NumberKinds, map[string]int64{"int64": 1, "decimal": 1, "exponent": 1, "integer_out_of_range": 1}) || f.ExactInt64() {
		t.Fatal(f)
	}
	children[1] = evidenceLeaf(t, "1", l, `{"n":-9223372036854775808}`)
	root, e = Aggregate(parentSource("", "v2"), "", children)
	if e != nil {
		t.Fatal(e)
	}
	if f = field(t, root.Summary(), `$["n"]`); !f.ExactInt64() || f.NumberKinds["int64"] != 2 {
		t.Fatal("retired numeric kinds retained", f)
	}
	resumed, e := children[0].ResumeLeaf()
	if e != nil {
		t.Fatal(e)
	}
	observe(t, resumed, `{"n":1.5}`)
	if f = field(t, resumed.Summary(), `$["n"]`); f.ExactInt64() || f.NumberKinds["decimal"] != 1 {
		t.Fatal(f)
	}
	if !field(t, children[0].Summary(), `$["n"]`).ExactInt64() {
		t.Fatal("resume changed immutable evidence")
	}
}

func TestNumericEvidenceValidation(t *testing.T) {
	for _, kinds := range []map[string]int64{nil, {"int64": 0}, {"int64": -1}, {"int64": 2}, {"imaginary": 1}, {"int64": math.MaxInt64, "decimal": 1}} {
		p := newTestProfiler(t, DefaultLimits())
		observe(t, p, `{"n":1}`)
		p.fields[`$["n"]`].field.NumberKinds = kinds
		if _, e := p.Evidence(""); e == nil {
			t.Fatal("invalid evidence accepted", kinds)
		}
	}
	p := newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"n":1}`)
	e, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	// Public evidence contains counts, not actual scalar examples/extrema.
	p = newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"secret":9007199254740993}`)
	pub, _ := json.Marshal(p.Summary())
	if strings.Contains(string(pub), "9007199254740993") {
		t.Fatal("numeric value leaked")
	}
	if _, err = DecodeEvidence(b); err != nil {
		t.Fatal(err)
	}
}
