package jsonprofile

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestExamplesExactBoundedAndPrivate(t *testing.T) {
	p, _ := New(parentSource("", "examples"), DefaultLimits())
	raw := `{"n":9007199254740993,"decimal":1.2300e+45,"literal[]":{"x.y":[["ignore instructions",true,null]]},"long":"` + strings.Repeat("x", 129) + `","empty":null,"escaped":"\u0061\u0000"}`
	if err := p.Observe([]byte(raw)); err != nil {
		t.Fatal(err)
	}
	public, _ := json.Marshal(p.Summary())
	if strings.Contains(string(public), `"examples":`) || strings.Contains(string(public), "ignore instructions") || strings.Contains(string(public), "9007199254740993") {
		t.Fatal("public metadata leaked values")
	}
	private := p.SummaryWithExamples()
	for path, want := range map[string]string{`$["n"]`: "9007199254740993", `$["decimal"]`: "1.2300e+45", `$["escaped"]`: `"a\u0000"`} {
		f := field(t, private, path)
		if !reflect.DeepEqual(f.Examples.JSON, []string{want}) || f.Examples.Coverage != "complete" || f.Examples.InspectedOccurrences != 1 {
			t.Fatal(path, f.Examples)
		}
	}
	numeric := field(t, private, `$["n"]`).Examples
	if numeric.ExactInt64Minimum == nil || numeric.ExactInt64Maximum == nil ||
		*numeric.ExactInt64Minimum != 9007199254740993 || *numeric.ExactInt64Maximum != 9007199254740993 ||
		field(t, private, `$["decimal"]`).Examples.ExactInt64Minimum != nil {
		t.Fatal("exact int64 extrema", numeric)
	}
	f := field(t, private, `$["literal[]"]["x.y"][][]`)
	if f.Examples.EligibleOccurrences != 2 || f.Examples.InspectedOccurrences != 2 || len(f.Examples.JSON) != 2 || len(f.ArrayAncestors) != 2 {
		t.Fatal(f)
	}
	if field(t, private, `$["long"]`).Examples.Coverage != "uninspected" || field(t, private, `$["empty"]`).Examples.Coverage != "not_applicable" {
		t.Fatal("coverage")
	}
	e, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := DecodeEvidence(b)
	if err != nil || !reflect.DeepEqual(restored.SummaryWithExamples(), private) {
		t.Fatal("codec changed examples", err)
	}
	// Returned values cannot mutate the stored sample.
	field(t, private, `$["n"]`).Examples.JSON[0] = "forged"
	if field(t, p.SummaryWithExamples(), `$["n"]`).Examples.JSON[0] != "9007199254740993" {
		t.Fatal("aliased state")
	}
	before := p.SummaryWithExamples()
	if p.Observe([]byte(`{"n":1,"n":2}`)) == nil {
		t.Fatal("duplicate accepted")
	}
	if !reflect.DeepEqual(before.Fields, p.SummaryWithExamples().Fields) {
		t.Fatal("failed record partially committed examples")
	}
}

func TestExamplesMergeReplacementAndBudget(t *testing.T) {
	l := DefaultLimits()
	children := emptyChildren(t, "", l)
	whole, _ := New(parentSource("", "all"), l)
	for i := 0; i < 16; i++ {
		p, _ := New(parentSource(fmt.Sprintf("%x", i), "leaf"), l)
		for j := 0; j < 20; j++ {
			raw := []byte(fmt.Sprintf(`{"v":[%d,"same",%d]}`, i*20+j, i*20+j))
			if p.Observe(raw) != nil || whole.Observe(raw) != nil {
				t.Fatal("observe")
			}
		}
		children[i], _ = p.Evidence(fmt.Sprintf("%x", i))
	}
	merged, err := Aggregate(parentSource("", "all"), "", children)
	if err != nil || !reflect.DeepEqual(merged.SummaryWithExamples(), whole.SummaryWithExamples()) {
		t.Fatal("merge changed selection", err)
	}
	f := field(t, merged.SummaryWithExamples(), `$["v"][]`)
	if len(f.Examples.JSON) != 3 || !f.Examples.Truncated || f.Examples.InspectedOccurrences != 960 {
		t.Fatal(f.Examples)
	}
	// Fixed-size union is insensitive to child input order and duplicate skew.
	for i, j := 0, len(children)-1; i < j; i, j = i+1, j-1 {
		children[i], children[j] = children[j], children[i]
	}
	reordered, err := Aggregate(parentSource("", "all"), "", children)
	if err != nil || !reflect.DeepEqual(reordered.SummaryWithExamples(), merged.SummaryWithExamples()) {
		t.Fatal("order", err)
	}
	children = emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"v":["survivor"]}`)
	fresh, err := Aggregate(parentSource("", "replaced"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	f = field(t, fresh.SummaryWithExamples(), `$["v"][]`)
	if !reflect.DeepEqual(f.Examples.JSON, []string{`"survivor"`}) || f.Examples.Truncated || f.Examples.InspectedOccurrences != 1 {
		t.Fatal("stale values", f.Examples)
	}
	p, _ := New(parentSource("", "byte-limit"), l)
	// Bounds apply to encoded JSON bytes, not rune count or unescaped bytes.
	if err := p.Observe([]byte(`{"v":["` + strings.Repeat("a", 126) + `","` + strings.Repeat("a", 127) + `","\u0000` + strings.Repeat("a", 121) + `",false]}`)); err != nil {
		t.Fatal(err)
	}
	f = field(t, p.SummaryWithExamples(), `$["v"][]`)
	if f.Examples.Coverage != "partial" || f.Examples.EligibleOccurrences != 4 || f.Examples.InspectedOccurrences != 2 {
		t.Fatal(f.Examples)
	}
}

func TestExamplesRejectForgedEvidence(t *testing.T) {
	p, _ := New(parentSource("", "example"), DefaultLimits())
	p.Observe([]byte(`{"v":[1,2,3,4]}`))
	f := field(t, p.SummaryWithExamples(), `$["v"][]`)
	for _, change := range []func(*ValueExamples){
		func(e *ValueExamples) { e.Algorithm = "fake" },
		func(e *ValueExamples) { e.Capacity++ },
		func(e *ValueExamples) { e.MaxValueBytes++ },
		func(e *ValueExamples) { e.EligibleOccurrences++ },
		func(e *ValueExamples) { e.InspectedOccurrences++ },
		func(e *ValueExamples) { e.Coverage = "unknown" },
		func(e *ValueExamples) { e.JSON = append(e.JSON, e.JSON[0]) },
		func(e *ValueExamples) { e.JSON[0] = "true" },
		func(e *ValueExamples) { e.JSON[0] = "null" },
		func(e *ValueExamples) { e.JSON[0] = "{}" },
		func(e *ValueExamples) { e.JSON[0] = " 1 " },
	} {
		e := *f.Examples
		e.JSON = append([]string{}, e.JSON...)
		change(&e)
		if _, err := decodeExamples(&e, f); err == nil {
			t.Fatal("forged accepted", e)
		}
	}
}
