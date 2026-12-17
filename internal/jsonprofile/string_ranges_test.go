package jsonprofile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func rangeProfiler(t *testing.T, partition string, records ...string) *Evidence {
	t.Helper()
	p, err := New(Source{Collection: Collection{"t", "c"}, Slice: partition + "leaf", Snapshot: "1"}, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range records {
		if err := p.Observe([]byte(raw)); err != nil {
			t.Fatal(err)
		}
	}
	e, err := p.Evidence(partition)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestPrivateStringRanges(t *testing.T) {
	e := rangeProfiler(t, "", `{"x":[{"v":"secret-z"},{"v":"secret-a"},{"v":null}],"empty":"","null":null}`, `{"x":[{"v":"secret-m"}]}`, `{}`)
	ranges := e.PrivateStringRanges()
	id := fieldID(e.p.source.Collection, `$["x"][]["v"]`)
	r := ranges[id]
	if r.Strings != 3 || r.Lower != "secret-a" || r.Upper != "secret-z" || !r.MayContain("secret-m") || r.MayContain("zzz") {
		t.Fatal(r)
	}
	if !ranges[fieldID(e.p.source.Collection, `$["empty"]`)].MayContain("") || ranges[fieldID(e.p.source.Collection, `$["null"]`)].MayContain("") {
		t.Fatal("empty/null confusion")
	}
	b, _ := json.Marshal(e.Summary())
	if bytes.Contains(b, []byte("secret-")) || bytes.Contains(b, []byte("string_range")) {
		t.Fatal("private values leaked to model schema")
	}
	delete(ranges, id)
	if _, ok := e.PrivateStringRanges()[id]; !ok {
		t.Fatal("mutable private evidence")
	}
	p, err := e.ResumeLeaf()
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"x":[{"v":"secret-0"}]}`)); err != nil {
		t.Fatal(err)
	}
	resumed, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	if resumed.PrivateStringRanges()[id].Lower != "secret-0" || e.PrivateStringRanges()[id].Lower != "secret-a" {
		t.Fatal("resume lost or mutated ranges")
	}
}

func TestPrivateRangesAggregateAndLegacy(t *testing.T) {
	children := make([]*Evidence, 16)
	for i := range children {
		children[i] = rangeProfiler(t, fmt.Sprintf("%x", i), fmt.Sprintf(`{"x":"%02d"}`, i))
	}
	source := Source{Collection: Collection{"t", "c"}, Slice: "root", Snapshot: "root"}
	merged, err := Aggregate(source, "", children)
	if err != nil {
		t.Fatal(err)
	}
	id := fieldID(source.Collection, `$["x"]`)
	if got := merged.PrivateStringRanges()[id]; got != (StringRange{16, "00", "15"}) {
		t.Fatal(got)
	}
	// An old canonical checkpoint has no optional ranges. It remains readable
	// but cannot be upgraded to exact evidence by merging newer children.
	for _, f := range children[0].p.fields {
		f.strings = nil
	}
	legacy, err := children[0].EncodePrivate()
	if err != nil || bytes.Contains(legacy, []byte("string_range")) {
		t.Fatal(err)
	}
	children[0], err = DecodeEvidence(legacy)
	if err != nil {
		t.Fatal(err)
	}
	roundtrip, _ := children[0].EncodePrivate()
	if !bytes.Equal(legacy, roundtrip) {
		t.Fatal("legacy canonical roundtrip")
	}
	merged, err = Aggregate(source, "", children)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := merged.PrivateStringRanges()[id]; ok {
		t.Fatal("legacy unknown became exact")
	}
	children[0] = rangeProfiler(t, "0", fmt.Sprintf(`{"x":%q}`, strings.Repeat("z", StringRangeBytes+1)))
	merged, err = Aggregate(source, "", children)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := merged.PrivateStringRanges()[id]; ok {
		t.Fatal("oversized string truncated into false range")
	}
}

func TestStringRangeMalformedAndCoverage(t *testing.T) {
	for _, raw := range []string{`null`, `{}`, `{"strings":0}`, `{"strings":-1,"lower":"","upper":""}`, `{"strings":1,"lower":"z","upper":"a"}`, `{"strings":0,"lower":"a","upper":"a"}`} {
		var r StringRange
		if json.Unmarshal([]byte(raw), &r) == nil {
			t.Fatal("malformed accepted", raw)
		}
	}
	valid := rangeProfiler(t, "", `{"x":"safe"}`)
	valid.p.fields[`$["x"]`].strings.Strings++
	forged, err := valid.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeEvidence(forged); err == nil {
		t.Fatal("range/type occurrence mismatch accepted")
	}
	e := rangeProfiler(t, "", `{"x":"safe"}`)
	e.p.reasons["record_bytes_budget"] = true
	if len(e.PrivateStringRanges()) != 0 {
		t.Fatal("incomplete range used")
	}
}

func FuzzPrivateStringRangesNoFalseExclusion(f *testing.F) {
	f.Add("", "z")
	f.Add("é", "東京")
	f.Add(strings.Repeat("x", 65), "y")
	f.Fuzz(func(t *testing.T, a, b string) {
		if len(a) > 4096 || len(b) > 4096 {
			t.Skip()
		}
		// JSON encoding normalizes invalid UTF-8; compare the actually observed values.
		raw, _ := json.Marshal([]string{a, b})
		var actual []string
		_ = json.Unmarshal(raw, &actual)
		e := rangeProfiler(t, "", string(raw))
		id := fieldID(e.p.source.Collection, "$[]")
		if r, ok := e.PrivateStringRanges()[id]; ok {
			for _, s := range actual {
				if !r.MayContain(s) {
					t.Fatal("false exclusion", r, s)
				}
			}
		}
		encoded, err := e.EncodePrivate()
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeEvidence(encoded)
		if err != nil || !reflect.DeepEqual(e.PrivateStringRanges(), decoded.PrivateStringRanges()) {
			t.Fatal("range roundtrip", err)
		}
	})
}
