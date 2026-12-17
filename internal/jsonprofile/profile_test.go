package jsonprofile

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func newTestProfiler(t *testing.T, limits Limits) *Profiler {
	t.Helper()
	p, err := New(Source{Collection: Collection{"t", "c"}, Slice: "slice", Snapshot: "snapshot"}, limits)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func observe(t *testing.T, p *Profiler, s string) {
	t.Helper()
	if err := p.Observe([]byte(s)); err != nil {
		t.Fatal(err)
	}
}
func field(t *testing.T, s Summary, path string) Field {
	t.Helper()
	for _, f := range s.Fields {
		if f.Path == path {
			return f
		}
	}
	t.Fatalf("missing path %s", path)
	return Field{}
}

func TestShapesTypesPresenceAndExactNumbers(t *testing.T) {
	p := newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"id":1,"n":1.0,"arr":[{"v":null},{"v":"x"},{"w":true}],"empty":[]}`)
	observe(t, p, `{"id":"1","n":1e0,"arr":[{"v":"x"},{"v":"y"}],"empty":null}`)
	s := p.Summary()
	if !s.Complete || s.RecordsSeen != 2 || s.RecordsProfiled != 2 {
		t.Fatal(s)
	}
	id := field(t, s, `$["id"]`)
	if id.Types["number"] != 1 || id.Types["string"] != 1 || id.DistinctEstimate != 2 {
		t.Fatal(id)
	}
	n := field(t, s, `$["n"]`)
	if n.DistinctEstimate != 1 {
		t.Fatal(n)
	}
	v := field(t, s, `$["arr"][]["v"]`)
	if v.Documents != 2 || v.Occurrences != 4 || v.Types["null"] != 1 || v.Types["string"] != 3 || v.DistinctEstimate != 2 || !reflect.DeepEqual(v.ArrayAncestors, []string{`$["arr"]`}) {
		t.Fatal(v)
	}
	w := field(t, s, `$["arr"][]["w"]`)
	if w.Documents != 1 || w.Occurrences != 1 {
		t.Fatal(w)
	}
	empty := field(t, s, `$["empty"]`)
	if empty.Types["array"] != 1 || empty.Types["null"] != 1 {
		t.Fatal(empty)
	}
	// Caller mutations cannot corrupt retained evidence.
	s.Fields[0].Types["forged"] = 100
	if field(t, p.Summary(), "$").Types["forged"] != 0 {
		t.Fatal("mutable summary")
	}
}

func TestHeterogeneousRootsAndOpaquePaths(t *testing.T) {
	p := newTestProfiler(t, DefaultLimits())
	for _, s := range []string{`null`, `false`, `42`, `"text"`, `[[{"":true},{"":false}]]`, `{"a.b":1,"a":{"b":2},"[]":[],"*":"x"}`} {
		observe(t, p, s)
	}
	s := p.Summary()
	root := field(t, s, "$")
	if len(root.Types) != 6 || root.Documents != 6 {
		t.Fatal(root)
	}
	nested := field(t, s, `$[][][""]`)
	if nested.Occurrences != 2 || nested.Documents != 1 || !reflect.DeepEqual(nested.ArrayAncestors, []string{"$", "$[]"}) {
		t.Fatal(nested)
	}
	if field(t, s, `$["a.b"]`).ID == field(t, s, `$["a"]["b"]`).ID {
		t.Fatal("ambiguous paths")
	}
}

func TestFormatEvidenceAndNoSampleLeakage(t *testing.T) {
	p := newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"uuid":"12345678-1234-1234-1234-123456789abc","date":"2024-02-29","timestamp":"2026-09-19T01:02:03.123Z","invalid":"2023-02-29","private":"unique-sensitive-customer-value"}`)
	s := p.Summary()
	for path, format := range map[string]string{`$["uuid"]`: "uuid-shaped", `$["date"]`: "iso-date", `$["timestamp"]`: "rfc3339-date-time"} {
		if field(t, s, path).Formats[format] != 1 {
			t.Fatal(path)
		}
	}
	if len(field(t, s, `$["invalid"]`).Formats) != 0 {
		t.Fatal("invalid date inferred")
	}
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "unique-sensitive-customer-value") || strings.Contains(string(b), "12345678-1234") {
		t.Fatal("sample leaked")
	}
}

func TestNumericCanonicalization(t *testing.T) {
	for _, values := range [][]string{{"1", "1.0", "0.1e1", "10e-1", "1e+000"}, {"-0", "0e100000000", "0.000"}, {"12300", "1.2300e4", "123e2"}, {"-0.0123", "-123e-4"}} {
		want := canonicalNumber(values[0])
		for _, s := range values {
			if got := canonicalNumber(s); got != want {
				t.Fatalf("%s => %s != %s", s, got, want)
			}
		}
	}
	if canonicalNumber("9007199254740993") == canonicalNumber("9007199254740992") {
		t.Fatal("rounded integers")
	}
	if got := canonicalNumber("1e" + strings.Repeat("9", 1000)); len(got) > 1010 {
		t.Fatal("expanded exponent")
	}
	if hashScalar("string", "1") == hashScalar("number", canonicalNumber("1")) {
		t.Fatal("type collision")
	}
}

func TestIncompleteRecordsNeverPartiallyCommit(t *testing.T) {
	cases := []struct {
		name, body, reason string
		limit              func(*Limits)
	}{
		{"bytes", `{"x":"long"}`, "record_bytes_budget", func(l *Limits) { l.RecordBytes = 8 }},
		{"fields", `{"a":1,"b":2,"c":3}`, "record_field_budget", func(l *Limits) { l.Fields = 3 }},
		{"depth", `{"a":{"b":{"c":1}}}`, "depth_budget", func(l *Limits) { l.Depth = 2 }},
		{"path", `{"way-too-long":1}`, "path_budget", func(l *Limits) { l.PathBytes = 8 }},
		{"tokens", `{"a":[1,2,3,4]}`, "token_budget", func(l *Limits) { l.Tokens = 6 }},
		{"metadata", `{"a":1}`, "record_metadata_budget", func(l *Limits) { l.MetadataBytes = 3000 }},
		{"duplicate", `{"x":1,"\u0078":2}`, "duplicate_object_keys", func(*Limits) {}},
		{"trailing", `{} {}`, "invalid_json", func(*Limits) {}},
		{"malformed", `{"a":1,}`, "invalid_json", func(*Limits) {}},
		{"surrogate", `{"x":"\ud800"}`, "invalid_unicode_escape", func(*Limits) {}},
		{"utf8", string([]byte{'"', 0xff, '"'}), "invalid_utf8", func(*Limits) {}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := DefaultLimits()
			tc.limit(&l)
			p := newTestProfiler(t, l)
			observe(t, p, `{}`)
			before := p.StateSize()
			err := p.Observe([]byte(tc.body))
			s := p.Summary()
			if !errors.Is(err, ErrIncomplete) || s.Complete || s.RecordsProfiled != 1 || !reflect.DeepEqual(s.Reasons, []string{tc.reason}) || p.StateSize() != before {
				t.Fatalf("%+v %+v %v", s, p.StateSize(), err)
			}
		})
	}
	for _, valid := range []string{`"\ud834\udd1e"`, `"\\ud800"`, `"�"`} {
		p := newTestProfiler(t, DefaultLimits())
		observe(t, p, valid)
	}
}

func TestGlobalBudgetsAndValueCoverage(t *testing.T) {
	l := DefaultLimits()
	l.Fields = 2
	p := newTestProfiler(t, l)
	observe(t, p, `{"a":1}`)
	if !errors.Is(p.Observe([]byte(`{"b":2}`)), ErrIncomplete) || p.Summary().RecordsProfiled != 1 {
		t.Fatal("global field budget")
	}
	l = DefaultLimits()
	l.MetadataBytes = 4400
	p = newTestProfiler(t, l)
	observe(t, p, `{"a":1}`)
	if !errors.Is(p.Observe([]byte(`{"b":2}`)), ErrIncomplete) || p.Summary().Reasons[0] != "collection_metadata_budget" {
		t.Fatal("global metadata budget")
	}
	l = DefaultLimits()
	l.ScalarBytes = 3
	p = newTestProfiler(t, l)
	observe(t, p, `{"a":"long","n":12345}`)
	s := p.Summary()
	if !s.Complete || field(t, s, `$["a"]`).ValueCoverageComplete || field(t, s, `$["n"]`).ValueCoverageComplete {
		t.Fatal(s)
	}
	l = DefaultLimits()
	l.Records = 1
	p = newTestProfiler(t, l)
	observe(t, p, `null`)
	if !errors.Is(p.Observe([]byte(`null`)), ErrIncomplete) || p.Summary().RecordsSeen != 1 || p.Summary().Complete {
		t.Fatal("record budget")
	}
}

func TestCollectionIdentityAndSnapshotRebuild(t *testing.T) {
	a := RecordKey{Collection: Collection{"tenant", "devices"}, RecordID: "id"}
	b := a
	b.CollectionID = "users"
	ae, err := a.Encoding()
	if err != nil {
		t.Fatal(err)
	}
	be, err := b.Encoding()
	if err != nil || ae == be {
		t.Fatal("cross-collection collision")
	}
	var components []string
	if err = json.Unmarshal([]byte(ae), &components); err != nil || !reflect.DeepEqual(components, []string{"tenant", "devices", "id"}) {
		t.Fatal("identity encoding")
	}
	for _, bad := range []Collection{{"", "c"}, {"t", ""}, {"t", "\x00"}} {
		if bad.Validate() == nil {
			t.Fatal("invalid identity")
		}
	}
	p := newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"id":"old","obsolete":true}`)
	nextSource := p.source
	nextSource.Snapshot = "replacement-view"
	next, err := New(nextSource, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	observe(t, next, `{"id":"new"}`)
	if field(t, next.Summary(), `$["id"]`).DistinctEstimate != 1 || len(next.Summary().Fields) != 2 || p.Summary().Source.Snapshot == next.Summary().Source.Snapshot {
		t.Fatal("rebuild carried obsolete evidence")
	}
	other := nextSource
	other.CollectionID = "different"
	q, err := New(other, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	observe(t, q, `{"id":"new"}`)
	if field(t, q.Summary(), `$["id"]`).ID == field(t, next.Summary(), `$["id"]`).ID {
		t.Fatal("field scope collision")
	}
}

func TestSketchBoundedMergeAndCardinality(t *testing.T) {
	direct, left, right := newSketch(128), newSketch(128), newSketch(128)
	for i := 0; i < 100000; i++ {
		v := hashScalar("string", fmt.Sprint(i))
		direct.add(v)
		direct.add(v)
		if i%2 == 0 {
			left.add(v)
		} else {
			right.add(v)
		}
	}
	left.merge(&right)
	if len(left.values) != 128 || len(left.seen) != 128 || left.estimate() != direct.estimate() {
		t.Fatal("unbounded/incorrect merge")
	}
	if relative := math.Abs(direct.estimate()-100000) / 100000; relative > 0.3 {
		t.Fatalf("fixed-corpus cardinality deviation %f", relative)
	}
	s := newSketch(128)
	for i := 0; i < 10000; i++ {
		s.add(hashScalar("boolean", "true"))
	}
	if s.estimate() != 1 || len(s.values) != 1 {
		t.Fatal("low-cardinality growth")
	}
}

func FuzzObserveBounded(f *testing.F) {
	for _, s := range []string{`{}`, `{"x":[1,"1",null]}`, `"\ud800"`, `{"a":1,"a":2}`, `1e99999999999999`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		l := DefaultLimits()
		l.RecordBytes = 4096
		l.Fields = 16
		l.Depth = 8
		l.Tokens = 512
		l.ScalarBytes = 128
		l.MetadataBytes = 32 << 10
		p := newTestProfiler(t, l)
		_ = p.Observe(raw)
		s := p.Summary()
		state := p.StateSize()
		if state.Fields > l.Fields || state.RetainedHashes > l.Fields*l.SketchEntries || state.MetadataCharge > l.MetadataBytes {
			t.Fatal(state)
		}
		b, err := json.Marshal(s)
		if err != nil || len(b) > l.MetadataBytes+16384 {
			t.Fatal("invalid/unbounded summary", err)
		}
		for _, field := range s.Fields {
			if math.IsNaN(field.DistinctEstimate) || math.IsInf(field.DistinctEstimate, 0) {
				t.Fatal("nonfinite estimate")
			}
		}
	})
}
