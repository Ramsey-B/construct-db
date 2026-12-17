package jsonprofile

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func evidenceLeaf(t *testing.T, prefix string, limits Limits, bodies ...string) *Evidence {
	t.Helper()
	p, err := New(Source{Collection: Collection{"t", "c"}, Slice: "slice:" + prefix, Snapshot: "snapshot:1"}, limits)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range bodies {
		if err := p.Observe([]byte(body)); err != nil && !errors.Is(err, ErrIncomplete) {
			t.Fatal(err)
		}
	}
	e, err := p.Evidence(prefix)
	if err != nil {
		t.Fatal(err)
	}
	return e
}
func parentSource(prefix, version string) Source {
	return Source{Collection: Collection{"t", "c"}, Slice: "catalog:" + prefix, Snapshot: version}
}
func emptyChildren(t *testing.T, prefix string, limits Limits) []*Evidence {
	t.Helper()
	out := make([]*Evidence, 16)
	for i := range out {
		out[i] = evidenceLeaf(t, prefix+fmt.Sprintf("%x", i), limits)
	}
	return out
}
func roundTrip(t *testing.T, e *Evidence) *Evidence {
	t.Helper()
	data, err := e.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeEvidence(data)
	if err != nil {
		t.Fatal(err)
	}
	again, err := out.EncodePrivate()
	if err != nil || !bytes.Equal(data, again) {
		t.Fatal("noncanonical round trip", err)
	}
	return out
}

func TestResumeLeaf(t *testing.T) {
	e := evidenceLeaf(t, "a", DefaultLimits(), `{"n":1}`)
	p, err := e.ResumeLeaf()
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Observe([]byte(`{"n":2}`)); err != nil {
		t.Fatal(err)
	}
	if e.Summary().RecordsSeen != 1 || p.Summary().RecordsSeen != 2 {
		t.Fatal("checkpoint aliased or counts lost")
	}
	root, err := Aggregate(parentSource("", "v1"), "", emptyChildren(t, "", DefaultLimits()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = root.ResumeLeaf(); err == nil {
		t.Fatal("aggregate resumed as leaf")
	}
	var missing *Evidence
	if _, err = missing.ResumeLeaf(); err == nil {
		t.Fatal("nil checkpoint")
	}
}

func TestEvidenceRoundTripAndPrivacy(t *testing.T) {
	p := newTestProfiler(t, DefaultLimits())
	observe(t, p, `{"private":"do-not-leak-value","a.b":[[{"[]":9007199254740993}]],"date":"2024-02-29"}`)
	e, err := p.Evidence("0a")
	if err != nil {
		t.Fatal(err)
	}
	out := roundTrip(t, e)
	if !reflect.DeepEqual(p.Summary(), out.Summary()) || out.Partition() != "0a" {
		t.Fatal("lost evidence")
	}
	observe(t, p, `{"later":true}`)
	if out.Summary().RecordsProfiled != 1 {
		t.Fatal("mutable checkpoint")
	}
	if _, err := json.Marshal(e); err == nil {
		t.Fatal("implicit private serialization")
	}
	pub, _ := json.Marshal(e.Summary())
	private, _ := e.EncodePrivate()
	if bytes.Contains(pub, []byte("hashes")) || bytes.Contains(pub, []byte("do-not-leak-value")) || bytes.Contains(pub, []byte("string_range")) {
		t.Fatal("value or hash leakage")
	}
	// Trusted private persistence now includes bounded exact string extrema.
	if !bytes.Contains(private, []byte("do-not-leak-value")) {
		t.Fatal("missing private extrema")
	}
	changed := e.Summary()
	changed.Fields[0].Types["forged"] = 1
	if e.Summary().Fields[0].Types["forged"] != 0 {
		t.Fatal("mutable public card")
	}
}

func TestAggregateMatchesSinglePassAndReplacement(t *testing.T) {
	l := DefaultLimits()
	l.SketchEntries = 16
	children := emptyChildren(t, "", l)
	all := newTestProfiler(t, l)
	for i := 0; i < 16; i++ {
		var bodies []string
		for j := 0; j < 40; j++ {
			// Heavy overlap, exact numbers, low-cardinality booleans/statuses and
			// nested array ancestry must all survive the same merge algorithm.
			body := fmt.Sprintf(`{"id":%d,"status":"active","yes":true,"n":9007199254740993,"array":[[{"n":%d},{"n":null}]]}`, j, j%3)
			bodies = append(bodies, body)
			observe(t, all, body)
		}
		children[i] = evidenceLeaf(t, fmt.Sprintf("%x", i), l, bodies...)
	}
	merged, err := Aggregate(parentSource("", "catalog-1"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	merged = roundTrip(t, merged)
	want, got := all.Summary(), merged.Summary()
	want.Source = got.Source
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("merge differs from single pass\n%+v\n%+v", want, got)
	}
	if field(t, got, `$["status"]`).DistinctEstimate != 1 {
		t.Fatal("added cardinality estimates")
	}
	if !reflect.DeepEqual(field(t, got, `$["array"][][]["n"]`).ArrayAncestors, []string{`$["array"]`, `$["array"][]`}) {
		t.Fatal("lost correlation ancestry")
	}
	// Reordering children does not affect the serialized node or provenance.
	for i, j := 0, 15; i < j; i, j = i+1, j-1 {
		children[i], children[j] = children[j], children[i]
	}
	reordered, err := Aggregate(parentSource("", "catalog-1"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := merged.EncodePrivate()
	b, _ := reordered.EncodePrivate()
	if !bytes.Equal(a, b) {
		t.Fatal("nondeterministic merge")
	}
	children = emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"obsolete":"gone","id":1}`)
	old, err := Aggregate(parentSource("", "old"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	children[0] = evidenceLeaf(t, "0", l, `{"current":true,"id":2}`)
	newer, err := Aggregate(parentSource("", "new"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range newer.Summary().Fields {
		if f.Path == `$["obsolete"]` {
			t.Fatal("old field retained")
		}
	}
	if field(t, newer.Summary(), `$["id"]`).DistinctEstimate != 1 || field(t, old.Summary(), `$["obsolete"]`).Documents != 1 {
		t.Fatal("stale values or mutable old view")
	}
	children[0] = evidenceLeaf(t, "0", l)
	empty, err := Aggregate(parentSource("", "deleted"), "", children)
	if err != nil || empty.Summary().RecordsProfiled != 0 || len(empty.Summary().Fields) != 0 {
		t.Fatal("deleted state persisted", err)
	}
}

func TestAggregateCoverageScopeAndBudgets(t *testing.T) {
	l := DefaultLimits()
	children := emptyChildren(t, "", l)
	for _, tc := range []struct {
		name   string
		change func([]*Evidence) []*Evidence
	}{
		{"missing", func(c []*Evidence) []*Evidence { return c[:15] }},
		{"duplicate", func(c []*Evidence) []*Evidence { c[1] = c[0]; return c }},
		{"nil", func(c []*Evidence) []*Evidence { c[1] = nil; return c }},
		{"ancestor", func(c []*Evidence) []*Evidence { c[1] = evidenceLeaf(t, "", l); return c }},
		{"descendant", func(c []*Evidence) []*Evidence { c[1] = evidenceLeaf(t, "1a", l); return c }},
		{"other tenant", func(c []*Evidence) []*Evidence { c[1] = roundTrip(t, c[1]); c[1].p.source.TenantID = "other"; return c }},
		{"other collection", func(c []*Evidence) []*Evidence {
			c[1] = roundTrip(t, c[1])
			c[1].p.source.CollectionID = "other"
			return c
		}},
		{"limits", func(c []*Evidence) []*Evidence {
			other := l
			other.SketchEntries = 32
			c[1] = evidenceLeaf(t, "1", other)
			return c
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Aggregate(parentSource("", "v"), "", tc.change(append([]*Evidence(nil), children...))); err == nil {
				t.Fatal("unsafe merge accepted")
			}
		})
	}
	children[0] = evidenceLeaf(t, "0", l, `{"x":1,"x":2}`)
	parent, err := Aggregate(parentSource("", "v"), "", children)
	if err != nil {
		t.Fatal(err)
	}
	if parent.Summary().Complete || parent.Summary().RecordsSeen != 1 || parent.Summary().RecordsProfiled != 0 {
		t.Fatal("incomplete child became complete")
	}
	roundTrip(t, parent)
	l.Fields = 2
	children = emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"a":1}`)
	children[1] = evidenceLeaf(t, "1", l, `{"b":1}`)
	if out, err := Aggregate(parentSource("", "v"), "", children); !errors.Is(err, ErrIncomplete) || out != nil {
		t.Fatal("silently truncated field union", err)
	}
	l = DefaultLimits()
	l.MetadataBytes = 4400
	children = emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"a":1}`)
	children[1] = evidenceLeaf(t, "1", l, `{"b":1}`)
	if _, err := Aggregate(parentSource("", "v"), "", children); !errors.Is(err, ErrIncomplete) {
		t.Fatal("metadata budget", err)
	}
	l = DefaultLimits()
	l.ScalarBytes = 2
	children = emptyChildren(t, "", l)
	children[0] = evidenceLeaf(t, "0", l, `{"x":"long"}`)
	parent, err = Aggregate(parentSource("", "v"), "", children)
	if err != nil || !parent.Summary().Complete || field(t, parent.Summary(), `$["x"]`).ValueCoverageComplete {
		t.Fatal("lost scalar coverage", err)
	}
	children = emptyChildren(t, "", DefaultLimits())
	children[0].p.seen = math.MaxInt64
	children[1].p.seen = 1
	if _, err := Aggregate(parentSource("", "v"), "", children); err == nil {
		t.Fatal("count overflow")
	}
}

func TestEvidenceRejectsCorruption(t *testing.T) {
	e := evidenceLeaf(t, "a", DefaultLimits(), `{"x":[1,2,3]}`)
	b, _ := e.EncodePrivate()
	var env evidenceEnvelope
	_ = json.Unmarshal(b, &env)
	for _, tc := range []struct {
		name   string
		change func(*evidenceWire)
	}{
		{"version", func(w *evidenceWire) { w.Version = "future" }},
		{"v3 checkpoint requires rebuild", func(w *evidenceWire) { w.Version = "json-profile-kmv-v3" }},
		{"v3 summary requires rebuild", func(w *evidenceWire) { w.Summary.Version = CardinalityVersion }},
		{"missing examples", func(w *evidenceWire) { w.Fields[2].Examples = nil }},
		{"example counts", func(w *evidenceWire) { w.Fields[2].Examples.InspectedOccurrences++ }},
		{"legacy checkpoint requires rebuild", func(w *evidenceWire) { w.Version = "json-profile-kmv-v1" }},
		{"numeric checkpoint requires rebuild", func(w *evidenceWire) { w.Version = "json-profile-kmv-v2" }},
		{"numeric summary requires rebuild", func(w *evidenceWire) { w.Summary.Version = NumericVersion }},
		{"inspected population", func(w *evidenceWire) {
			w.Fields[2].Field.Cardinality.InspectedOccurrences++
			w.Summary.Fields[2].Cardinality.InspectedOccurrences++
		}},
		{"cardinality algorithm", func(w *evidenceWire) {
			w.Fields[2].Field.Cardinality.Algorithm = "future"
			w.Summary.Fields[2].Cardinality.Algorithm = "future"
		}},
		{"cardinality coverage", func(w *evidenceWire) {
			w.Fields[2].Field.Cardinality.Coverage = "unknown"
			w.Summary.Fields[2].Cardinality.Coverage = "unknown"
		}},
		{"legacy summary requires rebuild", func(w *evidenceWire) { w.Summary.Version = LegacyVersion }},
		{"partition", func(w *evidenceWire) { w.Partition = "zz" }},
		{"counts", func(w *evidenceWire) { w.Summary.RecordsSeen = -1 }},
		{"coverage", func(w *evidenceWire) { w.Summary.Complete = false }},
		{"duplicates", func(w *evidenceWire) { w.Fields = append(w.Fields, w.Fields[0]) }},
		{"hash", func(w *evidenceWire) { w.Fields[2].Hashes[0] = "not-a-hash" }},
		{"sampled", func(w *evidenceWire) { w.Fields[2].Sampled = true }},
		{"field identity", func(w *evidenceWire) { w.Fields[0].Field.ID = "forged"; w.Summary.Fields[0].ID = "forged" }},
		{"ancestry", func(w *evidenceWire) {
			w.Fields[2].Field.ArrayAncestors = nil
			w.Summary.Fields[2].ArrayAncestors = nil
		}},
		{"type count", func(w *evidenceWire) { w.Fields[0].Field.Types["object"]++; w.Summary.Fields[0].Types["object"]++ }},
		{"children", func(w *evidenceWire) { w.Children = []string{"bad"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var w evidenceWire
			_ = json.Unmarshal(env.Payload, &w)
			tc.change(&w)
			payload, _ := json.Marshal(w)
			hash := sha256.Sum256(payload)
			data, _ := json.Marshal(evidenceEnvelope{payload, hex.EncodeToString(hash[:])})
			if _, err := DecodeEvidence(data); err == nil {
				t.Fatal("malformed checkpoint accepted")
			}
		})
	}
	for _, data := range [][]byte{nil, append(b, ' '), bytes.Replace(b, []byte(`"partition":"a"`), []byte(`"partition":"b"`), 1), []byte(strings.Repeat("x", MaxEvidenceBytes+1)), append([]byte(`{"unknown":1,`), b[1:]...)} {
		if _, err := DecodeEvidence(data); err == nil {
			t.Fatal("invalid envelope accepted")
		}
	}
}

func TestAggregateHierarchyBoundedReplacement(t *testing.T) {
	// 4,096 partitions but only 16 inputs at each node. A leaf replacement
	// rebuilds three ancestors, without reading the other 4,095 leaf profiles.
	l := DefaultLimits()
	l.Fields = 4
	l.SketchEntries = 16
	nodes := map[string]*Evidence{}
	for i := 0; i < 4096; i++ {
		prefix := fmt.Sprintf("%03x", i)
		nodes[prefix] = evidenceLeaf(t, prefix, l, fmt.Sprintf(`{"id":%d,"status":"active"}`, i))
	}
	rebuild := func(prefix, version string) {
		children := make([]*Evidence, 16)
		for i := range children {
			children[i] = nodes[prefix+fmt.Sprintf("%x", i)]
		}
		e, err := Aggregate(parentSource(prefix, version), prefix, children)
		if err != nil {
			t.Fatal(err)
		}
		nodes[prefix] = roundTrip(t, e)
	}
	for depth := 2; depth >= 0; depth-- {
		count := 1
		for i := 0; i < depth; i++ {
			count *= 16
		}
		for i := 0; i < count; i++ {
			prefix := ""
			if depth > 0 {
				prefix = fmt.Sprintf("%0*x", depth, i)
			}
			rebuild(prefix, "v1")
		}
	}
	before := nodes[""]
	if before.Summary().RecordsProfiled != 4096 {
		t.Fatal("hierarchy count")
	}
	nodes["abc"] = evidenceLeaf(t, "abc", l)
	for _, prefix := range []string{"ab", "a", ""} {
		rebuild(prefix, "v2")
	}
	if nodes[""].Summary().RecordsProfiled != 4095 || before.Summary().RecordsProfiled != 4096 {
		t.Fatal("replacement counted twice")
	}
	if nodes[""].StateSize().RetainedHashes > 17 || nodes[""].StateSize().Fields != 3 {
		t.Fatal("unbounded root sketch")
	}
	data, _ := nodes[""].EncodePrivate()
	t.Logf("4096 leaf partitions; replacement rebuilds=3, child reads=48, root bytes=%d, retained hashes=%d; component test, not durable catalog or throughput qualification", len(data), nodes[""].StateSize().RetainedHashes)
}

func FuzzDecodeEvidence(f *testing.F) {
	p, _ := New(Source{Collection: Collection{"t", "c"}, Slice: "s", Snapshot: "v"}, DefaultLimits())
	_ = p.Observe([]byte(`{"x":1}`))
	e, _ := p.Evidence("")
	b, _ := e.EncodePrivate()
	f.Add(b)
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		e, err := DecodeEvidence(b)
		if err == nil {
			out, err := e.EncodePrivate()
			if err != nil || !bytes.Equal(b, out) {
				t.Fatal("accepted noncanonical state")
			}
		}
	})
}
