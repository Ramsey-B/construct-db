package jsonprofile

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

var rangeSource = Source{Collection: Collection{"range-tenant", "varied"}, Slice: "immutable-unit", Snapshot: "cut-1"}

func encodeRangeTestWire(t *testing.T, w evidenceWire) []byte {
	t.Helper()
	b, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(b)
	out, err := json.Marshal(evidenceEnvelope{Payload: b, SHA256: hex.EncodeToString(h[:])})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func rangeEvidence(t *testing.T, r FieldRange, source Source, limits Limits, bodies ...string) *Evidence {
	t.Helper()
	p, err := NewRange(source, limits, r)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range bodies {
		if err := p.Observe([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	e, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	return roundTrip(t, e)
}

// The fixture owner replays the exact immutable input on split; successful
// leaves are streamed to the verifier. Production scheduling/publication is not
// simulated or claimed here. This recursion is explicitly test-only.
func visitRanges(t *testing.T, limits Limits, records []string, recordPages bool, emit func(*Evidence)) (int, int) {
	t.Helper()
	leaves, attempts := 0, 0
	var visit func(FieldRange)
	visit = func(r FieldRange) {
		attempts++
		if attempts > 1024 {
			t.Fatal("split did not converge within finite fixture budget")
		}
		p, err := NewRange(rangeSource, limits, r)
		if err != nil {
			t.Fatal(err)
		}
		var accumulated *Evidence
		for _, raw := range records {
			err = p.Observe([]byte(raw))
			if err == nil && recordPages {
				var page *Evidence
				page, err = p.Evidence("")
				if err == nil {
					accumulated, err = AppendLeafPage(accumulated, page)
				}
				p, _ = NewRange(rangeSource, limits, r)
			}
			if err != nil {
				break
			}
		}
		if err != nil {
			var overflow *RangeOverflow
			if !errors.As(err, &overflow) || overflow.SplitAt == "" || overflow.Range != r {
				t.Fatalf("unexpected unsplittable fixture failure: %v", err)
			}
			a, b, err := r.Split(overflow.SplitAt)
			if err != nil {
				t.Fatal(err)
			}
			visit(a)
			visit(b)
			return
		}
		if !recordPages {
			accumulated, err = p.Evidence("")
			if err != nil {
				t.Fatal(err)
			}
		}
		accumulated = roundTrip(t, accumulated)
		size := accumulated.StateSize()
		if size.Fields > limits.Fields || size.MetadataCharge > limits.MetadataBytes || size.RetainedHashes > limits.Fields*limits.SketchEntries {
			t.Fatal("worker state exceeded unchanged budgets", size)
		}
		leaves++
		emit(accumulated)
	}
	visit(FieldRange{})
	return leaves, attempts
}

func wideRangeRecord(start, count int) string {
	var b strings.Builder
	b.WriteByte('{')
	// Reverse ordering ensures splitting isn't dependent on sorted input objects.
	for i := start + count - 1; i >= start; i-- {
		if i != start+count-1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"f%05d":%d`, i, i)
	}
	b.WriteByte('}')
	return b.String()
}

func TestFieldRangesWideAndHeterogeneous(t *testing.T) {
	for _, tc := range []struct {
		name, mode       string
		width, documents int
	}{
		{"512_fields", "record", 512, 1},
		{"4096_fields", "record", 4096, 1},
		{"4096_union", "record", 64, 64},
		{"4096_page_union", "pages", 64, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := DefaultLimits()
			if tc.documents > 1 {
				limits.Fields = 64
			}
			var records []string
			for i := 0; i < tc.documents; i++ {
				records = append(records, wideRangeRecord(i*tc.width, tc.width))
			}
			var coverage RangeCoverage
			seen := map[string]bool{}
			leaves, attempts := visitRanges(t, limits, records, tc.mode == "pages", func(e *Evidence) {
				if err := coverage.Add(e); err != nil {
					t.Fatal(err)
				}
				for _, f := range e.Summary().Fields {
					if seen[f.Path] || f.ID != fieldID(rangeSource.Collection, f.Path) {
						t.Fatal("duplicate path or unstable field identity", f.Path)
					}
					seen[f.Path] = true
					if f.Path == "$" {
						if f.Documents != int64(tc.documents) || f.Types["object"] != int64(tc.documents) {
							t.Fatal("root population", f)
						}
					} else if f.Documents != 1 || f.Occurrences != 1 || !f.ExactInt64() || f.DistinctEstimate != 1 || f.Cardinality.InspectedOccurrences != 1 {
						t.Fatal("lost field statistics", f)
					}
				}
			})
			header, err := coverage.Finish()
			if err != nil || header.Range != nil || header.Version != Version || header.RecordsProfiled != int64(tc.documents) || len(header.Fields) != 0 || !header.Complete {
				t.Fatal("incomplete whole-domain header", header, err)
			}
			if len(seen) != tc.width*tc.documents+1 {
				t.Fatal("field coverage", len(seen))
			}
			for i := 0; i < tc.width*tc.documents; i++ {
				if !seen[fmt.Sprintf(`$["f%05d"]`, i)] {
					t.Fatal("missing expected field", i)
				}
			}
			t.Logf("fields=%d records=%d worker_fields=%d complete_partitions=%d attempts=%d", len(seen), tc.documents, limits.Fields, leaves, attempts)
		})
	}
}

func TestFieldRangesMatchExistingEvidence(t *testing.T) {
	for _, raw := range []string{
		wideRangeRecord(0, 512),
		`{"arr":[{"id":"p1","nested":[{"n":9007199254740993},{"n":1e0}]},{"id":"p2","nested":[{"n":null}]}],"a.b":{"[]":true},"mixed":42,"date":"2024-02-29","long":"` + strings.Repeat("x", 1100) + `"}`,
	} {
		limits := DefaultLimits()
		referenceLimits := limits
		referenceLimits.Fields, referenceLimits.MetadataBytes = 1024, 2<<20
		reference, _ := New(rangeSource, referenceLimits)
		records := []string{raw, `{"arr":[{"id":"p3","nested":[{"n":1.0}]}],"mixed":"42","extra":false}`, `{}`}
		for _, record := range records {
			observe(t, reference, record)
		}
		limits.Fields = 8
		var got []Field
		var signatures []DiscoverySignature
		var coverage RangeCoverage
		visitRanges(t, limits, records, true, func(e *Evidence) {
			if err := coverage.Add(e); err != nil {
				t.Fatal(err)
			}
			got = append(got, e.SummaryWithExamples().Fields...)
			signatures = append(signatures, e.DiscoverySignatures()...)
			public, _ := json.Marshal(e.Summary())
			if bytes.Contains(public, []byte(`json_values`)) || bytes.Contains(public, []byte(`hashes`)) {
				t.Fatal("public range summary leaked private evidence")
			}
		})
		if _, err := coverage.Finish(); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, reference.SummaryWithExamples().Fields) || !reflect.DeepEqual(signatures, reference.DiscoverySignatures()) {
			t.Fatal("partitioning changed field statistics, arrays, examples or signatures")
		}
	}
}

func TestFieldRangeCheckpointAndUnitMerge(t *testing.T) {
	r := FieldRange{After: `$["a"]`}
	e := rangeEvidence(t, r, rangeSource, DefaultLimits(), `{"a":0,"z":1}`)
	public := e.Summary()
	public.Range.After = "$"
	if *e.Summary().Range != r {
		t.Fatal("public range aliases private checkpoint")
	}
	p, err := e.ResumeLeaf()
	if err != nil {
		t.Fatal(err)
	}
	observe(t, p, `{"a":0,"z":2}`)
	if p.Summary().Range == nil || *p.Summary().Range != r || e.Summary().RecordsSeen != 1 {
		t.Fatal("checkpoint lost range or mutated original")
	}
	b, _ := p.Evidence("")
	roundTrip(t, b)
	otherSource := rangeSource
	otherSource.Snapshot = "cut-2"
	other := rangeEvidence(t, r, otherSource, DefaultLimits(), `{"z":3}`)
	merged, err := MergeLeafSources(rangeSource, "", []*Evidence{e, other})
	if err != nil {
		t.Fatal(err)
	}
	if field(t, merged.Summary(), `$["z"]`).DistinctEstimate != 2 || merged.Summary().RecordsSeen != 2 {
		t.Fatal("unit merge", err)
	}
	roundTrip(t, merged)
	wrongRange := rangeEvidence(t, FieldRange{}, rangeSource, DefaultLimits(), `{"z":3}`)
	if _, err := AppendLeafPage(e, wrongRange); !errors.Is(err, ErrEvidence) {
		t.Fatal("mixed ranges accepted", err)
	}
	whole, _ := New(rangeSource, DefaultLimits())
	observe(t, whole, `{"z":3}`)
	wholeEvidence, _ := whole.Evidence("")
	if _, err := AppendLeafPage(e, wholeEvidence); !errors.Is(err, ErrEvidence) {
		t.Fatal("whole/range evidence mixed", err)
	}
	data, _ := e.EncodePrivate()
	var wire evidenceWire
	var env evidenceEnvelope
	_ = json.Unmarshal(data, &env)
	_ = json.Unmarshal(env.Payload, &wire)
	// Exercise the decoder with canonical, correctly checksummed corruptions.
	for _, change := range []func(*evidenceWire){
		func(w *evidenceWire) { w.Summary.Version = Version },
		func(w *evidenceWire) { w.Summary.Range = nil },
		func(w *evidenceWire) { w.Summary.Range = &FieldRange{Through: `$["a"]`} },
	} {
		_ = json.Unmarshal(env.Payload, &wire)
		change(&wire)
		if _, err := DecodeEvidence(encodeRangeTestWire(t, wire)); !errors.Is(err, ErrEvidence) {
			t.Fatal("malformed scope accepted", err)
		}
	}
}

func TestFieldRangeCoverageRefusesGapsAndDrift(t *testing.T) {
	limits := DefaultLimits()
	otherLimits := limits
	otherLimits.Fields--
	left := rangeEvidence(t, FieldRange{Through: `$["a"]`}, rangeSource, limits, `{"a":1,"z":2}`)
	right := rangeEvidence(t, FieldRange{After: `$["a"]`}, rangeSource, limits, `{"a":1,"z":2}`)
	for _, bad := range []*Evidence{
		left, // overlap/replay
		rangeEvidence(t, FieldRange{After: `$["b"]`}, rangeSource, limits, `{"a":1,"z":2}`),
		rangeEvidence(t, *right.Summary().Range, Source{rangeSource.Collection, "other-unit", "cut-1"}, limits, `{"a":1,"z":2}`),
		rangeEvidence(t, *right.Summary().Range, rangeSource, limits, `{}`, `{}`),
		rangeEvidence(t, *right.Summary().Range, rangeSource, otherLimits, `{"a":1,"z":2}`),
	} {
		var coverage RangeCoverage
		if err := coverage.Add(left); err != nil {
			t.Fatal(err)
		}
		if _, err := coverage.Finish(); !errors.Is(err, ErrIncomplete) {
			t.Fatal("missing tail authorized", err)
		}
		if err := coverage.Add(bad); err == nil {
			t.Fatal("gap/overlap/drift accepted")
		}
		if err := coverage.Add(right); err != nil {
			t.Fatal("failed Add corrupted accumulator", err)
		}
		if _, err := coverage.Finish(); err != nil {
			t.Fatal(err)
		}
		if err := coverage.Add(right); err == nil {
			t.Fatal("range accepted after domain exhausted")
		}
	}
	var coverage RangeCoverage
	if err := coverage.Add(right); err == nil {
		t.Fatal("missing head accepted")
	}
	if _, err := coverage.Finish(); err == nil {
		t.Fatal("empty coverage accepted")
	}
}

func TestFieldRangeValidatesUnselectedJSON(t *testing.T) {
	for _, body := range []string{
		`{"a":1,"a":2,"z":3}`, `{"a":{"x":1,"x":2},"z":3}`,
		`{"a":[{"x":1,"x":2}],"z":3}`, `{"a":"\ud800","z":3}`,
		`{"z":3} false`, `{"a":`, "{\"z\":3,\"a\":\"\xff\"}",
	} {
		p, _ := NewRange(rangeSource, DefaultLimits(), FieldRange{After: `$["y"]`})
		if err := p.Observe([]byte(body)); !errors.Is(err, ErrIncomplete) {
			t.Fatal("invalid excluded branch accepted", err)
		}
		if p.Summary().Complete || p.Summary().RecordsProfiled != 0 || len(p.Summary().Fields) != 0 {
			t.Fatal("failed record leaked partial field authority")
		}
		e, err := p.Evidence("")
		if err != nil {
			t.Fatal(err)
		}
		var coverage RangeCoverage
		if err := coverage.Add(e); err == nil {
			t.Fatal("invalid record counted as complete range")
		}
	}
}

func TestFieldRangeSampledEvidenceAndAggregate(t *testing.T) {
	r := FieldRange{After: `$["a"]`}
	limits := DefaultLimits()
	limits.SketchEntries = 16
	var children []*Evidence
	reference, _ := NewRange(rangeSource, limits, r)
	for i := 0; i < AggregateFanout; i++ {
		p, _ := NewRange(rangeSource, limits, r)
		for j := 0; j < 4; j++ {
			raw := fmt.Sprintf(`{"a":"not in range","z":%d}`, i*4+j)
			observe(t, p, raw)
			observe(t, reference, raw)
		}
		e, err := p.Evidence(fmt.Sprintf("%x", i))
		if err != nil {
			t.Fatal(err)
		}
		children = append(children, e)
	}
	merged, err := Aggregate(rangeSource, "", children)
	if err != nil {
		t.Fatal(err)
	}
	merged = roundTrip(t, merged)
	if !reflect.DeepEqual(reference.SummaryWithExamples(), merged.SummaryWithExamples()) || !reflect.DeepEqual(reference.DiscoverySignatures(), merged.DiscoverySignatures()) {
		t.Fatal("partition merge changed sampled cardinality/examples")
	}
	if !field(t, merged.Summary(), `$["z"]`).Cardinality.Sampled {
		t.Fatal("fixture did not sample")
	}
	// Changing one routing child's field scope must never produce a complete root.
	p, _ := NewRange(rangeSource, limits, FieldRange{})
	children[0], _ = p.Evidence("0")
	if _, err := Aggregate(rangeSource, "", children); !errors.Is(err, ErrEvidence) {
		t.Fatal("routing aggregate accepted mismatched field scopes", err)
	}
}

func TestFieldRangeUnselectedResourceGuards(t *testing.T) {
	for _, tc := range []struct {
		name   string
		raw    string
		change func(*Limits)
	}{
		{"depth", `{"a":{"b":{"c":1}},"z":2}`, func(l *Limits) { l.Depth = 1 }},
		{"path", `{"aaaaaaaaaa":1,"z":2}`, func(l *Limits) { l.PathBytes = 8 }},
		{"tokens", `{"a":[1,2,3,4],"z":2}`, func(l *Limits) { l.Tokens = 3 }},
		{"bytes", `{"a":1,"z":2}`, func(l *Limits) { l.RecordBytes = 4 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := DefaultLimits()
			tc.change(&limits)
			p, err := NewRange(rangeSource, limits, FieldRange{After: `$["y"]`})
			if err != nil {
				t.Fatal(err)
			}
			err = p.Observe([]byte(tc.raw))
			var split *RangeOverflow
			if !errors.Is(err, ErrIncomplete) || errors.As(err, &split) || p.Summary().Complete {
				t.Fatal("resource guard bypassed or reported as fixable by field split", err)
			}
		})
	}
}

func TestFieldRangeByteBudgetAndBounds(t *testing.T) {
	limits := DefaultLimits()
	limits.MetadataBytes = 5000 // two ordinary field cards, independent of Fields
	var paths []string
	visitRanges(t, limits, []string{`{"a":1,"b":2,"c":3,"d":4}`}, false, func(e *Evidence) {
		for _, f := range e.Summary().Fields {
			paths = append(paths, f.Path)
		}
	})
	if len(paths) != 5 || !sort.StringsAreSorted(paths) {
		t.Fatal("byte-budget split lost fields", paths)
	}
	limits.MetadataBytes = 1024
	p, _ := NewRange(rangeSource, limits, FieldRange{})
	var overflow *RangeOverflow
	if err := p.Observe([]byte(`{}`)); !errors.As(err, &overflow) || overflow.SplitAt != "" {
		t.Fatal("unsplittable field invented a usable split", err)
	}
	for _, r := range []FieldRange{{After: "not a path"}, {After: "$", Through: "$"}, {After: `$["z"]`, Through: `$["a"]`}, {After: `$['a']`}} {
		if _, err := NewRange(rangeSource, DefaultLimits(), r); err == nil {
			t.Fatal("invalid range accepted", r)
		}
	}
	for _, at := range []string{"", "bad", `$["z"]`} {
		if _, _, err := (FieldRange{Through: `$["a"]`}).Split(at); err == nil {
			t.Fatal("invalid split accepted", at)
		}
	}
}
