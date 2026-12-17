package fieldvalue

import (
	"sort"
	"strings"
	"testing"
)

func TestCountSummaryScopeOrderedSourceContract(t *testing.T) {
	sources := []CountSummarySource{{Coverage: summaryCoverage("a", 10), Occurrences: SourceCut{TableUUID: "occ-a", Snapshot: "1"}}, {Coverage: summaryCoverage("z", 20), Occurrences: SourceCut{TableUUID: "occ-z", Snapshot: "2"}}}
	sort.Slice(sources, func(i, j int) bool {
		return CountSummarySourceScopeKey(sources[i]) < CountSummarySourceScopeKey(sources[j])
	})
	root := CountSummaryScopeSourceSeed()
	for _, s := range sources {
		var err error
		root, err = CountSummarySourceStep(root, s)
		if err != nil {
			t.Fatal(err)
		}
	}
	p := CountSummaryProjection{Tenant: sources[0].Coverage.Tenant, Namespace: sources[0].Coverage.Namespace, Generation: "trino-test", Values: SourceCut{TableUUID: "v", Snapshot: "1"}, Fields: SourceCut{TableUUID: "f", Snapshot: "2"}, SourceSet: &CountSummarySourceSet{Version: CountSummaryScopeSourceSetVersion, ID: strings.Repeat("a", 64), Count: 2, Root: root}, SourceProof: root, ValueRows: 2, FieldRows: 2, Layout: CountSummaryVersion, Extraction: ExtractionVersion, Normalization: NormalizationVersion, DigestKeyID: "key-1"}
	if !p.Complete() || !p.Covers(sources) || !p.Covers([]CountSummarySource{sources[1], sources[0]}) {
		t.Fatal("scope-ordered proof not stable")
	}
	if p.Covers(sources[:1]) || p.Covers([]CountSummarySource{sources[0], sources[0]}) {
		t.Fatal("partial/duplicate coverage accepted")
	}
	p.ValueRows, p.FieldRows = 0, 0
	if !p.Complete() || !p.Covers(sources) {
		t.Fatal("complete zero-result generation rejected")
	}
	for _, counts := range [][2]int64{{-1, 0}, {0, -1}, {1, 0}, {0, 1}} {
		p.ValueRows, p.FieldRows = counts[0], counts[1]
		if p.Complete() {
			t.Fatal("negative/half-empty generation accepted", counts)
		}
	}
	p.ValueRows, p.FieldRows = 0, 0
	noSource := p
	noSource.SourceSet = nil
	if noSource.Complete() {
		t.Fatal("zero rows mistaken for complete source coverage")
	}
	p.SourceSet.Version = 2
	if p.Covers(sources) {
		t.Fatal("v3 root interpreted as v2")
	}
	p.SourceSet.Version = 4
	if p.Complete() {
		t.Fatal("unknown version accepted")
	}
}

func TestCountSummaryPagedSourceContract(t *testing.T) {
	left := CountSummarySource{Coverage: summaryCoverage("a", 10), Occurrences: SourceCut{TableUUID: "occ-a", Snapshot: "1"}}
	right := CountSummarySource{Coverage: summaryCoverage("z", 20), Occurrences: SourceCut{TableUUID: "occ-z", Snapshot: "2"}}
	root, err := CountSummarySourceStep(CountSummarySourceSeed(), left)
	if err != nil {
		t.Fatal(err)
	}
	root, err = CountSummarySourceStep(root, right)
	if err != nil {
		t.Fatal(err)
	}
	p := CountSummaryProjection{Tenant: left.Coverage.Tenant, Namespace: left.Coverage.Namespace, Generation: "g-test",
		Values: SourceCut{TableUUID: "values", Snapshot: "1"}, Fields: SourceCut{TableUUID: "fields", Snapshot: "2"},
		SourceSet: &CountSummarySourceSet{Version: 2, ID: strings.Repeat("a", 64), Count: 2, Root: root}, SourceProof: root,
		ValueRows: 2, FieldRows: 2, Layout: CountSummaryVersion, Extraction: ExtractionVersion, Normalization: NormalizationVersion, DigestKeyID: "key-1"}
	if !p.Complete() || !p.Covers([]CountSummarySource{right, left}) {
		t.Fatal("paged source contract")
	}
	for _, sources := range [][]CountSummarySource{{left}, {left, left}, {right, right}} {
		if p.Covers(sources) {
			t.Fatal("partial/duplicate sources accepted")
		}
	}
	changed := right
	changed.Occurrences.Snapshot = "99"
	if p.Covers([]CountSummarySource{left, changed}) {
		t.Fatal("changed source accepted")
	}
	p.Sources = []CountSummarySource{left, right}
	if p.Complete() {
		t.Fatal("ambiguous inline and paged proof accepted")
	}
	p.Sources = nil
	p.SourceSet.Version = 1
	if p.Complete() {
		t.Fatal("unrecognized source reference accepted")
	}
	p.SourceSet.Version = 2
	p.SourceSet.Root = strings.Repeat("b", 64)
	if p.Complete() {
		t.Fatal("different reference and source proof accepted")
	}
}
