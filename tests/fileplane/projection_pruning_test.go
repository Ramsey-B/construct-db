package fileplane

import (
	"bytes"
	"testing"
	"unicode/utf8"

	"github.com/apache/iceberg-go"
)

func pruningFile(t testing.TB, content iceberg.ManifestEntryContent, lo, hi map[int][]byte, values, nulls map[int]int64) iceberg.DataFile {
	t.Helper()
	b, e := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), content, "s3://fixture/data.parquet", iceberg.ParquetFile, nil, nil, nil, 2, 100)
	if e != nil {
		t.Fatal(e)
	}
	return b.LowerBoundValues(lo).UpperBoundValues(hi).ValueCounts(values).NullValueCounts(nulls).Build()
}

func TestProjectionFilePruning(t *testing.T) {
	p := []stringFilePredicate{{10, "target"}}
	for _, tc := range []struct {
		name          string
		lo, hi        map[int][]byte
		values, nulls map[int]int64
		want          bool
	}{
		{"unknown", nil, nil, nil, nil, true},
		{"below", map[int][]byte{10: []byte("z")}, nil, nil, nil, false},
		{"above", nil, map[int][]byte{10: []byte("other")}, nil, nil, false},
		{"overlap", map[int][]byte{10: []byte("other")}, map[int][]byte{10: []byte("target")}, nil, nil, true},
		{"all-null", nil, nil, map[int]int64{10: 2}, map[int]int64{10: 2}, false},
		{"contradictory-null-bounds", nil, map[int][]byte{10: []byte("other")}, map[int]int64{10: 2}, map[int]int64{10: 2}, true},
		{"partial-null", nil, nil, map[int]int64{10: 2}, map[int]int64{10: 1}, true},
		{"unknown-null-count", nil, nil, map[int]int64{10: 2}, nil, true},
		{"invalid-count", nil, map[int][]byte{10: []byte("other")}, map[int]int64{10: -1}, nil, true},
		{"invalid-bounds", map[int][]byte{10: []byte("z")}, map[int][]byte{10: []byte("a")}, nil, nil, true},
		{"invalid-utf8", map[int][]byte{10: {255}}, map[int][]byte{10: []byte("a")}, nil, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			df := pruningFile(t, iceberg.EntryContentData, tc.lo, tc.hi, tc.values, tc.nulls)
			if got := stringFileMayMatch(df, p); got != tc.want {
				t.Fatal(got, tc.want)
			}
			// Identical misleading business-field metrics cannot exclude a delete.
			if !stringFileMayMatch(pruningFile(t, iceberg.EntryContentEqDeletes, tc.lo, tc.hi, tc.values, tc.nulls), p) {
				t.Fatal("delete pruned")
			}
		})
	}
	// Both values exist, but on different rows/elements: ranges are NOT a tuple index.
	df := pruningFile(t, iceberg.EntryContentData, map[int][]byte{10: []byte("other"), 11: []byte("0")}, map[int][]byte{10: []byte("target"), 11: []byte("1")}, nil, nil)
	if !stringFileMayMatch(df, []stringFilePredicate{{10, "target"}, {11, "1"}}) {
		t.Fatal("false same-element absence proof")
	}
	// Truncated bounds may enclose values longer than either bound.
	df = pruningFile(t, iceberg.EntryContentData, map[int][]byte{10: []byte("ta")}, map[int][]byte{10: []byte("tb")}, nil, nil)
	if !stringFileMayMatch(df, p) {
		t.Fatal("truncated bound excluded interior value")
	}
}

func FuzzProjectionPruningNoFalseNegatives(f *testing.F) {
	f.Add("a", "target")
	f.Add("雪", "😀")
	f.Add("", "x")
	f.Add("a' OR true --", "z")
	f.Fuzz(func(t *testing.T, a, b string) {
		if !utf8.ValidString(a) || !utf8.ValidString(b) || len(a) > 4096 || len(b) > 4096 {
			t.Skip()
		}
		lo, hi := []byte(a), []byte(b)
		if bytes.Compare(lo, hi) > 0 {
			lo, hi = hi, lo
		}
		df := pruningFile(t, iceberg.EntryContentData, map[int][]byte{10: lo}, map[int][]byte{10: hi}, map[int]int64{10: 2}, map[int]int64{10: 0})
		for _, value := range []string{a, b} {
			if !stringFileMayMatch(df, []stringFilePredicate{{10, value}}) {
				t.Fatal("present value excluded")
			}
		}
	})
}
