package lakemaintenance

import (
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"sort"
)

type SelectionDiagnostic struct {
	Candidates  []SelectionCandidate
	Deletes     []DeleteDiagnostic
	DeleteLimit int
	InputLimit  int64
}
type SelectionCandidate struct {
	Path                           string
	CandidateDeletes, UnionDeletes int
	UnionBytes                     int64
	Fits                           bool
}
type DeleteDiagnostic struct {
	Path         string
	Rows, Bytes  int64
	Lower, Upper string
}

// Only the first two lexical data candidates; statistics are evidence, not a
// claim that every path between those bounds actually occurs in a delete file.
func inspectSelection(tasks []table.FileScanTask, b Budgets) *SelectionDiagnostic {
	out := &SelectionDiagnostic{DeleteLimit: b.DeleteFiles, InputLimit: b.InputBytes}
	deletes := map[string]iceberg.DataFile{}
	var size int64
	for _, t := range tasks[:min(2, len(tasks))] {
		size += t.File.FileSizeBytes()
		for _, d := range t.DeleteFiles {
			if _, ok := deletes[d.FilePath()]; !ok {
				deletes[d.FilePath()] = d
				size += d.FileSizeBytes()
			}
		}
		out.Candidates = append(out.Candidates, SelectionCandidate{Path: t.File.FilePath(), CandidateDeletes: len(t.DeleteFiles), UnionDeletes: len(deletes), UnionBytes: size, Fits: len(deletes) <= b.DeleteFiles && size <= b.InputBytes})
	}
	paths := make([]string, 0, len(deletes))
	for p := range deletes {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	// Output remains finite even if a malformed fixture produces many candidates.
	for _, p := range paths[:min(128, len(paths))] {
		d := deletes[p]
		out.Deletes = append(out.Deletes, DeleteDiagnostic{Path: p, Rows: d.Count(), Bytes: d.FileSizeBytes(), Lower: string(d.LowerBoundValues()[2147483546]), Upper: string(d.UpperBoundValues()[2147483546])})
	}
	return out
}
