package fieldvalue

import (
	"fmt"
	"testing"
)

func summaryCoverage(collection string, records int64) Coverage {
	return Coverage{Scope: Scope{Tenant: "tenant-a", Namespace: "default", Collection: collection},
		Source: SourceCut{TableUUID: "table-" + collection, Snapshot: "7"}, Status: "complete",
		ExpectedRecords: records, IndexedRecords: records, Extraction: ExtractionVersion,
		Normalization: NormalizationVersion, DigestKeyID: "key-1"}
}

func summaryOccurrence(coverage Coverage, fieldID, recordID, kind string, digestByte byte, noise bool) Occurrence {
	return Occurrence{Scope: coverage.Scope, FieldID: fieldID, RecordID: recordID, RecordRevision: 1,
		ContentProof: "proof-" + recordID, Origin: coverage.Source, Type: kind,
		ValueDigest: fmt.Sprintf("%064x", digestByte), DigestKeyID: coverage.DigestKeyID,
		KnownNoise: noise, Count: 1, Extraction: ExtractionVersion, Normalization: NormalizationVersion}
}

func TestCountSummaryMeasuresPartialScalarExactly(t *testing.T) {
	leftCoverage, rightCoverage := summaryCoverage("left", 4), summaryCoverage("right", 3)
	leftField := FieldRef{Scope: leftCoverage.Scope, FieldID: "left-id", Type: TypeString}
	rightField := FieldRef{Scope: rightCoverage.Scope, FieldID: "owner", Type: TypeString}
	left, err := BuildCountSummary(leftField, leftCoverage, []Occurrence{
		summaryOccurrence(leftCoverage, leftField.FieldID, "a", TypeString, 1, false),
		summaryOccurrence(leftCoverage, leftField.FieldID, "b", TypeString, 2, false),
		summaryOccurrence(leftCoverage, leftField.FieldID, "c", TypeString, 3, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	right, err := BuildCountSummary(rightField, rightCoverage, []Occurrence{
		summaryOccurrence(rightCoverage, rightField.FieldID, "d", TypeString, 1, false),
		summaryOccurrence(rightCoverage, rightField.FieldID, "e", TypeString, 4, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, complete, err := MeasureCountSummaries(left, right)
	if err != nil || !complete {
		t.Fatalf("measure complete=%t err=%v", complete, err)
	}
	if got.Left.KeyedRecords != 3 || got.Left.MatchedRecords != 1 || got.Right.KeyedRecords != 2 ||
		got.Right.MatchedRecords != 1 || got.MatchedDistinctValues != 1 || got.JoinPairs != "1" ||
		got.Left.TotalRecords != 4 || got.Right.TotalRecords != 3 {
		t.Fatalf("unexpected measurement: %+v", got)
	}
}

func TestCountSummaryRequiresParentLookupOnlyForPartialRepeatedDomain(t *testing.T) {
	leftCoverage, rightCoverage := summaryCoverage("left-arrays", 2), summaryCoverage("right-scalars", 2)
	leftField := FieldRef{Scope: leftCoverage.Scope, FieldID: "users", Type: TypeString}
	rightField := FieldRef{Scope: rightCoverage.Scope, FieldID: "id", Type: TypeString}
	left, err := BuildCountSummary(leftField, leftCoverage, []Occurrence{
		summaryOccurrence(leftCoverage, leftField.FieldID, "a", TypeString, 1, false),
		summaryOccurrence(leftCoverage, leftField.FieldID, "a", TypeString, 2, false),
		summaryOccurrence(leftCoverage, leftField.FieldID, "b", TypeString, 3, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	partial, err := BuildCountSummary(rightField, rightCoverage, []Occurrence{
		summaryOccurrence(rightCoverage, rightField.FieldID, "d", TypeString, 1, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, complete, err := MeasureCountSummaries(left, partial)
	if err != nil || complete || got.Left.MatchedMemberships != 1 || got.Left.MatchedRecords != 0 {
		t.Fatalf("partial repeated result complete=%t err=%v got=%+v", complete, err, got)
	}

	allCoverage := summaryCoverage("right-all", 3)
	allField := FieldRef{Scope: allCoverage.Scope, FieldID: "id", Type: TypeString}
	all, err := BuildCountSummary(allField, allCoverage, []Occurrence{
		summaryOccurrence(allCoverage, allField.FieldID, "x", TypeString, 1, false),
		summaryOccurrence(allCoverage, allField.FieldID, "y", TypeString, 2, false),
		summaryOccurrence(allCoverage, allField.FieldID, "z", TypeString, 3, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, complete, err = MeasureCountSummaries(left, all)
	if err != nil || !complete || got.Left.MatchedRecords != 2 || got.Left.MatchedMemberships != 3 {
		t.Fatalf("complete repeated result complete=%t err=%v got=%+v", complete, err, got)
	}
}

func TestCountSummaryPreservesKnownNoiseAndRejectsMixedClassification(t *testing.T) {
	leftCoverage, rightCoverage := summaryCoverage("noise-left", 2), summaryCoverage("noise-right", 2)
	leftField := FieldRef{Scope: leftCoverage.Scope, FieldID: "state", Type: TypeString}
	rightField := FieldRef{Scope: rightCoverage.Scope, FieldID: "status", Type: TypeString}
	left, err := BuildCountSummary(leftField, leftCoverage, []Occurrence{
		summaryOccurrence(leftCoverage, leftField.FieldID, "a", TypeString, 9, true),
		summaryOccurrence(leftCoverage, leftField.FieldID, "b", TypeString, 1, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	right, err := BuildCountSummary(rightField, rightCoverage, []Occurrence{
		summaryOccurrence(rightCoverage, rightField.FieldID, "c", TypeString, 9, true),
		summaryOccurrence(rightCoverage, rightField.FieldID, "d", TypeString, 2, false),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, complete, err := MeasureCountSummaries(left, right)
	if err != nil || !complete || got.KnownNoise == nil || got.KnownNoise.DistinctValues != 1 ||
		got.KnownNoise.LeftMemberships != 1 || got.KnownNoise.RightMemberships != 1 || got.KnownNoise.JoinPairs != "1" {
		t.Fatalf("noise result complete=%t err=%v got=%+v", complete, err, got)
	}
	right.Values[1].KnownNoise = false
	if _, _, err = MeasureCountSummaries(left, right); err == nil {
		t.Fatal("mixed noise classification was accepted")
	}
}
