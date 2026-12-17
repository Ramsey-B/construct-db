package fieldvalue

import "testing"

func TestCoverageIdentityRevision(t *testing.T) {
	base := CoverageIdentity{
		Source:            SourceCut{TableUUID: "source-uuid", Snapshot: "10"},
		Occurrences:       PhysicalCut{Table: "occurrences_v2_s0001", UUID: "occurrence-uuid", Snapshot: "20"},
		Postings:          PhysicalCut{Table: "occurrences_v2_s0001_p", UUID: "posting-uuid", Snapshot: "30"},
		ExtractionVersion: ExtractionVersion, NormalizationVersion: NormalizationVersion, DigestKeyID: "key",
	}
	want, err := base.Revision()
	if err != nil || len(want) != 64 {
		t.Fatal(want, err)
	}
	if again, err := base.Revision(); err != nil || again != want {
		t.Fatal(again, err)
	}
	changed := base
	changed.Postings.Snapshot = "31"
	if got, err := changed.Revision(); err != nil || got == want {
		t.Fatal(got, err)
	}
	for _, invalid := range []CoverageIdentity{{}, {
		Source: base.Source, Occurrences: base.Occurrences, Postings: base.Occurrences,
		ExtractionVersion: base.ExtractionVersion, NormalizationVersion: base.NormalizationVersion, DigestKeyID: base.DigestKeyID,
	}} {
		if _, err := invalid.Revision(); err == nil {
			t.Fatal("invalid identity accepted")
		}
	}
}
