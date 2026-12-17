package fieldvalue

import "testing"

func TestBuildMembershipsDeduplicatesRecordsButPreservesFields(t *testing.T) {
	left := validMembershipPosting("devices", "owner", "01")
	right := validMembershipPosting("users", "id", "01")
	duplicate := left
	duplicate.Records = 99
	duplicate.Occurrences = 120

	got, err := BuildMemberships([]ValuePosting{right, duplicate, left})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d memberships, want two distinct fields: %#v", len(got), got)
	}
	if got[0].Collection != "devices" || got[0].FieldID != "owner" || got[1].Collection != "users" || got[1].FieldID != "id" {
		t.Fatalf("projection lost differently named relationship fields: %#v", got)
	}
}

func TestBuildMembershipsReplacementDropsRemovedValues(t *testing.T) {
	oldValue := validMembershipPosting("devices", "owner", "01")
	newValue := validMembershipPosting("devices", "owner", "02")
	oldGeneration, err := BuildMemberships([]ValuePosting{oldValue})
	if err != nil {
		t.Fatal(err)
	}
	newGeneration, err := BuildMemberships([]ValuePosting{newValue})
	if err != nil {
		t.Fatal(err)
	}
	if len(oldGeneration) != 1 || len(newGeneration) != 1 || oldGeneration[0].ValueDigest == newGeneration[0].ValueDigest {
		t.Fatalf("replacement generation retained an old membership: old=%#v new=%#v", oldGeneration, newGeneration)
	}
}

func TestMembershipProjectionFailsClosedOnChangedSource(t *testing.T) {
	sources := []MembershipSource{validMembershipSource("devices", "raw-1", "posting-1")}
	proof, err := MembershipSourceProof(sources)
	if err != nil {
		t.Fatal(err)
	}
	projection := MembershipProjection{
		Tenant: "tenant", Namespace: "default", Generation: "generation-1",
		Projection: SourceCut{TableUUID: "membership-table", Snapshot: "1"},
		Sources:    sources, SourceProof: proof, Rows: 1, Objects: 1,
		Layout: MembershipProjectionVersion, Extraction: ExtractionVersion,
		Normalization: NormalizationVersion, DigestKeyID: "key-1",
	}
	if !projection.Complete() || !projection.Covers(sources) {
		t.Fatal("valid projection was not complete")
	}
	changed := []MembershipSource{validMembershipSource("devices", "raw-2", "posting-2")}
	if projection.Covers(changed) {
		t.Fatal("stale projection covered a newer source cut")
	}
	changed = []MembershipSource{validMembershipSource("devices", "raw-1", "posting-1")}
	changed[0].Coverage.ExpectedRecords = 2
	changed[0].Coverage.IndexedRecords = 2
	if projection.Covers(changed) {
		t.Fatal("projection covered changed complete-population evidence")
	}
	projection.Sources[0].Coverage.Status = "incomplete"
	projection.Sources[0].Coverage.IncompleteReasons = []string{"rebuild pending"}
	if projection.Complete() {
		t.Fatal("incomplete source produced an authoritative projection")
	}
}

func TestMembershipSourceProofIsOrderedAndRejectsDuplicates(t *testing.T) {
	a := validMembershipSource("devices", "raw-1", "posting-1")
	b := validMembershipSource("users", "raw-2", "posting-2")
	ab, err := MembershipSourceProof([]MembershipSource{a, b})
	if err != nil {
		t.Fatal(err)
	}
	ba, err := MembershipSourceProof([]MembershipSource{b, a})
	if err != nil || ab != ba {
		t.Fatalf("source proof depends on input order: %q %q %v", ab, ba, err)
	}
	if _, err = MembershipSourceProof([]MembershipSource{a, a}); err == nil {
		t.Fatal("duplicate source was accepted")
	}
	newCut := a
	newCut.Postings.Snapshot = "posting-new"
	if _, err = MembershipSourceProof([]MembershipSource{a, newCut}); err == nil {
		t.Fatal("two cuts for one collection were accepted")
	}
	mixedKey := b
	mixedKey.Coverage.DigestKeyID = "key-2"
	if _, err = MembershipSourceProof([]MembershipSource{a, mixedKey}); err == nil {
		t.Fatal("mixed digest-key populations were accepted")
	}
}

func validMembershipPosting(collection, field, digestByte string) ValuePosting {
	return ValuePosting{
		Scope:   Scope{Tenant: "tenant", Namespace: "default", Collection: collection},
		FieldID: field, Type: TypeString, ValueDigest: repeatDigestByte(digestByte), DigestKeyID: "key-1",
		Records: 1, Occurrences: 1, Extraction: ExtractionVersion, Normalization: NormalizationVersion,
	}
}

func validMembershipSource(collection, rawSnapshot, postingSnapshot string) MembershipSource {
	return MembershipSource{
		Coverage: Coverage{
			Scope:  Scope{Tenant: "tenant", Namespace: "default", Collection: collection},
			Source: SourceCut{TableUUID: "raw-table-" + collection, Snapshot: rawSnapshot},
			Status: "complete", ExpectedRecords: 1, IndexedRecords: 1,
			Extraction: ExtractionVersion, Normalization: NormalizationVersion, DigestKeyID: "key-1",
		},
		Postings: SourceCut{TableUUID: "posting-table-" + collection, Snapshot: postingSnapshot},
	}
}

func repeatDigestByte(value string) string {
	out := ""
	for i := 0; i < 32; i++ {
		out += value
	}
	return out
}
